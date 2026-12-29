from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from typing import Literal

from backend.providers._records import EventSource, record_object, record_string, record_timestamp
from backend.providers.adapter import (
    EventDetails,
    NormalizedEvent,
    NormalizedPrompt,
    NormalizedRecord,
    NormalizedSession,
    Provider,
    ProviderAdapter,
    ResultStatus,
    SessionReference,
    SourcePosition,
    SourceRecord,
    TerminalActivity,
)
from backend.providers.file_changes import claude_file_change
from backend.providers.terminal import terminal_activity

type _FileOperation = Literal["read", "create", "edit"]


@dataclass(frozen=True, slots=True)
class _Call:
    prompt: SourcePosition | None
    source: SourcePosition
    tool: str | None
    path: str | None
    cwd: str | None
    terminal: TerminalActivity | None


@dataclass(slots=True)
class _Stream:
    session: SessionReference
    row_prompts: dict[str, SourcePosition | None] = field(default_factory=dict)
    calls: dict[str, dict[str | None, _Call | None]] = field(default_factory=dict)
    session_emitted: bool = False
    first_prompt_seen: bool = False

    def find_call(self, call_id: str | None, assistant_uuid: str | None) -> _Call | None:
        candidates = self.calls.get(call_id) if call_id is not None else None
        if not candidates:
            return None
        if assistant_uuid is not None:
            return candidates.get(assistant_uuid)
        if len(candidates) == 1:
            return next(iter(candidates.values()))
        return None


def _prompt_content(
    blocks: list[Mapping[str, object]],
) -> tuple[int, str | None] | None:
    inputs = []
    texts = []
    for index, block in enumerate(blocks):
        kind = block.get("type")
        text = record_string(block.get("text"))
        if kind == "text" and text is not None and text.strip():
            inputs.append(index)
            texts.append(text)
        elif kind == "image":
            source = record_object(block.get("source"))
            source_type = source.get("type")
            if (
                (source_type == "base64" and record_string(source.get("data")))
                or (source_type == "url" and record_string(source.get("url")))
            ):
                inputs.append(index)
    if not inputs:
        return None
    return inputs[0], "\n".join(texts) or None


def _file_operation(call: _Call, result: Mapping[str, object]) -> _FileOperation | None:
    if call.path is None:
        return None
    if call.tool == "Read":
        read_file = record_object(result.get("file"))
        if result.get("type") == "text" and read_file.get("filePath") == call.path:
            return "read"
        return None
    if result.get("filePath") != call.path or not isinstance(result.get("structuredPatch"), list):
        return None
    if call.tool == "Edit":
        return "edit"
    if call.tool == "Write":
        if result.get("type") == "create":
            return "create"
        if result.get("type") == "update":
            return "edit"
    return None


def _attempted_file_operation(call: _Call, result: Mapping[str, object]) -> _FileOperation | None:
    if call.path is None:
        return None
    reported_path = result.get("filePath") or record_object(result.get("file")).get("filePath")
    if reported_path is not None and reported_path != call.path:
        return None
    if call.tool == "Read":
        return "read"
    if call.tool == "Edit":
        return "edit"
    return None


class ClaudeAdapter(ProviderAdapter):
    """Claude Code transkript kayıtlarını kaynak sırasıyla dönüştürür."""

    def __init__(self) -> None:
        self._streams: dict[tuple[str, str], _Stream] = {}

    @property
    def provider(self) -> Provider:
        return "claude"

    def normalize(self, record: SourceRecord) -> tuple[NormalizedRecord, ...]:
        row = record.payload
        row_type = row.get("type")
        session_id = record_string(row.get("sessionId"))
        if session_id is None or row.get("isSidechain") is True:
            return ()
        if row_type not in ("user", "assistant", "attachment", "system"):
            return ()

        stream_key = (record.source.source_stream, session_id)
        stream = self._streams.get(stream_key)
        if stream is None:
            stream = _Stream(SessionReference(self.provider, session_id))
            self._streams[stream_key] = stream
        row_uuid = record_string(row.get("uuid"))
        parent_uuid = record_string(row.get("parentUuid"))
        prompt = stream.row_prompts.get(parent_uuid) if parent_uuid is not None else None
        if row.get("isCompactSummary") is True:
            prompt = None

        records: list[NormalizedRecord] = []
        initial_cwd = None
        message = record_object(row.get("message"))
        if row_type in ("user", "assistant") and message.get("role") == row_type:
            content = message.get("content")
            if isinstance(content, str):
                blocks: list[Mapping[str, object]] = [{"type": "text", "text": content}]
            else:
                blocks = [record_object(block) for block in content] if isinstance(content, list) else []
            source = EventSource(stream.session, record.source, record_timestamp(row.get("timestamp")))

            if row_type == "assistant":
                cwd = record_string(row.get("cwd"))
                records.extend(self._assistant_events(stream, source, row_uuid, prompt, blocks, cwd))
            elif any(block.get("type") == "tool_result" for block in blocks):
                events, prompt = self._tool_results(stream, source, row, blocks)
                records.extend(events)
            elif not any(row.get(flag) is True for flag in ("isMeta", "isCompactSummary", "isVisibleInTranscriptOnly")):
                user_input = _prompt_content(blocks)
                if user_input is not None:
                    index, text = user_input
                    prompt = replace(record.source, source_item_index=index)
                    records.extend((
                        NormalizedPrompt(stream.session, prompt, text),
                        replace(source, position=prompt).event("prompt_started", prompt),
                    ))
                    if not stream.first_prompt_seen:
                        stream.first_prompt_seen = True
                        initial_cwd = record_string(row.get("cwd"))

        if row_uuid is not None:
            stream.row_prompts[row_uuid] = prompt
        if (records and not stream.session_emitted) or initial_cwd is not None:
            records.insert(0, NormalizedSession(stream.session, initial_cwd))
            stream.session_emitted = True
        return tuple(records)

    def _assistant_events(
        self,
        stream: _Stream,
        source: EventSource,
        row_uuid: str | None,
        prompt: SourcePosition | None,
        blocks: list[Mapping[str, object]],
        cwd: str | None,
    ) -> tuple[NormalizedEvent, ...]:
        events = []
        for index, block in enumerate(blocks):
            block_source = replace(source, position=replace(source.position, source_item_index=index))
            match block.get("type"):
                case "text":
                    text = record_string(block.get("text"))
                    if text is not None and text.strip():
                        events.append(block_source.event(
                            "assistant_message", prompt, details=EventDetails(text=text),
                        ))
                case "tool_use":
                    call_id = record_string(block.get("id"))
                    tool = record_string(block.get("name"))
                    inputs = record_object(block.get("input"))
                    terminal = terminal_activity(inputs.get("command")) if tool in ("Bash", "PowerShell") else None
                    if call_id is not None:
                        path = None
                        if tool in ("Read", "Edit", "Write"):
                            path = record_string(inputs.get("file_path"))
                        candidates = stream.calls.setdefault(call_id, {})
                        candidates[row_uuid] = (
                            _Call(prompt, block_source.position, tool, path, cwd, terminal)
                            if row_uuid not in candidates else None
                        )
                    events.append(block_source.event(
                        "tool_call", prompt, call_ref=call_id, details=EventDetails(tool_name=tool, terminal=terminal),
                    ))
        return tuple(events)

    def _tool_results(
        self,
        stream: _Stream,
        source: EventSource,
        row: Mapping[str, object],
        blocks: list[Mapping[str, object]],
    ) -> tuple[tuple[NormalizedEvent, ...], SourcePosition | None]:
        events = []
        prompts = set()
        assistant_uuid = record_string(row.get("sourceToolAssistantUUID"))
        result_count = sum(block.get("type") == "tool_result" for block in blocks)
        result_details = record_object(row.get("toolUseResult")) if result_count == 1 else {}
        for index, block in enumerate(blocks):
            if block.get("type") != "tool_result":
                continue
            call_id = record_string(block.get("tool_use_id"))
            call = stream.find_call(call_id, assistant_uuid)
            prompt = call.prompt if call is not None else None
            prompts.add(prompt)
            error = block.get("is_error")
            operation = None
            if call is not None:
                operation = _file_operation(call, result_details)
            status: ResultStatus = "unknown"
            if error is True:
                status = "failed"
            elif error is False or operation is not None:
                status = "succeeded"
            terminal = call.terminal if call is not None else None
            if terminal is not None and error is not True and (
                result_details.get("backgroundTaskId") or result_details.get("interrupted") is True
            ):
                status = "unknown"
            if operation is None and call is not None and isinstance(error, bool):
                operation = _attempted_file_operation(call, result_details)
            block_source = replace(source, position=replace(source.position, source_item_index=index))
            call_source = call.source if call is not None else None
            events.append(block_source.event(
                "tool_result", prompt, call_ref=call_id, status=status,
                details=EventDetails(call_source=call_source, terminal=terminal),
            ))
            if call is not None and operation is not None:
                summary = None
                if status == "succeeded" and call.path is not None:
                    summary = claude_file_change(call.path, operation, result_details)
                events.append(block_source.event(
                    "file_activity", prompt, call_ref=call_id, status=status, index=1,
                    details=EventDetails(
                        file_path=call.path, operation=operation, cwd=call.cwd,
                        call_source=call_source, file_change=summary,
                    ),
                ))
        row_prompt = next(iter(prompts)) if len(prompts) == 1 else None
        return tuple(events), row_prompt
