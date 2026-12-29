from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from typing import Literal

from backend.providers._records import EventSource
from backend.providers._records import record_object as _object
from backend.providers._records import record_string as _string
from backend.providers._records import record_timestamp as _timestamp
from backend.providers.adapter import (
    EventDetails,
    ExecutionTiming,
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
)
from backend.providers.file_changes import codex_file_change
from backend.providers.terminal import terminal_activity

_CALL_TYPES = frozenset({"function_call", "custom_tool_call"})
_RESULT_TYPES = {
    "function_call_output": "function_call",
    "custom_tool_call_output": "custom_tool_call",
}
_FILE_OPERATIONS: dict[str, Literal["create", "edit", "delete"]] = {
    "add": "create",
    "update": "edit",
    "delete": "delete",
}


def _message_text(content: object, text_type: str) -> str | None:
    if not isinstance(content, list):
        return None
    parts = (_object(part) for part in content)
    texts = (_string(part.get("text")) for part in parts if part.get("type") == text_type)
    return "\n".join(text for text in texts if text is not None) or None


def _status(value: object) -> ResultStatus:
    if value == "completed":
        return "succeeded"
    if value == "failed":
        return "failed"
    return "unknown"


@dataclass(slots=True)
class _Call:
    prompt: SourcePosition | None
    source: SourcePosition
    status: ResultStatus = "unknown"
    result_seen: bool = False


@dataclass(slots=True)
class _Stream:
    session: SessionReference
    active_turns: set[str] = field(default_factory=set)
    started_turns: set[str] = field(default_factory=set)
    prompts: dict[str, SourcePosition | None] = field(default_factory=dict)
    turn_cwds: dict[str, str] = field(default_factory=dict)
    calls: dict[tuple[str, str], _Call | None] = field(default_factory=dict)
    executions: dict[SourcePosition, dict[SourcePosition, tuple[int, int]]] = field(default_factory=dict)

    def implicit_prompt(self) -> SourcePosition | None:
        if len(self.active_turns) == 1:
            return self.prompts.get(next(iter(self.active_turns)))
        return None

    def execution(
        self, source: SourcePosition, prompt: SourcePosition | None, payload: Mapping[str, object]
    ) -> ExecutionTiming | None:
        start, end = payload.get("started_at_ms"), payload.get("completed_at_ms")
        if type(start) is not int or type(end) is not int or not 0 < start <= end:
            return None
        overlaps = ()
        if prompt is not None and start < end:
            intervals = self.executions.setdefault(prompt, {})
            overlaps = tuple(
                position for position, (other_start, other_end) in intervals.items()
                if position != source and start < other_end and other_start < end
            )
            intervals[source] = (start, end)
        return ExecutionTiming(start, end, overlaps)


class CodexAdapter(ProviderAdapter):
    """Kaynak sırasıyla verilen Codex rollout kayıtlarını dönüştürür."""

    def __init__(self) -> None:
        self._streams: dict[str, _Stream] = {}

    @property
    def provider(self) -> Provider:
        return "codex"

    def normalize(self, record: SourceRecord) -> tuple[NormalizedRecord, ...]:
        stream_name = record.source.source_stream
        row_type = record.payload.get("type")
        payload = _object(record.payload.get("payload"))
        stream = self._streams.get(stream_name)

        if stream is None:
            session_id = _string(payload.get("id"))
            if row_type != "session_meta" or session_id is None:
                return ()
            session = SessionReference(self.provider, session_id)
            self._streams[stream_name] = _Stream(session)
            parent_id = _string(payload.get("parent_thread_id"))
            parent = None
            if parent_id is not None and parent_id != session_id:
                parent = SessionReference(self.provider, parent_id)
            return (NormalizedSession(session, _string(payload.get("cwd")), parent),)

        source = EventSource(stream.session, record.source, _timestamp(record.payload.get("timestamp")))
        if row_type == "response_item":
            return self._response_item(stream, source, payload)
        if row_type == "event_msg":
            return self._event_message(stream, source, payload)
        if row_type == "turn_context":
            turn_id = _string(payload.get("turn_id"))
            cwd = _string(payload.get("cwd"))
            if turn_id is not None and cwd is not None:
                stream.turn_cwds[turn_id] = cwd
        return ()

    def _response_item(
        self, stream: _Stream, source: EventSource, payload: Mapping[str, object]
    ) -> tuple[NormalizedEvent, ...]:
        item_type = _string(payload.get("type"))
        call_id = _string(payload.get("call_id"))
        if item_type is None:
            return ()
        if item_type in _CALL_TYPES:
            turn_id = _string(payload.get("turn_id"))
            prompt = stream.prompts.get(turn_id) if turn_id else stream.implicit_prompt()
            if call_id is not None:
                key = (item_type, call_id)
                stream.calls[key] = _Call(prompt, source.position) if key not in stream.calls else None
            return (source.event(
                "tool_call", prompt, call_ref=call_id,
                details=EventDetails(tool_name=_string(payload.get("name"))),
            ),)

        family = _RESULT_TYPES.get(item_type)
        if family is None:
            return ()
        call = stream.calls.get((family, call_id)) if call_id is not None else None
        if call is not None:
            call.result_seen = True
        return (source.event(
            "tool_result", call.prompt if call else None, call_ref=call_id,
            status=call.status if call else "unknown",
            details=EventDetails(call_source=call.source if call else None),
        ),)

    def _event_message(
        self, stream: _Stream, source: EventSource, payload: Mapping[str, object]
    ) -> tuple[NormalizedRecord, ...]:
        event_type = payload.get("type")
        thread_id = _string(payload.get("thread_id"))
        if thread_id is not None and thread_id != stream.session.provider_session_id:
            return ()
        turn_id = _string(payload.get("turn_id"))
        prompt = stream.prompts.get(turn_id) if turn_id else None

        if event_type == "task_started":
            if turn_id is not None:
                stream.active_turns.add(turn_id)
                stream.started_turns.add(turn_id)
            if prompt is not None:
                return (source.event("prompt_state_changed", prompt, details=EventDetails(state="running")),)
            return ()

        if event_type in ("task_complete", "turn_aborted"):
            if turn_id is not None:
                stream.active_turns.discard(turn_id)
                stream.started_turns.discard(turn_id)
            elif event_type == "turn_aborted":
                affected = [stream.prompts.get(turn) for turn in sorted(stream.active_turns)]
                stream.active_turns.clear()
                stream.started_turns.clear()
                return tuple(
                    source.event("prompt_state_changed", candidate, details=EventDetails(state="unknown"), index=index)
                    for index, candidate in enumerate(affected)
                    if candidate is not None
                )
            if prompt is not None:
                return (source.event(
                    "prompt_state_changed", prompt,
                    details=EventDetails(state="completed" if event_type == "task_complete" else "unknown"),
                ),)
            return ()

        if event_type != "item_completed":
            return ()
        item = _object(payload.get("item"))
        match item.get("type"):
            case "UserMessage":
                state_events = ()
                if turn_id is not None:
                    if prompt is not None:
                        state_events = (source.event(
                            "prompt_state_changed", prompt, details=EventDetails(state="unknown"), index=1,
                        ),)
                    elif turn_id not in stream.prompts and turn_id in stream.started_turns:
                        state_events = (source.event(
                            "prompt_state_changed", source.position, details=EventDetails(state="running"), index=1,
                        ),)
                    stream.active_turns.add(turn_id)
                    stream.prompts[turn_id] = None if turn_id in stream.prompts else source.position
                text = _message_text(item.get("content"), "text")
                return (
                    NormalizedPrompt(stream.session, source.position, text),
                    source.event("prompt_started", source.position),
                    *state_events,
                )
            case "AgentMessage":
                text = _message_text(item.get("content"), "Text")
                if text is None:
                    return ()
                phase = item.get("phase")
                if phase != "commentary" and phase != "final_answer":
                    phase = None
                return (source.event(
                    "assistant_message", prompt, details=EventDetails(text=text, phase=phase),
                ),)
            case "CommandExecution" | "FileChange":
                if item.get("type") == "CommandExecution":
                    events = self._command_result(source, prompt, item)
                else:
                    cwd = stream.turn_cwds.get(turn_id) if turn_id is not None else None
                    events = self._file_changes(source, prompt, item, cwd)
                if events and (timing := stream.execution(source.position, prompt, payload)) is not None:
                    return tuple(replace(event, details=replace(event.details, execution=timing)) for event in events)
                return events
            case "McpToolCall":
                status = _status(item.get("status"))
                error = _object(item.get("result")).get("isError")
                if error is True:
                    status = "failed"
                elif error is False and status == "unknown":
                    status = "succeeded"
                item_id = _string(item.get("id"))
                call = stream.calls.get(("function_call", item_id)) if item_id else None
                if call is not None:
                    if status != "unknown" and status != call.status:
                        call.status = status
                        if call.result_seen:
                            return (source.event(
                                "tool_result", call.prompt, call_ref=item_id, status=status,
                                details=EventDetails(call_source=call.source),
                            ),)
                    return ()
                return (source.event(
                    "tool_result", prompt, status=status,
                    details=EventDetails(tool_name=_string(item.get("tool"))),
                ),)
        return ()

    def _command_result(
        self, source: EventSource, prompt: SourcePosition | None, item: Mapping[str, object]
    ) -> tuple[NormalizedEvent, ...]:
        value = item.get("exit_code")
        exit_code = value if type(value) is int else None
        cwd = _string(item.get("cwd"))
        recorded_status = item.get("status")
        status = _status(recorded_status)
        if exit_code is not None:
            if exit_code != 0:
                status = "failed"
            elif recorded_status is None:
                status = "succeeded"
        events = [source.event(
            "tool_result", prompt, status=status,
            details=EventDetails(cwd=cwd, exit_code=exit_code, terminal=terminal_activity(item.get("command"))),
        )]
        parsed_commands = item.get("parsed_cmd")
        if isinstance(parsed_commands, list):
            read_status: ResultStatus = status if len(parsed_commands) == 1 else "unknown"
            for index, command in enumerate(parsed_commands, start=1):
                parsed = _object(command)
                path = _string(parsed.get("path"))
                if parsed.get("type") == "read" and path is not None:
                    events.append(source.event(
                        "file_activity", prompt, status=read_status, index=index,
                        details=EventDetails(cwd=cwd, file_path=path, operation="read"),
                    ))
        return tuple(events)

    def _file_changes(
        self, source: EventSource, prompt: SourcePosition | None, item: Mapping[str, object], cwd: str | None
    ) -> tuple[NormalizedEvent, ...]:
        status = _status(item.get("status"))
        events = []
        for index, (path, value) in enumerate(_object(item.get("changes")).items()):
            change_type = _string(_object(value).get("type"))
            operation = _FILE_OPERATIONS.get(change_type) if change_type is not None else None
            if path and operation is not None:
                summary = codex_file_change(path, operation, value) if status == "succeeded" else None
                events.append(source.event(
                    "file_activity", prompt, status=status, index=index,
                    details=EventDetails(file_path=path, operation=operation, cwd=cwd, file_change=summary),
                ))
        if not events and status == "failed":
            return (source.event(
                "tool_result", prompt, status=status, details=EventDetails(cwd=cwd),
            ),)
        return tuple(events)
