from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime
from typing import Literal, Protocol

type Provider = Literal["codex", "claude"]
type EventKind = Literal[
    "prompt_started",
    "assistant_message",
    "tool_call",
    "tool_result",
    "file_activity",
    "prompt_state_changed",
]
type PromptLink = Literal["linked", "unknown", "session"]
type ResultStatus = Literal["succeeded", "failed", "unknown"]
type WorkState = Literal["running", "waiting", "completed", "unknown"]


@dataclass(frozen=True, slots=True)
class SourcePosition:
    source_stream: str
    source_position: int
    source_item_index: int = 0


@dataclass(frozen=True, slots=True)
class SourceRecord:
    """Tamamlanmış bir sağlayıcı kaydı ve kaynak konumu."""

    source: SourcePosition
    payload: Mapping[str, object]


@dataclass(frozen=True, slots=True)
class SessionReference:
    provider: Provider
    provider_session_id: str


@dataclass(frozen=True, slots=True)
class NormalizedSession:
    session: SessionReference
    initial_cwd: str | None = None
    parent_session: SessionReference | None = None


@dataclass(frozen=True, slots=True)
class NormalizedPrompt:
    session: SessionReference
    source: SourcePosition
    text: str | None = None


@dataclass(frozen=True, slots=True)
class FileChangeSummary:
    lines_added: int
    lines_removed: int
    symbols: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class TerminalActivity:
    kind: Literal["command", "test"]
    test_runner: str | None = None


@dataclass(frozen=True, slots=True)
class ExecutionTiming:
    started_at_ms: int
    completed_at_ms: int
    overlapping_sources: tuple[SourcePosition, ...] = ()


@dataclass(frozen=True, slots=True)
class EventDetails:
    text: str | None = None
    phase: Literal["commentary", "final_answer"] | None = None
    tool_name: str | None = None
    cwd: str | None = None
    exit_code: int | None = None
    file_path: str | None = None
    operation: Literal["read", "create", "edit", "delete"] | None = None
    state: WorkState | None = None
    call_source: SourcePosition | None = None
    file_change: FileChangeSummary | None = None
    terminal: TerminalActivity | None = None
    execution: ExecutionTiming | None = None


@dataclass(frozen=True, slots=True)
class NormalizedEvent:
    session: SessionReference
    source: SourcePosition
    kind: EventKind
    prompt_link: PromptLink = "unknown"
    prompt_source: SourcePosition | None = None
    occurred_at: datetime | None = None
    source_event_index: int = 0
    call_ref: str | None = None
    result_status: ResultStatus | None = None
    details: EventDetails = field(default_factory=EventDetails)

    def __post_init__(self) -> None:
        if (self.prompt_link == "linked") != (self.prompt_source is not None):
            raise ValueError("Prompt bağlantısı ve kaynak referansı uyumlu olmalıdır.")


type NormalizedRecord = NormalizedSession | NormalizedPrompt | NormalizedEvent


class ProviderAdapter(Protocol):
    """Sağlayıcı kaydını ortak modele dönüştüren arayüz."""

    @property
    def provider(self) -> Provider: ...

    def normalize(self, record: SourceRecord) -> tuple[NormalizedRecord, ...]: ...
