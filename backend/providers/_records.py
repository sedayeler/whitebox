from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime

from backend.providers.adapter import (
    EventDetails,
    EventKind,
    NormalizedEvent,
    ResultStatus,
    SessionReference,
    SourcePosition,
)


def record_object(value: object) -> Mapping[str, object]:
    return value if isinstance(value, Mapping) else {}


def record_string(value: object) -> str | None:
    return value if isinstance(value, str) and value else None


def record_timestamp(value: object) -> datetime | None:
    if isinstance(value, str):
        try:
            timestamp = datetime.fromisoformat(value)
        except ValueError:
            return None
        if timestamp.tzinfo is not None:
            return timestamp
    return None


@dataclass(frozen=True, slots=True)
class EventSource:
    session: SessionReference
    position: SourcePosition
    timestamp: datetime | None

    def event(
        self,
        kind: EventKind,
        prompt: SourcePosition | None,
        *,
        call_ref: str | None = None,
        status: ResultStatus | None = None,
        details: EventDetails | None = None,
        index: int = 0,
    ) -> NormalizedEvent:
        return NormalizedEvent(
            self.session,
            self.position,
            kind,
            prompt_link="linked" if prompt is not None else "unknown",
            prompt_source=prompt,
            occurred_at=self.timestamp,
            source_event_index=index,
            call_ref=call_ref,
            result_status=status,
            details=details if details is not None else EventDetails(),
        )
