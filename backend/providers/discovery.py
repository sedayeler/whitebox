import os
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

from backend.providers.adapter import Provider


@dataclass(frozen=True, slots=True)
class Transcript:
    provider: Provider
    path: Path

    @property
    def source_stream(self) -> str:
        return self.path.name.removesuffix(".zst")


@dataclass(frozen=True, slots=True)
class TranscriptRoot:
    provider: Provider
    path: Path

    def _contains_directory(self, directory: Path) -> bool:
        if not directory.is_relative_to(self.path):
            return False
        for parent in (directory, *directory.parents):
            if parent == self.path:
                return True
            if not parent.is_dir(follow_symlinks=False) or parent.is_junction():
                return False
        return False

    def transcript_at(self, path: Path) -> Transcript | None:
        if not path.is_relative_to(self.path):
            return None
        if self.provider == "codex":
            matches = _is_codex_transcript(path.name)
        else:
            matches = len(path.relative_to(self.path).parts) == 2 and path.suffix == ".jsonl"
        if matches and self._contains_directory(path.parent) and path.is_file(follow_symlinks=False):
            return Transcript(self.provider, path)
        return None

    def transcripts(self, directory: Path | None = None) -> Iterator[Transcript]:
        directory = self.path if directory is None else directory
        if not self._contains_directory(directory):
            return
        if self.provider == "codex":
            for path in sorted(_codex_paths(directory)):
                yield Transcript("codex", path)
            return

        if directory == self.path:
            buckets = sorted(directory.glob("*"))
        elif directory.parent == self.path:
            buckets = [directory]
        else:
            return
        for bucket in buckets:
            if self._contains_directory(bucket):
                for path in sorted(bucket.glob("*.jsonl")):
                    if path.is_file(follow_symlinks=False):
                        yield Transcript("claude", path)


def _provider_home(override: Path | None, variable: str, default: str) -> Path:
    if override is not None:
        return override.expanduser()
    configured = os.environ.get(variable)
    return Path(configured).expanduser() if configured else Path.home() / default


def transcript_roots(
    *, codex_home: Path | None = None, claude_config_dir: Path | None = None
) -> tuple[TranscriptRoot, ...]:
    codex_root = _provider_home(codex_home, "CODEX_HOME", ".codex").absolute()
    claude_root = _provider_home(claude_config_dir, "CLAUDE_CONFIG_DIR", ".claude").absolute()
    return (
        TranscriptRoot("codex", codex_root / "sessions"),
        TranscriptRoot("codex", codex_root / "archived_sessions"),
        TranscriptRoot("claude", claude_root / "projects"),
    )


def _is_codex_transcript(name: str) -> bool:
    return name.startswith("rollout-") and name.endswith((".jsonl", ".jsonl.zst"))


def _codex_paths(root: Path) -> Iterator[Path]:
    for directory, subdirectories, filenames in root.walk():
        subdirectories[:] = [name for name in subdirectories if not (directory / name).is_junction()]
        for name in filenames:
            if _is_codex_transcript(name):
                path = directory / name
                if path.is_file(follow_symlinks=False):
                    yield path


def discover_transcripts(
    *, codex_home: Path | None = None, claude_config_dir: Path | None = None
) -> tuple[Transcript, ...]:
    """Yerel kayıt dosyalarını içeriklerini okumadan bulur."""
    codex: dict[str, Transcript] = {}
    claude: list[Transcript] = []
    for root in transcript_roots(codex_home=codex_home, claude_config_dir=claude_config_dir):
        for transcript in root.transcripts():
            if root.provider == "claude":
                claude.append(transcript)
                continue
            previous = codex.get(transcript.source_stream)
            if previous is None or (previous.path.suffix == ".zst" and transcript.path.suffix == ".jsonl"):
                codex[transcript.source_stream] = transcript
    return (*codex.values(), *claude)
