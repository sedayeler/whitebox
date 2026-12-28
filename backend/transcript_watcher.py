import asyncio
import logging
import os
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from pathlib import Path

from sqlalchemy.ext.asyncio import AsyncEngine
from watchdog.events import FileSystemEvent, FileSystemEventHandler
from watchdog.observers import Observer
from watchdog.observers.api import ObservedWatch

from backend.ingestion import IngestionError, IngestionUnavailable, ingest_transcript
from backend.providers.discovery import Transcript, TranscriptRoot, transcript_roots

_LOGGER = logging.getLogger(__name__)
_BATCH_DELAY = 0.15
_ROOT_CHECK_INTERVAL = 1
_RETRY_DELAY = 3


class _TranscriptEvents(FileSystemEventHandler):
    def __init__(self, submit: Callable[[Path, bool], None]) -> None:
        self.submit = submit

    def on_any_event(self, event: FileSystemEvent) -> None:
        if event.event_type == "moved":
            target = event.dest_path
        elif event.event_type == "created" or (event.event_type == "modified" and not event.is_directory):
            target = event.src_path
        else:
            return
        if target:
            self.submit(Path(os.fsdecode(target)), event.is_directory)


class _TranscriptWatcher:
    def __init__(self, engine: AsyncEngine) -> None:
        self.engine = engine
        self.loop = asyncio.get_running_loop()
        self.observer = Observer()
        self.roots = transcript_roots()
        self.watches: dict[TranscriptRoot, tuple[ObservedWatch, tuple[int, int]]] = {}
        self.missing: set[TranscriptRoot] = set()
        self.reported_roots: set[TranscriptRoot] = set()
        self.pending: dict[Transcript, TranscriptRoot] = {}
        self.retries: dict[Transcript, asyncio.TimerHandle] = {}
        self.reported_retries: set[Transcript] = set()
        self.wake = asyncio.Event()
        self.live_idle = asyncio.Event()
        self.live_idle.set()
        self.write_lock = asyncio.Lock()
        self.closing = False

    def refresh_roots(self) -> None:
        for root in self.roots:
            current = self.watches.get(root)
            try:
                stat = root.path.stat()
                identity = (stat.st_dev, stat.st_ino)
                if not root.path.is_dir():
                    raise NotADirectoryError
            except (FileNotFoundError, NotADirectoryError):
                self.missing.add(root)
                if current is not None:
                    self.observer.unschedule(current[0])
                    del self.watches[root]
                continue
            except OSError:
                self._report_root_error(root)
                continue

            if current is not None:
                if current[1] == identity:
                    continue
                self.observer.unschedule(current[0])
                del self.watches[root]
                self.missing.add(root)
            try:
                handler = _TranscriptEvents(
                    lambda path, is_directory, root=root: self.loop.call_soon_threadsafe(
                        self.on_change, root, path, is_directory
                    )
                )
                watch = self.observer.schedule(handler, str(root.path), recursive=True)
            except OSError:
                self._report_root_error(root)
                continue
            self.watches[root] = (watch, identity)
            self.reported_roots.discard(root)
            if root in self.missing:
                self.missing.remove(root)
                self.on_change(root, root.path, True)

    def _report_root_error(self, root: TranscriptRoot) -> None:
        if root not in self.reported_roots:
            self.reported_roots.add(root)
            _LOGGER.warning("Sağlayıcı kayıt dizini izlenemedi (%s).", root.provider)

    def on_change(self, root: TranscriptRoot, path: Path, is_directory: bool) -> None:
        if self.closing:
            return
        try:
            if is_directory:
                for transcript in root.transcripts(path):
                    self._queue(root, transcript)
            else:
                transcript = root.transcript_at(path)
                if transcript is not None:
                    self._queue(root, transcript)
        except OSError:
            self._report_root_error(root)

    def _queue(self, root: TranscriptRoot, transcript: Transcript) -> None:
        retry = self.retries.pop(transcript, None)
        if retry is not None:
            retry.cancel()
        self.pending[transcript] = root
        self.live_idle.clear()
        self.wake.set()

    @asynccontextmanager
    async def history_slot(self) -> AsyncIterator[None]:
        while True:
            await self.live_idle.wait()
            async with self.write_lock:
                if self.live_idle.is_set():
                    yield
                    return

    async def _process(self, transcript: Transcript, root: TranscriptRoot) -> None:
        try:
            if root.transcript_at(transcript.path) is not None:
                if transcript.path.suffix == ".zst":
                    plain = root.transcript_at(transcript.path.with_suffix(""))
                    if plain is not None:
                        transcript = plain
                await ingest_transcript(self.engine, transcript)
        except IngestionUnavailable:
            if self.closing:
                return
            if transcript not in self.pending:
                self.retries[transcript] = self.loop.call_later(_RETRY_DELAY, self._queue, root, transcript)
            if transcript not in self.reported_retries:
                self.reported_retries.add(transcript)
                _LOGGER.warning("Canlı kayıt aktarımı tekrar denenecek (%s).", transcript.provider)
            return
        except (IngestionError, OSError):
            _LOGGER.warning("Canlı kayıt aktarılamadı (%s).", transcript.provider)
        self.reported_retries.discard(transcript)

    async def run(self) -> None:
        while not self.closing or self.pending:
            if not self.closing:
                self.refresh_roots()
                try:
                    await asyncio.wait_for(self.wake.wait(), timeout=_ROOT_CHECK_INTERVAL)
                except TimeoutError:
                    continue
                if not self.closing:
                    await asyncio.sleep(_BATCH_DELAY)
            self.wake.clear()
            batch, self.pending = self.pending, {}
            for transcript, root in batch.items():
                async with self.write_lock:
                    await self._process(transcript, root)
            if not self.pending:
                self.live_idle.set()

    async def stop(self) -> None:
        self.closing = True
        self.observer.stop()
        for retry in self.retries.values():
            retry.cancel()
        self.wake.set()
        await asyncio.to_thread(self.observer.join)


@asynccontextmanager
async def watch_transcripts(engine: AsyncEngine) -> AsyncIterator[_TranscriptWatcher]:
    """Backend çalışırken sağlayıcı kayıtlarındaki değişiklikleri işler."""
    watcher = _TranscriptWatcher(engine)
    watcher.observer.start()
    worker = None
    try:
        watcher.refresh_roots()
        worker = asyncio.create_task(watcher.run())
        yield watcher
    finally:
        await watcher.stop()
        if worker is not None:
            await worker
