import os
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Path as PathParameter
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncConnection
from starlette.concurrency import run_in_threadpool

from backend.database import api_connection
from backend.ide import ide_open_command
from backend.ide_settings_api import read_ide_selection
from backend.local_api import require_local_request
from backend.models import Event, Project, Session
from backend.project_identity import identify_file
from backend.providers._records import record_string

router = APIRouter(tags=["IDE"])
_DEFAULT_TEXT_SUFFIXES = frozenset({
    ".txt", ".md", ".json", ".yaml", ".yml", ".toml", ".csv", ".log",
})


class OpenFileRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    line: Annotated[int, Field(strict=True, ge=1, le=2**31 - 1)] | None = None


class OpenFileResult(BaseModel):
    ide_id: str | None
    line: int | None


def _checked_file(file_identity: str, project_path: str) -> Path:
    target, project = Path(file_identity), Path(project_path)
    if not target.is_relative_to(project) or (os.name == "nt" and len(project.drive) != 2):
        raise HTTPException(status_code=422, detail="Dosya oturumun yerel proje klasöründe değil.")
    try:
        resolved_project = project.resolve(strict=True)
        resolved_target = target.resolve(strict=True)
    except FileNotFoundError:
        raise HTTPException(status_code=404, detail="Dosya artık bulunamıyor.") from None
    except (OSError, RuntimeError, ValueError):
        raise HTTPException(status_code=422, detail="Dosyaya erişilemiyor.") from None
    if os.name == "nt" and len(resolved_project.drive) != 2:
        raise HTTPException(status_code=422, detail="Proje klasörü yerel bir sürücüde olmalıdır.")
    if not resolved_target.is_relative_to(resolved_project):
        raise HTTPException(status_code=422, detail="Dosya proje klasörünün dışında bir konuma bağlanıyor.")
    if not resolved_target.is_file():
        raise HTTPException(status_code=404, detail="Açılabilir dosya bulunamadı.")
    return resolved_target


def _launch(command: list[str]) -> None:
    subprocess.Popen(
        command, shell=False, cwd=Path(command[0]).parent,
        stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )


def _open_file(
    file_identity: str, project_path: str, ide_id: str | None, executable: str | None, line: int | None
) -> OpenFileResult:
    path = _checked_file(file_identity, project_path)
    try:
        if ide_id is not None:
            selected = ide_open_command(ide_id, executable, path, line)
            if selected is None:
                raise HTTPException(status_code=409, detail="Seçilen IDE bulunamadı. Ayarlardan IDE seçin.")
            command, supported_line = selected
            _launch(command)
            return OpenFileResult(ide_id=ide_id, line=supported_line)
        if path.suffix.lower() not in _DEFAULT_TEXT_SUFFIXES:
            raise HTTPException(status_code=409, detail="Bu dosyayı açmak için ayarlardan bir IDE seçin.")
        if sys.platform == "win32":
            os.startfile(str(path), "open")
        else:
            opener = "/usr/bin/open" if sys.platform == "darwin" else shutil.which("xdg-open", path=os.defpath)
            if opener is None:
                raise HTTPException(status_code=409, detail="Varsayılan uygulama bulunamadı. Bir IDE seçin.")
            _launch([opener, str(path)])
        return OpenFileResult(ide_id=None, line=None)
    except OSError:
        raise HTTPException(status_code=409, detail="Dosya seçilen uygulamada açılamadı.") from None


@router.post(
    "/events/{event_id}/open-in-ide", status_code=202, dependencies=[Depends(require_local_request)],
)
async def open_event_file(
    event_id: Annotated[int, PathParameter(ge=1, le=2**63 - 1)],
    connection: Annotated[AsyncConnection, Depends(api_connection)],
    body: OpenFileRequest = OpenFileRequest(),
) -> OpenFileResult:
    result = await connection.execute(
        select(Event.kind, Event.details, Project.normalized_cwd)
        .join(Session, Session.id == Event.session_id)
        .outerjoin(Project, Project.id == Session.project_id)
        .where(Event.id == event_id)
    )
    event = result.one_or_none()
    if event is None:
        raise HTTPException(status_code=404, detail="Olay bulunamadı.")
    if event.kind != "file_activity" or event.normalized_cwd is None:
        raise HTTPException(status_code=422, detail="Olay doğrulanmış bir proje dosyasına bağlı değil.")
    identity = identify_file(record_string(event.details.get("file_path")), record_string(event.details.get("cwd")))
    if identity is None:
        raise HTTPException(status_code=422, detail="Olaydaki dosyanın tam yolu belirlenemedi.")
    preference = await read_ide_selection(connection)
    return await run_in_threadpool(
        _open_file, identity, event.normalized_cwd, preference.ide_id, preference.executable, body.line,
    )
