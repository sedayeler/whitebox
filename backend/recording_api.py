import os
from pathlib import Path
from stat import S_ISDIR
from typing import Literal

from fastapi import APIRouter, Depends, Request, Response
from pydantic import BaseModel

from backend.local_api import require_local_request
from backend.providers.adapter import Provider

type DirectoryAccess = Literal["accessible", "missing", "not_directory", "unreadable"]

router = APIRouter(prefix="/settings", tags=["Ayarlar"])


class RecordingDirectory(BaseModel):
    provider: Provider
    path: str
    access: DirectoryAccess


def _directory_access(path: Path) -> DirectoryAccess:
    try:
        if not S_ISDIR(path.stat().st_mode):
            return "not_directory"
        with os.scandir(path) as entries:
            next(entries, None)
        return "accessible"
    except FileNotFoundError:
        return "missing"
    except NotADirectoryError:
        return "not_directory"
    except OSError:
        return "unreadable"


@router.get("/recording-directories", dependencies=[Depends(require_local_request)])
def list_recording_directories(request: Request, response: Response) -> list[RecordingDirectory]:
    response.headers["Cache-Control"] = "no-store"
    return [
        RecordingDirectory(provider=root.provider, path=str(root.path), access=_directory_access(root.path))
        for root in request.app.state.recording_roots
    ]
