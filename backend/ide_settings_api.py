from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncConnection
from starlette.concurrency import run_in_threadpool

from backend.database import api_connection
from backend.ide import discover_ides, validate_manual_executable
from backend.local_api import require_local_request
from backend.models import IDEPreference

router = APIRouter(prefix="/settings", tags=["Ayarlar"])
DatabaseConnection = Annotated[AsyncConnection, Depends(api_connection)]


class IDESelection(BaseModel):
    model_config = ConfigDict(extra="forbid")

    ide_id: Annotated[str, Field(min_length=1, max_length=64)] | None
    executable: Annotated[str, Field(min_length=1, max_length=4096)] | None = None


@router.get("/ide", dependencies=[Depends(require_local_request)])
async def read_ide_selection(connection: DatabaseConnection) -> IDESelection:
    result = await connection.execute(
        select(IDEPreference.ide_id, IDEPreference.executable).where(IDEPreference.id == 1)
    )
    preference = result.mappings().one_or_none()
    return IDESelection(**preference) if preference is not None else IDESelection(ide_id=None)


@router.put("/ide", dependencies=[Depends(require_local_request)])
async def save_ide_selection(selection: IDESelection, connection: DatabaseConnection) -> IDESelection:
    ide_id = selection.ide_id
    executable = selection.executable
    if executable is not None:
        if ide_id is None:
            raise HTTPException(status_code=422, detail="Dosya yolu için bir IDE seçilmelidir.")
        executable = await run_in_threadpool(validate_manual_executable, ide_id, executable)
        if executable is None:
            raise HTTPException(status_code=422, detail="Seçilen IDE için geçerli bir çalıştırılabilir dosya gerekli.")
    elif ide_id is not None:
        installations = await run_in_threadpool(discover_ides)
        if not any(installation.id == ide_id for installation in installations):
            raise HTTPException(status_code=422, detail="Seçilen IDE bulunamadı.")

    statement = insert(IDEPreference).values(id=1, ide_id=ide_id, executable=executable)
    async with connection.begin():
        await connection.execute(statement.on_conflict_do_update(
            index_elements=[IDEPreference.id],
            set_={"ide_id": statement.excluded.ide_id, "executable": statement.excluded.executable},
        ))
    return IDESelection(ide_id=ide_id, executable=executable)
