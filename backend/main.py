from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from asyncpg import PostgresError
from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from backend.database import DatabaseSettings
from backend.history_api import router as history_router
from backend.history_import import HistoryImportProgress, import_recent_history
from backend.ide import IDEInstallation, discover_ides
from backend.ide_open_api import router as ide_open_router
from backend.ide_settings_api import router as ide_settings_router
from backend.recording_api import router as recording_router
from backend.session_api import router as session_router
from backend.settings import ServerSettings
from backend.transcript_watcher import watch_transcripts


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    engine = create_async_engine(
        DatabaseSettings().database_url(),
        pool_pre_ping=True,
        connect_args={"timeout": 5},
        hide_parameters=True,
    )
    app.state.database_engine = engine
    try:
        async with watch_transcripts(engine) as watcher:
            app.state.recording_roots = watcher.roots
            async with import_recent_history(engine, watcher.history_slot) as progress:
                app.state.history_import_progress = progress
                yield
    finally:
        await engine.dispose()


app = FastAPI(title="whitebox", lifespan=lifespan)
app.include_router(session_router)
app.include_router(history_router)
app.include_router(ide_settings_router)
app.include_router(ide_open_router)
app.include_router(recording_router)
app.add_middleware(
    CORSMiddleware,
    allow_origins=[ServerSettings().frontend_origin],
    allow_methods=["GET", "PUT", "POST"],
)


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/history/import")
async def history_import_progress(request: Request) -> HistoryImportProgress:
    return request.app.state.history_import_progress


@app.get("/ides")
def list_ides() -> list[IDEInstallation]:
    return discover_ides()


@app.get("/health/db")
async def database_health(request: Request) -> dict[str, str]:
    engine: AsyncEngine = request.app.state.database_engine
    try:
        async with engine.connect() as connection:
            await connection.execute(text("SELECT 1"))
    except (OSError, PostgresError, SQLAlchemyError):
        raise HTTPException(
            status_code=503, detail="Veritabanına bağlanılamadı."
        ) from None
    return {"status": "ok"}
