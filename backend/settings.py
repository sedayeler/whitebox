from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

PROJECT_ROOT = Path(__file__).resolve().parents[1]
LOOPBACK_HOST = "127.0.0.1"


class LocalSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=PROJECT_ROOT / ".env",
        env_file_encoding="utf-8",
        extra="ignore",
        hide_input_in_errors=True,
    )


class ServerSettings(LocalSettings):
    frontend_port: int = Field(default=5173, ge=1, le=65535)
    backend_port: int = Field(default=8000, ge=1, le=65535)

    @property
    def frontend_origin(self) -> str:
        host = f"http://{LOOPBACK_HOST}"
        return host if self.frontend_port == 80 else f"{host}:{self.frontend_port}"
