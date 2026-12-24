from pydantic import Field, SecretStr
from pydantic_settings import SettingsConfigDict
from sqlalchemy import URL

from backend.settings import LocalSettings


class DatabaseSettings(LocalSettings):
    model_config = SettingsConfigDict(env_prefix="POSTGRES_")

    db: str = "whitebox"
    user: str = "whitebox"
    password: SecretStr = Field(min_length=1)
    port: int = Field(default=5432, ge=1, le=65535)

    def database_url(self) -> URL:
        return URL.create(
            "postgresql+asyncpg",
            username=self.user,
            password=self.password.get_secret_value(),
            host="127.0.0.1",
            port=self.port,
            database=self.db,
        )
