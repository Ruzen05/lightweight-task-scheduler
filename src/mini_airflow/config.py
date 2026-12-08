"""Configuration management for Mini Airflow."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv


@dataclass(slots=True)
class Settings:
    """Application settings loaded from environment variables."""

    database_path: Path = Path("data/scheduler.db")
    scripts_dir: Path = Path("samples")
    logs_dir: Path = Path("data/logs")
    tick_interval_seconds: float = 5.0
    default_timeout_seconds: int = 60
    retry_delay_seconds: float = 0.5
    max_log_excerpt_chars: int = 2000
    host: str = "127.0.0.1"
    port: int = 8000
    discord_webhook_url: str | None = None
    telegram_bot_token: str | None = None
    telegram_chat_id: str | None = None
    allowed_runners: tuple[str, ...] = ("python",)

    @classmethod
    def from_env(cls, env_file: str | Path | None = None) -> Settings:
        """Load settings from environment variables (and optional .env file)."""
        if env_file is not None:
            load_dotenv(dotenv_path=env_file, override=False)
        else:
            load_dotenv(override=False)

        runners_raw = os.getenv("ALLOWED_RUNNERS", "python")
        allowed_runners = tuple(r.strip() for r in runners_raw.split(",") if r.strip())

        return cls(
            database_path=Path(os.getenv("DATABASE_PATH", "data/scheduler.db")),
            scripts_dir=Path(os.getenv("SCRIPTS_DIR", "samples")),
            logs_dir=Path(os.getenv("LOGS_DIR", "data/logs")),
            tick_interval_seconds=float(os.getenv("TICK_INTERVAL_SECONDS", "5.0")),
            default_timeout_seconds=int(os.getenv("DEFAULT_TIMEOUT_SECONDS", "60")),
            retry_delay_seconds=float(os.getenv("RETRY_DELAY_SECONDS", "0.5")),
            max_log_excerpt_chars=int(os.getenv("MAX_LOG_EXCERPT_CHARS", "2000")),
            host=os.getenv("HOST", "127.0.0.1"),
            port=int(os.getenv("PORT", "8000")),
            discord_webhook_url=os.getenv("DISCORD_WEBHOOK_URL") or None,
            telegram_bot_token=os.getenv("TELEGRAM_BOT_TOKEN") or None,
            telegram_chat_id=os.getenv("TELEGRAM_CHAT_ID") or None,
            allowed_runners=allowed_runners or ("python",),
        )

    def ensure_directories(self) -> None:
        """Ensure database parent, scripts, and logs directories exist."""
        self.database_path.parent.mkdir(parents=True, exist_ok=True)
        self.scripts_dir.mkdir(parents=True, exist_ok=True)
        self.logs_dir.mkdir(parents=True, exist_ok=True)
