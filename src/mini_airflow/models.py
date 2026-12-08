"""Domain and API models for jobs and task runs."""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field

TriggerType = Literal["scheduled", "manual"]
RunStatus = Literal["running", "success", "failed", "timed_out", "skipped"]


class JobCreate(BaseModel):
    """Payload for registering a new scheduled job."""

    name: str = Field(..., min_length=1, max_length=128)
    script_path: str = Field(..., min_length=1)
    args: list[str] = Field(default_factory=list)
    cron_expr: str = Field(..., min_length=1)
    timeout_seconds: int = Field(default=60, ge=1, le=86400)
    max_retries: int = Field(default=0, ge=0, le=10)
    depends_on_job_id: int | None = Field(default=None, ge=1)
    is_paused: bool = False


class Job(BaseModel):
    """Persisted scheduled job definition and runtime state."""

    id: int
    name: str
    script_path: str
    args: list[str]
    cron_expr: str
    timeout_seconds: int
    max_retries: int
    depends_on_job_id: int | None = None
    is_paused: bool
    next_run_at: str | None = None
    last_run_at: str | None = None
    last_status: str | None = None
    created_at: str


class TaskRun(BaseModel):
    """Persisted execution record for a job attempt."""

    id: int
    job_id: int
    job_name: str | None = None
    trigger_type: TriggerType
    status: RunStatus
    attempt: int
    exit_code: int | None = None
    duration_ms: int | None = None
    stdout_excerpt: str = ""
    stderr_excerpt: str = ""
    log_file: str | None = None
    started_at: str
    finished_at: str | None = None


class RunLogResponse(BaseModel):
    """Full log payload returned by the API."""

    run: TaskRun
    content: str
