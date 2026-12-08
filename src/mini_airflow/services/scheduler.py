"""Async scheduler engine with cron ticks, DAG checks, overlap guard, timeouts, and alerts."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from datetime import datetime
from pathlib import Path

import httpx

from mini_airflow.config import Settings
from mini_airflow.db import Database, format_utc, utc_now
from mini_airflow.models import Job, JobCreate, RunStatus, TaskRun, TriggerType
from mini_airflow.services.security import (
    SecurityValidationError,
    build_safe_command,
    next_cron_run,
    safe_resolve_within,
    validate_args,
    validate_cron,
)

logger = logging.getLogger(__name__)


def _truncate_excerpt(text: str, limit: int) -> str:
    """Keep a bounded excerpt of process output for SQLite storage."""
    if len(text) <= limit:
        return text
    if limit <= 20:
        return text[:limit]
    return f"...[truncated]\n{text[-(limit - 15) :]}"


class SchedulerEngine:
    """Coordinates cron polling, dependency checks, subprocess execution, and alerts."""

    def __init__(
        self,
        db: Database,
        settings: Settings,
        *,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self.db = db
        self.settings = settings
        self._http_client = http_client
        self._running_job_ids: set[int] = set()
        self._stop_event = asyncio.Event()
        self._loop_task: asyncio.Task[None] | None = None

    @property
    def running_job_ids(self) -> frozenset[int]:
        """Return currently executing job IDs."""
        return frozenset(self._running_job_ids)

    async def start(self) -> None:
        """Start the background scheduler loop if not already running."""
        if self._loop_task is not None and not self._loop_task.done():
            return
        self._stop_event.clear()
        self._loop_task = asyncio.create_task(self._tick_loop(), name="mini-airflow-scheduler")
        logger.info("Scheduler loop started (tick=%ss)", self.settings.tick_interval_seconds)

    async def stop(self) -> None:
        """Signal the background scheduler loop to stop and wait for shutdown."""
        self._stop_event.set()
        if self._loop_task is not None:
            self._loop_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._loop_task
            self._loop_task = None
        logger.info("Scheduler loop stopped")

    async def _tick_loop(self) -> None:
        """Periodically poll and execute due scheduled jobs."""
        while not self._stop_event.is_set():
            try:
                await self.run_due_jobs()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Unhandled error during scheduler tick")

            try:
                await asyncio.wait_for(
                    self._stop_event.wait(),
                    timeout=self.settings.tick_interval_seconds,
                )
            except TimeoutError:
                continue

    async def register_job(self, job_in: JobCreate) -> Job:
        """Validate and persist a new job definition."""
        cron_expr = validate_cron(job_in.cron_expr)
        resolved_script = safe_resolve_within(job_in.script_path, self.settings.scripts_dir)
        clean_args = validate_args(job_in.args)

        if job_in.depends_on_job_id is not None:
            upstream = await self.db.get_job(job_in.depends_on_job_id)
            if upstream is None:
                raise ValueError(
                    f"Upstream dependency job ID {job_in.depends_on_job_id} does not exist."
                )

        existing = await self.db.get_job_by_name(job_in.name)
        if existing is not None:
            raise ValueError(f"Job with name {job_in.name!r} already exists.")

        rel_script = resolved_script.relative_to(self.settings.scripts_dir.resolve()).as_posix()
        next_run_at = None if job_in.is_paused else format_utc(next_cron_run(cron_expr))

        return await self.db.create_job(
            name=job_in.name,
            script_path=rel_script,
            args=clean_args,
            cron_expr=cron_expr,
            timeout_seconds=job_in.timeout_seconds,
            max_retries=job_in.max_retries,
            depends_on_job_id=job_in.depends_on_job_id,
            is_paused=job_in.is_paused,
            next_run_at=next_run_at,
        )

    async def pause_job(self, id_or_name: int | str) -> Job:
        """Pause a job so scheduled ticks skip it."""
        job = await self.db.resolve_job(id_or_name)
        if job is None:
            raise LookupError(f"Job {id_or_name!r} not found.")
        updated = await self.db.pause_job(job.id)
        if updated is None:
            raise LookupError(f"Job {id_or_name!r} not found.")
        return updated

    async def resume_job(self, id_or_name: int | str) -> Job:
        """Resume a paused job and compute its next scheduled run."""
        job = await self.db.resolve_job(id_or_name)
        if job is None:
            raise LookupError(f"Job {id_or_name!r} not found.")
        next_run_at = format_utc(next_cron_run(job.cron_expr))
        updated = await self.db.resume_job(job.id, next_run_at)
        if updated is None:
            raise LookupError(f"Job {id_or_name!r} not found.")
        return updated

    async def run_due_jobs(self, now: datetime | None = None) -> list[TaskRun]:
        """Find all unpaused jobs due by `now` and run them concurrently."""
        ref_now = now or utc_now()
        due_jobs = await self.db.get_due_jobs(format_utc(ref_now))
        if not due_jobs:
            return []
        tasks = [self.execute_job(job, trigger_type="scheduled", now=ref_now) for job in due_jobs]
        results = await asyncio.gather(*tasks)
        return list(results)

    async def trigger_job(self, id_or_name: int | str) -> TaskRun:
        """Manually trigger a job by ID or name."""
        job = await self.db.resolve_job(id_or_name)
        if job is None:
            raise LookupError(f"Job {id_or_name!r} not found.")
        return await self.execute_job(job, trigger_type="manual")

    async def execute_job(
        self,
        job: Job,
        *,
        trigger_type: TriggerType,
        now: datetime | None = None,
    ) -> TaskRun:
        """Execute a job with overlap guard, DAG dependency check, retries, and logging."""
        # Overlap check + registration happens before any await for atomicity on the event loop.
        if job.id in self._running_job_ids:
            now_iso = format_utc(now or utc_now())
            return await self.db.create_task_run(
                job_id=job.id,
                trigger_type=trigger_type,
                status="skipped",
                attempt=1,
                duration_ms=0,
                stderr_excerpt="Skipped: job is already running (overlap guard).",
                started_at=now_iso,
                finished_at=now_iso,
            )

        self._running_job_ids.add(job.id)
        try:
            return await self._execute_locked(job, trigger_type=trigger_type, now=now)
        finally:
            self._running_job_ids.discard(job.id)

    async def _execute_locked(
        self,
        job: Job,
        *,
        trigger_type: TriggerType,
        now: datetime | None = None,
    ) -> TaskRun:
        """Run dependency checks and subprocess execution while holding the overlap guard."""
        ref_now = now or utc_now()
        now_iso = format_utc(ref_now)

        if job.depends_on_job_id is not None:
            upstream = await self.db.get_job(job.depends_on_job_id)
            if upstream is None or upstream.last_status != "success":
                upstream_desc = (
                    f"{upstream.name!r} (last_status={upstream.last_status!r})"
                    if upstream is not None
                    else f"id={job.depends_on_job_id} (missing)"
                )
                reason = f"Skipped: upstream dependency {upstream_desc} did not succeed."
                skipped_run = await self.db.create_task_run(
                    job_id=job.id,
                    trigger_type=trigger_type,
                    status="skipped",
                    attempt=1,
                    duration_ms=0,
                    stderr_excerpt=reason,
                    started_at=now_iso,
                    finished_at=now_iso,
                )
                next_run = (
                    format_utc(next_cron_run(job.cron_expr, ref_now))
                    if trigger_type == "scheduled"
                    else None
                )
                await self.db.update_job_after_run(
                    job.id,
                    last_run_at=now_iso,
                    last_status="skipped",
                    next_run_at=next_run,
                    update_next_run=(trigger_type == "scheduled"),
                )
                return skipped_run

        try:
            resolved_script = safe_resolve_within(job.script_path, self.settings.scripts_dir)
            cmd = build_safe_command(resolved_script, job.args, self.settings.allowed_runners)
        except SecurityValidationError as exc:
            failed_run = await self.db.create_task_run(
                job_id=job.id,
                trigger_type=trigger_type,
                status="failed",
                attempt=1,
                exit_code=None,
                duration_ms=0,
                stderr_excerpt=str(exc),
                started_at=now_iso,
                finished_at=now_iso,
            )
            next_run = (
                format_utc(next_cron_run(job.cron_expr, ref_now))
                if trigger_type == "scheduled"
                else None
            )
            await self.db.update_job_after_run(
                job.id,
                last_run_at=now_iso,
                last_status="failed",
                next_run_at=next_run,
                update_next_run=(trigger_type == "scheduled"),
            )
            await self.send_failure_alert(job, failed_run)
            return failed_run

        self.settings.logs_dir.mkdir(parents=True, exist_ok=True)
        last_run: TaskRun | None = None

        for attempt in range(1, job.max_retries + 2):
            last_run = await self._run_single_attempt(
                job=job,
                cmd=cmd,
                trigger_type=trigger_type,
                attempt=attempt,
            )
            if last_run.status == "success":
                break
            if attempt <= job.max_retries and self.settings.retry_delay_seconds > 0:
                await asyncio.sleep(self.settings.retry_delay_seconds)

        assert last_run is not None
        finished_iso = last_run.finished_at or format_utc(utc_now())
        next_run = (
            format_utc(next_cron_run(job.cron_expr, utc_now()))
            if trigger_type == "scheduled"
            else None
        )
        await self.db.update_job_after_run(
            job.id,
            last_run_at=finished_iso,
            last_status=last_run.status,
            next_run_at=next_run,
            update_next_run=(trigger_type == "scheduled"),
        )

        if last_run.status in ("failed", "timed_out"):
            await self.send_failure_alert(job, last_run)

        return last_run

    async def _run_single_attempt(
        self,
        *,
        job: Job,
        cmd: list[str],
        trigger_type: TriggerType,
        attempt: int,
    ) -> TaskRun:
        """Spawn a single subprocess attempt without shell=True, enforcing timeout and logs."""
        started_dt = utc_now()
        started_iso = format_utc(started_dt)
        t0 = time.monotonic()

        run = await self.db.create_task_run(
            job_id=job.id,
            trigger_type=trigger_type,
            status="running",
            attempt=attempt,
            started_at=started_iso,
        )

        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            cwd=str(self.settings.scripts_dir.resolve()),
        )

        status: RunStatus
        exit_code: int | None
        stdout_bytes: bytes
        stderr_bytes: bytes

        try:
            stdout_bytes, stderr_bytes = await asyncio.wait_for(
                proc.communicate(),
                timeout=float(job.timeout_seconds),
            )
            exit_code = proc.returncode
            status = "success" if exit_code == 0 else "failed"
        except TimeoutError:
            proc.kill()
            try:
                stdout_bytes, stderr_bytes = await asyncio.wait_for(proc.communicate(), timeout=5.0)
            except TimeoutError:
                stdout_bytes, stderr_bytes = b"", b""
            exit_code = proc.returncode
            status = "timed_out"
            timeout_msg = f"\n[mini-airflow] Process killed after {job.timeout_seconds}s timeout.\n"
            stderr_bytes = stderr_bytes + timeout_msg.encode("utf-8")

        duration_ms = int((time.monotonic() - t0) * 1000)
        finished_iso = format_utc(utc_now())

        stdout_text = stdout_bytes.decode("utf-8", errors="replace")
        stderr_text = stderr_bytes.decode("utf-8", errors="replace")

        log_path = self.settings.logs_dir / f"job_{job.id}_run_{run.id}_attempt_{attempt}.log"
        log_body = (
            f"=== Mini Airflow Task Log ===\n"
            f"Job: {job.name} (id={job.id})\n"
            f"Run ID: {run.id} | Attempt: {attempt} | Trigger: {trigger_type}\n"
            f"Status: {status} | Exit Code: {exit_code} | Duration: {duration_ms}ms\n"
            f"Started: {started_iso} | Finished: {finished_iso}\n"
            f"Command: {' '.join(cmd)}\n\n"
            f"--- STDOUT ---\n{stdout_text}\n"
            f"--- STDERR ---\n{stderr_text}\n"
        )
        log_path.write_text(log_body, encoding="utf-8")

        updated = await self.db.update_task_run(
            run.id,
            status=status,
            exit_code=exit_code,
            duration_ms=duration_ms,
            stdout_excerpt=_truncate_excerpt(stdout_text, self.settings.max_log_excerpt_chars),
            stderr_excerpt=_truncate_excerpt(stderr_text, self.settings.max_log_excerpt_chars),
            log_file=str(log_path),
            finished_at=finished_iso,
        )
        if updated is None:
            raise RuntimeError(f"TaskRun {run.id} disappeared during update.")
        return updated

    async def send_failure_alert(self, job: Job, run: TaskRun) -> None:
        """Send optional Discord and Telegram webhook notifications on job failure or timeout."""
        has_discord = bool(self.settings.discord_webhook_url)
        has_telegram = bool(self.settings.telegram_bot_token and self.settings.telegram_chat_id)
        if not has_discord and not has_telegram:
            return

        excerpt = (run.stderr_excerpt or run.stdout_excerpt or "No output").strip()
        if len(excerpt) > 400:
            excerpt = excerpt[-400:]

        message = (
            f"[Mini Airflow] Job '{job.name}' (#{job.id}) {run.status.upper()} "
            f"(run={run.id}, attempt={run.attempt}, exit_code={run.exit_code})\n"
            f"Output:\n{excerpt}"
        )

        owns_client = self._http_client is None
        client = self._http_client or httpx.AsyncClient(timeout=10.0)
        try:
            if has_discord and self.settings.discord_webhook_url:
                try:
                    resp = await client.post(
                        self.settings.discord_webhook_url,
                        json={"content": message},
                    )
                    resp.raise_for_status()
                except Exception:
                    logger.warning(
                        "Failed to send Discord alert for job %s", job.name, exc_info=True
                    )

            if has_telegram and self.settings.telegram_bot_token and self.settings.telegram_chat_id:
                url = f"https://api.telegram.org/bot{self.settings.telegram_bot_token}/sendMessage"
                try:
                    resp = await client.post(
                        url,
                        json={"chat_id": self.settings.telegram_chat_id, "text": message},
                    )
                    resp.raise_for_status()
                except Exception:
                    logger.warning(
                        "Failed to send Telegram alert for job %s", job.name, exc_info=True
                    )
        finally:
            if owns_client:
                await client.aclose()

    def read_run_logs(self, run: TaskRun) -> str:
        """Read full log file content for a task run, falling back to DB excerpts."""
        if run.log_file:
            path = Path(run.log_file)
            if path.exists() and path.is_file():
                return path.read_text(encoding="utf-8", errors="replace")
        return f"--- STDOUT ---\n{run.stdout_excerpt}\n\n--- STDERR ---\n{run.stderr_excerpt}\n"
