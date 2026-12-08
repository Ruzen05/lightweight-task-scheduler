"""Async SQLite persistence layer with WAL mode, migrations, and serialized writes."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime
from pathlib import Path

import aiosqlite

from mini_airflow.models import Job, RunStatus, TaskRun, TriggerType

MIGRATIONS_DIR = Path(__file__).resolve().parent / "migrations"


def utc_now() -> datetime:
    """Return the current UTC datetime."""
    return datetime.now(UTC)


def format_utc(dt: datetime) -> str:
    """Format a datetime as fixed-width UTC ISO-8601 string."""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


class Database:
    """Async SQLite database wrapper with serialized writes and migration support."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = Path(db_path)
        self._conn: aiosqlite.Connection | None = None
        self._write_lock = asyncio.Lock()

    async def connect(self) -> None:
        """Open the SQLite connection, enable WAL/FK pragmas, and run migrations."""
        if self._conn is not None:
            return
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = await aiosqlite.connect(self.db_path)
        conn.row_factory = aiosqlite.Row
        await conn.execute("PRAGMA journal_mode = WAL;")
        await conn.execute("PRAGMA foreign_keys = ON;")
        await conn.execute("PRAGMA busy_timeout = 5000;")
        await conn.commit()
        self._conn = conn
        await self.run_migrations()

    async def close(self) -> None:
        """Close the SQLite connection."""
        if self._conn is not None:
            await self._conn.close()
            self._conn = None

    @property
    def conn(self) -> aiosqlite.Connection:
        """Return active SQLite connection or raise if disconnected."""
        if self._conn is None:
            raise RuntimeError("Database is not connected. Call connect() first.")
        return self._conn

    async def run_migrations(self) -> list[str]:
        """Apply any pending SQL migrations in deterministic filename order."""
        applied_now: list[str] = []
        async with self._write_lock:
            await self.conn.execute(
                """
                CREATE TABLE IF NOT EXISTS schema_migrations (
                    version TEXT PRIMARY KEY,
                    applied_at TEXT NOT NULL
                );
                """
            )
            await self.conn.commit()

            cursor = await self.conn.execute("SELECT version FROM schema_migrations;")
            rows = await cursor.fetchall()
            applied = {row["version"] for row in rows}

            migration_files = sorted(MIGRATIONS_DIR.glob("*.sql"))
            for migration_file in migration_files:
                version = migration_file.name
                if version in applied:
                    continue
                sql = migration_file.read_text(encoding="utf-8")
                await self.conn.executescript(sql)
                await self.conn.execute(
                    "INSERT INTO schema_migrations (version, applied_at) VALUES (?, ?);",
                    (version, format_utc(utc_now())),
                )
                await self.conn.commit()
                applied_now.append(version)

        return applied_now

    @staticmethod
    def _row_to_job(row: aiosqlite.Row) -> Job:
        return Job(
            id=int(row["id"]),
            name=str(row["name"]),
            script_path=str(row["script_path"]),
            args=list(json.loads(row["args_json"])),
            cron_expr=str(row["cron_expr"]),
            timeout_seconds=int(row["timeout_seconds"]),
            max_retries=int(row["max_retries"]),
            depends_on_job_id=(
                int(row["depends_on_job_id"]) if row["depends_on_job_id"] is not None else None
            ),
            is_paused=bool(row["is_paused"]),
            next_run_at=row["next_run_at"],
            last_run_at=row["last_run_at"],
            last_status=row["last_status"],
            created_at=str(row["created_at"]),
        )

    @staticmethod
    def _row_to_task_run(row: aiosqlite.Row) -> TaskRun:
        keys = row.keys()
        job_name = row["job_name"] if "job_name" in keys else None
        return TaskRun(
            id=int(row["id"]),
            job_id=int(row["job_id"]),
            job_name=job_name,
            trigger_type=row["trigger_type"],
            status=row["status"],
            attempt=int(row["attempt"]),
            exit_code=int(row["exit_code"]) if row["exit_code"] is not None else None,
            duration_ms=int(row["duration_ms"]) if row["duration_ms"] is not None else None,
            stdout_excerpt=str(row["stdout_excerpt"] or ""),
            stderr_excerpt=str(row["stderr_excerpt"] or ""),
            log_file=row["log_file"],
            started_at=str(row["started_at"]),
            finished_at=row["finished_at"],
        )

    async def create_job(
        self,
        *,
        name: str,
        script_path: str,
        args: list[str],
        cron_expr: str,
        timeout_seconds: int,
        max_retries: int,
        depends_on_job_id: int | None,
        is_paused: bool,
        next_run_at: str | None,
    ) -> Job:
        """Insert a new job and return the created model."""
        created_at = format_utc(utc_now())
        args_json = json.dumps(args)
        async with self._write_lock:
            cursor = await self.conn.execute(
                """
                INSERT INTO jobs (
                    name, script_path, args_json, cron_expr,
                    timeout_seconds, max_retries, depends_on_job_id,
                    is_paused, next_run_at, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (
                    name,
                    script_path,
                    args_json,
                    cron_expr,
                    timeout_seconds,
                    max_retries,
                    depends_on_job_id,
                    1 if is_paused else 0,
                    next_run_at,
                    created_at,
                ),
            )
            await self.conn.commit()
            job_id = cursor.lastrowid
        job = await self.get_job(int(job_id))
        if job is None:
            raise RuntimeError("Failed to fetch newly created job.")
        return job

    async def get_job(self, job_id: int) -> Job | None:
        """Fetch a job by primary key."""
        cursor = await self.conn.execute("SELECT * FROM jobs WHERE id = ?;", (job_id,))
        row = await cursor.fetchone()
        return self._row_to_job(row) if row is not None else None

    async def get_job_by_name(self, name: str) -> Job | None:
        """Fetch a job by unique name."""
        cursor = await self.conn.execute("SELECT * FROM jobs WHERE name = ?;", (name,))
        row = await cursor.fetchone()
        return self._row_to_job(row) if row is not None else None

    async def resolve_job(self, id_or_name: int | str) -> Job | None:
        """Resolve a job by numeric ID or exact name."""
        if isinstance(id_or_name, int):
            return await self.get_job(id_or_name)
        text = str(id_or_name).strip()
        if text.isdigit():
            by_id = await self.get_job(int(text))
            if by_id is not None:
                return by_id
        return await self.get_job_by_name(text)

    async def list_jobs(self) -> list[Job]:
        """List all jobs ordered by ID."""
        cursor = await self.conn.execute("SELECT * FROM jobs ORDER BY id ASC;")
        rows = await cursor.fetchall()
        return [self._row_to_job(r) for r in rows]

    async def pause_job(self, job_id: int) -> Job | None:
        """Mark a job as paused."""
        async with self._write_lock:
            await self.conn.execute("UPDATE jobs SET is_paused = 1 WHERE id = ?;", (job_id,))
            await self.conn.commit()
        return await self.get_job(job_id)

    async def resume_job(self, job_id: int, next_run_at: str) -> Job | None:
        """Resume a paused job and schedule its next run."""
        async with self._write_lock:
            await self.conn.execute(
                "UPDATE jobs SET is_paused = 0, next_run_at = ? WHERE id = ?;",
                (next_run_at, job_id),
            )
            await self.conn.commit()
        return await self.get_job(job_id)

    async def delete_job(self, job_id: int) -> bool:
        """Delete a job and cascade-delete its task runs."""
        async with self._write_lock:
            cursor = await self.conn.execute("DELETE FROM jobs WHERE id = ?;", (job_id,))
            await self.conn.commit()
            return cursor.rowcount > 0

    async def get_due_jobs(self, now_iso: str) -> list[Job]:
        """Return active (unpaused) jobs whose next_run_at is at or before now_iso."""
        cursor = await self.conn.execute(
            """
            SELECT * FROM jobs
            WHERE is_paused = 0
              AND next_run_at IS NOT NULL
              AND next_run_at <= ?
            ORDER BY next_run_at ASC, id ASC;
            """,
            (now_iso,),
        )
        rows = await cursor.fetchall()
        return [self._row_to_job(r) for r in rows]

    async def update_job_after_run(
        self,
        job_id: int,
        *,
        last_run_at: str | None = None,
        last_status: str | None = None,
        next_run_at: str | None = None,
        update_next_run: bool = False,
    ) -> None:
        """Update job runtime timestamps and status."""
        async with self._write_lock:
            if update_next_run:
                await self.conn.execute(
                    """
                    UPDATE jobs
                    SET last_run_at = COALESCE(?, last_run_at),
                        last_status = COALESCE(?, last_status),
                        next_run_at = ?
                    WHERE id = ?;
                    """,
                    (last_run_at, last_status, next_run_at, job_id),
                )
            else:
                await self.conn.execute(
                    """
                    UPDATE jobs
                    SET last_run_at = COALESCE(?, last_run_at),
                        last_status = COALESCE(?, last_status)
                    WHERE id = ?;
                    """,
                    (last_run_at, last_status, job_id),
                )
            await self.conn.commit()

    async def create_task_run(
        self,
        *,
        job_id: int,
        trigger_type: TriggerType,
        status: RunStatus,
        attempt: int,
        started_at: str,
        stderr_excerpt: str = "",
        stdout_excerpt: str = "",
        duration_ms: int | None = None,
        exit_code: int | None = None,
        log_file: str | None = None,
        finished_at: str | None = None,
    ) -> TaskRun:
        """Insert a new task run record."""
        async with self._write_lock:
            cursor = await self.conn.execute(
                """
                INSERT INTO task_runs (
                    job_id, trigger_type, status, attempt,
                    exit_code, duration_ms, stdout_excerpt, stderr_excerpt,
                    log_file, started_at, finished_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (
                    job_id,
                    trigger_type,
                    status,
                    attempt,
                    exit_code,
                    duration_ms,
                    stdout_excerpt,
                    stderr_excerpt,
                    log_file,
                    started_at,
                    finished_at,
                ),
            )
            await self.conn.commit()
            run_id = cursor.lastrowid
        run = await self.get_task_run(int(run_id))
        if run is None:
            raise RuntimeError("Failed to fetch newly created task run.")
        return run

    async def update_task_run(
        self,
        run_id: int,
        *,
        status: RunStatus,
        exit_code: int | None,
        duration_ms: int,
        stdout_excerpt: str,
        stderr_excerpt: str,
        log_file: str | None,
        finished_at: str,
    ) -> TaskRun | None:
        """Finalize a task run record with execution results."""
        async with self._write_lock:
            await self.conn.execute(
                """
                UPDATE task_runs
                SET status = ?,
                    exit_code = ?,
                    duration_ms = ?,
                    stdout_excerpt = ?,
                    stderr_excerpt = ?,
                    log_file = ?,
                    finished_at = ?
                WHERE id = ?;
                """,
                (
                    status,
                    exit_code,
                    duration_ms,
                    stdout_excerpt,
                    stderr_excerpt,
                    log_file,
                    finished_at,
                    run_id,
                ),
            )
            await self.conn.commit()
        return await self.get_task_run(run_id)

    async def get_task_run(self, run_id: int) -> TaskRun | None:
        """Fetch a single task run joined with its job name."""
        cursor = await self.conn.execute(
            """
            SELECT tr.*, j.name AS job_name
            FROM task_runs tr
            LEFT JOIN jobs j ON j.id = tr.job_id
            WHERE tr.id = ?;
            """,
            (run_id,),
        )
        row = await cursor.fetchone()
        return self._row_to_task_run(row) if row is not None else None

    async def list_task_runs(self, job_id: int | None = None, limit: int = 50) -> list[TaskRun]:
        """List recent task runs, optionally filtered by job_id."""
        if job_id is not None:
            cursor = await self.conn.execute(
                """
                SELECT tr.*, j.name AS job_name
                FROM task_runs tr
                LEFT JOIN jobs j ON j.id = tr.job_id
                WHERE tr.job_id = ?
                ORDER BY tr.id DESC
                LIMIT ?;
                """,
                (job_id, limit),
            )
        else:
            cursor = await self.conn.execute(
                """
                SELECT tr.*, j.name AS job_name
                FROM task_runs tr
                LEFT JOIN jobs j ON j.id = tr.job_id
                ORDER BY tr.id DESC
                LIMIT ?;
                """,
                (limit,),
            )
        rows = await cursor.fetchall()
        return [self._row_to_task_run(r) for r in rows]
