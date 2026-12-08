"""Typer CLI with Rich tables for managing Mini Airflow jobs and runs."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Coroutine
from typing import Any

import typer
import uvicorn
from rich.console import Console
from rich.panel import Panel
from rich.table import Table

from mini_airflow.config import Settings
from mini_airflow.db import Database
from mini_airflow.models import JobCreate
from mini_airflow.services.scheduler import SchedulerEngine
from mini_airflow.services.security import SecurityValidationError

app = typer.Typer(
    name="task-sched",
    help="Mini Airflow: lightweight async Python task scheduler and DAG runner.",
    no_args_is_help=True,
)
console = Console()


async def _with_engine(
    fn: Callable[[Settings, Database, SchedulerEngine], Coroutine[Any, Any, Any]],
) -> Any:
    settings = Settings.from_env()
    settings.ensure_directories()
    db = Database(settings.database_path)
    await db.connect()
    engine = SchedulerEngine(db=db, settings=settings)
    try:
        return await fn(settings, db, engine)
    finally:
        await db.close()


def _status_style(status: str | None) -> str:
    if status == "success":
        return "[green]success[/green]"
    if status in ("failed", "timed_out"):
        return f"[red]{status}[/red]"
    if status == "running":
        return "[cyan]running[/cyan]"
    if status == "skipped":
        return "[yellow]skipped[/yellow]"
    return "[dim]-[/dim]"


@app.command()
def add(
    name: str = typer.Argument(..., help="Unique job name."),
    script_path: str = typer.Argument(..., help="Python script path inside SCRIPTS_DIR."),
    cron_expr: str = typer.Argument(..., help="Cron schedule expression, e.g. '*/5 * * * *'."),
    arg: list[str] = typer.Option([], "--arg", "-a", help="Argument passed to script."),
    timeout: int = typer.Option(60, "--timeout", "-t", min=1, help="Timeout in seconds."),
    retries: int = typer.Option(0, "--retries", "-r", min=0, help="Max retry attempts."),
    depends_on: str | None = typer.Option(
        None,
        "--depends-on",
        "-d",
        help="Upstream job ID or name that must succeed before running.",
    ),
    paused: bool = typer.Option(False, "--paused", help="Register the job in paused state."),
) -> None:
    """Register a new scheduled Python job."""

    async def _run(_settings: Settings, db: Database, engine: SchedulerEngine) -> None:
        dep_id: int | None = None
        if depends_on is not None:
            upstream = await db.resolve_job(depends_on)
            if upstream is None:
                raise LookupError(f"Upstream dependency job {depends_on!r} not found.")
            dep_id = upstream.id

        job_in = JobCreate(
            name=name,
            script_path=script_path,
            args=arg,
            cron_expr=cron_expr,
            timeout_seconds=timeout,
            max_retries=retries,
            depends_on_job_id=dep_id,
            is_paused=paused,
        )
        job = await engine.register_job(job_in)
        console.print(
            f"[green]Registered job[/green] [bold]{job.name}[/bold] (id={job.id}, "
            f"cron='{job.cron_expr}', next_run={job.next_run_at or 'paused'})"
        )

    try:
        asyncio.run(_with_engine(_run))
    except (SecurityValidationError, ValueError, LookupError) as exc:
        console.print(f"[red]Error:[/red] {exc}")
        raise typer.Exit(code=1) from exc


@app.command("list")
def list_jobs() -> None:
    """List all registered jobs."""

    async def _run(_settings: Settings, db: Database, _engine: SchedulerEngine) -> None:
        jobs = await db.list_jobs()
        if not jobs:
            console.print("[dim]No jobs registered.[/dim]")
            return

        table = Table(title="Mini Airflow Jobs", show_lines=False)
        table.add_column("ID", style="bold cyan", justify="right")
        table.add_column("Name", style="bold")
        table.add_column("Script")
        table.add_column("Cron")
        table.add_column("Paused")
        table.add_column("Depends On", justify="right")
        table.add_column("Last Status")
        table.add_column("Next Run (UTC)")

        for job in jobs:
            table.add_row(
                str(job.id),
                job.name,
                job.script_path,
                job.cron_expr,
                "[yellow]yes[/yellow]" if job.is_paused else "[green]no[/green]",
                str(job.depends_on_job_id) if job.depends_on_job_id is not None else "-",
                _status_style(job.last_status),
                job.next_run_at or "-",
            )
        console.print(table)

    asyncio.run(_with_engine(_run))


@app.command()
def pause(id_or_name: str = typer.Argument(..., help="Job ID or name.")) -> None:
    """Pause a scheduled job."""

    async def _run(_settings: Settings, _db: Database, engine: SchedulerEngine) -> None:
        job = await engine.pause_job(id_or_name)
        console.print(f"[yellow]Paused[/yellow] job [bold]{job.name}[/bold] (id={job.id}).")

    try:
        asyncio.run(_with_engine(_run))
    except LookupError as exc:
        console.print(f"[red]Error:[/red] {exc}")
        raise typer.Exit(code=1) from exc


@app.command()
def resume(id_or_name: str = typer.Argument(..., help="Job ID or name.")) -> None:
    """Resume a paused job."""

    async def _run(_settings: Settings, _db: Database, engine: SchedulerEngine) -> None:
        job = await engine.resume_job(id_or_name)
        console.print(
            f"[green]Resumed[/green] job [bold]{job.name}[/bold] (id={job.id}, "
            f"next_run={job.next_run_at})."
        )

    try:
        asyncio.run(_with_engine(_run))
    except LookupError as exc:
        console.print(f"[red]Error:[/red] {exc}")
        raise typer.Exit(code=1) from exc


@app.command()
def trigger(id_or_name: str = typer.Argument(..., help="Job ID or name.")) -> None:
    """Trigger a job immediately."""

    async def _run(_settings: Settings, _db: Database, engine: SchedulerEngine) -> None:
        run = await engine.trigger_job(id_or_name)
        console.print(
            f"Run #{run.id} finished with status {_status_style(run.status)} "
            f"(attempt={run.attempt}, exit_code={run.exit_code}, duration={run.duration_ms}ms)"
        )
        if run.status in ("failed", "timed_out"):
            raise typer.Exit(code=1)

    try:
        asyncio.run(_with_engine(_run))
    except LookupError as exc:
        console.print(f"[red]Error:[/red] {exc}")
        raise typer.Exit(code=1) from exc


@app.command()
def runs(
    job_id: str | None = typer.Argument(None, help="Optional job ID or name filter."),
    limit: int = typer.Option(25, "--limit", "-n", min=1, max=500, help="Max runs to show."),
) -> None:
    """Show recent task execution history."""

    async def _run(_settings: Settings, db: Database, _engine: SchedulerEngine) -> None:
        resolved_job_id: int | None = None
        if job_id is not None:
            job = await db.resolve_job(job_id)
            if job is None:
                raise LookupError(f"Job {job_id!r} not found.")
            resolved_job_id = job.id

        task_runs = await db.list_task_runs(job_id=resolved_job_id, limit=limit)
        if not task_runs:
            console.print("[dim]No task runs recorded.[/dim]")
            return

        table = Table(title="Task Runs", show_lines=False)
        table.add_column("Run ID", style="bold cyan", justify="right")
        table.add_column("Job")
        table.add_column("Trigger")
        table.add_column("Attempt", justify="right")
        table.add_column("Status")
        table.add_column("Exit", justify="right")
        table.add_column("Duration", justify="right")
        table.add_column("Started (UTC)")

        for r in task_runs:
            table.add_row(
                str(r.id),
                f"{r.job_name or r.job_id} (#{r.job_id})",
                r.trigger_type,
                str(r.attempt),
                _status_style(r.status),
                str(r.exit_code) if r.exit_code is not None else "-",
                f"{r.duration_ms}ms" if r.duration_ms is not None else "-",
                r.started_at,
            )
        console.print(table)

    try:
        asyncio.run(_with_engine(_run))
    except LookupError as exc:
        console.print(f"[red]Error:[/red] {exc}")
        raise typer.Exit(code=1) from exc


@app.command()
def logs(run_id: int = typer.Argument(..., help="Task run ID.")) -> None:
    """Display captured stdout/stderr logs for a task run."""

    async def _run(_settings: Settings, db: Database, engine: SchedulerEngine) -> None:
        run = await db.get_task_run(run_id)
        if run is None:
            raise LookupError(f"Task run #{run_id} not found.")
        content = engine.read_run_logs(run)
        console.print(
            Panel(
                content.rstrip() or "[dim](empty log)[/dim]",
                title=f"Run #{run.id} | {run.job_name or run.job_id} | {run.status}",
                expand=False,
            )
        )

    try:
        asyncio.run(_with_engine(_run))
    except LookupError as exc:
        console.print(f"[red]Error:[/red] {exc}")
        raise typer.Exit(code=1) from exc


@app.command()
def serve(
    host: str | None = typer.Option(None, "--host", help="Bind host (defaults to HOST env)."),
    port: int | None = typer.Option(None, "--port", help="Bind port (defaults to PORT env)."),
) -> None:
    """Start the FastAPI Web UI and background scheduler daemon."""
    settings = Settings.from_env()
    bind_host = host or settings.host
    bind_port = port or settings.port
    console.print(f"[green]Starting Mini Airflow[/green] at http://{bind_host}:{bind_port}")
    uvicorn.run("mini_airflow.web:app", host=bind_host, port=bind_port, reload=False)
