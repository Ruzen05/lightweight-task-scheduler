"""Tests for SchedulerEngine execution, timeouts, retries, DAGs, overlap guard, and alerts."""

from __future__ import annotations

import asyncio
import json
from datetime import timedelta
from pathlib import Path

import httpx
import pytest

from mini_airflow.config import Settings
from mini_airflow.db import Database, format_utc, utc_now
from mini_airflow.models import JobCreate
from mini_airflow.services.scheduler import SchedulerEngine


@pytest.fixture
async def scheduler_env(
    tmp_path: Path,
) -> tuple[Settings, Database, SchedulerEngine]:
    scripts_dir = tmp_path / "scripts"
    scripts_dir.mkdir()
    logs_dir = tmp_path / "logs"
    logs_dir.mkdir()

    # Copy sample-like scripts into isolated tmp scripts_dir
    (scripts_dir / "hello_etl.py").write_text(
        "import sys\nprint('hello_etl ok', sys.argv[1:])\n",
        encoding="utf-8",
    )
    (scripts_dir / "slow_job.py").write_text(
        "import time, sys\n"
        "secs = float(sys.argv[1]) if len(sys.argv) > 1 else 2.0\n"
        "print('starting slow job', flush=True)\n"
        "time.sleep(secs)\n"
        "print('finished slow job', flush=True)\n",
        encoding="utf-8",
    )
    (scripts_dir / "flaky_job.py").write_text(
        "from pathlib import Path\n"
        "import sys\n"
        "marker = Path('flaky_count.txt')\n"
        "count = int(marker.read_text()) if marker.exists() else 0\n"
        "count += 1\n"
        "marker.write_text(str(count))\n"
        "if count < 2:\n"
        "    print('transient error', file=sys.stderr)\n"
        "    sys.exit(2)\n"
        "print('recovered on attempt', count)\n",
        encoding="utf-8",
    )
    (scripts_dir / "always_fail.py").write_text(
        "import sys\nprint('fatal failure', file=sys.stderr)\nsys.exit(3)\n",
        encoding="utf-8",
    )

    settings = Settings(
        database_path=tmp_path / "scheduler.db",
        scripts_dir=scripts_dir,
        logs_dir=logs_dir,
        tick_interval_seconds=0.2,
        retry_delay_seconds=0.0,
    )
    db = Database(settings.database_path)
    await db.connect()
    engine = SchedulerEngine(db=db, settings=settings)
    try:
        yield settings, db, engine
    finally:
        await engine.stop()
        await db.close()


async def test_execute_python_script_and_capture_logs(
    scheduler_env: tuple[Settings, Database, SchedulerEngine],
) -> None:
    _settings, db, engine = scheduler_env
    job = await engine.register_job(
        JobCreate(
            name="etl-run",
            script_path="hello_etl.py",
            args=["--batch", "42"],
            cron_expr="*/5 * * * *",
        )
    )
    run = await engine.trigger_job(job.id)
    assert run.status == "success"
    assert run.exit_code == 0
    assert run.trigger_type == "manual"
    assert "hello_etl ok ['--batch', '42']" in run.stdout_excerpt
    assert run.log_file is not None
    assert Path(run.log_file).exists()

    refreshed = await db.get_job(job.id)
    assert refreshed is not None
    assert refreshed.last_status == "success"


async def test_timeout_kills_process_and_marks_timed_out(
    scheduler_env: tuple[Settings, Database, SchedulerEngine],
) -> None:
    _settings, db, engine = scheduler_env
    job = await engine.register_job(
        JobCreate(
            name="timeout-job",
            script_path="slow_job.py",
            args=["5.0"],
            cron_expr="*/5 * * * *",
            timeout_seconds=1,
            max_retries=0,
        )
    )
    run = await engine.trigger_job(job.id)
    assert run.status == "timed_out"
    assert "Process killed after 1s timeout" in run.stderr_excerpt

    refreshed = await db.get_job(job.id)
    assert refreshed is not None
    assert refreshed.last_status == "timed_out"


async def test_retry_recovery_succeeds_on_second_attempt(
    scheduler_env: tuple[Settings, Database, SchedulerEngine],
) -> None:
    _settings, db, engine = scheduler_env
    job = await engine.register_job(
        JobCreate(
            name="flaky-job",
            script_path="flaky_job.py",
            cron_expr="*/5 * * * *",
            max_retries=2,
        )
    )
    run = await engine.trigger_job(job.id)
    assert run.status == "success"
    assert run.attempt == 2
    assert "recovered on attempt 2" in run.stdout_excerpt

    history = await db.list_task_runs(job_id=job.id)
    assert len(history) == 2
    statuses = [r.status for r in history]
    assert statuses == ["success", "failed"]


async def test_pause_and_resume_with_due_jobs(
    scheduler_env: tuple[Settings, Database, SchedulerEngine],
) -> None:
    _settings, db, engine = scheduler_env
    job = await engine.register_job(
        JobCreate(
            name="cron-job",
            script_path="hello_etl.py",
            cron_expr="* * * * *",
        )
    )
    past_iso = format_utc(utc_now() - timedelta(minutes=2))
    await db.update_job_after_run(job.id, next_run_at=past_iso, update_next_run=True)

    paused = await engine.pause_job(job.id)
    assert paused.is_paused is True
    assert await engine.run_due_jobs() == []

    resumed = await engine.resume_job(job.id)
    assert resumed.is_paused is False
    assert resumed.next_run_at is not None

    # Force due again and verify scheduled execution runs
    await db.update_job_after_run(job.id, next_run_at=past_iso, update_next_run=True)
    runs = await engine.run_due_jobs()
    assert len(runs) == 1
    assert runs[0].trigger_type == "scheduled"
    assert runs[0].status == "success"


async def test_dag_dependency_skips_until_upstream_succeeds(
    scheduler_env: tuple[Settings, Database, SchedulerEngine],
) -> None:
    _settings, _db, engine = scheduler_env
    upstream = await engine.register_job(
        JobCreate(
            name="extract",
            script_path="hello_etl.py",
            cron_expr="*/5 * * * *",
        )
    )
    downstream = await engine.register_job(
        JobCreate(
            name="load",
            script_path="hello_etl.py",
            cron_expr="*/5 * * * *",
            depends_on_job_id=upstream.id,
        )
    )

    # Upstream hasn't succeeded yet -> downstream is skipped
    skipped = await engine.trigger_job(downstream.id)
    assert skipped.status == "skipped"
    assert "upstream dependency" in skipped.stderr_excerpt.lower()

    # Run upstream to success -> downstream runs cleanly
    up_run = await engine.trigger_job(upstream.id)
    assert up_run.status == "success"

    down_run = await engine.trigger_job(downstream.id)
    assert down_run.status == "success"


async def test_concurrent_overlap_guard_skips_second_run(
    scheduler_env: tuple[Settings, Database, SchedulerEngine],
) -> None:
    _settings, _db, engine = scheduler_env
    job = await engine.register_job(
        JobCreate(
            name="overlap-job",
            script_path="slow_job.py",
            args=["0.4"],
            cron_expr="*/5 * * * *",
            timeout_seconds=10,
        )
    )

    first_task = asyncio.create_task(engine.trigger_job(job.id))
    # Yield briefly so first_task starts and acquires _running_job_ids
    await asyncio.sleep(0.05)
    second_run = await engine.trigger_job(job.id)
    first_run = await first_task

    assert first_run.status == "success"
    assert second_run.status == "skipped"
    assert "overlap guard" in second_run.stderr_excerpt.lower()


async def test_failure_webhook_alerts_discord_and_telegram(tmp_path: Path) -> None:
    scripts_dir = tmp_path / "scripts"
    scripts_dir.mkdir()
    logs_dir = tmp_path / "logs"
    logs_dir.mkdir()
    (scripts_dir / "fail.py").write_text(
        "import sys\nprint('boom', file=sys.stderr)\nsys.exit(1)\n",
        encoding="utf-8",
    )

    captured_requests: list[tuple[str, dict[str, object]]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured_requests.append((str(request.url), json.loads(request.content.decode("utf-8"))))
        return httpx.Response(200, json={"ok": True})

    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(transport=transport) as client:
        settings = Settings(
            database_path=tmp_path / "alerts.db",
            scripts_dir=scripts_dir,
            logs_dir=logs_dir,
            discord_webhook_url="https://discord.example/api/webhooks/123/abc",
            telegram_bot_token="bot-token-xyz",
            telegram_chat_id="999001",
        )
        db = Database(settings.database_path)
        await db.connect()
        try:
            engine = SchedulerEngine(db=db, settings=settings, http_client=client)
            job = await engine.register_job(
                JobCreate(name="alerting-job", script_path="fail.py", cron_expr="*/5 * * * *")
            )
            run = await engine.trigger_job(job.id)
            assert run.status == "failed"
            assert len(captured_requests) == 2

            discord_url, discord_body = captured_requests[0]
            assert discord_url == settings.discord_webhook_url
            assert "alerting-job" in str(discord_body["content"])
            assert "FAILED" in str(discord_body["content"])

            tg_url, tg_body = captured_requests[1]
            assert tg_url == "https://api.telegram.org/botbot-token-xyz/sendMessage"
            assert tg_body["chat_id"] == "999001"
            assert "alerting-job" in str(tg_body["text"])
        finally:
            await db.close()
