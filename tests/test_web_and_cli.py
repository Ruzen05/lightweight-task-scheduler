"""Integration tests for FastAPI Web UI/API and Typer CLI."""

from __future__ import annotations

from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from typer.testing import CliRunner

from mini_airflow.cli import app as cli_app
from mini_airflow.config import Settings
from mini_airflow.web import create_app


@pytest.fixture
def web_settings(tmp_path: Path) -> Settings:
    scripts_dir = tmp_path / "scripts"
    scripts_dir.mkdir()
    (scripts_dir / "hello_etl.py").write_text(
        "print('web etl complete')\n",
        encoding="utf-8",
    )
    return Settings(
        database_path=tmp_path / "web.db",
        scripts_dir=scripts_dir,
        logs_dir=tmp_path / "logs",
        tick_interval_seconds=60.0,
    )


def test_web_api_and_dashboard_lifecycle(web_settings: Settings) -> None:
    app = create_app(web_settings, start_scheduler=True)
    with TestClient(app) as client:
        dash = client.get("/")
        assert dash.status_code == 200
        assert "Mini Airflow" in dash.text

        health = client.get("/health")
        assert health.status_code == 200
        assert health.json()["status"] == "ok"
        assert health.json()["scheduler_active"] is True

        # Reject path traversal via API
        bad_resp = client.post(
            "/api/jobs",
            json={
                "name": "evil-job",
                "script_path": "../../etc/passwd",
                "cron_expr": "*/5 * * * *",
            },
        )
        assert bad_resp.status_code == 400

        # Create valid job
        create_resp = client.post(
            "/api/jobs",
            json={
                "name": "daily-etl",
                "script_path": "hello_etl.py",
                "cron_expr": "0 * * * *",
                "timeout_seconds": 30,
                "max_retries": 1,
            },
        )
        assert create_resp.status_code == 201
        job = create_resp.json()
        job_id = job["id"]

        # Duplicate name returns 409
        dup_resp = client.post(
            "/api/jobs",
            json={
                "name": "daily-etl",
                "script_path": "hello_etl.py",
                "cron_expr": "0 * * * *",
            },
        )
        assert dup_resp.status_code == 409

        # List jobs
        list_resp = client.get("/api/jobs")
        assert list_resp.status_code == 200
        assert len(list_resp.json()) == 1

        # Pause and resume
        pause_resp = client.post(f"/api/jobs/{job_id}/pause")
        assert pause_resp.status_code == 200
        assert pause_resp.json()["is_paused"] is True

        resume_resp = client.post(f"/api/jobs/{job_id}/resume")
        assert resume_resp.status_code == 200
        assert resume_resp.json()["is_paused"] is False

        # Trigger and inspect runs + logs
        trig_resp = client.post(f"/api/jobs/{job_id}/trigger")
        assert trig_resp.status_code == 200
        run = trig_resp.json()
        assert run["status"] == "success"

        runs_resp = client.get(f"/api/runs?job_id={job_id}")
        assert runs_resp.status_code == 200
        assert len(runs_resp.json()) == 1

        logs_resp = client.get(f"/api/runs/{run['id']}/logs")
        assert logs_resp.status_code == 200
        assert "web etl complete" in logs_resp.json()["content"]

        # Delete job
        del_resp = client.delete(f"/api/jobs/{job_id}")
        assert del_resp.status_code == 200
        assert del_resp.json()["deleted"] is True


def test_cli_end_to_end_commands(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    scripts_dir = tmp_path / "scripts"
    scripts_dir.mkdir()
    (scripts_dir / "hello_etl.py").write_text("print('cli etl ok')\n", encoding="utf-8")

    monkeypatch.setenv("DATABASE_PATH", str(tmp_path / "cli.db"))
    monkeypatch.setenv("SCRIPTS_DIR", str(scripts_dir))
    monkeypatch.setenv("LOGS_DIR", str(tmp_path / "logs"))

    runner = CliRunner()

    res_add = runner.invoke(
        cli_app,
        ["add", "cli-etl", "hello_etl.py", "*/5 * * * *", "--timeout", "30", "--retries", "1"],
    )
    assert res_add.exit_code == 0, res_add.output
    assert "Registered job" in res_add.output

    res_list = runner.invoke(cli_app, ["list"])
    assert res_list.exit_code == 0
    assert "cli-etl" in res_list.output

    res_pause = runner.invoke(cli_app, ["pause", "cli-etl"])
    assert res_pause.exit_code == 0
    assert "Paused" in res_pause.output

    res_resume = runner.invoke(cli_app, ["resume", "cli-etl"])
    assert res_resume.exit_code == 0
    assert "Resumed" in res_resume.output

    res_trigger = runner.invoke(cli_app, ["trigger", "cli-etl"])
    assert res_trigger.exit_code == 0
    assert "success" in res_trigger.output

    res_runs = runner.invoke(cli_app, ["runs", "cli-etl"])
    assert res_runs.exit_code == 0
    assert "cli-etl" in res_runs.output

    res_logs = runner.invoke(cli_app, ["logs", "1"])
    assert res_logs.exit_code == 0
    assert "cli etl ok" in res_logs.output
