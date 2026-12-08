"""Tests for security validation, zero shell=True policy, and SQLite migrations/pragmas."""

from __future__ import annotations

import ast
import sys
from pathlib import Path

import pytest

from mini_airflow.db import Database, format_utc, utc_now
from mini_airflow.services.security import (
    SecurityValidationError,
    build_safe_command,
    next_cron_run,
    safe_resolve_within,
    validate_args,
    validate_cron,
)


def test_cron_validation_accepts_valid_expressions() -> None:
    assert validate_cron("*/5 * * * *") == "*/5 * * * *"
    assert validate_cron("  0   12 * * 1-5 ") == "0 12 * * 1-5"
    nxt = next_cron_run("0 * * * *")
    assert nxt > utc_now()


@pytest.mark.parametrize(
    "bad_cron",
    [
        "",
        "   ",
        "not a cron",
        "* * *",
        "99 * * * *",
        "* 25 * * *",
    ],
)
def test_cron_validation_rejects_invalid_expressions(bad_cron: str) -> None:
    with pytest.raises(SecurityValidationError):
        validate_cron(bad_cron)


def test_path_traversal_and_unsafe_paths_rejected(tmp_path: Path) -> None:
    scripts_dir = tmp_path / "scripts"
    scripts_dir.mkdir()
    outside = tmp_path / "outside.py"
    outside.write_text("print('outside')\n", encoding="utf-8")
    valid = scripts_dir / "ok.py"
    valid.write_text("print('ok')\n", encoding="utf-8")
    shell_file = scripts_dir / "bad.sh"
    shell_file.write_text("echo hi\n", encoding="utf-8")

    assert safe_resolve_within("ok.py", scripts_dir) == valid.resolve()

    with pytest.raises(SecurityValidationError):
        safe_resolve_within("../outside.py", scripts_dir)

    with pytest.raises(SecurityValidationError):
        safe_resolve_within(str(outside), scripts_dir)

    with pytest.raises(SecurityValidationError):
        safe_resolve_within("bad.sh", scripts_dir)

    with pytest.raises(SecurityValidationError):
        safe_resolve_within("missing.py", scripts_dir)

    with pytest.raises(SecurityValidationError):
        safe_resolve_within("ok.py\x00.txt", scripts_dir)


def test_build_safe_command_uses_python_executable(tmp_path: Path) -> None:
    scripts_dir = tmp_path / "scripts"
    scripts_dir.mkdir()
    script = scripts_dir / "task.py"
    script.write_text("print('hi')\n", encoding="utf-8")

    resolved = safe_resolve_within("task.py", scripts_dir)
    cmd = build_safe_command(resolved, ["--flag", "val"])
    assert cmd == [sys.executable, str(resolved), "--flag", "val"]

    with pytest.raises(SecurityValidationError):
        validate_args(["ok", "bad\x00arg"])


def test_no_shell_true_anywhere_in_package() -> None:
    pkg_root = Path(__file__).resolve().parent.parent / "src" / "mini_airflow"
    py_files = list(pkg_root.rglob("*.py"))
    assert py_files, "Expected Python files in src/mini_airflow"
    for path in py_files:
        text = path.read_text(encoding="utf-8")
        tree = ast.parse(text, filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Call):
                for kw in node.keywords:
                    if kw.arg == "shell" and isinstance(kw.value, ast.Constant) and kw.value.value:
                        raise AssertionError(f"Forbidden shell=True call found in {path}")
                if isinstance(node.func, ast.Attribute) and node.func.attr == (
                    "create_subprocess_shell"
                ):
                    raise AssertionError(f"Forbidden create_subprocess_shell found in {path}")
                if isinstance(node.func, ast.Name) and node.func.id == "create_subprocess_shell":
                    raise AssertionError(f"Forbidden create_subprocess_shell found in {path}")


async def test_sqlite_wal_fk_and_migrations(tmp_path: Path) -> None:
    db_path = tmp_path / "test.db"
    db = Database(db_path)
    await db.connect()
    try:
        cur = await db.conn.execute("PRAGMA journal_mode;")
        row = await cur.fetchone()
        assert row is not None
        assert str(row[0]).lower() == "wal"

        cur = await db.conn.execute("PRAGMA foreign_keys;")
        fk_row = await cur.fetchone()
        assert fk_row is not None
        assert int(fk_row[0]) == 1

        cur = await db.conn.execute("SELECT version FROM schema_migrations;")
        migrations = [r["version"] for r in await cur.fetchall()]
        assert "001_initial.sql" in migrations

        # Idempotent re-run applies nothing new
        assert await db.run_migrations() == []

        # Verify ON DELETE CASCADE removes task_runs when job is deleted
        job = await db.create_job(
            name="cascade-job",
            script_path="hello_etl.py",
            args=[],
            cron_expr="*/5 * * * *",
            timeout_seconds=30,
            max_retries=0,
            depends_on_job_id=None,
            is_paused=False,
            next_run_at=format_utc(utc_now()),
        )
        run = await db.create_task_run(
            job_id=job.id,
            trigger_type="manual",
            status="success",
            attempt=1,
            started_at=format_utc(utc_now()),
            finished_at=format_utc(utc_now()),
        )
        assert await db.get_task_run(run.id) is not None
        assert await db.delete_job(job.id) is True
        assert await db.get_task_run(run.id) is None
    finally:
        await db.close()
