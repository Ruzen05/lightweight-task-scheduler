# Mini Airflow (`lightweight-task-scheduler`)

[![CI](https://img.shields.io/badge/CI-GitHub%20Actions-2088FF?logo=github-actions&logoColor=white)](.github/workflows/ci.yml)
[![Python](https://img.shields.io/badge/Python-3.11%20%7C%203.12-3776AB?logo=python&logoColor=white)](pyproject.toml)
[![Ruff](https://img.shields.io/badge/Lint-Ruff-D7FF64?logo=ruff&logoColor=black)](pyproject.toml)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

A lightweight, security-hardened async Python task scheduler and DAG runner inspired by Apache Airflow—built with **FastAPI**, **Async SQLite (WAL)**, **Typer**, **Rich**, and **croniter** with zero heavy broker dependencies.

## Architecture

```mermaid
flowchart LR
    A["Job Registry & Cron (SQLite WAL + croniter)"] --> B["DAG & Overlap Guard (depends_on_job_id + _running_job_ids)"]
    B --> C["Async Subprocess (create_subprocess_exec, shell=False)"]
    C --> D["Logs & Web UI (LOGS_DIR + FastAPI + Alerts)"]
```

## Key Features

- **Async SQLite Persistence (`WAL` + Migrations)**: Serialized write lock (`asyncio.Lock`), `PRAGMA foreign_keys = ON`, automatic `schema_migrations` tracking, and cascaded `task_runs` cleanup.
- **Security by Design**:
  - Rejects invalid cron expressions via `croniter.is_valid`.
  - Enforces `safe_resolve_within` to block path traversal (`../`), absolute escapes, and non-`.py` files outside `SCRIPTS_DIR`.
  - Executes scripts exclusively via `asyncio.create_subprocess_exec(sys.executable, ...)` — **never `shell=True`**.
- **Scheduler Engine**:
  - Concurrent overlap guard (`_running_job_ids`) prevents overlapping runs of the same job.
  - Upstream DAG dependency checks (`depends_on_job_id`) skip downstream jobs unless the upstream job's `last_status == 'success'`.
  - Configurable timeout enforcement (`asyncio.wait_for` + process kill) and automatic retry loops (`max_retries`).
  - Full stdout/stderr capture to `LOGS_DIR` plus bounded excerpts in SQLite.
  - Optional Discord and Telegram failure/timeout webhook notifications.
- **Dark-Mode Web UI & REST API**: Built-in FastAPI dashboard (`GET /`) and JSON endpoints running the scheduler cleanly in FastAPI's `lifespan`.
- **Rich CLI (`task-sched`)**: Manage jobs, inspect runs, stream logs, and launch the server from your terminal.

## Quickstart

### 1. Install with `uv`

```bash
uv sync --python 3.12
cp .env.example .env
```

### 2. Register and Run Sample Jobs via CLI

```bash
# Register a safe sample ETL job
uv run task-sched add hourly-etl hello_etl.py "*/5 * * * *" --arg --rows --arg 500

# Register a downstream job that depends on hourly-etl
uv run task-sched add downstream-check hello_etl.py "*/5 * * * *" --depends-on hourly-etl

# List jobs
uv run task-sched list

# Trigger immediately & inspect run logs
uv run task-sched trigger hourly-etl
uv run task-sched runs
uv run task-sched logs 1
```

You can also invoke the CLI via module execution:

```bash
uv run python -m mini_airflow --help
```

### 3. Launch the Dark-Mode Web UI

```bash
uv run task-sched serve --host 127.0.0.1 --port 8000
```

Open <http://127.0.0.1:8000> to monitor jobs, trigger runs, pause/resume schedules, create new jobs, and inspect task logs.

## CLI Reference

| Command | Description |
| :--- | :--- |
| `task-sched add <name> <script_path> <cron_expr>` | Register a new job (`--arg`, `--timeout`, `--retries`, `--depends-on`, `--paused`) |
| `task-sched list` | Display all registered jobs in a Rich table |
| `task-sched pause <id_or_name>` | Pause scheduled ticks for a job |
| `task-sched resume <id_or_name>` | Resume a paused job and recalculate `next_run_at` |
| `task-sched trigger <id_or_name>` | Manually execute a job immediately |
| `task-sched runs [job_id]` | Show recent task run history |
| `task-sched logs <run_id>` | Print full captured stdout/stderr logs for a run |
| `task-sched serve` | Start the FastAPI Web UI and background scheduler |

## REST API Endpoints

| Method & Path | Description |
| :--- | :--- |
| `GET /` | Dark-mode Web UI dashboard |
| `GET /health` | Scheduler status & active running job IDs |
| `GET /api/jobs` | List all jobs |
| `POST /api/jobs` | Register a new job |
| `POST /api/jobs/{id}/pause` | Pause a job |
| `POST /api/jobs/{id}/resume` | Resume a job |
| `POST /api/jobs/{id}/trigger` | Manually trigger a job |
| `DELETE /api/jobs/{id}` | Delete a job and its task runs |
| `GET /api/runs` | List task runs (optional `?job_id=` & `?limit=`) |
| `GET /api/runs/{id}/logs` | Retrieve full log contents for a run |

## Docker

```bash
docker build -t mini-airflow .
docker run --rm -p 8000:8000 -v $(pwd)/data:/app/data mini-airflow
```

## Development & CI

GitHub Actions (`.github/workflows/ci.yml`) runs Ruff lint/format checks and the `pytest` suite across Python `3.11` and `3.12`.

```bash
uv run ruff format .
uv run ruff check .
uv run ruff format --check .
uv run pytest -v
```

## License

MIT License — Copyright (c) 2026 Ruzen05. See [LICENSE](LICENSE).
