# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0] - 2026-12-08

### Added
- Async SQLite persistence layer (`WAL`, `foreign_keys=ON`, `schema_migrations`, serialized write lock).
- Security validation layer with `croniter` expression checks, `safe_resolve_within` path-traversal protection, and `shell=False` Python subprocess execution.
- Async `SchedulerEngine` supporting cron tick polling, manual triggers, concurrent overlap guard, upstream DAG dependency checks, timeouts, retries, log file capture, and Discord/Telegram failure webhooks.
- Typer + Rich CLI (`task-sched` / `python -m mini_airflow`).
- Dark-mode FastAPI Web UI & REST API with lifespan-managed background scheduler.
- Sample ETL & failure scripts, Dockerfile, and GitHub Actions CI matrix (Python 3.11 & 3.12).
