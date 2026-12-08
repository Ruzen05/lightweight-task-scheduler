# Contributing to Mini Airflow

Thank you for your interest in contributing to **Mini Airflow**!

## Development Setup

```bash
uv sync --python 3.12
```

## Quality Checks

Before opening a pull request, please ensure all linters, formatters, and tests pass:

```bash
uv run ruff format .
uv run ruff check .
uv run ruff format --check .
uv run pytest -v
```

## Security Guidelines

- Never introduce `shell=True` or `create_subprocess_shell` anywhere in the codebase.
- All scheduled script paths must be validated with `safe_resolve_within(..., settings.scripts_dir)`.
- All database mutations must acquire `Database._write_lock` and use parameterized queries.
