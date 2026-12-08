"""Security validation for cron expressions, script paths, and subprocess commands."""

from __future__ import annotations

import sys
from datetime import UTC, datetime
from pathlib import Path

from croniter import croniter


class SecurityValidationError(ValueError):
    """Raised when a job definition or script path violates security policy."""


def validate_cron(cron_expr: str) -> str:
    """Validate a cron expression using croniter and return the normalized expression."""
    cleaned = " ".join(cron_expr.strip().split())
    if not cleaned:
        raise SecurityValidationError("Cron expression must not be empty.")
    if not croniter.is_valid(cleaned):
        raise SecurityValidationError(f"Invalid cron expression: {cron_expr!r}")
    return cleaned


def next_cron_run(cron_expr: str, base_time: datetime | None = None) -> datetime:
    """Calculate the next UTC run datetime strictly after base_time."""
    validated = validate_cron(cron_expr)
    ref = base_time or datetime.now(UTC)
    if ref.tzinfo is None:
        ref = ref.replace(tzinfo=UTC)
    ref_utc = ref.astimezone(UTC)
    nxt = croniter(validated, ref_utc).get_next(datetime)
    if nxt.tzinfo is None:
        nxt = nxt.replace(tzinfo=UTC)
    return nxt.astimezone(UTC)


def safe_resolve_within(
    script_path: str | Path,
    base_dir: Path,
    *,
    must_exist: bool = True,
    allowed_suffixes: tuple[str, ...] = (".py",),
) -> Path:
    """Resolve script_path safely inside base_dir, rejecting path traversal and bad suffixes."""
    raw = str(script_path).strip()
    if not raw or "\x00" in raw:
        raise SecurityValidationError("Script path must be a non-empty string without null bytes.")

    base_resolved = base_dir.resolve()
    candidate = Path(raw)
    resolved = (
        candidate.resolve() if candidate.is_absolute() else (base_resolved / candidate).resolve()
    )

    if resolved == base_resolved or not resolved.is_relative_to(base_resolved):
        raise SecurityValidationError(
            f"Script path {script_path!r} escapes allowed scripts directory {base_resolved}."
        )

    if allowed_suffixes and resolved.suffix.lower() not in allowed_suffixes:
        raise SecurityValidationError(
            f"Unsupported script extension {resolved.suffix!r}; allowed: {allowed_suffixes}."
        )

    if must_exist:
        if not resolved.exists():
            raise SecurityValidationError(f"Script file does not exist: {resolved}")
        if not resolved.is_file():
            raise SecurityValidationError(f"Script path is not a regular file: {resolved}")

    return resolved


def validate_args(args: list[str]) -> list[str]:
    """Validate CLI arguments passed to a scheduled script."""
    validated: list[str] = []
    for item in args:
        if not isinstance(item, str):
            raise SecurityValidationError("All script arguments must be strings.")
        if "\x00" in item:
            raise SecurityValidationError("Script arguments must not contain null bytes.")
        validated.append(item)
    return validated


def build_safe_command(
    resolved_script: Path,
    args: list[str],
    allowed_runners: tuple[str, ...] = ("python",),
) -> list[str]:
    """Build an argument vector for create_subprocess_exec without invoking any shell."""
    clean_args = validate_args(args)
    suffix = resolved_script.suffix.lower()
    if suffix == ".py" and "python" in allowed_runners:
        return [sys.executable, str(resolved_script), *clean_args]
    raise SecurityValidationError(
        f"No allowlisted runner available for script {resolved_script.name!r}."
    )
