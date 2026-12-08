-- Initial schema for Mini Airflow task scheduler

CREATE TABLE IF NOT EXISTS jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL UNIQUE,
    script_path TEXT NOT NULL,
    args_json TEXT NOT NULL DEFAULT '[]',
    cron_expr TEXT NOT NULL,
    timeout_seconds INTEGER NOT NULL DEFAULT 60,
    max_retries INTEGER NOT NULL DEFAULT 0,
    depends_on_job_id INTEGER REFERENCES jobs(id) ON DELETE SET NULL,
    is_paused INTEGER NOT NULL DEFAULT 0 CHECK (is_paused IN (0, 1)),
    next_run_at TEXT,
    last_run_at TEXT,
    last_status TEXT,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS task_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id INTEGER NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    trigger_type TEXT NOT NULL CHECK (trigger_type IN ('scheduled', 'manual')),
    status TEXT NOT NULL CHECK (status IN ('running', 'success', 'failed', 'timed_out', 'skipped')),
    attempt INTEGER NOT NULL DEFAULT 1,
    exit_code INTEGER,
    duration_ms INTEGER,
    stdout_excerpt TEXT NOT NULL DEFAULT '',
    stderr_excerpt TEXT NOT NULL DEFAULT '',
    log_file TEXT,
    started_at TEXT NOT NULL,
    finished_at TEXT
);

CREATE INDEX IF NOT EXISTS idx_jobs_due
    ON jobs (is_paused, next_run_at);

CREATE INDEX IF NOT EXISTS idx_task_runs_job_started
    ON task_runs (job_id, started_at DESC, id DESC);
