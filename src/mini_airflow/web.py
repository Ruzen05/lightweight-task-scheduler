"""FastAPI Web UI and REST API for Mini Airflow."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Query, Request, status
from fastapi.responses import HTMLResponse

from mini_airflow import __version__
from mini_airflow.config import Settings
from mini_airflow.db import Database
from mini_airflow.models import Job, JobCreate, RunLogResponse, TaskRun
from mini_airflow.services.scheduler import SchedulerEngine
from mini_airflow.services.security import SecurityValidationError

DASHBOARD_HTML = r"""<!DOCTYPE html>
<html lang="en" class="dark">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Mini Airflow — Task Scheduler</title>
  <style>
    :root {
      --bg: #0b1020;
      --panel: #12192d;
      --panel-alt: #18223d;
      --border: #273454;
      --text: #e6ecf8;
      --muted: #8fa1c4;
      --accent: #38bdf8;
      --accent-hover: #0ea5e9;
      --green: #22c55e;
      --red: #ef4444;
      --amber: #f59e0b;
      --cyan: #06b6d4;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: Inter, -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
      background: var(--bg);
      color: var(--text);
      line-height: 1.5;
    }
    .container { max-width: 1240px; margin: 0 auto; padding: 24px; }
    header {
      display: flex; flex-wrap: wrap; gap: 16px;
      align-items: center; justify-content: space-between;
      margin-bottom: 24px; padding-bottom: 16px;
      border-bottom: 1px solid var(--border);
    }
    .brand { display: flex; align-items: center; gap: 12px; }
    .logo {
      width: 38px; height: 38px; border-radius: 10px;
      background: linear-gradient(135deg, #38bdf8, #6366f1);
      display: grid; place-items: center; font-weight: 800; color: #081022;
    }
    h1 { margin: 0; font-size: 1.35rem; }
    .subtitle { margin: 0; font-size: 0.85rem; color: var(--muted); }
    .actions { display: flex; gap: 10px; align-items: center; }
    .pill {
      padding: 6px 12px; border-radius: 999px; font-size: 0.8rem;
      background: rgba(34, 197, 94, 0.14); color: var(--green);
      border: 1px solid rgba(34, 197, 94, 0.35);
    }
    button {
      cursor: pointer; border: 1px solid var(--border); border-radius: 8px;
      background: var(--panel-alt); color: var(--text);
      padding: 8px 14px; font-size: 0.85rem; font-weight: 600;
      transition: background 0.15s, border-color 0.15s;
    }
    button:hover { border-color: var(--accent); }
    button.primary { background: var(--accent); color: #061224; border-color: var(--accent); }
    button.primary:hover { background: var(--accent-hover); }
    button.danger { color: #fca5a5; border-color: rgba(239, 68, 68, 0.35); }
    button.sm { padding: 4px 10px; font-size: 0.78rem; }
    .metrics {
      display: grid; grid-template-columns: repeat(auto-fit, minmax(180px, 1fr));
      gap: 14px; margin-bottom: 24px;
    }
    .card {
      background: var(--panel); border: 1px solid var(--border);
      border-radius: 12px; padding: 16px;
    }
    .metric-label { font-size: 0.78rem; color: var(--muted); text-transform: uppercase; }
    .metric-val { font-size: 1.6rem; font-weight: 700; margin-top: 4px; }
    .section-title {
      display: flex; justify-content: space-between; align-items: center;
      margin: 22px 0 10px; font-size: 1.05rem; font-weight: 700;
    }
    .table-wrap {
      background: var(--panel); border: 1px solid var(--border);
      border-radius: 12px; overflow-x: auto;
    }
    table { width: 100%; border-collapse: collapse; font-size: 0.86rem; }
    th, td {
      padding: 11px 14px; text-align: left;
      border-bottom: 1px solid var(--border); white-space: nowrap;
    }
    th {
      color: var(--muted); font-size: 0.76rem;
      text-transform: uppercase; letter-spacing: 0.04em;
    }
    tr:last-child td { border-bottom: none; }
    code {
      font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
      background: rgba(255,255,255,0.06); padding: 2px 6px; border-radius: 5px; font-size: 0.82rem;
    }
    .badge {
      display: inline-block; padding: 2px 9px; border-radius: 999px;
      font-size: 0.75rem; font-weight: 600;
    }
    .b-success { background: rgba(34, 197, 94, 0.16); color: var(--green); }
    .b-failed, .b-timed_out { background: rgba(239, 68, 68, 0.18); color: #fca5a5; }
    .b-running { background: rgba(6, 182, 212, 0.18); color: #67e8f9; }
    .b-skipped, .b-paused { background: rgba(245, 158, 11, 0.18); color: #fcd34d; }
    .b-none { background: rgba(143, 161, 196, 0.14); color: var(--muted); }
    .row-actions { display: flex; gap: 6px; }
    dialog {
      background: var(--panel); color: var(--text);
      border: 1px solid var(--border); border-radius: 14px;
      padding: 20px; width: min(680px, 92vw);
    }
    dialog::backdrop { background: rgba(4, 7, 15, 0.75); }
    .form-grid { display: grid; grid-template-columns: 1fr 1fr; gap: 12px; }
    .form-field { display: flex; flex-direction: column; gap: 5px; font-size: 0.82rem; }
    .form-field.full { grid-column: 1 / -1; }
    input, select {
      background: var(--bg); color: var(--text); border: 1px solid var(--border);
      border-radius: 8px; padding: 8px 10px; font-size: 0.88rem;
    }
    pre {
      background: #070b16; border: 1px solid var(--border); border-radius: 8px;
      padding: 14px; max-height: 420px; overflow: auto;
      font-size: 0.8rem; white-space: pre-wrap; word-break: break-word;
    }
    .error-msg { color: #fca5a5; font-size: 0.84rem; margin-top: 8px; min-height: 1.2em; }
  </style>
</head>
<body>
  <div class="container">
    <header>
      <div class="brand">
        <div class="logo">MA</div>
        <div>
          <h1>Mini Airflow</h1>
          <p class="subtitle">Lightweight Async Task Scheduler &amp; DAG Runner</p>
        </div>
      </div>
      <div class="actions">
        <span id="health-pill" class="pill">Scheduler: checking...</span>
        <button onclick="refreshAll()">Refresh</button>
        <button class="primary" onclick="openCreateModal()">+ New Job</button>
      </div>
    </header>

    <section class="metrics">
      <div class="card">
        <div class="metric-label">Total Jobs</div>
        <div id="m-total" class="metric-val">0</div>
      </div>
      <div class="card">
        <div class="metric-label">Active Jobs</div>
        <div id="m-active" class="metric-val">0</div>
      </div>
      <div class="card">
        <div class="metric-label">Paused Jobs</div>
        <div id="m-paused" class="metric-val">0</div>
      </div>
      <div class="card">
        <div class="metric-label">Recent Runs</div>
        <div id="m-runs" class="metric-val">0</div>
      </div>
    </section>

    <div class="section-title"><span>Scheduled Jobs</span></div>
    <div class="table-wrap">
      <table>
        <thead>
          <tr>
            <th>ID</th><th>Name</th><th>Script</th><th>Cron</th>
            <th>Upstream</th><th>State</th><th>Last Status</th>
            <th>Next Run (UTC)</th><th>Actions</th>
          </tr>
        </thead>
        <tbody id="jobs-body"></tbody>
      </table>
    </div>

    <div class="section-title"><span>Recent Task Runs</span></div>
    <div class="table-wrap">
      <table>
        <thead>
          <tr>
            <th>Run</th><th>Job</th><th>Trigger</th><th>Attempt</th>
            <th>Status</th><th>Exit</th><th>Duration</th><th>Started (UTC)</th><th>Logs</th>
          </tr>
        </thead>
        <tbody id="runs-body"></tbody>
      </table>
    </div>
  </div>

  <dialog id="create-dialog">
    <h3 style="margin-top:0">Register Scheduled Job</h3>
    <form id="create-form" onsubmit="submitCreateJob(event)">
      <div class="form-grid">
        <label class="form-field">Job Name
          <input name="name" required placeholder="hourly_etl" />
        </label>
        <label class="form-field">Script Path (inside SCRIPTS_DIR)
          <input name="script_path" required placeholder="hello_etl.py" />
        </label>
        <label class="form-field">Cron Expression
          <input name="cron_expr" required value="*/5 * * * *" />
        </label>
        <label class="form-field">Args (space-separated)
          <input name="args" placeholder="--rows 500" />
        </label>
        <label class="form-field">Timeout (seconds)
          <input name="timeout_seconds" type="number" min="1" value="60" />
        </label>
        <label class="form-field">Max Retries
          <input name="max_retries" type="number" min="0" value="1" />
        </label>
        <label class="form-field full">Depends On Job ID (optional)
          <input
            name="depends_on_job_id"
            type="number"
            min="1"
            placeholder="Leave blank for no upstream dependency"
          />
        </label>
      </div>
      <div id="create-error" class="error-msg"></div>
      <div style="display:flex; justify-content:flex-end; gap:8px; margin-top:14px;">
        <button
          type="button"
          onclick="document.getElementById('create-dialog').close()"
        >Cancel</button>
        <button type="submit" class="primary">Create Job</button>
      </div>
    </form>
  </dialog>

  <dialog id="logs-dialog">
    <div
      style="display:flex; justify-content:space-between; align-items:center; margin-bottom:10px;"
    >
      <strong id="logs-title">Task Logs</strong>
      <button onclick="document.getElementById('logs-dialog').close()">Close</button>
    </div>
    <pre id="logs-content"></pre>
  </dialog>

  <script>
    function badge(status) {
      if (!status) return '<span class="badge b-none">never</span>';
      return `<span class="badge b-${status}">${status}</span>`;
    }
    function esc(s) {
      const map = {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'};
      return String(s ?? '').replace(/[&<>"']/g, c => map[c]);
    }
    async function refreshAll() {
      const [hResp, jResp, rResp] = await Promise.all([
        fetch('/health'), fetch('/api/jobs'), fetch('/api/runs?limit=30')
      ]);
      const health = await hResp.json();
      const jobs = await jResp.json();
      const runs = await rResp.json();

      const stateText = health.scheduler_active ? 'active' : 'standby';
      document.getElementById('health-pill').textContent =
        `Scheduler: ${stateText} (${health.running_jobs.length} running)`;
      document.getElementById('m-total').textContent = jobs.length;
      document.getElementById('m-active').textContent = jobs.filter(j => !j.is_paused).length;
      document.getElementById('m-paused').textContent = jobs.filter(j => j.is_paused).length;
      document.getElementById('m-runs').textContent = runs.length;

      document.getElementById('jobs-body').innerHTML = jobs.length ? jobs.map(j => `
        <tr>
          <td>#${j.id}</td>
          <td><strong>${esc(j.name)}</strong></td>
          <td><code>${esc(j.script_path)}</code></td>
          <td><code>${esc(j.cron_expr)}</code></td>
          <td>${j.depends_on_job_id ? '#' + j.depends_on_job_id : '-'}</td>
          <td>${j.is_paused ? badge('paused') : '<span class="badge b-success">active</span>'}</td>
          <td>${badge(j.last_status)}</td>
          <td>${esc(j.next_run_at || '-')}</td>
          <td class="row-actions">
            <button class="sm" onclick="jobAction(${j.id}, 'trigger')">Trigger</button>
            ${j.is_paused
              ? `<button class="sm" onclick="jobAction(${j.id}, 'resume')">Resume</button>`
              : `<button class="sm" onclick="jobAction(${j.id}, 'pause')">Pause</button>`}
            <button class="sm danger" onclick="deleteJob(${j.id})">Delete</button>
          </td>
        </tr>`).join('')
        : '<tr><td colspan="9" style="color:var(--muted)">No jobs registered yet.</td></tr>';

      document.getElementById('runs-body').innerHTML = runs.length ? runs.map(r => `
        <tr>
          <td>#${r.id}</td>
          <td>${esc(r.job_name || ('Job #' + r.job_id))}</td>
          <td>${esc(r.trigger_type)}</td>
          <td>${r.attempt}</td>
          <td>${badge(r.status)}</td>
          <td>${r.exit_code ?? '-'}</td>
          <td>${r.duration_ms != null ? r.duration_ms + 'ms' : '-'}</td>
          <td>${esc(r.started_at)}</td>
          <td><button class="sm" onclick="viewLogs(${r.id})">View</button></td>
        </tr>`).join('')
        : '<tr><td colspan="9" style="color:var(--muted)">No runs recorded yet.</td></tr>';
    }
    async function jobAction(id, action) {
      await fetch(`/api/jobs/${id}/${action}`, { method: 'POST' });
      await refreshAll();
    }
    async function deleteJob(id) {
      await fetch(`/api/jobs/${id}`, { method: 'DELETE' });
      await refreshAll();
    }
    async function viewLogs(runId) {
      const resp = await fetch(`/api/runs/${runId}/logs`);
      const data = await resp.json();
      document.getElementById('logs-title').textContent =
        `Run #${data.run.id} — ${data.run.job_name || data.run.job_id} (${data.run.status})`;
      document.getElementById('logs-content').textContent = data.content;
      document.getElementById('logs-dialog').showModal();
    }
    function openCreateModal() {
      document.getElementById('create-error').textContent = '';
      document.getElementById('create-dialog').showModal();
    }
    async function submitCreateJob(e) {
      e.preventDefault();
      const fd = new FormData(e.target);
      const argsRaw = String(fd.get('args') || '').trim();
      const depRaw = String(fd.get('depends_on_job_id') || '').trim();
      const payload = {
        name: fd.get('name'),
        script_path: fd.get('script_path'),
        cron_expr: fd.get('cron_expr'),
        args: argsRaw ? argsRaw.split(/\s+/) : [],
        timeout_seconds: Number(fd.get('timeout_seconds') || 60),
        max_retries: Number(fd.get('max_retries') || 0),
        depends_on_job_id: depRaw ? Number(depRaw) : null,
      };
      const resp = await fetch('/api/jobs', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
      });
      if (!resp.ok) {
        const err = await resp.json();
        document.getElementById('create-error').textContent = err.detail || 'Failed to create job';
        return;
      }
      e.target.reset();
      document.getElementById('create-dialog').close();
      await refreshAll();
    }
    refreshAll();
    setInterval(refreshAll, 5000);
  </script>
</body>
</html>
"""


def create_app(
    settings: Settings | None = None,
    *,
    start_scheduler: bool = True,
) -> FastAPI:
    """Create and configure a FastAPI application instance."""

    @asynccontextmanager
    async def lifespan(app_instance: FastAPI) -> AsyncIterator[None]:
        cfg = settings or Settings.from_env()
        cfg.ensure_directories()
        db = Database(cfg.database_path)
        await db.connect()
        engine = SchedulerEngine(db=db, settings=cfg)
        app_instance.state.settings = cfg
        app_instance.state.db = db
        app_instance.state.engine = engine
        if start_scheduler:
            await engine.start()
        try:
            yield
        finally:
            await engine.stop()
            await db.close()

    application = FastAPI(
        title="Mini Airflow",
        version=__version__,
        description="Lightweight async Python task scheduler and DAG runner.",
        lifespan=lifespan,
    )

    def _get_db(request: Request) -> Database:
        return request.app.state.db  # type: ignore[no-any-return]

    def _get_engine(request: Request) -> SchedulerEngine:
        return request.app.state.engine  # type: ignore[no-any-return]

    @application.get("/", response_class=HTMLResponse)
    async def dashboard() -> HTMLResponse:
        """Serve the dark-mode Lightweight Airflow Web UI."""
        return HTMLResponse(content=DASHBOARD_HTML)

    @application.get("/health")
    async def health(request: Request) -> dict[str, object]:
        """Health check reporting scheduler state and active job IDs."""
        engine = _get_engine(request)
        loop_task = engine._loop_task
        return {
            "status": "ok",
            "version": __version__,
            "scheduler_active": bool(loop_task is not None and not loop_task.done()),
            "running_jobs": sorted(engine.running_job_ids),
        }

    @application.get("/api/jobs", response_model=list[Job])
    async def api_list_jobs(request: Request) -> list[Job]:
        """List all registered jobs."""
        return await _get_db(request).list_jobs()

    @application.post("/api/jobs", response_model=Job, status_code=status.HTTP_201_CREATED)
    async def api_create_job(payload: JobCreate, request: Request) -> Job:
        """Validate and register a new scheduled job."""
        engine = _get_engine(request)
        try:
            return await engine.register_job(payload)
        except SecurityValidationError as exc:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc
        except ValueError as exc:
            msg = str(exc)
            code = (
                status.HTTP_409_CONFLICT if "already exists" in msg else status.HTTP_400_BAD_REQUEST
            )
            raise HTTPException(status_code=code, detail=msg) from exc

    @application.post("/api/jobs/{job_id}/pause", response_model=Job)
    async def api_pause_job(job_id: int, request: Request) -> Job:
        """Pause a scheduled job."""
        try:
            return await _get_engine(request).pause_job(job_id)
        except LookupError as exc:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc

    @application.post("/api/jobs/{job_id}/resume", response_model=Job)
    async def api_resume_job(job_id: int, request: Request) -> Job:
        """Resume a paused job."""
        try:
            return await _get_engine(request).resume_job(job_id)
        except LookupError as exc:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc

    @application.post("/api/jobs/{job_id}/trigger", response_model=TaskRun)
    async def api_trigger_job(job_id: int, request: Request) -> TaskRun:
        """Manually trigger immediate execution of a job."""
        try:
            return await _get_engine(request).trigger_job(job_id)
        except LookupError as exc:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc

    @application.delete("/api/jobs/{job_id}")
    async def api_delete_job(job_id: int, request: Request) -> dict[str, object]:
        """Delete a job and its cascaded task runs."""
        deleted = await _get_db(request).delete_job(job_id)
        if not deleted:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Job {job_id} not found.",
            )
        return {"deleted": True, "id": job_id}

    @application.get("/api/runs", response_model=list[TaskRun])
    async def api_list_runs(
        request: Request,
        job_id: int | None = Query(default=None, ge=1),
        limit: int = Query(default=50, ge=1, le=500),
    ) -> list[TaskRun]:
        """List recent task runs."""
        return await _get_db(request).list_task_runs(job_id=job_id, limit=limit)

    @application.get("/api/runs/{run_id}/logs", response_model=RunLogResponse)
    async def api_get_run_logs(run_id: int, request: Request) -> RunLogResponse:
        """Fetch full captured logs for a task run."""
        db = _get_db(request)
        run = await db.get_task_run(run_id)
        if run is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Task run {run_id} not found.",
            )
        content = _get_engine(request).read_run_logs(run)
        return RunLogResponse(run=run, content=content)

    return application


app = create_app()
