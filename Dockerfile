FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UV_SYSTEM_PYTHON=1 \
    HOST=0.0.0.0 \
    PORT=8000 \
    DATABASE_PATH=/app/data/scheduler.db \
    SCRIPTS_DIR=/app/samples \
    LOGS_DIR=/app/data/logs

WORKDIR /app

COPY --from=ghcr.io/astral-sh/uv:0.11.0 /uv /usr/local/bin/uv

COPY pyproject.toml README.md LICENSE ./
COPY src ./src
COPY samples ./samples

RUN uv pip install --no-cache . && mkdir -p /app/data/logs

EXPOSE 8000

CMD ["task-sched", "serve", "--host", "0.0.0.0", "--port", "8000"]
