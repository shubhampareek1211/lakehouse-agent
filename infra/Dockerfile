# Cloud Run image for Lakehouse Agent (pattern from Pulse). Build context = repo root:
#   docker build -f infra/Dockerfile -t lakehouse-agent .
FROM python:3.12-slim
COPY --from=ghcr.io/astral-sh/uv:0.11.19 /uv /uvx /bin/
WORKDIR /app
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never PYTHONUNBUFFERED=1

# Runtime dependencies only (no eval/test tools), cached separately from the code.
COPY pyproject.toml uv.lock .python-version ./
RUN uv sync --frozen --no-dev --no-install-project

COPY app.py config.py ./
COPY agent ./agent
COPY mcp_server ./mcp_server
COPY web ./web
COPY config ./config
COPY pipelines ./pipelines

ENV PATH="/app/.venv/bin:$PATH" PORT=8080
EXPOSE 8080
CMD ["python", "app.py"]
