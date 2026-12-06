# Cloud Run image for Lakehouse Agent (pattern from Pulse). Build context = repo root:
#   docker build -f infra/Dockerfile -t lakehouse-agent .
# Cloud Build (cloudbuild.yaml) builds this same file for both the manual deploy and continuous deploy.
#
# What the app needs at runtime, and nothing else (infra/check_image.py verifies this against the imports):
#   app.py, config.py           entry point (uvicorn on $PORT, proxy headers) and settings
#   agent/, mcp_server/         agent loop, checker, promotion, fault injection (agent/faults.py); MCP tools
#   web/                        templates + static files (read at import: the static version hash)
#   config/prices.yaml          read at import by agent/llm.py
#   pipelines/                  reference pipeline SQL (small; kept so ops/promotion code can read the templates)
# Not in the image: .env (settings come from Cloud Run env vars + Secret Manager), tests, evals, scripts.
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

# Run as an unprivileged user. Code and venv stay root-owned (read-only for the app); HOME is writable for
# library caches (MLflow, LiteLLM, Databricks SDK). Bytecode is compiled here (deps above via UV_COMPILE_BYTECODE),
# so a cold start doesn't recompile, and nothing needs to write to /app.
RUN python -m compileall -q app.py config.py agent mcp_server \
    && useradd --create-home --uid 10001 app
USER app
ENV PATH="/app/.venv/bin:$PATH" PORT=8080 HOME=/home/app
EXPOSE 8080
CMD ["python", "app.py"]
