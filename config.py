"""Settings, loaded once from the environment (.env locally, Secret Manager env vars on Cloud Run).

The app's Databricks identity comes ONLY from DATABRICKS_HOST / DATABRICKS_CLIENT_ID / DATABRICKS_CLIENT_SECRET
(the agent service principal). It never falls back to a CLI profile: if the agent silently ran as the human
admin, the sandbox-only Unity Catalog grants would stop protecting prod.
"""
import os
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent
load_dotenv(ROOT / ".env")


def _req(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise RuntimeError(f"Missing required setting {name} (see .env.example)")
    return value


def _opt(name: str, default: str = "") -> str:
    return os.environ.get(name, default).strip()


# Databricks ---------------------------------------------------------------------------------------
HOST = _opt("DATABRICKS_HOST")
WAREHOUSE_ID = _opt("SQL_WAREHOUSE_ID")
CATALOG = _opt("CATALOG", "databrickslearning")
SANDBOX = f"{CATALOG}.sandbox"
AGENT_OPS = f"{CATALOG}.agent_ops"
GOVERNANCE = f"{CATALOG}.governance"  # approvals: promoter-sp writes, agent-sp can only read
PROD_SCHEMAS = ("raw", "bronze", "silver", "gold")
# Datasets the agents can work on: config/datasets/<id>.yaml (agent/datasets.py). Runs without one use this.
DEFAULT_DATASET = _opt("DEFAULT_DATASET", "nyc_taxi")
DEV_PIPELINE_ID = _opt("DEV_PIPELINE_ID")
PROD_PIPELINE_ID = _opt("PROD_PIPELINE_ID")
WORKSPACE_ROOT = "/Workspace/Shared/lakehouse-agent"
DEV_ROOT = f"{WORKSPACE_ROOT}/dev"
PROD_ROOT = f"{WORKSPACE_ROOT}/prod"
MLFLOW_EXPERIMENT = _opt("MLFLOW_EXPERIMENT", "/Shared/lakehouse-agent-traces")
ADMIN_PROFILE = _opt("ADMIN_PROFILE", "lakehouse-admin")  # setup scripts only

# Vertex AI ----------------------------------------------------------------------------------------
os.environ.setdefault("GOOGLE_GENAI_USE_VERTEXAI", "TRUE")
os.environ.setdefault("GOOGLE_CLOUD_LOCATION", "global")
BUILDER_MODEL = _opt("BUILDER_MODEL", "gemini-3.5-flash")
SPEC_MODEL = _opt("SPEC_MODEL", BUILDER_MODEL)
# Build critic: Gemini 3.1 Pro caught 97% of planted mistakes vs DeepSeek 78%, both with 0 false alarms
# (evals/critic_swap). DeepSeek stays as the fallback when a Gemini call fails (e.g. a 429 on the preview model),
# and as the ops critic, which was tuned and evaluated with it (ops 100% in M4).
CRITIC_MODEL = _opt("CRITIC_MODEL", "vertex_ai/gemini-3.1-pro-preview")
CRITIC_FALLBACK_MODEL = _opt("CRITIC_FALLBACK_MODEL", "vertex_ai/deepseek-ai/deepseek-v4.1-flash-maas")
OPS_CRITIC_MODEL = _opt("OPS_CRITIC_MODEL", "vertex_ai/deepseek-ai/deepseek-v4.1-flash-maas")
CRITIC_LOCATION = _opt("CRITIC_LOCATION", "global")

# Limits (brief §2) ----------------------------------------------------------------------------------
MAX_ROUNDS = 3
TOKEN_BUDGET = int(_opt("TOKEN_BUDGET", "200000"))
# An ops investigation explores before it knows what broke (the first live one: 19 calls, ~300K tokens).
OPS_TOKEN_BUDGET = int(_opt("OPS_TOKEN_BUDGET", "400000"))
RUN_DEADLINE_S = int(_opt("RUN_DEADLINE_S", "900"))
MAX_RESULT_ROWS = 50
MAX_RESULT_CHARS = 8000

# App ------------------------------------------------------------------------------------------------
MCP_TOKEN = _opt("MCP_TOKEN")
# No passcodes since 12/8 (owner's decision): one daily budget of live actions (runs started, promotions, rollbacks,
# fault plants/resets) and the kill switch gate everything that spends credits (app.py _check_live).
MAX_LIVE_RUNS_PER_DAY = int(_opt("MAX_LIVE_RUNS_PER_DAY", "30"))
KILL_SWITCH = _opt("AGENT_KILL_SWITCH", "false").lower() == "true"


def agent_identity() -> dict[str, str]:
    """Credentials for the agent service principal. Raises if any is missing (no profile fallback)."""
    return {"host": _req("DATABRICKS_HOST"), "client_id": _req("DATABRICKS_CLIENT_ID"),
            "client_secret": _req("DATABRICKS_CLIENT_SECRET")}


def promoter_identity() -> dict[str, str]:
    """Credentials for the promoter service principal, used only by agent/promote.py."""
    return {"host": _req("DATABRICKS_HOST"), "client_id": _req("PROMOTER_CLIENT_ID"),
            "client_secret": _req("PROMOTER_CLIENT_SECRET")}
