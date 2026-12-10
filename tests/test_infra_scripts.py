"""Offline checks of the deploy scripts: they parse, and the safety commands stay documented."""
import shutil
import subprocess
from pathlib import Path

import pytest

INFRA = Path(__file__).resolve().parent.parent / "infra"
SCRIPTS = ["deploy.sh", "smoke.sh", "common.sh", "secrets.sh"]

pytestmark = pytest.mark.skipif(shutil.which("bash") is None, reason="bash not installed")


@pytest.mark.parametrize("name", SCRIPTS)
def test_script_parses(name):
    subprocess.run(["bash", "-n", str(INFRA / name)], check=True)


def test_deploy_help_documents_repoint_and_guards():
    out = subprocess.run(["bash", str(INFRA / "deploy.sh"), "help"], capture_output=True, text=True)
    assert out.returncode == 2
    for text in ("infra/deploy.sh repoint", "MIN_INSTANCES", "FORCE=1", "YES=1"):
        assert text in out.stdout, text


def test_repoint_changes_only_workspace_keys():
    src = (INFRA / "deploy.sh").read_text()
    block = src.split("REPOINT_KEYS=(", 1)[1].split(")", 1)[0].split()
    assert block == ["DATABRICKS_HOST", "SQL_WAREHOUSE_ID", "CATALOG", "DATABRICKS_CLIENT_ID", "PROMOTER_CLIENT_ID",
                     "DEV_PIPELINE_ID", "PROD_PIPELINE_ID", "MLFLOW_EXPERIMENT"]
    assert "--update-env-vars" in src and "--set-env-vars \"^@@^$envs\"" not in src.split("cmd_repoint", 1)[1]


def test_smoke_checks_deep_health_and_skips_empty_history():
    src = (INFRA / "smoke.sh").read_text()
    assert "/health?deep=1" in src
    assert "SKIP replay: History is empty" in src
    assert "FAIL no recorded run to replay" not in src
