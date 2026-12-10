"""scripts/bootstrap_workspace.py and the pieces it adds (switch_workspace.py, setup_catalog's catalog and warehouse
steps, setup_pipelines.deploy). Offline: fakes stand in for the workspace; nothing reaches Databricks."""
import re
import stat
import sys
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

SCRIPTS = Path(__file__).resolve().parent.parent / "scripts"
sys.path.insert(0, str(SCRIPTS))

import bootstrap_workspace as bw  # noqa: E402
import setup_catalog  # noqa: E402
import setup_pipelines  # noqa: E402
import switch_workspace as sw  # noqa: E402

CONTRACT = ["env", "catalog", "warehouse", "principals", "schemas", "data", "grants", "pipelines", "baseline",
            "injection", "verify"]


def _args(**kw):
    base = dict(profile="newws", catalog="databrickslearning", download_dir=None, warehouse_id=None, yes=True,
                from_=None, only=None, no_llm=True)
    return SimpleNamespace(**{**base, **kw})


@pytest.fixture
def no_side_effects(monkeypatch):
    """Every step and settings reload explodes if called: proves a code path calls nothing."""
    def boom(*a, **k):
        raise AssertionError("called")
    monkeypatch.setattr(bw, "RUNNERS", {n: boom for n in CONTRACT})
    monkeypatch.setattr(bw, "reload_settings", boom)
    monkeypatch.setattr(bw, "check_target", boom)
    monkeypatch.setattr(sw, "workspace_client", boom)
    monkeypatch.setattr(sw, "profile_host", boom)


@pytest.fixture
def recorder(monkeypatch):
    ran = []
    monkeypatch.setattr(bw, "RUNNERS", {n: (lambda a, n=n: ran.append(n) or f"{n} ok") for n in CONTRACT})
    monkeypatch.setattr(bw, "reload_settings", lambda: None)
    monkeypatch.setattr(bw, "check_target", lambda a: None)
    return ran


def _plan_names(out: str) -> list[str]:
    return re.findall(r"^\s+\d+\. (\w+)", out, re.M)


# --------------------------------------------------------------------------------------------- the plan
def test_plan_order_matches_the_contract():
    assert bw.NAMES == CONTRACT
    assert set(bw.RUNNERS) == set(CONTRACT)


def test_dry_run_prints_the_plan_and_calls_nothing(no_side_effects, capsys):
    assert bw.main(["--profile", "newws"]) == 0
    out = capsys.readouterr().out
    assert _plan_names(out) == CONTRACT
    assert "dry run" in out and "--yes" in out
    assert "(needs --download-dir)" in out


def test_dry_run_with_from_lists_only_the_rest(no_side_effects, capsys):
    assert bw.main(["--profile", "newws", "--from", "grants"]) == 0
    assert _plan_names(capsys.readouterr().out) == ["grants", "pipelines", "baseline", "injection", "verify"]


def test_select_from_and_only():
    assert [s.name for s in bw.select(from_="grants")] == ["grants", "pipelines", "baseline", "injection", "verify"]
    assert [s.name for s in bw.select(only=["verify", "catalog"])] == ["catalog", "verify"]  # plan order kept
    assert [s.name for s in bw.select()] == CONTRACT
    with pytest.raises(SystemExit):
        bw.select(from_="data", only=["verify"])


def test_execute_runs_selected_steps_in_order(recorder, capsys):
    assert bw.main(["--profile", "newws", "--yes", "--from", "pipelines"]) == 0
    assert recorder == ["pipelines", "baseline", "injection", "verify"]
    assert "infra/deploy.sh repoint" in capsys.readouterr().out


def test_failure_stops_and_prints_resume_hint(recorder, monkeypatch, capsys):
    def fail(a):
        raise RuntimeError("warehouse asleep")
    monkeypatch.setitem(bw.RUNNERS, "schemas", fail)
    assert bw.main(["--profile", "newws", "--yes", "--only", "catalog", "--only", "schemas", "--only", "grants"]) == 1
    out = capsys.readouterr().out
    assert recorder == ["catalog"]  # grants never ran
    assert "FAILED: RuntimeError: warehouse asleep" in out and "resume with --from schemas" in out


def test_data_step_needs_a_download_dir_outside_the_repo(recorder, capsys):
    assert bw.main(["--profile", "newws", "--yes", "--only", "data"]) == 1
    assert "--download-dir" in capsys.readouterr().out
    inside = str(bw.ROOT / "data_downloads")
    assert bw.main(["--profile", "newws", "--yes", "--only", "data", "--download-dir", inside]) == 1
    assert "inside the repo" in capsys.readouterr().out
    assert recorder == []


def test_setup_steps_refuse_a_different_workspace(monkeypatch, capsys):
    ran = []
    monkeypatch.setattr(bw, "RUNNERS", {n: (lambda a, n=n: ran.append(n)) for n in CONTRACT})
    monkeypatch.setattr(bw, "reload_settings", lambda: None)
    monkeypatch.setattr(sw, "profile_host", lambda p: "https://new.cloud.databricks.com")
    monkeypatch.setattr(bw.config, "HOST", "https://adb-1.9.azuredatabricks.net")
    monkeypatch.setattr(bw.config, "ADMIN_PROFILE", "lakehouse-admin")
    monkeypatch.setattr(bw.config, "CATALOG", "databrickslearning")
    assert bw.main(["--profile", "newws", "--yes", "--only", "catalog", "--only", "grants"]) == 1
    out = capsys.readouterr().out
    assert ran == [] and "azuredatabricks" in out and "--only env" in out and "resume with --from env" in out


def test_env_step_points_env_at_the_profiles_workspace(tmp_path, monkeypatch):
    repo = tmp_path / "repo"
    repo.mkdir()
    env = repo / ".env"
    env.write_text("DATABRICKS_HOST=https://old\nSQL_WAREHOUSE_ID=old\nCATALOG=databrickslearning\n"
                   "DATABRICKS_CLIENT_ID=a\nDATABRICKS_CLIENT_SECRET=topsecret\n")
    wh = SimpleNamespace(id="wh-new", name="Serverless Starter Warehouse", cluster_size="Small")
    monkeypatch.setattr(sw, "profile_host", lambda p: "https://new.cloud.databricks.com")
    monkeypatch.setattr(sw, "workspace_client",
                        lambda p: SimpleNamespace(warehouses=SimpleNamespace(list=lambda: [wh])))
    monkeypatch.setattr(bw, "ENV_PATH", env)
    monkeypatch.setattr(bw, "reload_settings", lambda: None)
    result = bw.RUNNERS["env"](_args())
    text = env.read_text()
    assert "DATABRICKS_HOST=https://new.cloud.databricks.com" in text and "SQL_WAREHOUSE_ID=wh-new" in text
    assert "ADMIN_PROFILE=newws" in text and "DATABRICKS_CLIENT_SECRET=\n" in text
    assert "wh-new" in result and "topsecret" not in result


# --------------------------------------------------------------------------------------------- switch_workspace
def _env_text(host="https://old.azuredatabricks.net"):
    return (f"# Databricks\nDATABRICKS_HOST={host}\nSQL_WAREHOUSE_ID=oldwh\nCATALOG=databrickslearning\n"
            "DATABRICKS_CLIENT_ID=agent-old\nDATABRICKS_CLIENT_SECRET=s3cr3t-agent\nPROMOTER_CLIENT_ID=prom-old\n"
            "PROMOTER_CLIENT_SECRET=s3cr3t-prom\nDEV_PIPELINE_ID=dev-old\nPROD_PIPELINE_ID=prod-old\n"
            "ADMIN_PROFILE=lakehouse-admin\nMCP_TOKEN=keepme\nMAX_LIVE_RUNS_PER_DAY=30\n")


WH = SimpleNamespace(id="newwh", name="Serverless Starter Warehouse", cluster_size="Small")
NOW = datetime(2026, 12, 10, 23, 0, 0, tzinfo=timezone.utc)


def test_switch_backs_up_outside_the_repo_and_blanks_old_ids(tmp_path):
    repo = tmp_path / "repo"
    repo.mkdir()
    env = repo / ".env"
    original = _env_text()
    env.write_text(original)
    lines = []
    r = sw.switch(profile="newws", host="https://new.cloud.databricks.com/", warehouse=WH,
                  catalog="databrickslearning", env_path=env, now=NOW, out=lines.append)
    backup = tmp_path / "lakehouse-env-20261210T230000Z.bak"
    assert r["backup"] == backup and backup.read_text() == original
    assert repo not in backup.parents
    assert stat.S_IMODE(backup.stat().st_mode) == 0o600
    vals = sw.read_env(env.read_text())
    assert vals["DATABRICKS_HOST"] == "https://new.cloud.databricks.com"
    assert vals["SQL_WAREHOUSE_ID"] == "newwh" and vals["ADMIN_PROFILE"] == "newws"
    for k in sw.WORKSPACE_KEYS:
        assert vals[k] == ""
    assert vals["MCP_TOKEN"] == "keepme" and vals["MAX_LIVE_RUNS_PER_DAY"] == "30"  # untouched
    assert env.read_text().startswith("# Databricks\n")
    printed = "\n".join(lines)
    assert "s3cr3t" not in printed and "keepme" not in printed


def test_switch_on_the_same_host_keeps_working_ids(tmp_path):
    repo = tmp_path / "repo"
    repo.mkdir()
    env = repo / ".env"
    env.write_text(_env_text(host="https://new.cloud.databricks.com").replace("oldwh", "newwh")
                   .replace("lakehouse-admin", "newws"))
    r = sw.switch(profile="newws", host="https://NEW.cloud.databricks.com", warehouse=WH,
                  catalog="databrickslearning", env_path=env, now=NOW, out=lambda *_: None)
    assert not r["host_changed"] and r["blanked"] == [] and r["backup"] is None  # nothing to change, no backup
    assert sw.read_env(env.read_text())["DATABRICKS_CLIENT_SECRET"] == "s3cr3t-agent"
    assert list(tmp_path.glob("lakehouse-env-*.bak")) == []


def test_switch_dry_run_writes_nothing(tmp_path):
    repo = tmp_path / "repo"
    repo.mkdir()
    env = repo / ".env"
    env.write_text(_env_text())
    r = sw.switch(profile="newws", host="https://new", warehouse=WH, catalog=None, env_path=env, write=False,
                  out=lambda *_: None)
    assert r["host_changed"] and env.read_text() == _env_text() and r["backup"] is None
    assert "CATALOG" not in r["updates"]  # no --catalog: keep .env's


def test_profile_host_reads_the_cli_config(tmp_path):
    cfg = tmp_path / ".databrickscfg"
    cfg.write_text("[DEFAULT]\n\n[old]\nhost = https://adb-1.9.azuredatabricks.net\n\n"
                   "[newws]\nhost         = https://dbc-123.cloud.databricks.com/\nauth_type = databricks-cli\n")
    assert sw.profile_host("newws", cfg) == "https://dbc-123.cloud.databricks.com"
    with pytest.raises(SystemExit, match="databricks auth login"):
        sw.profile_host("missing", cfg)


def test_pick_warehouse():
    a = SimpleNamespace(id="a", name="Serverless Starter Warehouse")
    b = SimpleNamespace(id="b", name="lakehouse-agent-wh")
    c = SimpleNamespace(id="c", name="other")
    assert sw.pick_warehouse([a]) is a
    assert sw.pick_warehouse([a, b]) is b
    assert sw.pick_warehouse([a, c], "c") is c
    with pytest.raises(SystemExit, match="--warehouse-id"):
        sw.pick_warehouse([a, c])
    with pytest.raises(SystemExit, match="no SQL warehouse"):
        sw.pick_warehouse([])


# --------------------------------------------------------------------------------------------- catalog, warehouse
class FakeCatalogs:
    def __init__(self, exists: bool):
        self.exists = exists

    def get(self, name):
        if not self.exists:
            raise RuntimeError("CATALOG_DOES_NOT_EXIST")
        return SimpleNamespace(name=name)


def test_catalog_step_creates_the_catalog_when_missing(monkeypatch):
    sent = []
    monkeypatch.setattr(setup_catalog, "run_sql", lambda w, s, quiet=False: sent.append(s) or [])
    assert setup_catalog.create_catalog(SimpleNamespace(catalogs=FakeCatalogs(False)), "databrickslearning") == "created"
    assert len(sent) == 1 and sent[0].startswith("CREATE CATALOG IF NOT EXISTS databrickslearning")
    sent.clear()
    assert setup_catalog.create_catalog(SimpleNamespace(catalogs=FakeCatalogs(True)), "databrickslearning") == "exists"
    assert sent == []


def test_catalog_step_suggests_the_default_catalog_when_creation_is_refused(monkeypatch):
    def refuse(w, s, quiet=False):
        raise RuntimeError("PERMISSION_DENIED: User does not have CREATE CATALOG on Metastore")
    monkeypatch.setattr(setup_catalog, "run_sql", refuse)
    with pytest.raises(SystemExit, match="--catalog workspace"):
        setup_catalog.create_catalog(SimpleNamespace(catalogs=FakeCatalogs(False)), "databrickslearning")


class FakeWarehouses:
    def __init__(self, wh):
        self.wh, self.edits = wh, []

    def get(self, wid):
        return self.wh

    def edit(self, wid, **kw):
        self.edits.append((wid, kw))


def _wh(**kw):
    base = dict(name="Serverless Starter Warehouse", cluster_size="Small", auto_stop_mins=10, min_num_clusters=1,
                max_num_clusters=2, enable_serverless_compute=True, spot_instance_policy="COST_OPTIMIZED",
                channel=SimpleNamespace(name="CHANNEL_NAME_CURRENT"), tags=SimpleNamespace(custom_tags=[]),
                enable_photon=True, instance_profile_arn=None)
    return SimpleNamespace(**{**base, **kw})


def test_warehouse_step_resizes_and_passes_existing_fields_through():
    from databricks.sdk.service.sql import EditWarehouseRequestWarehouseType
    wh = _wh()
    fake = FakeWarehouses(wh)
    assert setup_catalog.configure_warehouse(SimpleNamespace(warehouses=fake), "wh1") == "resized"
    (wid, kw), = fake.edits
    assert wid == "wh1"
    assert kw["cluster_size"] == "2X-Small" and kw["auto_stop_mins"] == 5
    assert kw["min_num_clusters"] == 1 and kw["max_num_clusters"] == 1
    assert kw["enable_serverless_compute"] is True and kw["warehouse_type"] == EditWarehouseRequestWarehouseType.PRO
    # warehouses.edit resets omitted fields: the existing ones must be sent back unchanged
    assert kw["name"] == wh.name and kw["channel"] is wh.channel and kw["tags"] is wh.tags
    assert kw["spot_instance_policy"] == "COST_OPTIMIZED" and kw["enable_photon"] is True
    assert "instance_profile_arn" not in kw  # None values are not sent


def test_warehouse_step_leaves_a_right_sized_warehouse_alone():
    fake = FakeWarehouses(_wh(cluster_size="2X-Small", auto_stop_mins=5, max_num_clusters=1))
    assert setup_catalog.configure_warehouse(SimpleNamespace(warehouses=fake), "wh1") == "unchanged"
    assert fake.edits == []


# --------------------------------------------------------------------------------------------- setup_pipelines.deploy
def _fake_pipelines(monkeypatch, dev_ok=True):
    calls = []
    monkeypatch.setattr(setup_pipelines, "load_zones", lambda w: calls.append("zones"))
    monkeypatch.setattr(setup_pipelines, "remove_stale", lambda w, s: None)
    monkeypatch.setattr(setup_pipelines, "upload", lambda w, s: None)
    monkeypatch.setattr(setup_pipelines, "ensure_pipeline", lambda w, kind, s: f"{kind}-id")
    monkeypatch.setattr(setup_pipelines, "set_permissions", lambda w, ids: calls.append("perms"))
    monkeypatch.setattr(setup_pipelines, "run_once", lambda w, kind, pid: kind != "dev" or dev_ok)
    monkeypatch.setattr(setup_pipelines, "report", lambda w, kind: calls.append(f"report:{kind}"))
    monkeypatch.setattr(setup_pipelines, "record_baseline", lambda: calls.append("baseline") or ["t: 1 rows"])
    return calls


def test_deploy_runs_both_pipelines_then_records_the_baseline(monkeypatch):
    calls = _fake_pipelines(monkeypatch)
    ids, completed = setup_pipelines.deploy(object(), run=True)
    assert ids == {"prod": "prod-id", "dev": "dev-id"} and completed == {"prod": True, "dev": True}
    assert calls == ["zones", "perms", "report:prod", "report:dev", "baseline"]


def test_deploy_skips_the_baseline_when_asked_or_when_dev_failed(monkeypatch):
    calls = _fake_pipelines(monkeypatch)
    setup_pipelines.deploy(object(), run=True, baseline=False)
    assert "baseline" not in calls
    calls = _fake_pipelines(monkeypatch, dev_ok=False)
    _, completed = setup_pipelines.deploy(object(), run=True)
    assert completed["dev"] is False and "baseline" not in calls


def test_deploy_without_run_only_creates(monkeypatch):
    calls = _fake_pipelines(monkeypatch)
    ids, completed = setup_pipelines.deploy(object(), only="dev")
    assert ids == {"dev": "dev-id"} and completed == {} and calls == ["zones", "perms"]


def test_pipelines_step_fails_when_a_run_did_not_complete(monkeypatch):
    fake = SimpleNamespace(deploy=lambda w, run, baseline: ({"prod": "p", "dev": "d"}, {"prod": True, "dev": False}))
    monkeypatch.setattr(bw, "_mod", lambda name: fake)
    monkeypatch.setattr(bw, "admin_client", lambda: object())
    monkeypatch.setattr(bw, "reload_settings", lambda: None)
    with pytest.raises(RuntimeError, match="dev"):
        bw.RUNNERS["pipelines"](_args())
