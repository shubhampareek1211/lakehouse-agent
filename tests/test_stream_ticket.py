"""Live streams never carry the passcode in the URL: one-time, purpose-bound tickets instead."""
from fastapi.testclient import TestClient

import app as app_mod

RID = "build_1206_190248_04802d"


def _client(monkeypatch):
    seen = []
    monkeypatch.setattr(app_mod, "_check_live", lambda passcode: seen.append(passcode))
    app_mod._tickets.clear()
    return TestClient(app_mod.app), seen


def test_ticket_is_issued_after_the_passcode_check(monkeypatch):
    c, seen = _client(monkeypatch)
    r = c.post("/api/stream-ticket", json={"purpose": f"build:{RID}", "passcode": "pw"})
    assert r.status_code == 200 and r.json()["ticket"] and seen == ["pw"]


def test_streams_refuse_missing_wrong_purpose_and_reused_tickets(monkeypatch):
    c, _ = _client(monkeypatch)
    assert c.get(f"/api/runs/{RID}/build").status_code == 403                       # no ticket
    t = c.post("/api/stream-ticket", json={"purpose": "explore", "passcode": "pw"}).json()["ticket"]
    assert c.get(f"/api/runs/{RID}/build?ticket={t}").status_code == 403            # explore ticket, build stream
    assert c.get(f"/api/explore?q=x&ticket={t}").status_code == 403                 # already consumed above


def test_unknown_purposes_are_rejected(monkeypatch):
    c, _ = _client(monkeypatch)
    assert c.post("/api/stream-ticket", json={"purpose": "build:../../x", "passcode": "pw"}).status_code == 400


def test_pages_link_versioned_assets(monkeypatch):
    c, _ = _client(monkeypatch)
    html = c.get("/").text
    assert f"/static/app.js?v={app_mod.STATIC_V}" in html and "no-cache" in c.get("/").headers["cache-control"]
