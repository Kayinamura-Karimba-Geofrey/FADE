"""Tests for the ml.serve package (Phase 0: healthz endpoint only)."""

import pytest
from fastapi.testclient import TestClient

from ml.serve import app as service
from ml.serve.app import app

client = TestClient(app)


def test_healthz_returns_ok() -> None:
    response = client.get("/healthz")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_metrics_exposes_prometheus_families() -> None:
    client.get("/healthz")  # populate the request counter first
    response = client.get("/metrics")
    assert response.status_code == 200
    body = response.text
    assert "fade_ml_scorer_requests_total" in body
    assert "process_cpu_seconds_total" in body


@pytest.fixture
def reloads(monkeypatch, tmp_path):
    """A model root with one version; records which paths get loaded."""
    (tmp_path / "models" / "v1").mkdir(parents=True)
    (tmp_path / "outside").mkdir()
    loaded = []
    monkeypatch.setattr(service, "MODEL_ROOT", tmp_path / "models")
    monkeypatch.setattr(service, "_model", None)
    monkeypatch.setattr(service, "load_model", lambda path: loaded.append(path) or object())
    monkeypatch.setenv("SCORER_ADMIN_TOKEN", "secret")
    return loaded


AUTH = {"Authorization": "Bearer secret"}


def test_reload_requires_admin_token(reloads, monkeypatch) -> None:
    body = {"model_dir": "v1"}
    assert client.post("/admin/reload", json=body).status_code == 401
    wrong = {"Authorization": "Bearer nope"}
    assert client.post("/admin/reload", json=body, headers=wrong).status_code == 401
    monkeypatch.delenv("SCORER_ADMIN_TOKEN")
    assert client.post("/admin/reload", json=body, headers=AUTH).status_code == 403
    assert reloads == []


def test_reload_accepts_versions_under_model_root(reloads) -> None:
    for ref in ("v1", str(service.MODEL_ROOT / "v1")):
        response = client.post("/admin/reload", json={"model_dir": ref}, headers=AUTH)
        assert response.status_code == 200
    assert reloads == [service.MODEL_ROOT / "v1"] * 2


@pytest.mark.parametrize("ref", ["../outside", "..", ".", "/etc", "v1/../../outside"])
def test_model_references_cannot_leave_model_root(reloads, ref) -> None:
    response = client.post("/admin/reload", json={"model_dir": ref}, headers=AUTH)
    assert response.status_code == 422
    batch = {"items": [{"model_version": ref, "features": {}}]}
    assert client.post("/score/batch", json=batch).status_code == 422
    assert reloads == []
