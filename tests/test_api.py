"""FastAPI HTTP 层冒烟：首页、健康检查、完整冲突流程、失败重用。"""
from __future__ import annotations

import time

import pytest
from fastapi.testclient import TestClient

from app.main import create_app
from tests.helpers import find_free_ports, make_settings


@pytest.fixture()
def client():
    ports = find_free_ports(6)
    app = create_app(make_settings(ports))
    with TestClient(app) as c:
        yield c


def _wait(client: TestClient, instance_id: str, targets: set[str], timeout: float = 30.0) -> dict:
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        resp = client.get(f"/api/instances/{instance_id}")
        assert resp.status_code == 200
        data = resp.json()
        last = data["state"]
        if data["state"] in targets:
            return data
        time.sleep(0.25)
    raise AssertionError(f"实例未进入 {targets}，最后={last}")


def test_index_and_health_and_state(client: TestClient):
    r = client.get("/api/health")
    assert r.status_code == 200 and r.json()["status"] == "ok"

    home = client.get("/")
    assert home.status_code == 200
    assert "测温终端".encode() in home.content

    state = client.get("/api/state").json()
    assert len(state["settings"]["pool"]) >= 1
    assert isinstance(state["ports"], list) and state["ports"]


def test_api_conflict_demo_and_report_and_stop(client: TestClient):
    state = client.get("/api/state").json()
    first_port = state["settings"]["pool"][0]

    occ = client.post("/api/occupiers", json={"proto": "tcp", "port": first_port})
    assert occ.status_code == 201, occ.text

    created = client.post(
        "/api/instances",
        json={"bind_order": "udp-first", "name": "HTTP冲突演示"},
    )
    assert created.status_code == 201, created.text
    iid = created.json()["id"]

    rec = _wait(client, iid, {"ready"})
    assert rec["delivered_port"] != first_port
    assert rec["attempts"][0]["state"] == "conflict"
    assert rec["verification"]["udp"]["reply_instance"] == iid
    assert rec["verification"]["tcp"]["reply_instance"] == iid

    rep = client.post(f"/api/instances/{iid}/report", json={"temperature_c": 37.2})
    assert rep.status_code == 200 and rep.json()["ok"] is True

    stopped = client.post(f"/api/instances/{iid}/stop")
    assert stopped.status_code == 200
    assert stopped.json()["state"] == "stopped"

    # 释放占用器
    occ_id = occ.json()["id"]
    assert client.delete(f"/api/occupiers/{occ_id}").status_code == 200


def test_api_hang_timeout_then_same_port_reuse(client: TestClient):
    created = client.post(
        "/api/instances",
        json={"fail_mode": "hang", "ready_timeout": 1.0, "name": "HTTP超时份"},
    )
    iid = created.json()["id"]

    # 等端口分配出来
    port = None
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline and port is None:
        port = client.get(f"/api/instances/{iid}").json()["port"]
        time.sleep(0.1)
    assert port is not None

    bad = _wait(client, iid, {"timeout"}, timeout=12)
    assert bad["settled"] is True

    ok = client.post("/api/instances", json={"port": port, "name": "HTTP重用份"})
    assert ok.status_code == 201, ok.text
    good = _wait(client, ok.json()["id"], {"ready"})
    assert good["delivered_port"] == port


def test_api_validation_errors(client: TestClient):
    r = client.post("/api/instances", json={"bind_order": "sideways"})
    assert r.status_code == 422

    r = client.post("/api/occupiers", json={"proto": "tcp", "port": 1})
    assert r.status_code == 409

    r = client.post("/api/instances/does-not-exist/stop")
    assert r.status_code == 404
