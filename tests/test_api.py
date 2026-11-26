"""FastAPI HTTP 层冒烟：首页、健康检查、完整冲突流程、失败重用、冻结端口。"""
from __future__ import annotations

import time

import pytest
from fastapi.testclient import TestClient

from app.main import create_app
from tests.helpers import find_free_ports, make_settings
from tests.test_frozen_port import simulate_unkillable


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


def test_api_clear_card_keeps_frozen_port_and_rejects_targeted_start():
    """清除退出未确认的卡片后：端口仍冻结、指定启动被拒、自动分配跳过。"""
    ports = find_free_ports(4)
    app = create_app(make_settings(ports, stop_grace=0.2, kill_wait=0.3))
    with TestClient(app) as client:
        mgr = app.state.manager
        with simulate_unkillable(mgr):
            created = client.post(
                "/api/instances",
                json={"fail_mode": "hang", "ready_timeout": 0.6, "name": "HTTP冻结份"},
            )
            iid = created.json()["id"]
            rec = _wait(client, iid, {"reap_lost"}, timeout=10)
        port = rec["port"]
        assert port is not None
        rt = mgr._runtime[iid]  # 卡片清除后 _runtime 记录会移除，先取好引用

        state = client.get("/api/state").json()
        frozen = next(p for p in state["ports"] if p["port"] == port)
        assert frozen["state"] == "frozen"

        # 清除卡片
        assert client.delete(f"/api/instances/{iid}").status_code == 200
        state = client.get("/api/state").json()
        assert not any(i["id"] == iid for i in state["instances"])
        frozen = next(p for p in state["ports"] if p["port"] == port)
        assert frozen["state"] == "frozen", frozen
        assert frozen["frozen_owner"] == iid

        # 指定冻结端口启动 -> 409
        bad = client.post("/api/instances", json={"port": port, "name": "指定冻结端口"})
        assert bad.status_code == 409
        assert "冻结" in bad.json()["detail"]
        frozen = next(p for p in client.get("/api/state").json()["ports"] if p["port"] == port)
        assert frozen["state"] == "frozen"

        # 自动分配跳过冻结端口，其余端口照常可用
        auto = client.post("/api/instances", json={"name": "HTTP自动分配份"})
        assert auto.status_code == 201
        ok = _wait(client, auto.json()["id"], {"ready"})
        assert ok["delivered_port"] != port

        # 确认子进程退出（卡片已清除）：后台看护自动归还
        client.portal.call(mgr._cooperative_close_stdin, rt.proc)
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            info = next(p for p in client.get("/api/state").json()["ports"] if p["port"] == port)
            if info["state"] == "free":
                break
            time.sleep(0.1)
        assert info["state"] == "free", info
        assert info["owner_instance"] is None and info["frozen_owner"] is None

        # 归还后可用该端口启动新实例
        good = client.post("/api/instances", json={"port": port, "name": "HTTP归还后重用"})
        assert good.status_code == 201
        good_rec = _wait(client, good.json()["id"], {"ready"})
        assert good_rec["delivered_port"] == port
