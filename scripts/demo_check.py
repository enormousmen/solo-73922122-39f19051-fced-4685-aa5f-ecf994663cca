#!/usr/bin/env python3
"""关键操作实测脚本（收尾验收用）。

两种用法：
  1) 对已经启动的服务：  python scripts/demo_check.py --base-url http://127.0.0.1:8000
  2) 进程内起真实 uvicorn：python scripts/demo_check.py --serve 8099

覆盖：健康检查/首页、单路占用冲突换端口、两路实例号回报、UDP 上报、
并行启动快慢有序、挂起超时回收后同端口重用、崩溃归还、手动停止归还。
"""
from __future__ import annotations

import argparse
import socket
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import httpx

PASS_COUNT = 0
FAIL_COUNT = 0


def check(name: str, condition: bool, detail: str = "") -> None:
    global PASS_COUNT, FAIL_COUNT
    if condition:
        PASS_COUNT += 1
        print(f"  \033[32m[PASS]\033[0m {name}" + (f" — {detail}" if detail else ""))
    else:
        FAIL_COUNT += 1
        print(f"  \033[31m[FAIL]\033[0m {name}" + (f" — {detail}" if detail else ""))


def find_free_ports(n: int, start: int = 43900) -> list[int]:
    ports = []
    p = start
    while p < 64000 and len(ports) < n:
        ok = True
        for stype in (socket.SOCK_STREAM, socket.SOCK_DGRAM):
            s = socket.socket(socket.AF_INET, stype)
            try:
                s.bind(("127.0.0.1", p))
            except OSError:
                ok = False
            finally:
                s.close()
        if ok:
            ports.append(p)
        p += 1
    return ports


def wait_instance(client: httpx.Client, iid: str, targets: set[str], timeout: float = 30.0) -> dict:
    deadline = time.monotonic() + timeout
    last = {}
    while time.monotonic() < deadline:
        last = client.get(f"/api/instances/{iid}").json()
        if last.get("state") in targets:
            return last
        time.sleep(0.2)
    raise AssertionError(f"实例 {iid} 未进入 {targets}: last={last.get('state')} err={last.get('error')}")


def wait_port_free(client: httpx.Client, port: int, timeout: float = 10.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        for p in client.get("/api/state").json()["ports"]:
            if p["port"] == port and not p["owner_instance"] and p["state"] != "frozen":
                return True
        time.sleep(0.2)
    return False


def port_state(client: httpx.Client, port: int) -> dict:
    for p in client.get("/api/state").json()["ports"]:
        if p["port"] == port:
            return p
    raise AssertionError(f"端口 {port} 不在快照中")


def run_checks(base_url: str) -> None:
    print(f"\n=== 对 {base_url} 执行关键操作实测 ===")
    with httpx.Client(base_url=base_url, timeout=30) as client:
        # 0. 健康检查 + 首页
        h = client.get("/api/health").json()
        check("健康检查 /api/health", h.get("status") == "ok", str(h))
        home = client.get("/")
        check("启动页 GET / 返回中文页面", home.status_code == 200 and "测温终端".encode() in home.content)

        state = client.get("/api/state").json()
        pool = state["settings"]["pool"]
        check("端口池可配置且非空", len(pool) >= 3, f"PORT_POOL={state['settings']['pool_spec']} -> {pool}")

        created_ids: list[str] = []
        occ_ids: list[str] = []

        try:
            # 1. 单路占用 TCP -> UDP 先绑 -> TCP 冲突 -> 释放 UDP -> 换端口
            p0 = pool[0]
            occ = client.post("/api/occupiers", json={"proto": "tcp", "port": p0}).json()
            occ_ids.append(occ["id"])
            check("制造 TCP 单路占用", occ["port"] == p0 and occ["protos"] == ["tcp"], f":{p0}")

            rec = client.post(
                "/api/instances",
                json={"port": p0, "bind_order": "udp-first", "name": "巡检-冲突演示"},
            ).json()
            created_ids.append(rec["id"])
            rec = wait_instance(client, rec["id"], {"ready"})
            a0 = rec["attempts"][0]
            check(
                "首端口 TCP 冲突并记录释放 UDP 另一侧",
                a0["state"] == "conflict"
                and a0["conflict"]["path"] == "tcp"
                and a0["conflict"]["released"] == [f"udp:{p0}"],
                f"released={a0['conflict']['released'] if a0.get('conflict') else None}",
            )
            check(
                "冲突后自动另选端口并交付",
                rec["delivered_port"] not in (None, p0) and len(rec["attempts"]) >= 2,
                f"交付端口={rec['delivered_port']}",
            )
            vid = rec["id"]
            check(
                "UDP 实测回报本次实例号",
                rec["verification"]["udp"]["ok"]
                and rec["verification"]["udp"]["reply_instance"] == vid
                and rec["verification"]["udp"]["nonce_match"],
                f"{rec['verification']['udp']['rtt_ms']}ms",
            )
            check(
                "TCP 实测回报本次实例号",
                rec["verification"]["tcp"]["ok"]
                and rec["verification"]["tcp"]["reply_instance"] == vid
                and rec["verification"]["tcp"]["nonce_match"],
                f"{rec['verification']['tcp']['rtt_ms']}ms",
            )

            rep = client.post(f"/api/instances/{vid}/report", json={"temperature_c": 36.8, "message": "巡检"})
            check("UDP 测温上报被接收并 ACK", rep.status_code == 200 and rep.json().get("ok"), str(rep.json())[:160])

            # 2. 并行启动：慢份仍在等，快份先 ready
            slow = client.post("/api/instances", json={"ready_delay": 2.5, "name": "巡检-慢份"}).json()
            created_ids.append(slow["id"])
            time.sleep(0.15)
            f1 = client.post("/api/instances", json={"name": "巡检-快份1"}).json()
            f2 = client.post("/api/instances", json={"name": "巡检-快份2"}).json()
            created_ids += [f1["id"], f2["id"]]
            f1d = wait_instance(client, f1["id"], {"ready"}, timeout=15)
            # 紧接检查慢份尚未交付
            slow_now = client.get(f"/api/instances/{slow['id']}").json()
            check(
                "并行启动：快份先交付时慢份仍在等待",
                f1d["state"] == "ready" and slow_now["state"] != "ready" and slow_now["delivered_port"] is None,
                f"快份={f1d['delivered_port']} 慢份状态={slow_now['state']}",
            )
            slowd = wait_instance(client, slow["id"], {"ready"}, timeout=10)
            f2d = wait_instance(client, f2["id"], {"ready"}, timeout=5)
            ports_used = {f1d["delivered_port"], f2d["delivered_port"], slowd["delivered_port"]}
            check("三份并行实例各拿到不同端口", len(ports_used) == 3, f"ports={sorted(ports_used)}")

            # 3. 挂起超时 -> 确认回收 -> 同端口重用
            # 显式选一个“池内无属主且无外部占用”的端口，避免与冲突演示的占用器互相干扰
            snap = client.get("/api/state").json()
            reuse_port = next(p["port"] for p in snap["ports"] if p["state"] == "free")
            bad = client.post(
                "/api/instances",
                json={"fail_mode": "hang", "ready_timeout": 2, "port": reuse_port, "name": "巡检-超时份"},
            ).json()
            created_ids.append(bad["id"])
            port = None
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline and port is None:
                port = client.get(f"/api/instances/{bad['id']}").json()["port"]
                time.sleep(0.1)
            check("失败份拿到了指定的空闲端口", port == reuse_port, f"port={port}")
            bad = wait_instance(client, bad["id"], {"timeout"}, timeout=12)
            check("挂起份进入超时终态且看护已结算", bad["state"] == "timeout" and bad["settled"], bad.get("error", "")[:120])
            check("超时后端口已归还（无属主）", wait_port_free(client, port), f"port={port}")

            good = client.post("/api/instances", json={"port": port, "name": "巡检-重用份"}).json()
            created_ids.append(good["id"])
            good = wait_instance(client, good["id"], {"ready"}, timeout=20)
            check("同一端口被新实例成功重用并交付", good["delivered_port"] == port and good["verification"]["ok"], f":{port}")

            # 4. 崩溃 -> failed -> 端口归还
            crash = client.post("/api/instances", json={"fail_mode": "crash", "name": "巡检-崩溃份"}).json()
            created_ids.append(crash["id"])
            crash = wait_instance(client, crash["id"], {"failed"}, timeout=12)
            cport = crash["attempts"][0]["port"]
            check("崩溃份报失败且端口归还", crash["state"] == "failed" and wait_port_free(client, cport), f":{cport}")

            # 5. 手动停止 -> 接口返回时端口已归还
            st = client.post(f"/api/instances/{vid}/stop")
            st_data = st.json()
            check("手动停止返回 stopped 且已结算", st.status_code == 200 and st_data["state"] == "stopped" and st_data["settled"])
            check("停止返回时端口已归还", wait_port_free(client, rec["delivered_port"]), f":{rec['delivered_port']}")

            # 6. 延迟退出：清除卡片后冻结仍保持，确认退出后自动归还并重用
            #
            # 只有调度器“确认不了进程退出”时才会冻结。在允许发信号的普通环境里
            # SIGKILL 总能生效，这条路径不会出现；此时如实标注为“本环境未触发”。
            snap = client.get("/api/state").json()
            freeze_port = next((p["port"] for p in snap["ports"] if p["state"] == "free"), None)
            check("存在可用于延迟退出演示的空闲端口", freeze_port is not None, f":{freeze_port}")
            if freeze_port is not None:
                late = client.post(
                    "/api/instances",
                    json={
                        "port": freeze_port,
                        "fail_mode": "hang",
                        "ready_timeout": 1,
                        "exit_delay": 8,
                        "name": "巡检-延迟退出份",
                    },
                ).json()
                created_ids.append(late["id"])
                late = wait_instance(client, late["id"], {"reap_lost", "timeout"}, timeout=20)
                if late["state"] == "reap_lost":
                    info = port_state(client, freeze_port)
                    check(
                        "退出未确认时端口标记为冻结",
                        info["state"] == "frozen" and info["frozen_owner"] == late["id"],
                        f"state={info['state']}",
                    )
                    deleted = client.delete(f"/api/instances/{late['id']}")
                    check("可清除冻结实例卡片", deleted.status_code == 200)
                    created_ids.remove(late["id"])
                    info = port_state(client, freeze_port)
                    check(
                        "清除卡片后端口仍为冻结（不会被当成空闲）",
                        info["state"] == "frozen" and info["frozen_owner"] == late["id"],
                        f"state={info['state']}",
                    )
                    blocked = client.post("/api/instances", json={"port": freeze_port, "name": "巡检-指定冻结端口"})
                    check(
                        "指定冻结端口启动被拒绝(409)",
                        blocked.status_code == 409 and "冻结" in blocked.json().get("detail", ""),
                        f"HTTP {blocked.status_code}",
                    )
                    auto = client.post("/api/instances", json={"name": "巡检-自动分配跳过冻结"})
                    created_ids.append(auto.json()["id"])
                    auto_done = wait_instance(client, auto.json()["id"], {"ready"}, timeout=20)
                    check(
                        "自动分配跳过冻结端口，其他端口照常可用",
                        auto_done["delivered_port"] not in (None, freeze_port),
                        f"auto={auto_done['delivered_port']} frozen={freeze_port}",
                    )
                    check("确认退出前冻结端口仍冻结", port_state(client, freeze_port)["state"] == "frozen")
                    released = wait_port_free(client, freeze_port, timeout=20)
                    check("子进程确认退出后（卡片已清除）冻结端口自动归还", released, f":{freeze_port}")
                    again = client.post("/api/instances", json={"port": freeze_port, "name": "巡检-冻结归还后重用"})
                    check("归还后用同一端口启动被接受", again.status_code == 201, again.text[:120])
                    if again.status_code == 201:
                        created_ids.append(again.json()["id"])
                        again_done = wait_instance(client, again.json()["id"], {"ready"}, timeout=20)
                        check(
                            "归还端口被新实例成功交付",
                            again_done["delivered_port"] == freeze_port and again_done["verification"]["ok"],
                            f":{freeze_port}",
                        )
                else:
                    check(
                        "本环境允许信号，SIGKILL 直接确认退出，未触发冻结路径（跳过冻结用例）",
                        True,
                        f"state={late['state']}",
                    )

        finally:
            # 清理本次创建的所有实例与占用
            for iid in created_ids:
                try:
                    d = client.get(f"/api/instances/{iid}").json()
                    if d.get("state") not in {"stopped", "failed", "timeout", "reap_lost"}:
                        client.post(f"/api/instances/{iid}/stop", timeout=15)
                except Exception:  # noqa: BLE001
                    pass
            for oid in occ_ids:
                try:
                    client.delete(f"/api/occupiers/{oid}")
                except Exception:  # noqa: BLE001
                    pass

    print(f"\n=== 结果：{PASS_COUNT} 通过 / {FAIL_COUNT} 失败 ===")
    if FAIL_COUNT:
        sys.exit(1)


def serve_in_thread(port: int):
    """以与 Docker CMD 相同的导入串 app.main:app 启动真实 uvicorn，返回 (url, shutdown)。"""
    import os

    import uvicorn

    ports = find_free_ports(10)
    # app.main:app 会经 load_settings() 读取该环境变量
    os.environ["PORT_POOL"] = ",".join(map(str, ports))
    os.environ.setdefault("STOP_GRACE", "2")
    config = uvicorn.Config("app.main:app", host="127.0.0.1", port=port, log_level="warning")
    server = uvicorn.Server(config)
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        try:
            with httpx.Client(base_url=f"http://127.0.0.1:{port}", timeout=2) as c:
                if c.get("/api/health").status_code == 200:
                    break
        except httpx.HTTPError:
            time.sleep(0.2)
    else:
        raise RuntimeError("进程内 uvicorn 启动失败")

    def shutdown() -> None:
        server.should_exit = True
        thread.join(timeout=15)

    return f"http://127.0.0.1:{port}", shutdown


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default=None)
    parser.add_argument("--serve", type=int, default=None, help="在进程内启动 uvicorn 的端口")
    args = parser.parse_args()

    if args.serve:
        url, shutdown = serve_in_thread(args.serve)
        print(f"(进程内 uvicorn 已启动: {url}, pool 为自动挑选的空闲段)")
        try:
            run_checks(url)
        finally:
            shutdown()
    else:
        run_checks(args.base_url or "http://127.0.0.1:8000")


if __name__ == "__main__":
    main()
