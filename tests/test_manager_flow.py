"""调度器端到端流程：交付、冲突换端口、并行快慢、超时/崩溃回收重用、手动停止。"""
from __future__ import annotations

import asyncio

from tests.helpers import manager_ctx, pid_is_gone, wait_state


def run(coro):
    return asyncio.run(coro)


def test_happy_start_delivers_port_after_both_probes():
    async def scenario():
        async with manager_ctx() as mgr:
            rec = await mgr.start_instance(name="正常份")
            rec = await wait_state(mgr, rec.id, {"ready"}, timeout=20)

            assert rec.delivered_port is not None
            assert rec.delivered_port in mgr.pool.ports
            assert mgr.pool.owner_of(rec.delivered_port) == rec.id
            v = rec.verification
            assert v["ok"] is True
            assert v["udp"]["ok"] and v["tcp"]["ok"]
            # 两路实测回报的都是本次实例号
            assert v["udp"]["reply_instance"] == rec.id
            assert v["tcp"]["reply_instance"] == rec.id
            assert pid_is_gone(rec.pid) is False  # 运行中，进程还在

            report = await mgr.send_report(rec.id, "联调测试", 36.9)
            assert report["ok"], report
            await asyncio.sleep(0.3)
            assert len(rec.reports) >= 1

    run(scenario())


def test_single_path_conflict_releases_and_chooses_another_port():
    async def scenario():
        async with manager_ctx() as mgr:
            first_port = mgr.pool.ports[0]
            mgr.occupy("tcp", first_port)  # 外部只占 TCP

            rec = await mgr.start_instance(bind_order="udp-first", name="冲突演示")
            rec = await wait_state(mgr, rec.id, {"ready"}, timeout=25)

            assert rec.delivered_port != first_port
            assert rec.delivered_port in mgr.pool.ports[1:]
            assert len(rec.attempts) >= 2
            first = rec.attempts[0]
            assert first.port == first_port
            assert first.state == "conflict"
            assert first.conflict["path"] == "tcp"
            assert first.conflict["released"] == [f"udp:{first_port}"]
            assert rec.attempts[-1].state == "delivered"
            # 占用器仍在（外部程序没被误杀）
            assert any(o.port == first_port and "tcp" in o.protos for o in mgr.occupiers.values())

            await mgr.stop_instance(rec.id)
            assert mgr.pool.owner_of(rec.delivered_port) is None

    run(scenario())


def test_parallel_slow_and_fast_fast_delivers_first():
    async def scenario():
        async with manager_ctx() as mgr:
            slow = await mgr.start_instance(ready_delay=2.5, name="慢启动")
            await asyncio.sleep(0.15)
            fast1 = await mgr.start_instance(name="快份1")
            fast2 = await mgr.start_instance(name="快份2")

            fast1 = await wait_state(mgr, fast1.id, {"ready"}, timeout=15)
            fast2 = await wait_state(mgr, fast2.id, {"ready"}, timeout=5)

            # 快份交付时，慢份仍在等待，没有被并行启动阻塞
            assert slow.state in {"starting", "waiting_ready", "verifying"}
            assert slow.delivered_port is None

            slow = await wait_state(mgr, slow.id, {"ready"}, timeout=10)
            ports = {fast1.delivered_port, fast2.delivered_port, slow.delivered_port}
            assert len(ports) == 3  # 三份各占各的端口

    run(scenario())


def test_hang_timeout_reaps_subprocess_and_port_is_reusable():
    async def scenario():
        async with manager_ctx() as mgr:
            bad = await mgr.start_instance(fail_mode="hang", ready_timeout=1.2, name="挂起份")
            # 先拿到预留端口
            deadline = asyncio.get_running_loop().time() + 3
            while bad.port is None and asyncio.get_running_loop().time() < deadline:
                await asyncio.sleep(0.05)
            port = bad.port
            assert port is not None

            bad = await wait_state(mgr, bad.id, {"timeout"}, timeout=12)
            assert bad.settled_event.is_set()
            # 确认子进程退出后端口才归还
            assert pid_is_gone(bad.pid)
            assert mgr.pool.owner_of(port) is None

            # 失败后重用：同一端口起一份好的
            good = await mgr.start_instance(port=port, name="重用成功份")
            good = await wait_state(mgr, good.id, {"ready"}, timeout=20)
            assert good.delivered_port == port
            assert good.verification["ok"]

    run(scenario())


def test_crash_releases_port():
    async def scenario():
        async with manager_ctx() as mgr:
            rec = await mgr.start_instance(fail_mode="crash", name="崩溃份")
            rec = await wait_state(mgr, rec.id, {"failed"}, timeout=12)
            port = rec.attempts[0].port
            assert rec.settled_event.is_set()
            assert pid_is_gone(rec.pid)
            assert mgr.pool.owner_of(port) is None
            assert "崩溃" in rec.error or "code=3" in rec.error

    run(scenario())


def test_manual_stop_confirms_exit_then_returns_port():
    async def scenario():
        async with manager_ctx() as mgr:
            rec = await mgr.start_instance(name="待停止")
            rec = await wait_state(mgr, rec.id, {"ready"}, timeout=20)
            port = rec.delivered_port

            rec = await mgr.stop_instance(rec.id)
            assert rec.state == "stopped"
            assert rec.settled_event.is_set()
            assert pid_is_gone(rec.pid)
            # stop 返回时端口必须已经归还
            assert mgr.pool.owner_of(port) is None

            # 同端口可立即再分配并启动成功
            again = await mgr.start_instance(port=port, name="停止后重用")
            again = await wait_state(mgr, again.id, {"ready"}, timeout=20)
            assert again.delivered_port == port

    run(scenario())
