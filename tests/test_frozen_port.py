"""回归：接收器退出未确认时端口必须保持冻结，与实例卡片是否被清除无关。

覆盖需求：
  * 清除卡片后端口仍显示冻结，不能指定该端口启动，自动分配跳过它；
  * 卡片清除后确认子进程退出，端口仍自动归还；
  * 旧实例重复回收不得释放已分给新实例的端口。

测试不依赖沙箱是否允许发信号：用 `simulate_unkillable()` 临时让回收手段失效，
从而确定性地进入“退出未确认”分支；随后关闭子进程 stdin 模拟“进程稍后自行退出”。
"""
from __future__ import annotations

import asyncio
import contextlib
import time

from app.port_pool import PortPool, PortPoolError
from tests.helpers import manager_ctx, wait_state


def run(coro):
    return asyncio.run(coro)


def _port_info(mgr, port: int) -> dict:
    return next(p for p in mgr.port_snapshot() if p["port"] == port)


async def _wait_until(predicate, timeout: float = 12.0, interval: float = 0.1) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        await asyncio.sleep(interval)
    return predicate()


@contextlib.contextmanager
def simulate_unkillable(mgr):
    """回收手段（stdin 协作关闭 / SIGTERM / SIGKILL）全部失效，强制进入”退出未确认”。"""
    original_request_exit = mgr._request_exit
    original_try_signal = mgr._try_signal
    state = {"blocked": True}

    async def request_exit(rt):
        if state["blocked"]:
            return
        await original_request_exit(rt)

    def try_signal(proc, send, name):
        if state["blocked"]:
            return False
        return original_try_signal(proc, send, name)

    mgr._request_exit = request_exit  # type: ignore[method-assign]
    mgr._try_signal = try_signal  # type: ignore[method-assign]
    try:
        yield state
    finally:
        state["blocked"] = False
        mgr._request_exit = original_request_exit  # type: ignore[method-assign]
        mgr._try_signal = original_try_signal  # type: ignore[method-assign]


async def _make_reap_lost(mgr, name: str):
    with simulate_unkillable(mgr):
        rec = await mgr.start_instance(fail_mode="hang", ready_timeout=0.6, name=name)
        rec = await wait_state(mgr, rec.id, {"reap_lost"}, timeout=10)
    assert rec.port is not None
    return rec


def test_frozen_port_survives_card_removal_and_late_exit_returns_it():
    async def scenario():
        async with manager_ctx(n=4, stop_grace=0.2, kill_wait=0.3) as mgr:
            rec = await _make_reap_lost(mgr, "退出未确认份")
            port = rec.port
            rt = mgr._runtime[rec.id]
            assert mgr.pool.frozen_of(port) == rec.id
            assert _port_info(mgr, port)["state"] == "frozen"

            # 清除卡片：只删展示记录，端口仍必须显示冻结
            await mgr.remove_instance(rec.id)
            assert rec.id not in mgr.instances
            info = _port_info(mgr, port)
            assert info["state"] == "frozen", info
            assert info["frozen_owner"] == rec.id

            # 指定该端口启动 -> 被端口池拒绝，端口不归还、继续冻结
            blocked = await mgr.start_instance(port=port, name="指定冻结端口")
            blocked = await wait_state(mgr, blocked.id, {"failed"}, timeout=5)
            assert "冻结" in (blocked.error or "")
            assert mgr.pool.owner_of(port) == rec.id
            assert _port_info(mgr, port)["state"] == "frozen"
            await mgr.remove_instance(blocked.id)

            # 自动分配：必须跳过冻结端口，其余端口照常可用
            auto = await mgr.start_instance(name="自动分配份")
            auto = await wait_state(mgr, auto.id, {"ready"}, timeout=20)
            assert auto.delivered_port is not None
            assert auto.delivered_port != port
            assert _port_info(mgr, port)["state"] == "frozen"

            # 确认子进程退出（接收器收到 stdin 关闭后自行退出）：卡片已清除，
            # 后台看护仍必须自动归还端口
            await mgr._cooperative_close_stdin(rt.proc)
            ok = await _wait_until(lambda: mgr.pool.frozen_of(port) is None, timeout=15)
            assert ok, "延迟退出后冻结端口未被自动归还"
            assert mgr.pool.owner_of(port) is None
            info = _port_info(mgr, port)
            assert info["state"] == "free", info
            assert info["frozen_owner"] is None

            # 归还后可再次分配并成功交付
            reused = await mgr.start_instance(port=port, name="归还后重用份")
            reused = await wait_state(mgr, reused.id, {"ready"}, timeout=20)
            assert reused.delivered_port == port

    run(scenario())


def test_stale_instance_reap_never_releases_port_given_to_new_instance():
    async def scenario():
        async with manager_ctx(n=3, stop_grace=0.2, kill_wait=0.3) as mgr:
            old = await _make_reap_lost(mgr, "旧实例")
            port = old.port
            rt = mgr._runtime[old.id]
            await mgr._cooperative_close_stdin(rt.proc)
            assert await _wait_until(lambda: mgr.pool.frozen_of(port) is None, timeout=10)

            new = await mgr.start_instance(port=port, name="新实例")
            new = await wait_state(mgr, new.id, {"ready"}, timeout=20)
            assert mgr.pool.owner_of(port) == new.id

            # 旧实例迟到的回收（重复调用）不得释放新实例的端口
            mgr._release_frozen(old, port, 0)
            assert mgr.pool.owner_of(port) == new.id
            assert mgr.pool.release(port, old.id) is False
            assert mgr.pool.owner_of(port) == new.id
            assert _port_info(mgr, port)["state"] == "delivered"

            # 旧卡片清除也不影响新实例端口
            await mgr.remove_instance(old.id)
            assert mgr.pool.owner_of(port) == new.id

    run(scenario())


def test_port_pool_freeze_semantics():
    pool = PortPool([51001, 51002, 51003])
    assert pool.allocate("a", preferred=51001) == 51001
    assert pool.freeze(51001, "a") is True
    assert pool.frozen_of(51001) == "a"
    # 冻结端口不能自动分配
    assert pool.allocate("b") == 51002
    # 不能把别人名下的端口冻结
    assert pool.freeze(51002, "a") is False
    # 不能指定冻结端口
    try:
        pool.allocate("c", preferred=51001)
    except PortPoolError as exc:
        assert "冻结" in str(exc)
    else:  # pragma: no cover
        raise AssertionError("冻结端口不应被分配")
    # 卡片清除/属主记录被清后，原属主仍能解冻归还
    assert pool.release(51001, "a") is True
    assert pool.frozen_of(51001) is None
    assert pool.owner_of(51001) is None
    # 新属主拿到后，旧属主重复释放无效
    assert pool.allocate("d", preferred=51001) == 51001
    assert pool.release(51001, "a") is False
    assert pool.owner_of(51001) == "d"
