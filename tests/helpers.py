"""测试辅助：找空闲端口、构造测试用 Settings/Manager、等待状态。"""
from __future__ import annotations

import asyncio
import contextlib
import os
import socket
import time
from collections.abc import AsyncIterator

from app.config import Settings
from app.manager import InstanceManager


def port_is_free(port: int, host: str = "127.0.0.1") -> bool:
    for stype in (socket.SOCK_STREAM, socket.SOCK_DGRAM):
        sock = socket.socket(socket.AF_INET, stype)
        try:
            sock.bind((host, port))
        except OSError:
            return False
        finally:
            sock.close()
    return True


def find_free_ports(n: int, start: int = 43210) -> list[int]:
    found: list[int] = []
    candidate = start + (os.getpid() % 200)
    while candidate < 64000 and len(found) < n:
        if port_is_free(candidate):
            found.append(candidate)
        candidate += 1
    if len(found) < n:
        raise RuntimeError(f"找不到 {n} 个空闲端口")
    return found


def make_settings(ports: list[int], **overrides) -> Settings:
    defaults = dict(
        pool_spec=",".join(map(str, ports)),
        ready_timeout=4.0,
        verify_timeout=5.0,
        stop_grace=2.0,
    )
    defaults.update(overrides)
    return Settings(**defaults)


@contextlib.asynccontextmanager
async def manager_ctx(n: int = 8, **overrides) -> AsyncIterator[InstanceManager]:
    ports = find_free_ports(n)
    manager = InstanceManager(make_settings(ports, **overrides))
    try:
        yield manager
    finally:
        await manager.aclose()


async def wait_state(manager: InstanceManager, instance_id: str, states, timeout: float = 25.0):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        rec = manager.instances[instance_id]
        last = rec.state
        if rec.state in states:
            return rec
        await asyncio.sleep(0.1)
    raise AssertionError(
        f"实例 {instance_id} 在 {timeout}s 内未进入 {states}，最后状态={last}；"
        f"错误={manager.instances[instance_id].error}"
    )


def pid_is_gone(pid: int, timeout: float = 3.0) -> bool:
    """子进程已被 waitpid 回收后 /proc/<pid> 应消失。"""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if not os.path.exists(f"/proc/{pid}"):
            return True
        time.sleep(0.1)
    return not os.path.exists(f"/proc/{pid}")
