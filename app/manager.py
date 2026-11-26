"""实例调度器：端口池分配、子进程生命周期、两路实测、冲突换端口与回收确认。"""
from __future__ import annotations

import asyncio
import json
import os
import socket
import time
import uuid
from collections import deque
from dataclasses import dataclass, field
from typing import Any

from .config import Settings
from .port_pool import PortPool, PortPoolError
from .probes import send_udp_report, verify_both_paths
from .receiver import EXIT_CONFLICT

# 终态：子进程已回收（或确认无法回收而冻结端口）、调度看护已结束
TERMINAL_STATES = {"stopped", "failed", "timeout", "reap_lost"}


class OccupierError(RuntimeError):
    pass


@dataclass
class Attempt:
    port: int
    bind_order: str
    started_at: float = field(default_factory=time.time)
    state: str = "trying"  # trying | conflict | crashed | readiness_timeout | delivered | verify_failed | stopped
    exit_code: int | None = None
    ready_at: float | None = None
    conflict: dict[str, Any] | None = None
    verification: dict[str, Any] | None = None
    error: str | None = None
    events: list[dict[str, Any]] = field(default_factory=list)
    stderr_tail: deque[str] = field(default_factory=lambda: deque(maxlen=15))
    finished_at: float | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "port": self.port,
            "bind_order": self.bind_order,
            "started_at": self.started_at,
            "state": self.state,
            "exit_code": self.exit_code,
            "ready_at": self.ready_at,
            "conflict": self.conflict,
            "verification": self.verification,
            "error": self.error,
            "events": self.events[-30:],
            "stderr_tail": list(self.stderr_tail),
            "finished_at": self.finished_at,
        }


@dataclass
class Instance:
    id: str
    seq: int
    name: str
    bind_order: str
    created_at: float
    requested_port: int | None
    ready_timeout: float
    ready_delay: float
    fail_mode: str | None
    exit_delay: float = 0.0
    state: str = "starting"
    port: int | None = None
    delivered_port: int | None = None
    pid: int | None = None
    attempts: list[Attempt] = field(default_factory=list)
    verification: dict[str, Any] | None = None
    reports: deque[dict[str, Any]] = field(default_factory=lambda: deque(maxlen=50))
    events: deque[dict[str, Any]] = field(default_factory=lambda: deque(maxlen=120))
    error: str | None = None
    stop_requested: bool = False
    settled_event: asyncio.Event = field(default_factory=asyncio.Event)
    finished_at: float | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "seq": self.seq,
            "name": self.name,
            "state": self.state,
            "bind_order": self.bind_order,
            "created_at": self.created_at,
            "requested_port": self.requested_port,
            "ready_timeout": self.ready_timeout,
            "ready_delay": self.ready_delay,
            "exit_delay": self.exit_delay,
            "fail_mode": self.fail_mode,
            "port": self.port,
            "delivered_port": self.delivered_port,
            "pid": self.pid,
            "attempts": [a.to_dict() for a in self.attempts],
            "verification": self.verification,
            "reports": list(self.reports),
            "events": list(self.events),
            "error": self.error,
            "stop_requested": self.stop_requested,
            "settled": self.settled_event.is_set(),
            "finished_at": self.finished_at,
        }


@dataclass
class Occupier:
    id: str
    port: int
    protos: list[str]
    sockets: list[socket.socket]
    created_at: float = field(default_factory=time.time)

    def close(self) -> None:
        for sock in self.sockets:
            try:
                sock.close()
            except OSError:
                pass

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "port": self.port,
            "protos": self.protos,
            "created_at": self.created_at,
        }


@dataclass
class _ProcRuntime:
    proc: asyncio.subprocess.Process
    exit_task: asyncio.Task
    stdout_task: asyncio.Task
    stderr_task: asyncio.Task
    ready_event: asyncio.Event


class InstanceManager:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.pool = PortPool(settings.pool_ports)
        self.instances: dict[str, Instance] = {}
        self.occupiers: dict[str, Occupier] = {}
        self.events: deque[dict[str, Any]] = deque(maxlen=400)
        self._runtime: dict[str, _ProcRuntime] = {}
        self._tasks: set[asyncio.Task] = set()
        # 退出未确认而冻结端口后，看护“进程最终退出 -> 自动归还”的后台任务。
        # 该任务独立于实例卡片存在，卡片被清除也照常回收。
        self._reap_watches: dict[str, asyncio.Task] = {}
        self._seq = 0
        self._occ_seq = 0

    # ---------------------------------------------------------------- events
    def emit(self, level: str, message: str, instance_id: str | None = None, **extra: Any) -> dict[str, Any]:
        event = {
            "ts": round(time.time(), 3),
            "level": level,
            "message": message,
            "instance_id": instance_id,
            **extra,
        }
        self.events.append(event)
        return event

    def _instance_event(self, rec: Instance, level: str, message: str, **extra: Any) -> None:
        evt = {"ts": round(time.time(), 3), "level": level, "message": message, **extra}
        rec.events.append(evt)

    # ------------------------------------------------------------------ start
    async def start_instance(
        self,
        *,
        port: int | None = None,
        bind_order: str = "udp-first",
        ready_delay: float = 0.0,
        fail_mode: str | None = None,
        ready_timeout: float | None = None,
        exit_delay: float = 0.0,
        name: str | None = None,
    ) -> Instance:
        self._seq += 1
        instance_id = "inst-" + uuid.uuid4().hex[:8]
        timeout = float(ready_timeout if ready_timeout is not None else self.settings.ready_timeout)
        timeout = min(max(timeout, 0.5), 60.0)
        delay = min(max(float(ready_delay or 0.0), 0.0), 30.0)
        late_exit = min(max(float(exit_delay or 0.0), 0.0), 30.0)
        rec = Instance(
            id=instance_id,
            seq=self._seq,
            name=name or f"环境 #{self._seq}",
            bind_order=bind_order,
            created_at=time.time(),
            requested_port=port,
            ready_timeout=timeout,
            ready_delay=delay,
            fail_mode=fail_mode,
            exit_delay=late_exit,
        )
        self.instances[instance_id] = rec
        self.emit(
            "info",
            f"{rec.name}（{instance_id}）已创建，开始从端口池选择端口",
            instance_id,
        )
        task = asyncio.create_task(self._run_instance(rec))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return rec

    def _build_command(self, rec: Instance, port: int) -> list[str]:
        cmd = [
            self.settings.python_executable,
            "-u",
            str(self.settings.receiver_script),
            "--host",
            self.settings.bind_host,
            "--port",
            str(port),
            "--instance",
            rec.id,
            "--bind-order",
            rec.bind_order,
        ]
        if rec.ready_delay > 0:
            cmd += ["--ready-delay", str(rec.ready_delay)]
        if rec.exit_delay > 0:
            cmd += ["--exit-delay", str(rec.exit_delay)]
        if rec.fail_mode == "crash":
            cmd += ["--crash"]
        elif rec.fail_mode == "hang":
            cmd += ["--hang"]
        return cmd

    async def _run_instance(self, rec: Instance) -> None:
        tried: set[int] = set()
        try:
            while True:
                if rec.stop_requested:
                    rec.state = "stopped"
                    rec.finished_at = time.time()
                    self.emit("info", f"{rec.name} 在启动过程中被手动停止", rec.id)
                    return

                try:
                    port = self.pool.allocate(
                        rec.id,
                        preferred=rec.requested_port if not tried else None,
                        exclude=tried,
                    )
                except PortPoolError as exc:
                    rec.state = "failed"
                    rec.error = str(exc)
                    rec.finished_at = time.time()
                    self.emit("error", f"{rec.name} 启动失败：{exc}", rec.id)
                    return

                rec.port = port
                attempt = Attempt(port=port, bind_order=rec.bind_order)
                rec.attempts.append(attempt)
                rec.state = "starting"
                self.emit("info", f"{rec.name} 预留端口 {port}，拉起接收器子进程", rec.id, port=port)

                cmd = self._build_command(rec, port)
                try:
                    proc = await asyncio.create_subprocess_exec(
                        *cmd,
                        stdin=asyncio.subprocess.PIPE,
                        stdout=asyncio.subprocess.PIPE,
                        stderr=asyncio.subprocess.PIPE,
                        cwd=str(self.settings.receiver_script.parent.parent),
                        env={**os.environ, "PYTHONUNBUFFERED": "1", "RECEIVER_MANAGED": "1"},
                    )
                except OSError as exc:
                    attempt.state = "spawn_failed"
                    attempt.error = str(exc)
                    attempt.finished_at = time.time()
                    self.pool.release(port, rec.id)
                    rec.state = "failed"
                    rec.error = f"无法拉起接收器子进程: {exc}"
                    rec.finished_at = time.time()
                    self.emit("error", f"{rec.name} {rec.error}；端口 {port} 已归还", rec.id)
                    return

                rec.pid = proc.pid
                ready_event = asyncio.Event()
                exit_task = asyncio.create_task(proc.wait())
                stdout_task = asyncio.create_task(self._read_stdout(rec, attempt, proc, ready_event))
                stderr_task = asyncio.create_task(self._read_stderr(rec, attempt, proc))
                rt = _ProcRuntime(proc, exit_task, stdout_task, stderr_task, ready_event)
                self._runtime[rec.id] = rt

                # stop 可能恰好在 spawn 期间到达
                if rec.stop_requested:
                    code = await self._terminate_reap(rt)
                    if self._mark_reap_lost(rec, attempt, port, code):
                        return
                    attempt.state = "stopped"
                    attempt.exit_code = code
                    attempt.finished_at = time.time()
                    self.pool.release(port, rec.id)
                    rec.state = "stopped"
                    rec.finished_at = time.time()
                    self.emit("info", f"{rec.name} 启动尚未完成即被停止，子进程已退出(code={code})，端口 {port} 已归还", rec.id)
                    return

                rec.state = "waiting_ready"
                ready_waiter = asyncio.create_task(ready_event.wait())
                try:
                    done, _pending = await asyncio.wait(
                        {ready_waiter, exit_task},
                        timeout=rec.ready_timeout,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                finally:
                    if not ready_waiter.done():
                        ready_waiter.cancel()

                if rec.stop_requested:
                    code = await self._terminate_reap(rt)
                    if self._mark_reap_lost(rec, attempt, port, code):
                        return
                    attempt.state = "stopped"
                    attempt.exit_code = code
                    attempt.finished_at = time.time()
                    self.pool.release(port, rec.id)
                    rec.state = "stopped"
                    rec.finished_at = time.time()
                    self.emit("info", f"{rec.name} 被手动停止，确认子进程退出(code={code})后归还端口 {port}", rec.id)
                    return

                if ready_waiter in done and ready_event.is_set():
                    # ready 事件已到：进行两路实测
                    rec.state = "verifying"
                    self.emit("info", f"{rec.name} 两路 socket 已绑定，开始 UDP/TCP 实测实例号", rec.id, port=port)
                    verify_task = asyncio.create_task(
                        verify_both_paths(
                            self.settings.probe_host,
                            port,
                            rec.id,
                            self.settings.verify_timeout,
                        )
                    )
                    verify_done, _ = await asyncio.wait(
                        {verify_task, exit_task},
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    if not verify_task.done():
                        # 子进程在实测完成前退出
                        verify_task.cancel()
                        await self._drain_readers(rt)
                        code = proc.returncode
                        attempt.state = "crashed"
                        attempt.exit_code = code
                        attempt.finished_at = time.time()
                        self.pool.release(port, rec.id)
                        rec.state = "failed"
                        rec.error = f"接收器在实测阶段退出（code={code}），端口 {port} 已归还"
                        rec.finished_at = time.time()
                        self.emit("error", f"{rec.name} {rec.error}", rec.id)
                        return

                    verification = verify_task.result()
                    attempt.verification = verification
                    if proc.returncode is not None:
                        await self._drain_readers(rt)
                        self.pool.release(port, rec.id)
                        rec.state = "failed"
                        rec.error = f"接收器在交付前退出（code={proc.returncode}），端口 {port} 已归还"
                        rec.finished_at = time.time()
                        self.emit("error", f"{rec.name} {rec.error}", rec.id)
                        return

                    if not verification["ok"]:
                        code = await self._terminate_reap(rt)
                        if self._mark_reap_lost(rec, attempt, port, code):
                            return
                        attempt.state = "verify_failed"
                        attempt.exit_code = code
                        attempt.finished_at = time.time()
                        self.pool.release(port, rec.id)
                        rec.state = "failed"
                        udp_err = verification["udp"]["error"]
                        tcp_err = verification["tcp"]["error"]
                        rec.error = f"两路实测未全部回报正确实例号（UDP: {udp_err}；TCP: {tcp_err}），已回收子进程(code={code})并归还端口 {port}"
                        rec.finished_at = time.time()
                        self.emit("error", f"{rec.name} {rec.error}", rec.id)
                        return

                    # 交付端口：只有走到这里才设置 delivered_port
                    rec.verification = verification
                    rec.delivered_port = port
                    rec.state = "ready"
                    attempt.state = "delivered"
                    attempt.finished_at = time.time()
                    u = verification["udp"]
                    t = verification["tcp"]
                    self.emit(
                        "success",
                        f"{rec.name} 两路实测均回报实例号 {rec.id}，正式交付端口 {port}"
                        f"（UDP {u['rtt_ms']}ms / TCP {t['rtt_ms']}ms，第 {verification['rounds']} 轮）",
                        rec.id,
                        port=port,
                    )

                    # 持续看护运行中的子进程，直到它退出或被手动停止
                    exit_code = await exit_task
                    await self._drain_readers(rt)
                    if rec.stop_requested:
                        rec.state = "stopped"
                        self.emit("info", f"{rec.name} 手动停止完成，子进程已确认退出(code={exit_code})，端口 {port} 已归还端口池", rec.id)
                    else:
                        rec.state = "failed"
                        rec.error = f"接收器运行中意外退出（code={exit_code}），端口 {port} 已归还"
                        self.emit("error", f"{rec.name} {rec.error}", rec.id)
                    self.pool.release(port, rec.id)
                    rec.delivered_port = None
                    rec.finished_at = time.time()
                    return

                if exit_task in done:
                    # ready 之前进程退出：冲突换端口，或直接失败
                    await self._drain_readers(rt)
                    code = proc.returncode
                    attempt.exit_code = code
                    attempt.finished_at = time.time()
                    if code == EXIT_CONFLICT or attempt.conflict is not None:
                        attempt.state = "conflict"
                        conflict = attempt.conflict or {}
                        released = "、".join(conflict.get("released") or []) or "无"
                        self.pool.release(port, rec.id)  # 进程已确认退出，才归还逻辑占用
                        tried.add(port)
                        self.emit(
                            "warning",
                            f"{rec.name} 端口 {port} 的 {str(conflict.get('path', '?')).upper()} 路绑定冲突"
                            f"（{conflict.get('error', 'address in use')}）；已释放另一侧：{released}；"
                            f"子进程已退出(code={code})，端口归还，另选端口重试",
                            rec.id,
                            port=port,
                        )
                        if rec.stop_requested:
                            rec.state = "stopped"
                            rec.finished_at = time.time()
                            return
                        continue

                    attempt.state = "crashed"
                    self.pool.release(port, rec.id)
                    reason = self._crash_reason(attempt, code)
                    rec.state = "failed"
                    rec.error = f"接收器启动失败（{reason}）；子进程已退出(code={code})，端口 {port} 已归还"
                    rec.finished_at = time.time()
                    self.emit("error", f"{rec.name} {rec.error}", rec.id)
                    return

                # 既没 ready 也没退出：就绪超时
                code = await self._terminate_reap(rt)
                if self._mark_reap_lost(rec, attempt, port, code):
                    return
                attempt.state = "readiness_timeout"
                attempt.exit_code = code
                attempt.error = f"{rec.ready_timeout}s 内未就绪"
                attempt.finished_at = time.time()
                self.pool.release(port, rec.id)
                rec.state = "timeout"
                rec.error = (
                    f"就绪超时（{rec.ready_timeout:g}s）：已终止并确认子进程(pid={rec.pid})退出"
                    f"(code={code})，端口 {port} 已归还端口池，可被新环境重用"
                )
                rec.finished_at = time.time()
                self.emit("error", f"{rec.name} {rec.error}", rec.id)
                return
        except asyncio.CancelledError:
            # 管理器关闭：尽量回收子进程；只有确认退出才归还端口
            rt = self._runtime.get(rec.id)
            if rt is not None:
                code = await self._terminate_reap(rt)
                port = rec.delivered_port or rec.port
                if code is not None:
                    if port is not None:
                        self.pool.release(port, rec.id)
                elif port is not None:
                    # 未确认退出：冻结端口，交给后台看护在真正退出后归还
                    self._freeze_owned(rec, port)
            raise
        except Exception as exc:  # noqa: BLE001 - 调度器顶层兜底，不能让任务静默死掉
            rt = self._runtime.get(rec.id)
            code: int | None = None
            if rt is not None:
                try:
                    code = await self._terminate_reap(rt)
                except Exception:  # noqa: BLE001
                    code = None
            port = rec.delivered_port or rec.port
            if code is not None and port is not None:
                self.pool.release(port, rec.id)
            elif port is not None:
                rec.state = "reap_lost"
                rec.error = f"调度器内部错误后无法确认子进程退出，端口 {port} 冻结未归还: {exc!r}"
                rec.finished_at = time.time()
                self._freeze_owned(rec, port)
                self.emit("error", f"{rec.name} {rec.error}", rec.id)
                rec.settled_event.set()
                return
            rec.state = "failed"
            rec.error = f"调度器内部错误: {exc!r}"
            rec.finished_at = time.time()
            self.emit("error", f"{rec.name} {rec.error}", rec.id)
        finally:
            rec.settled_event.set()

    @staticmethod
    def _crash_reason(attempt: Attempt, code: int | None) -> str:
        for evt in reversed(attempt.events):
            if evt.get("event") == "crash":
                return str(evt.get("reason") or "模拟崩溃")
        tail = " | ".join(attempt.stderr_tail)[-300:]
        if tail:
            return f"退出码 {code}，stderr: {tail}"
        return f"退出码 {code}"

    # ------------------------------------------------------- subprocess io
    def _dispatch_receiver_event(
        self, rec: Instance, attempt: Attempt, evt: dict[str, Any], ready_event: asyncio.Event
    ) -> None:
        name = evt.get("event", "message")
        attempt.events.append(evt)
        if name == "bind_conflict":
            attempt.conflict = evt
        elif name == "ready":
            attempt.ready_at = time.time()
            ready_event.set()
        elif name == "report":
            report = evt.get("report")
            if isinstance(report, dict):
                rec.reports.appendleft(report)
            self.emit("success", f"{rec.name} 经 UDP 收到测温上报", rec.id, report=report)
        elif name in {"crash", "exit_delayed", "hung", "waiting", "bound", "starting", "shutdown", "stopped_before_ready", "stopped_after_hang"}:
            level = "warning" if name in {"crash", "exit_delayed", "hung"} else "debug"
            detail = evt.get("reason") or evt.get("path") or ""
            self._instance_event(rec, level, f"receiver:{name} {detail}".strip(), raw=evt)

    async def _read_stdout(
        self,
        rec: Instance,
        attempt: Attempt,
        proc: asyncio.subprocess.Process,
        ready_event: asyncio.Event,
    ) -> None:
        assert proc.stdout is not None
        while True:
            raw = await proc.stdout.readline()
            if not raw:
                break
            text = raw.decode("utf-8", "replace").strip()
            if not text:
                continue
            try:
                evt = json.loads(text)
            except json.JSONDecodeError:
                attempt.events.append({"event": "stdout_text", "text": text})
                continue
            self._dispatch_receiver_event(rec, attempt, evt, ready_event)

    async def _read_stderr(
        self, rec: Instance, attempt: Attempt, proc: asyncio.subprocess.Process
    ) -> None:
        assert proc.stderr is not None
        while True:
            raw = await proc.stderr.readline()
            if not raw:
                break
            text = raw.decode("utf-8", "replace").rstrip()
            if text:
                attempt.stderr_tail.append(text)

    async def _drain_readers(self, rt: _ProcRuntime) -> None:
        for task in (rt.stdout_task, rt.stderr_task):
            try:
                await asyncio.wait_for(asyncio.shield(task), timeout=2.0)
            except (asyncio.TimeoutError, Exception):  # noqa: BLE001
                if not task.done():
                    task.cancel()

    async def _cooperative_close_stdin(self, proc: asyncio.subprocess.Process) -> None:
        """通过 stdin 管道请求接收器自行退出（信号被禁环境下的可靠回收通道）。"""
        stdin = proc.stdin
        if stdin is None:
            return
        try:
            stdin.write(b"shutdown\n")
            await stdin.drain()
        except (BrokenPipeError, ConnectionResetError, RuntimeError):
            pass
        except Exception:  # noqa: BLE001
            pass
        try:
            stdin.close()
        except Exception:  # noqa: BLE001
            pass

    def _try_signal(self, proc: asyncio.subprocess.Process, send: Any, name: str) -> bool:
        try:
            send()
            return True
        except ProcessLookupError:
            return True  # 已经不存在，等同于退出
        except PermissionError:
            self.emit(
                "debug",
                f"当前运行环境禁止向子进程发送{name}信号（EPERM），依靠 stdin 协作关闭回收",
            )
            return False
        except OSError:
            return False

    async def _request_exit(self, rt: _ProcRuntime) -> None:
        proc = rt.proc
        if proc.returncode is not None:
            return
        await self._cooperative_close_stdin(proc)
        if proc.returncode is None:
            self._try_signal(proc, proc.terminate, "SIGTERM")

    async def _terminate_reap(self, rt: _ProcRuntime, grace: float | None = None) -> int | None:
        """请求退出 -> TERM -> 等待 -> KILL -> 必须等到 exit_task 完成。

        返回退出码；若用尽手段仍无法确认进程退出，返回 None（调用方不得归还端口）。
        """
        grace = self.settings.stop_grace if grace is None else grace
        proc = rt.proc
        if proc.returncode is None:
            await self._request_exit(rt)
            try:
                await asyncio.wait_for(asyncio.shield(rt.exit_task), timeout=grace)
            except asyncio.TimeoutError:
                if proc.returncode is None:
                    self._try_signal(proc, proc.kill, "SIGKILL")
                try:
                    # 必须用 shield：wait_for 超时会取消 exit_task，导致后续无法再确认退出
                    await asyncio.wait_for(asyncio.shield(rt.exit_task), timeout=self.settings.kill_wait)
                except asyncio.TimeoutError:
                    return None
        code = proc.returncode
        await self._drain_readers(rt)
        return code

    def _mark_reap_lost(self, rec: Instance, attempt: Attempt, port: int, code: int | None) -> bool:
        """code is None 表示未能确认退出：冻结端口、不归还。返回是否命中该情况。"""
        if code is not None:
            return False
        attempt.state = "reap_lost"
        attempt.finished_at = time.time()
        rec.state = "reap_lost"
        rec.error = (
            f"已尝试 stdin 关闭/SIGTERM/SIGKILL，仍无法确认子进程 pid={rec.pid} 退出；"
            f"按约定端口 {port} 保持占用、不予归还"
        )
        rec.finished_at = time.time()
        self._freeze_owned(rec, port)
        self.emit("error", f"{rec.name} {rec.error}", rec.id)
        return True

    def _freeze_owned(self, rec: Instance, port: int) -> None:
        """仅当端口仍属于本实例（或已标记为本实例冻结）时才冻结，并挂退出看护。

        避免“端口早已正常归还/分给新实例”后，迟到的异常处理又把别人的端口
        重新登记为冻结。
        """
        if self.pool.owner_of(port) != rec.id and self.pool.frozen_of(port) != rec.id:
            return
        if self.pool.freeze(port, rec.id):
            self._watch_frozen_exit(rec, port)

    def _watch_frozen_exit(self, rec: Instance, port: int) -> None:
        """冻结端口后继续等待子进程退出；退出后自动归还，不依赖实例卡片是否存在。

        只按本实例（属主）收回端口：若端口已被新实例重新分配（理论上冻结期间
        不可能），释放时的属主校验也会拒绝，绝不会误释放新实例的端口。
        """
        rt = self._runtime.get(rec.id)
        if rt is None:
            return
        existing = self._reap_watches.get(rec.id)
        if existing is not None and not existing.done():
            return

        async def _wait_exit() -> None:
            try:
                code = await asyncio.shield(rt.exit_task)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                self.emit("warning", f"{rec.name} 冻结端口 {port} 的退出看护异常: {exc!r}", rec.id)
                return
            await self._drain_readers(rt)
            self._release_frozen(rec, port, code)

        task = asyncio.create_task(_wait_exit())
        self._reap_watches[rec.id] = task

        def _done(_t: asyncio.Task) -> None:
            self._reap_watches.pop(rec.id, None)
            # 卡片已被清除时不再有实例持有该运行时，回收后再移除登记
            if rec.id not in self.instances:
                self._runtime.pop(rec.id, None)

        task.add_done_callback(_done)

    def _release_frozen(self, rec: Instance, port: int, code: int) -> None:
        """确认（原属主）子进程退出后解除冻结并归还端口。"""
        released = self.pool.release(port, rec.id)
        if released:
            if rec.state == "reap_lost":
                rec.state = "stopped" if rec.stop_requested else "failed"
                rec.error = (
                    f"子进程 pid={rec.pid} 已确认退出(code={code})，"
                    f"此前冻结的端口 {port} 已自动归还端口池"
                )
            self.emit("success", f"{rec.name} 子进程已确认退出(code={code})，冻结的端口 {port} 自动归还", rec.id)
        else:
            self.emit(
                "warning",
                f"{rec.name} 子进程已退出(code={code})，但端口 {port} 已不属于本实例，未做释放",
                rec.id,
            )

    # ---------------------------------------------------------------- stop
    async def stop_instance(self, instance_id: str) -> Instance:
        rec = self.instances.get(instance_id)
        if rec is None:
            raise KeyError(instance_id)
        if rec.state in TERMINAL_STATES or rec.settled_event.is_set():
            return rec

        rec.stop_requested = True
        if rec.state == "ready":
            rec.state = "stopping"
        rt = self._runtime.get(instance_id)
        if rt is not None:
            await self._request_exit(rt)

        # 等待看护任务完成"回收 + 归还端口"，保证接口返回时子进程已退出、端口已归还。
        try:
            await asyncio.wait_for(rec.settled_event.wait(), timeout=self.settings.stop_grace + 8.0)
        except asyncio.TimeoutError:
            # 兜底：看护任务异常卡住时，当前协程直接强回收；未确认退出则冻结端口
            if rt is not None:
                code = await self._terminate_reap(rt)
                port = rec.delivered_port or rec.port
                if code is not None:
                    if port is not None:
                        self.pool.release(port, rec.id)
                    rec.state = "stopped"
                    self.emit("warning", f"{rec.name} 停止流程由接口兜底完成，exit={code}", rec.id)
                else:
                    rec.state = "reap_lost"
                    rec.error = f"无法确认子进程 pid={rec.pid} 退出，端口 {port} 按约定保持占用、未归还"
                    if port is not None:
                        self._freeze_owned(rec, port)
                    self.emit("error", f"{rec.name} {rec.error}", rec.id)
                rec.finished_at = time.time()
                rec.settled_event.set()
        return rec

    async def remove_instance(self, instance_id: str) -> None:
        """清除实例卡片。

        清除只移除展示记录，不触碰端口属主/冻结登记：退出未确认的端口会继续
        显示为冻结，并继续由 `_reap_watches` 在子进程真正退出后自动归还。
        """
        rec = self.instances.get(instance_id)
        if rec is None:
            raise KeyError(instance_id)
        if not rec.settled_event.is_set():
            raise RuntimeError("实例尚未停止，不能清除")
        self.instances.pop(instance_id, None)
        self._runtime.pop(instance_id, None)
        # 冻结看护任务独立于卡片保留，这里不取消：等子进程退出后照常归还端口。
    # --------------------------------------------------------------- report
    async def send_report(self, instance_id: str, message: str | None = None, temperature_c: float | None = None) -> dict[str, Any]:
        rec = self.instances.get(instance_id)
        if rec is None:
            raise KeyError(instance_id)
        if rec.state != "ready" or rec.delivered_port is None:
            raise RuntimeError("实例尚未交付端口，不能发送实测上报")
        payload: dict[str, Any] = {"terminal": "web-demo"}
        if temperature_c is not None:
            payload["temperature_c"] = temperature_c
        if message:
            payload["message"] = message
        result = await asyncio.to_thread(
            send_udp_report,
            self.settings.probe_host,
            rec.delivered_port,
            payload if payload else "ping-report",
            2.0,
        )
        if result.get("ok"):
            self.emit("success", f"{rec.name} 网页模拟终端上报成功并收到 ACK", rec.id)
        else:
            self.emit("warning", f"{rec.name} 上报未获确认：{result.get('error')}", rec.id)
        return result

    # ------------------------------------------------------------- occupier
    def occupy(self, proto: str, port: int | None = None) -> Occupier:
        if proto not in {"tcp", "udp", "both"}:
            raise OccupierError("proto 必须是 tcp / udp / both")
        protos = ["tcp", "udp"] if proto == "both" else [proto]

        if port is None:
            occupied_ports = {o.port for o in self.occupiers.values()}
            for candidate in self.pool.ports:
                if self.pool.owner_of(candidate) is None and candidate not in occupied_ports:
                    port = candidate
                    break
            if port is None:
                raise OccupierError("端口池中没有可用于单路占用演示的空闲端口")
        else:
            if port not in self.pool.ports:
                raise OccupierError(f"端口 {port} 不在可配置端口池内")

        for existing in self.occupiers.values():
            if existing.port == port and set(existing.protos) & set(protos):
                raise OccupierError(f"端口 {port} 的 {'/'.join(protos).upper()} 路已被占用")

        sockets: list[socket.socket] = []
        try:
            if "tcp" in protos:
                tcp_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                # 不设 SO_REUSEADDR：保证与样例接收器的绑定冲突是确定性的
                tcp_sock.bind((self.settings.bind_host, port))
                tcp_sock.listen(8)
                sockets.append(tcp_sock)
            if "udp" in protos:
                udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
                udp_sock.bind((self.settings.bind_host, port))
                sockets.append(udp_sock)
        except OSError as exc:
            for sock in sockets:
                try:
                    sock.close()
                except OSError:
                    pass
            raise OccupierError(f"占用 {port} 的 {proto.upper()} 路失败：{exc}") from exc

        self._occ_seq += 1
        occ = Occupier(id=f"occ-{self._occ_seq}", port=port, protos=protos, sockets=sockets)
        self.occupiers[occ.id] = occ
        self.emit(
            "warning",
            f"已在 {self.settings.bind_host}:{port} 制造单路占用：{'/'.join(p.upper() for p in protos)}（模拟外部程序）",
        )
        return occ

    def release_occupier(self, occupier_id: str) -> Occupier:
        occ = self.occupiers.get(occupier_id)
        if occ is None:
            raise KeyError(occupier_id)
        occ.close()
        self.occupiers.pop(occupier_id, None)
        self.emit("info", f"已解除端口 {occ.port} 的 {'/'.join(p.upper() for p in occ.protos)} 占用")
        return occ

    # ------------------------------------------------------------ snapshot
    def port_snapshot(self) -> list[dict[str, Any]]:
        owner = self.pool.allocated()
        frozen = self.pool.frozen()
        by_port_occ: dict[int, list[Occupier]] = {}
        for occ in self.occupiers.values():
            by_port_occ.setdefault(occ.port, []).append(occ)

        result = []
        for port in self.pool.ports:
            owner_id = owner.get(port)
            owner_rec = self.instances.get(owner_id) if owner_id else None
            occs = by_port_occ.get(port, [])
            occ_protos = sorted({p for o in occs for p in o.protos})
            frozen_owner = frozen.get(port)
            frozen_rec = self.instances.get(frozen_owner) if frozen_owner else None
            if frozen_owner is not None:
                # 冻结优先于一切：即使实例卡片已被清除，端口也必须继续显示为冻结
                state = "frozen"
            elif owner_rec is not None and owner_rec.state == "ready":
                state = "delivered"
            elif owner_rec is not None:
                state = "allocated"
            elif occ_protos:
                state = "occupied"
            else:
                state = "free"
            result.append(
                {
                    "port": port,
                    "state": state,
                    "owner_instance": owner_id,
                    "owner_name": owner_rec.name if owner_rec else None,
                    "owner_state": owner_rec.state if owner_rec else None,
                    "frozen_owner": frozen_owner,
                    "frozen_name": frozen_rec.name if frozen_rec else None,
                    "occupier_ids": [o.id for o in occs],
                    "occupier_protos": occ_protos,
                }
            )
        return result

    def snapshot(self) -> dict[str, Any]:
        counts: dict[str, int] = {}
        for rec in self.instances.values():
            counts[rec.state] = counts.get(rec.state, 0) + 1
        return {
            "now": round(time.time(), 3),
            "settings": {
                "pool_spec": self.settings.pool_spec,
                "pool": self.settings.pool_ports,
                "bind_host": self.settings.bind_host,
                "probe_host": self.settings.probe_host,
                "ready_timeout": self.settings.ready_timeout,
                "verify_timeout": self.settings.verify_timeout,
                "stop_grace": self.settings.stop_grace,
                "kill_wait": self.settings.kill_wait,
            },
            "counts": counts,
            "ports": self.port_snapshot(),
            "instances": [rec.to_dict() for rec in reversed(list(self.instances.values()))],
            "occupiers": [o.to_dict() for o in self.occupiers.values()],
            "events": list(self.events)[-200:],
        }

    async def aclose(self) -> None:
        """应用关闭：停止全部实例子进程并释放演示占用 socket。"""
        stop_tasks = [asyncio.create_task(self.stop_instance(iid)) for iid in list(self.instances)]
        if stop_tasks:
            await asyncio.wait(stop_tasks, timeout=self.settings.stop_grace + 10)
        # 冻结实例已结算，stop_instance 会直接返回；这里对仍存活的子进程再补一次
        # 协作关闭，尽量不把接收器留成孤儿进程（端口层面的冻结状态不影响关停）。
        for rt in list(self._runtime.values()):
            if rt.proc.returncode is None:
                await self._request_exit(rt)
        for task in list(self._tasks):
            task.cancel()
        for task in list(self._reap_watches.values()):
            task.cancel()
        self._reap_watches.clear()
        for occ in list(self.occupiers.values()):
            occ.close()
        self.occupiers.clear()
