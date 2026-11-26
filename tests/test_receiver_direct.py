"""接收器子进程直测：两路实例号回报、单路冲突后释放已绑的另一侧。"""
from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import time
import uuid
from pathlib import Path

import pytest

from app.probes import send_udp_report, tcp_probe_once, udp_probe_once
from tests.helpers import find_free_ports

RECEIVER = str(Path(__file__).resolve().parent.parent / "app" / "receiver.py")


def _spawn(port: int, instance: str, *extra: str) -> subprocess.Popen:
    env = {**os.environ, "RECEIVER_MANAGED": "1", "PYTHONUNBUFFERED": "1"}
    return subprocess.Popen(
        [sys.executable, "-u", RECEIVER, "--port", str(port), "--instance", instance, *extra],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    )


def wait_event(proc: subprocess.Popen, event_name: str, timeout: float = 8.0) -> dict:
    """持续读取 stdout JSONL，直到遇到目标事件；EOF 时此前各行都已处理。"""
    import queue
    import threading

    assert proc.stdout is not None
    lines: "queue.Queue[str | None]" = queue.Queue()

    def _reader() -> None:
        try:
            for line in proc.stdout:
                lines.put(line)
        finally:
            lines.put(None)  # EOF 哨兵

    threading.Thread(target=_reader, daemon=True).start()

    buffered: list[str] = []
    deadline = time.monotonic() + timeout
    eof = False
    while time.monotonic() < deadline:
        remaining = deadline - time.monotonic()
        try:
            line = lines.get(timeout=min(0.2, max(0.01, remaining)))
        except queue.Empty:
            continue
        if line is None:
            eof = True
            break
        text = line.strip()
        if not text:
            continue
        evt = json.loads(text)
        buffered.append(text)
        if evt.get("event") == event_name:
            return evt

    stderr_text = ""
    try:
        if proc.stderr is not None:
            stderr_text = proc.stderr.read()
    except Exception:  # noqa: BLE001
        pass
    tail = "stdout EOF" if eof else "超时"
    raise AssertionError(
        f"等待事件 {event_name} {tail} code={proc.returncode}；stdout={buffered}；stderr={stderr_text}"
    )


def cooperative_stop(proc: subprocess.Popen, timeout: float = 6.0) -> int:
    try:
        assert proc.stdin is not None
        proc.stdin.write("shutdown\n")
        proc.stdin.flush()
        proc.stdin.close()
    except (BrokenPipeError, OSError):
        pass
    try:
        return proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        try:
            proc.kill()
        except PermissionError:
            pass  # 受限沙箱禁止信号；协作通道应已使其退出
        try:
            return proc.wait(timeout=3)
        except subprocess.TimeoutExpired:
            pytest.fail(f"接收器 pid={proc.pid} 未能确认退出")


def occupy(port: int, proto: str) -> socket.socket:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM if proto == "tcp" else socket.SOCK_DGRAM)
    sock.bind(("0.0.0.0", port))
    if proto == "tcp":
        sock.listen(8)
    return sock


def test_both_paths_report_this_instance_and_reports_flow():
    port = find_free_ports(1)[0]
    instance = "direct-" + uuid.uuid4().hex[:8]
    proc = _spawn(port, instance)
    try:
        ready = wait_event(proc, "ready")
        assert ready["port"] == port
        assert ready["pid"] == proc.pid

        udp = udp_probe_once("127.0.0.1", port, instance, timeout=3)
        tcp = tcp_probe_once("127.0.0.1", port, instance, timeout=3)
        assert udp["ok"], udp
        assert tcp["ok"], tcp
        assert udp["reply_instance"] == instance
        assert tcp["reply_instance"] == instance

        # 实例号不符必须判失败，不能交付
        wrong = udp_probe_once("127.0.0.1", port, "someone-else", timeout=2)
        assert wrong["ok"] is False
        assert wrong["instance_match"] is False

        report = send_udp_report("127.0.0.1", port, {"temperature_c": 36.6}, timeout=3)
        assert report["ok"], report

        with socket.create_connection(("127.0.0.1", port), timeout=3) as conn:
            conn.sendall(b"REPORTS\n")
            blob = conn.recv(65536)
        data = json.loads(blob.split(b"\n", 1)[0])
        assert data["instance"] == instance
        assert len(data["reports"]) == 1
        assert data["reports"][0]["parsed"]["temperature_c"] == 36.6
    finally:
        code = cooperative_stop(proc)
        assert code == 0


def test_tcp_conflict_releases_already_bound_udp_side():
    port = find_free_ports(1)[0]
    occupier = occupy(port, "tcp")  # 外部只占 TCP
    instance = "conflict-tcp-" + uuid.uuid4().hex[:8]
    proc = _spawn(port, instance, "--bind-order", "udp-first")
    try:
        evt = wait_event(proc, "bind_conflict")
        assert evt["path"] == "tcp"
        assert evt["released"] == [f"udp:{port}"]
        code = proc.wait(timeout=6)
        assert code == 10

        # 关键断言：接收器先前绑定成功的 UDP 侧已被显式释放，可立即重新绑定
        probe = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            probe.bind(("0.0.0.0", port))
        except OSError as exc:  # pragma: no cover
            pytest.fail(f"冲突后 UDP 另一侧未被释放: {exc}")
        finally:
            probe.close()
    finally:
        occupier.close()
        if proc.poll() is None:
            cooperative_stop(proc)


def test_udp_conflict_releases_already_bound_tcp_side():
    port = find_free_ports(1)[0]
    occupier = occupy(port, "udp")  # 外部只占 UDP
    instance = "conflict-udp-" + uuid.uuid4().hex[:8]
    proc = _spawn(port, instance, "--bind-order", "tcp-first")
    try:
        evt = wait_event(proc, "bind_conflict")
        assert evt["path"] == "udp"
        assert evt["released"] == [f"tcp:{port}"]
        code = proc.wait(timeout=6)
        assert code == 10

        # TCP 另一侧必须已释放：能重新 bind + listen
        probe = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            probe.bind(("0.0.0.0", port))
            probe.listen(1)
        except OSError as exc:  # pragma: no cover
            pytest.fail(f"冲突后 TCP 另一侧未被释放: {exc}")
        finally:
            probe.close()
    finally:
        occupier.close()
        if proc.poll() is None:
            cooperative_stop(proc)


def test_receiver_exits_when_stdin_closes_even_if_stderr_broken():
    """父进程被强杀：stderr 管道已断裂时，stdin 关闭仍必须让接收器退出。

    `request_stop()` 若先写 stderr 日志再置位停止事件，管道断裂会让
    BrokenPipeError 在置位前抛出，接收器将永远挂住（真实产生过孤儿进程）。
    这里先关闭父进程侧 stderr 读端制造断管，再关闭 stdin 触发回收。
    """
    port = find_free_ports(1)[0]
    instance = "eof-" + uuid.uuid4().hex[:8]
    proc = _spawn(port, instance, "--hang")
    try:
        wait_event(proc, "hung")
        assert proc.stderr is not None
        proc.stderr.close()  # 父进程侧关闭读端：子进程再写 stderr 会 BrokenPipe
        time.sleep(0.2)
        assert proc.stdin is not None
        proc.stdin.close()  # 模拟父进程消失造成的 EOF
        code = proc.wait(timeout=6)
        assert code == 0
    finally:
        if proc.poll() is None:
            cooperative_stop(proc)
