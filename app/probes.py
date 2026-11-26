"""两路实测探针：UDP 收上报链路 + TCP 探活链路。

两路都要求对端回报本次实例号（以及匹配的 nonce），才算实测通过。
"""
from __future__ import annotations

import asyncio
import json
import socket
import time
import uuid
from typing import Any


def _ok_result(path: str, instance: str, ack: dict[str, Any], nonce: str, rtt_ms: float) -> dict[str, Any]:
    reply_instance = ack.get("instance")
    nonce_match = ack.get("nonce") == nonce
    instance_match = reply_instance == instance
    ok = nonce_match and instance_match
    if ok:
        error = None
    elif not instance_match:
        error = f"实例号不符：期望 {instance}，回报 {reply_instance!r}"
    else:
        error = "nonce 不匹配"
    return {
        "ok": ok,
        "path": path,
        "reply_instance": reply_instance,
        "nonce_match": nonce_match,
        "instance_match": instance_match,
        "rtt_ms": round(rtt_ms, 2),
        "error": error,
    }


def _fail_result(path: str, error: str) -> dict[str, Any]:
    return {
        "ok": False,
        "path": path,
        "reply_instance": None,
        "nonce_match": False,
        "instance_match": False,
        "rtt_ms": None,
        "error": error,
    }


def udp_probe_once(host: str, port: int, instance: str, timeout: float = 2.0) -> dict[str, Any]:
    nonce = uuid.uuid4().hex
    payload = json.dumps({"type": "probe", "nonce": nonce}).encode("utf-8")
    started = time.monotonic()
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.settimeout(timeout)
        sock.sendto(payload, (host, port))
        deadline = started + timeout
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return _fail_result("udp", "等待 UDP 回报超时")
            sock.settimeout(remaining)
            try:
                data, _addr = sock.recvfrom(65535)
            except socket.timeout:
                return _fail_result("udp", "等待 UDP 回报超时")
            except OSError as exc:
                return _fail_result("udp", f"UDP 接收错误: {exc}")
            try:
                ack = json.loads(data.decode("utf-8", "replace"))
            except (json.JSONDecodeError, UnicodeDecodeError):
                continue  # 不是本次探针的 JSON 回报，继续等匹配 nonce
            if isinstance(ack, dict) and ack.get("nonce") == nonce:
                rtt = (time.monotonic() - started) * 1000.0
                return _ok_result("udp", instance, ack, nonce, rtt)
    finally:
        sock.close()


def tcp_probe_once(host: str, port: int, instance: str, timeout: float = 2.0) -> dict[str, Any]:
    nonce = uuid.uuid4().hex
    started = time.monotonic()
    try:
        with socket.create_connection((host, port), timeout=timeout) as sock:
            sock.settimeout(timeout)
            sock.sendall(f"PROBE {nonce}\n".encode("ascii"))
            buf = b""
            deadline = started + timeout
            while b"\n" not in buf:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return _fail_result("tcp", "等待 TCP 探活回报超时")
                sock.settimeout(remaining)
                try:
                    chunk = sock.recv(4096)
                except socket.timeout:
                    return _fail_result("tcp", "等待 TCP 探活回报超时")
                if not chunk:
                    return _fail_result("tcp", "TCP 连接在回报前关闭")
                buf += chunk
            line = buf.split(b"\n", 1)[0]
            try:
                ack = json.loads(line.decode("utf-8", "replace"))
            except (json.JSONDecodeError, UnicodeDecodeError) as exc:
                return _fail_result("tcp", f"TCP 回报不是合法 JSON: {exc}")
            rtt = (time.monotonic() - started) * 1000.0
            if not isinstance(ack, dict):
                return _fail_result("tcp", "TCP 回报格式错误")
            return _ok_result("tcp", instance, ack, nonce, rtt)
    except (OSError, socket.timeout) as exc:
        return _fail_result("tcp", f"TCP 连接/发送失败: {exc}")


def send_udp_report(
    host: str, port: int, payload: dict[str, Any] | str, timeout: float = 2.0
) -> dict[str, Any]:
    """模拟测温终端上报一条 UDP 数据，并等待 report-ack。"""
    nonce = uuid.uuid4().hex
    if isinstance(payload, str):
        body = {"type": "report", "nonce": nonce, "temperature_c": payload}
    else:
        body = {"type": "report", "nonce": nonce, **payload}
        body.setdefault("nonce", nonce)
    data = json.dumps(body, ensure_ascii=False).encode("utf-8")
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    started = time.monotonic()
    try:
        sock.settimeout(timeout)
        sock.sendto(data, (host, port))
        try:
            raw, _addr = sock.recvfrom(65535)
            ack = json.loads(raw.decode("utf-8", "replace"))
        except (socket.timeout, OSError, json.JSONDecodeError) as exc:
            return {"ok": False, "error": f"未收到上报确认: {exc}"}
        return {
            "ok": bool(ack.get("received") is True or ack.get("type") == "report-ack"),
            "ack": ack,
            "rtt_ms": round((time.monotonic() - started) * 1000.0, 2),
        }
    finally:
        sock.close()


async def verify_both_paths(
    host: str,
    port: int,
    instance: str,
    overall_timeout: float = 5.0,
) -> dict[str, Any]:
    """在总时限内反复实测两路，直到两路都回报正确实例号。"""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + overall_timeout
    rounds = 0
    last_udp: dict[str, Any] | None = None
    last_tcp: dict[str, Any] | None = None
    while True:
        rounds += 1
        remaining = max(0.5, min(2.0, deadline - loop.time()))
        udp, tcp = await asyncio.gather(
            asyncio.to_thread(udp_probe_once, host, port, instance, remaining),
            asyncio.to_thread(tcp_probe_once, host, port, instance, remaining),
        )
        last_udp, last_tcp = udp, tcp
        if udp["ok"] and tcp["ok"]:
            return {"ok": True, "udp": udp, "tcp": tcp, "rounds": rounds}
        if loop.time() >= deadline:
            return {"ok": False, "udp": last_udp, "tcp": last_tcp, "rounds": rounds}
        await asyncio.sleep(0.25)
