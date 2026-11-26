#!/usr/bin/env python3
"""样例测温终端接收器（每份环境一个子进程）。

约定：
  * 同一个端口号 P 上同时提供：
      - UDP/P：接收测温终端上报，回 JSON ack（含本实例号），并缓存上报；
      - TCP/P：探活端口，一行 `PROBE <nonce>` -> 一行 JSON（含本实例号）。
  * 绑定顺序可配（udp-first / tcp-first）。任一路 bind 冲突时，
    显式关闭已经绑定成功的另一侧 socket，输出 bind_conflict 事件，
    并以退出码 10 退出，由调度器另选端口。

本文件刻意只使用 Python 标准库，可直接 `python receiver.py ...` 拉起。
stdout 输出 JSONL 事件，stderr 输出人类可读日志。
"""
from __future__ import annotations

import argparse
import json
import os
import signal
import socket
import sys
import threading
import time
from collections import deque
from typing import Any

EXIT_CONFLICT = 10
EXIT_SIMULATED_FAILURE = 3

INSTANCE = ""
PORT = 0
HOST = "0.0.0.0"

_reports: deque[dict[str, Any]] = deque(maxlen=200)
_reports_lock = threading.Lock()
_report_seq = 0
_stop = threading.Event()
_udp_sock: socket.socket | None = None
_tcp_sock: socket.socket | None = None


def emit(event: str, **fields: Any) -> None:
    record = {"event": event, "ts": round(time.time(), 3), **fields}
    try:
        sys.stdout.write(json.dumps(record, ensure_ascii=False) + "\n")
        sys.stdout.flush()
    except Exception:  # noqa: BLE001 - 父进程/管道已消失时不能因写事件而崩溃
        pass


def log(message: str) -> None:
    try:
        print(f"[receiver pid={os.getpid()} inst={INSTANCE}] {message}", file=sys.stderr, flush=True)
    except Exception:  # noqa: BLE001 - 父进程/管道已消失时不能因写日志而崩溃
        pass


def _close_quiet(sock: socket.socket | None) -> None:
    if sock is None:
        return
    try:
        sock.close()
    except OSError:
        pass


def _handle_udp(data: bytes, addr: tuple[str, int], sock: socket.socket) -> None:
    global _report_seq
    text = data.decode("utf-8", "replace").strip()
    message: dict[str, Any] | None = None
    try:
        parsed = json.loads(text)
        if isinstance(parsed, dict):
            message = parsed
    except json.JSONDecodeError:
        message = None

    mtype = (message or {}).get("type")

    if mtype == "probe":
        ack = {
            "type": "probe-ack",
            "instance": INSTANCE,
            "port": PORT,
            "pid": os.getpid(),
            "nonce": (message or {}).get("nonce"),
            "ts": round(time.time(), 3),
        }
        sock.sendto(json.dumps(ack, ensure_ascii=False).encode("utf-8"), addr)
        return

    # 其余一律视为测温上报
    with _reports_lock:
        _report_seq += 1
        seq = _report_seq
        record = {
            "seq": seq,
            "at": round(time.time(), 3),
            "source": f"{addr[0]}:{addr[1]}",
            "raw": text[:2000],
            "parsed": message,
        }
        _reports.appendleft(record)
    emit("report", instance=INSTANCE, port=PORT, report=record)
    log(f"收到 UDP 上报 #{seq} from {addr}: {text[:120]}")
    ack = {
        "type": "report-ack",
        "received": True,
        "instance": INSTANCE,
        "seq": seq,
        "nonce": (message or {}).get("nonce"),
    }
    try:
        sock.sendto(json.dumps(ack, ensure_ascii=False).encode("utf-8"), addr)
    except OSError:
        pass


def udp_loop(sock: socket.socket) -> None:
    while not _stop.is_set():
        try:
            data, addr = sock.recvfrom(65535)
        except OSError:
            break
        try:
            _handle_udp(data, addr, sock)
        except Exception as exc:  # 单条坏数据不能打死接收循环
            log(f"UDP 处理异常: {exc!r}")


def _tcp_response(line: str) -> dict[str, Any]:
    parts = line.strip().split()
    command = parts[0].upper() if parts else ""
    if command == "PROBE":
        nonce = parts[1] if len(parts) > 1 else ""
        return {
            "type": "alive",
            "instance": INSTANCE,
            "port": PORT,
            "pid": os.getpid(),
            "nonce": nonce,
            "ts": round(time.time(), 3),
        }
    if command == "REPORTS":
        with _reports_lock:
            items = list(_reports)
        return {"type": "reports", "instance": INSTANCE, "port": PORT, "reports": items}
    return {
        "type": "hello",
        "instance": INSTANCE,
        "port": PORT,
        "usage": "PROBE <nonce> | REPORTS",
    }


def handle_tcp_connection(conn: socket.socket, addr: tuple[str, int]) -> None:
    try:
        conn.settimeout(5.0)
        buf = b""
        while b"\n" not in buf and len(buf) < 65536:
            chunk = conn.recv(4096)
            if not chunk:
                break
            buf += chunk
        line = buf.split(b"\n", 1)[0].decode("utf-8", "replace")
        response = _tcp_response(line)
        conn.sendall((json.dumps(response, ensure_ascii=False) + "\n").encode("utf-8"))
    except (OSError, socket.timeout) as exc:
        log(f"TCP 连接 {addr} 处理异常: {exc}")
    finally:
        _close_quiet(conn)


def tcp_accept_loop(listener: socket.socket) -> None:
    # 短超时轮询 _stop：其他线程（stdin 回收通道）close socket 未必能唤醒
    # 阻塞在 accept() 的主线程，因此必须周期性回到循环条件检查停止事件。
    listener.settimeout(0.5)
    while not _stop.is_set():
        try:
            conn, addr = listener.accept()
        except socket.timeout:
            continue
        except OSError:
            break
        threading.Thread(
            target=handle_tcp_connection, args=(conn, addr), daemon=True
        ).start()


def make_udp_socket() -> socket.socket:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    # 故意不设置 SO_REUSEADDR/SO_REUSEPORT：端口被单路占用时必须确定性冲突。
    return sock


def make_tcp_socket() -> socket.socket:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    return sock


def bind_paths(bind_order: str) -> int:
    """按顺序绑定两路。冲突时释放已绑的另一侧并返回 EXIT_CONFLICT。"""
    global _udp_sock, _tcp_sock
    order = ["udp", "tcp"] if bind_order == "udp-first" else ["tcp", "udp"]
    bound: dict[str, socket.socket] = {}

    for proto in order:
        try:
            if proto == "udp":
                sock = make_udp_socket()
                sock.bind((HOST, PORT))
                _udp_sock = sock
            else:
                sock = make_tcp_socket()
                sock.bind((HOST, PORT))
                sock.listen(16)
                _tcp_sock = sock
            bound[proto] = sock
            emit("bound", instance=INSTANCE, path=proto, port=PORT)
            log(f"{proto.upper()} 绑定成功 {HOST}:{PORT}")
        except OSError as exc:
            released: list[str] = []
            for other_proto, other_sock in list(bound.items()):
                _close_quiet(other_sock)
                released.append(f"{other_proto}:{PORT}")
                log(f"{proto.upper()} 绑定冲突，已释放另一侧 {other_proto}:{PORT}")
            if proto == "udp":
                _udp_sock = None
            else:
                _tcp_sock = None
            emit(
                "bind_conflict",
                instance=INSTANCE,
                path=proto,
                port=PORT,
                errno=getattr(exc, "errno", None),
                error=str(exc),
                released=released,
            )
            return EXIT_CONFLICT
    return 0


def request_stop(reason: str = "") -> None:
    """线程/信号均可调用：置位停止事件并关闭 socket 打断阻塞调用。

    先置位、后写日志：父进程若被强杀，stderr 管道会断裂，写日志可能抛
    BrokenPipeError；若先写日志就可能在置位前中断，接收器将永远等不到停止。
    """
    _stop.set()
    _close_quiet(_tcp_sock)
    _close_quiet(_udp_sock)
    if reason:
        try:
            log(f"请求停止：{reason}")
        except Exception:  # noqa: BLE001 - 父进程已消失时日志不可写，不影响退出
            pass


def _stdin_watch() -> None:
    """受控子进程的协作式关闭通道。

    某些受限运行环境（收紧的 seccomp/AppArmor）禁止父进程发送信号，
    因此管理器把 stdin 存为 PIPE：写入 shutdown 或关闭管道（EOF）即自行退出。
    仅在 RECEIVER_MANAGED=1 时启用，避免手工运行时被 /dev/null 的 EOF 立即带走。
    """
    try:
        for line in sys.stdin:
            if "shutdown" in line.lower():
                request_stop("收到 stdin shutdown 指令")
                return
    except Exception:  # noqa: BLE001
        pass
    request_stop("stdin 已关闭（父进程回收）")


def _install_signal_handlers() -> None:
    def _handler(signum: int, _frame: Any) -> None:
        request_stop(f"收到信号 {signum}")

    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            signal.signal(sig, _handler)
        except (ValueError, OSError):
            pass


def main(argv: list[str] | None = None) -> int:
    global INSTANCE, PORT, HOST
    parser = argparse.ArgumentParser(description="测温终端样例接收器（UDP 上报 + TCP 探活）")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--instance", required=True)
    parser.add_argument("--bind-order", choices=["udp-first", "tcp-first"], default="udp-first")
    parser.add_argument("--ready-delay", type=float, default=0.0, help="绑定前模拟慢启动秒数")
    parser.add_argument(
        "--exit-delay",
        type=float,
        default=0.0,
        help="收到停止请求后再延迟多少秒才真正退出（模拟进程迟迟不退出，用于验证端口冻结/晚归还）",
    )
    parser.add_argument("--crash", action="store_true", help="模拟启动即崩溃")
    parser.add_argument("--hang", action="store_true", help="模拟挂起：不绑定也不就绪，等待超时强杀")
    args = parser.parse_args(argv)

    INSTANCE = args.instance
    PORT = args.port
    HOST = args.host

    _install_signal_handlers()
    if os.environ.get("RECEIVER_MANAGED") == "1":
        threading.Thread(target=_stdin_watch, name="stdin-watch", daemon=True).start()
    emit(
        "starting",
        instance=INSTANCE,
        port=PORT,
        pid=os.getpid(),
        host=HOST,
        bind_order=args.bind_order,
        ready_delay=args.ready_delay,
        fail_mode="crash" if args.crash else ("hang" if args.hang else None),
    )

    if args.crash:
        emit("crash", instance=INSTANCE, port=PORT, reason="模拟接收器启动失败")
        log("模拟崩溃，退出码 3")
        time.sleep(0.1)
        return EXIT_SIMULATED_FAILURE

    if args.ready_delay > 0:
        emit("waiting", instance=INSTANCE, port=PORT, seconds=args.ready_delay, reason="simulated_slow_start")
        if _stop.wait(timeout=args.ready_delay):
            emit("stopped_before_ready", instance=INSTANCE, port=PORT)
            return 0

    if args.hang:
        emit("hung", instance=INSTANCE, port=PORT, reason="模拟挂起，不会绑定端口或回报就绪")
        log("进入模拟挂起，等待被终止")
        _stop.wait()
        if args.exit_delay > 0:
            # 收到停止请求后仍拖延退出：验证调度器在退出未确认时冻结端口
            emit("exit_delayed", instance=INSTANCE, port=PORT, exit_delay=args.exit_delay)
            time.sleep(args.exit_delay)
        emit("stopped_after_hang", instance=INSTANCE, port=PORT)
        return 0

    conflict_rc = bind_paths(args.bind_order)
    if conflict_rc != 0:
        return conflict_rc

    assert _udp_sock is not None and _tcp_sock is not None
    udp_thread = threading.Thread(target=udp_loop, args=(_udp_sock,), daemon=True)
    udp_thread.start()

    emit(
        "ready",
        instance=INSTANCE,
        port=PORT,
        pid=os.getpid(),
        host=HOST,
        endpoints={"udp": f"{HOST}:{PORT}", "tcp": f"{HOST}:{PORT}"},
    )
    log("两路均已绑定并发出 ready，开始服务")

    try:
        tcp_accept_loop(_tcp_sock)
    finally:
        _stop.set()
        _close_quiet(_tcp_sock)
        _close_quiet(_udp_sock)
        emit("shutdown", instance=INSTANCE, port=PORT, pid=os.getpid())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
