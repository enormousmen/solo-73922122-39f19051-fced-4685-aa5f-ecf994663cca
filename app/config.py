"""运行配置：全部可经环境变量覆盖，端口池可配置。"""
from __future__ import annotations

import os
import sys
from dataclasses import dataclass
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
RECEIVER_SCRIPT = Path(__file__).resolve().parent / "receiver.py"


def parse_port_pool(spec: str) -> list[int]:
    """解析 "39610-39619,39700,39710-39712" 形式的端口池，去重保序。"""
    ports: list[int] = []
    for raw_chunk in spec.split(","):
        chunk = raw_chunk.strip()
        if not chunk:
            continue
        if "-" in chunk:
            lo_s, hi_s = chunk.split("-", 1)
            lo, hi = int(lo_s.strip()), int(hi_s.strip())
            if lo > hi:
                lo, hi = hi, lo
            candidates = range(lo, hi + 1)
        else:
            candidates = [int(chunk)]
        for p in candidates:
            if not 1 <= p <= 65535:
                raise ValueError(f"端口超出范围: {p}")
            if p not in ports:
                ports.append(p)
    if not ports:
        raise ValueError("端口池不能为空")
    return ports


def _env_float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    return float(raw)


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    return int(raw)


@dataclass(frozen=True)
class Settings:
    web_host: str = "0.0.0.0"
    web_port: int = 8000
    # 样例接收器绑定地址。容器内需要 0.0.0.0 才能接收到映射流量。
    bind_host: str = "0.0.0.0"
    # 管理器与接收器在同一环境（同一容器/本机），实测走回环。
    probe_host: str = "127.0.0.1"
    pool_spec: str = "39610-39619"
    ready_timeout: float = 10.0
    verify_timeout: float = 5.0
    stop_grace: float = 4.0
    # SIGKILL 之后等待 exit_task 确认退出的时限；超时即判定“退出未确认”并冻结端口
    kill_wait: float = 5.0
    python_executable: str = sys.executable
    receiver_script: Path = RECEIVER_SCRIPT

    @property
    def pool_ports(self) -> list[int]:
        return parse_port_pool(self.pool_spec)


def load_settings() -> Settings:
    return Settings(
        web_host=os.environ.get("WEB_HOST", "0.0.0.0"),
        web_port=_env_int("WEB_PORT", 8000),
        bind_host=os.environ.get("BIND_HOST", "0.0.0.0"),
        probe_host=os.environ.get("PROBE_HOST", "127.0.0.1"),
        pool_spec=os.environ.get("PORT_POOL", "39610-39619"),
        ready_timeout=_env_float("READY_TIMEOUT", 10.0),
        verify_timeout=_env_float("VERIFY_TIMEOUT", 5.0),
        stop_grace=_env_float("STOP_GRACE", 4.0),
        kill_wait=_env_float("KILL_WAIT", 5.0),
    )
