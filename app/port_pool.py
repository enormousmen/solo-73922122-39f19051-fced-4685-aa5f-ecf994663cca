"""端口池：只做逻辑占用登记。

外部单路占用（演示用 occupier）不登记在池中，因此分配器仍会先选中它，
随后由真实绑定冲突触发"释放另一侧 -> 换端口"的完整路径。
"""
from __future__ import annotations

from threading import Lock


class PortPoolError(RuntimeError):
    pass


class PortPool:
    def __init__(self, ports: list[int]):
        if not ports:
            raise PortPoolError("端口池不能为空")
        self._ports = list(dict.fromkeys(ports))
        self._owner: dict[int, str] = {}
        self._lock = Lock()

    @property
    def ports(self) -> list[int]:
        return list(self._ports)

    def allocate(
        self,
        instance_id: str,
        preferred: int | None = None,
        exclude: set[int] | None = None,
    ) -> int:
        """占用一个端口。preferred 空闲则优先；否则取池中第一个未占用且未排除的。"""
        excluded = exclude or set()
        with self._lock:
            if preferred is not None:
                if preferred not in self._ports:
                    raise PortPoolError(f"端口 {preferred} 不在可配置端口池内")
                if preferred in excluded:
                    pass  # 显式要求但已在本次尝试中排除：落到下面的自动选择
                elif preferred not in self._owner:
                    self._owner[preferred] = instance_id
                    return preferred
                elif self._owner[preferred] == instance_id:
                    return preferred
            for p in self._ports:
                if p in excluded:
                    continue
                if p not in self._owner:
                    self._owner[p] = instance_id
                    return p
            raise PortPoolError("端口池已耗尽：没有可分配的端口")

    def release(self, port: int, instance_id: str | None = None) -> bool:
        """归还端口。指定 instance_id 时仅当属主匹配才释放。"""
        with self._lock:
            owner = self._owner.get(port)
            if owner is None:
                return False
            if instance_id is not None and owner != instance_id:
                return False
            del self._owner[port]
            return True

    def owner_of(self, port: int) -> str | None:
        with self._lock:
            return self._owner.get(port)

    def allocated(self) -> dict[int, str]:
        with self._lock:
            return dict(self._owner)

    def available(self) -> list[int]:
        with self._lock:
            return [p for p in self._ports if p not in self._owner]
