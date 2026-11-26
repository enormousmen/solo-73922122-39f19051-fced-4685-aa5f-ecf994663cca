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
        # 冻结登记：接收器退出未确认时，端口既不能分配给新实例，也不因
        # 实例记录被清除而变成“空闲”。冻结与实例卡片生命周期无关。
        self._frozen: dict[int, str] = {}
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
        """占用一个端口。preferred 空闲则优先；否则取池中第一个未占用、未冻结且未排除的。"""
        excluded = exclude or set()
        with self._lock:
            if preferred is not None:
                if preferred not in self._ports:
                    raise PortPoolError(f"端口 {preferred} 不在可配置端口池内")
                if preferred in excluded:
                    pass  # 显式要求但已在本次尝试中排除：落到下面的自动选择
                elif preferred in self._frozen:
                    raise PortPoolError(
                        f"端口 {preferred} 因上一实例退出未确认被冻结"
                        f"（原属 {self._frozen[preferred]}），暂不能分配"
                    )
                elif preferred not in self._owner:
                    self._owner[preferred] = instance_id
                    return preferred
                elif self._owner[preferred] == instance_id:
                    return preferred
            for p in self._ports:
                if p in excluded or p in self._owner or p in self._frozen:
                    continue
                self._owner[p] = instance_id
                return p
            raise PortPoolError("端口池已耗尽：没有可分配的端口")

    def release(self, port: int, instance_id: str | None = None) -> bool:
        """归还端口。指定 instance_id 时仅当属主匹配才释放。

        属主记录可能已被清除（实例卡片先被移除），此时仍允许原属主清除自己
        留下的冻结标记；若端口已属于别的实例，则绝不释放。
        """
        with self._lock:
            owner = self._owner.get(port)
            frozen_owner = self._frozen.get(port)
            if owner is None:
                if frozen_owner is not None and (instance_id is None or frozen_owner == instance_id):
                    del self._frozen[port]
                    return True
                return False
            if instance_id is not None and owner != instance_id:
                return False
            del self._owner[port]
            if frozen_owner is not None and (instance_id is None or frozen_owner == instance_id):
                del self._frozen[port]
            return True

    def freeze(self, port: int, instance_id: str) -> bool:
        """冻结端口：保留属主登记（若有）并标记为不可分配，直到属主实例确认退出。

        只允许冻结自己名下的端口（或尚无属主的端口），不会把已分给新实例的
        端口误标成旧实例的冻结。
        """
        with self._lock:
            if port not in self._ports:
                return False
            owner = self._owner.get(port)
            if owner is not None and owner != instance_id:
                return False
            existing = self._frozen.get(port)
            if existing is not None and existing != instance_id:
                return False
            self._frozen[port] = instance_id
            # 属主登记必须保留，否则实例卡片被清除后端口看起来就像空闲
            self._owner.setdefault(port, instance_id)
            return True

    def frozen_of(self, port: int) -> str | None:
        with self._lock:
            return self._frozen.get(port)

    def frozen(self) -> dict[int, str]:
        with self._lock:
            return dict(self._frozen)

    def owner_of(self, port: int) -> str | None:
        with self._lock:
            return self._owner.get(port)

    def allocated(self) -> dict[int, str]:
        with self._lock:
            return dict(self._owner)

    def available(self) -> list[int]:
        with self._lock:
            return [p for p in self._ports if p not in self._owner and p not in self._frozen]
