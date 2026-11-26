"""测温终端联调 · 端口池调度台 —— FastAPI 入口。"""
from __future__ import annotations

import contextlib
from pathlib import Path
from typing import Literal

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from .config import Settings, load_settings
from .manager import InstanceManager, OccupierError

STATIC_DIR = Path(__file__).resolve().parent / "static"


class StartInstanceRequest(BaseModel):
    port: int | None = Field(default=None, description="指定池内端口（用于失败归还后重用演示）")
    bind_order: Literal["udp-first", "tcp-first"] = "udp-first"
    ready_delay: float = Field(default=0.0, ge=0.0, le=30.0)
    fail_mode: Literal["crash", "hang"] | None = None
    ready_timeout: float | None = Field(default=None, ge=0.5, le=60.0)
    exit_delay: float = Field(default=0.0, ge=0.0, le=30.0, description="收到停止后延迟退出秒数（模拟退出未确认）")
    name: str | None = Field(default=None, max_length=80)


class OccupyRequest(BaseModel):
    port: int | None = None
    proto: Literal["tcp", "udp", "both"] = "tcp"


class ReportRequest(BaseModel):
    message: str | None = Field(default=None, max_length=500)
    temperature_c: float | None = Field(default=None, ge=-100.0, le=1000.0)


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or load_settings()

    @contextlib.asynccontextmanager
    async def lifespan(app: FastAPI):
        manager = InstanceManager(settings)
        app.state.manager = manager
        try:
            yield
        finally:
            await manager.aclose()

    app = FastAPI(
        title="测温终端联调 · 端口池调度台",
        version="1.0.0",
        description="UDP 收上报 / TCP 查探活，两路实测回报实例号后才交付端口；冲突换端口，回收后归还端口池。",
        lifespan=lifespan,
    )
    app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

    def manager() -> InstanceManager:
        return app.state.manager  # type: ignore[no-any-return]

    @app.get("/", include_in_schema=False)
    async def index() -> FileResponse:
        return FileResponse(str(STATIC_DIR / "index.html"))

    @app.get("/api/health")
    async def health() -> dict:
        return {"status": "ok", "service": "thermo-port-console"}

    @app.get("/api/state")
    async def get_state() -> dict:
        return manager().snapshot()

    @app.post("/api/instances", status_code=201)
    async def create_instance(req: StartInstanceRequest) -> dict:
        mgr = manager()
        if req.port is not None and req.port not in mgr.pool.ports:
            raise HTTPException(status_code=400, detail=f"端口 {req.port} 不在端口池 {mgr.pool.ports} 内")
        if req.port is not None and mgr.pool.frozen_of(req.port) is not None:
            raise HTTPException(
                status_code=409,
                detail=(
                    f"端口 {req.port} 因上一实例接收器退出未确认仍处于冻结状态，"
                    f"确认退出前不能指定该端口启动"
                ),
            )
        if req.port is not None and mgr.pool.owner_of(req.port) is not None:
            raise HTTPException(status_code=409, detail=f"端口 {req.port} 已被其他环境占用")
        rec = await mgr.start_instance(
            port=req.port,
            bind_order=req.bind_order,
            ready_delay=req.ready_delay,
            fail_mode=req.fail_mode,
            ready_timeout=req.ready_timeout,
            exit_delay=req.exit_delay,
            name=req.name,
        )
        return rec.to_dict()

    @app.get("/api/instances/{instance_id}")
    async def get_instance(instance_id: str) -> dict:
        rec = manager().instances.get(instance_id)
        if rec is None:
            raise HTTPException(status_code=404, detail="实例不存在")
        return rec.to_dict()

    @app.post("/api/instances/{instance_id}/stop")
    async def stop_instance(instance_id: str) -> dict:
        mgr = manager()
        if instance_id not in mgr.instances:
            raise HTTPException(status_code=404, detail="实例不存在")
        rec = await mgr.stop_instance(instance_id)
        return rec.to_dict()

    @app.delete("/api/instances/{instance_id}")
    async def delete_instance(instance_id: str) -> dict:
        mgr = manager()
        try:
            await mgr.remove_instance(instance_id)
        except KeyError:
            raise HTTPException(status_code=404, detail="实例不存在")
        except RuntimeError as exc:
            raise HTTPException(status_code=409, detail=str(exc))
        return {"deleted": instance_id}

    @app.post("/api/instances/{instance_id}/report")
    async def send_report(instance_id: str, req: ReportRequest) -> dict:
        mgr = manager()
        try:
            result = await mgr.send_report(instance_id, req.message, req.temperature_c)
        except KeyError:
            raise HTTPException(status_code=404, detail="实例不存在")
        except RuntimeError as exc:
            raise HTTPException(status_code=409, detail=str(exc))
        return result

    @app.post("/api/occupiers", status_code=201)
    async def create_occupier(req: OccupyRequest) -> dict:
        mgr = manager()
        try:
            occ = mgr.occupy(req.proto, req.port)
        except OccupierError as exc:
            raise HTTPException(status_code=409, detail=str(exc))
        return occ.to_dict()

    @app.delete("/api/occupiers/{occupier_id}")
    async def delete_occupier(occupier_id: str) -> dict:
        mgr = manager()
        try:
            mgr.release_occupier(occupier_id)
        except KeyError:
            raise HTTPException(status_code=404, detail="占用记录不存在")
        return {"released": occupier_id}

    @app.exception_handler(Exception)
    async def unhandled_exception_handler(_request, exc: Exception) -> JSONResponse:
        return JSONResponse(status_code=500, content={"detail": repr(exc)})

    return app


app = create_app()
