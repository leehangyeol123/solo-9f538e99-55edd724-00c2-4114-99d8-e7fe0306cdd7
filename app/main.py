"""FastAPI 控制面：关停演练的配置入口、编排触发与结果查询。

启动（本地）：
    python3 -m uvicorn app.main:app --host 127.0.0.1 --port 8000
然后打开 http://127.0.0.1:8000/docs 填写配置。
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse

from .graph import GraphValidationError
from .orchestrator import DrillManager
from .schemas import DrillCreate, ProgressEvent, ServiceReport, WriteResultEvent

WEB_DIR = Path(__file__).resolve().parent.parent / "web"

EXAMPLE_PARALLEL: dict[str, Any] = {
    "name": "parallel-clean-drill",
    "parallel_limit": 2,
    "startup_timeout_seconds": 20,
    "services": [
        {"name": "web", "grace_seconds": 15, "finalize_delay_seconds": 1.2},
        {"name": "worker", "grace_seconds": 15, "finalize_delay_seconds": 0.8},
        {"name": "ingest", "grace_seconds": 15, "finalize_delay_seconds": 0.4},
        {"name": "api", "grace_seconds": 15, "finalize_delay_seconds": 0.6},
        {"name": "db", "grace_seconds": 15, "finalize_delay_seconds": 0.0},
    ],
    "edges": [
        {"caller": "web", "callee": "api"},
        {"caller": "worker", "callee": "api"},
        {"caller": "ingest", "callee": "api"},
        {"caller": "api", "callee": "db"},
    ],
}

EXAMPLE_KILL: dict[str, Any] = {
    "name": "grace-timeout-kill-drill",
    "parallel_limit": 3,
    "startup_timeout_seconds": 20,
    "services": [
        {"name": "slow", "grace_seconds": 1.2, "finalize_delay_seconds": 6.0},
        {"name": "stubborn", "grace_seconds": 1.0, "finalize_delay_seconds": 0.0,
         "ignore_sigterm": True},
        {"name": "down", "grace_seconds": 10, "finalize_delay_seconds": 0.3},
        {"name": "store", "grace_seconds": 10, "finalize_delay_seconds": 0.0},
    ],
    "edges": [
        {"caller": "slow", "callee": "down"},
        {"caller": "down", "callee": "store"},
    ],
}

EXAMPLE_CYCLE_INVALID: dict[str, Any] = {
    "name": "cycle-must-be-rejected",
    "parallel_limit": 2,
    "services": [
        {"name": "a", "grace_seconds": 5},
        {"name": "b", "grace_seconds": 5},
    ],
    "edges": [
        {"caller": "a", "callee": "b"},
        {"caller": "b", "callee": "a"},
    ],
}

# 演示 A“下游拒收”：caller 同时依赖三个服务，flaky 一律 503 拒收
# （caller 按 write_attempts 重试到上限），sluggish 慢响应、healthy 正常。
# 关键观察：flaky 失败不短路，sluggish/healthy 仍用空闲在途名额完成写入；
# caller 最终因存在未获回执的依赖以码 2 退出（finalize_failed_write_not_acknowledged）。
EXAMPLE_REJECT: dict[str, Any] = {
    "name": "downstream-reject-drill",
    "parallel_limit": 2,
    "startup_timeout_seconds": 20,
    "services": [
        {
            "name": "caller",
            "grace_seconds": 30,
            "finalize_delay_seconds": 0.0,
            "write_attempts": 3,
            "write_timeout_seconds": 2.0,
        },
        {"name": "flaky", "grace_seconds": 10, "reject_writes": True},
        {"name": "sluggish", "grace_seconds": 10, "last_write_delay_seconds": 1.2},
        {"name": "healthy", "grace_seconds": 10},
    ],
    "edges": [
        {"caller": "caller", "callee": "flaky"},
        {"caller": "caller", "callee": "sluggish"},
        {"caller": "caller", "callee": "healthy"},
    ],
}

# 演示 B“慢响应 + 强停”：sluggish 每笔写入延迟 5s，超过 caller 的 2s 宽限；
# 宽限到期 SIGKILL 时 healthy 的回执早已增量上报并落盘，sluggish 仍在途。
# 关键观察：强停后 healthy 回执仍可查，sluggish 被标 interrupted_by_force_stop，
# caller 退出原因为 finalize_interrupted_by_force_stop。
EXAMPLE_SLOW_FORCE: dict[str, Any] = {
    "name": "slow-downstream-force-stop-drill",
    "parallel_limit": 2,
    "startup_timeout_seconds": 20,
    "services": [
        {
            "name": "caller",
            "grace_seconds": 2.0,
            "finalize_delay_seconds": 0.0,
            "write_attempts": 2,
            "write_timeout_seconds": 3.0,
        },
        {"name": "sluggish", "grace_seconds": 10, "last_write_delay_seconds": 5.0},
        {"name": "healthy", "grace_seconds": 10},
    ],
    "edges": [
        {"caller": "caller", "callee": "sluggish"},
        {"caller": "caller", "callee": "healthy"},
    ],
}


@asynccontextmanager
async def lifespan(app: FastAPI):
    manager: DrillManager = app.state.manager
    try:
        yield
    finally:
        # 控制面退出时兜底杀掉本进程拉起的样例子进程，避免孤儿
        await manager.shutdown_all_processes()


app = FastAPI(
    title="服务关停演练平台 Shutdown Drill",
    version="1.0.0",
    description=(
        "检修前关停一组服务的本地演练：\n\n"
        "1. `POST /api/drills` 提交调用关系、各进程宽限期与并行关停上限（成环返回 400）；\n"
        "2. `POST /api/drills/{id}/start` 拉起真实子进程并开始编排；\n"
        "3. `GET /api/drills/{id}` 轮询每个服务的发信号时刻、写入回执与退出原因。\n\n"
        "方向约定：边 `caller -> callee` 表示 caller 调用 callee；"
        "caller 收尾时向 callee 写最后一笔数据，callee 等所有 caller 实际退出后才被关停。"
    ),
    lifespan=lifespan,
    openapi_tags=[
        {"name": "drills", "description": "演练的创建、启动、取消与结果查询"},
        {"name": "sample-callback", "description": "样例子进程回传报告/进度（由样例自动调用）"},
        {"name": "meta", "description": "健康检查与示例配置"},
    ],
)
app.state.manager = DrillManager()


@app.get("/", include_in_schema=False)
async def dashboard() -> FileResponse:
    return FileResponse(WEB_DIR / "index.html")


@app.get("/api/health", tags=["meta"], summary="控制面健康检查")
async def health() -> dict[str, Any]:
    return {
        "ok": True,
        "service": "shutdown-drill-orchestrator",
        "time": datetime.now(timezone.utc).isoformat(),
    }


@app.get("/api/examples", tags=["meta"], summary="获取可直接粘贴的示例配置")
async def examples() -> dict[str, Any]:
    return {
        "parallel_clean": EXAMPLE_PARALLEL,
        "grace_timeout_and_ignore_kill": EXAMPLE_KILL,
        "downstream_reject": EXAMPLE_REJECT,
        "slow_downstream_force_stop": EXAMPLE_SLOW_FORCE,
        "cycle_rejected_invalid": EXAMPLE_CYCLE_INVALID,
        "note": (
            "cycle_rejected_invalid 提交后应收到 400；"
            "downstream_reject 演示依赖拒收（失败不影响其他依赖、最终码 2）；"
            "slow_downstream_force_stop 演示慢响应触发强停（回执仍可查、未完成依赖被标出）。"
        ),
    }


@app.post(
    "/api/drills",
    tags=["drills"],
    response_model=None,
    status_code=201,
    summary="创建一轮演练（校验调用图；成环整轮拒绝）",
)
async def create_drill(config: DrillCreate) -> dict[str, Any]:
    manager: DrillManager = app.state.manager
    try:
        drill = manager.create(config)
    except GraphValidationError as exc:
        raise HTTPException(
            status_code=400,
            detail={"message": str(exc), "cycle": exc.cycle, "rejected": True},
        ) from exc
    return drill.to_dict()


@app.get("/api/drills", tags=["drills"], summary="列出全部演练（摘要）")
async def list_drills() -> dict[str, Any]:
    return {"drills": app.state.manager.list_summaries()}


@app.get("/api/drills/{drill_id}", tags=["drills"], summary="查询一轮演练的完整状态与结果")
async def get_drill(drill_id: str) -> dict[str, Any]:
    drill = app.state.manager.get(drill_id)
    if drill is None:
        raise HTTPException(status_code=404, detail=f"drill '{drill_id}' not found")
    return drill.to_dict()


@app.post(
    "/api/drills/{drill_id}/start",
    tags=["drills"],
    summary="启动演练：拉起子进程并按图调度关停",
)
async def start_drill(drill_id: str) -> dict[str, Any]:
    manager: DrillManager = app.state.manager
    drill = manager.get(drill_id)
    if drill is None:
        raise HTTPException(status_code=404, detail=f"drill '{drill_id}' not found")
    if drill.status != "created":
        raise HTTPException(
            status_code=409,
            detail=f"drill '{drill_id}' 当前状态为 {drill.status}，只有 created 状态可启动",
        )
    drill.task = asyncio.create_task(manager.run_pipeline(drill))
    return drill.to_dict()


@app.post(
    "/api/drills/{drill_id}/cancel",
    tags=["drills"],
    summary="取消演练：对仍在运行的样例进程直接发 SIGKILL",
)
async def cancel_drill(drill_id: str) -> dict[str, Any]:
    manager: DrillManager = app.state.manager
    drill = manager.get(drill_id)
    if drill is None:
        raise HTTPException(status_code=404, detail=f"drill '{drill_id}' not found")
    if drill.status in ("completed", "failed", "cancelled"):
        return drill.to_dict()
    await manager.cancel(drill)
    return drill.to_dict()


@app.get(
    "/api/drills/{drill_id}/services/{name}/logs",
    tags=["drills"],
    summary="查看某个样例服务子进程的日志末尾",
)
async def service_logs(drill_id: str, name: str, tail: int = 200) -> dict[str, Any]:
    manager: DrillManager = app.state.manager
    drill = manager.get(drill_id)
    if drill is None:
        raise HTTPException(status_code=404, detail=f"drill '{drill_id}' not found")
    if name not in drill.services:
        raise HTTPException(status_code=404, detail=f"service '{name}' not found in drill '{drill_id}'")
    return {"service": name, "tail": max(1, min(tail, 2000)),
            "lines": manager.read_log_tail(drill, name, max(1, min(tail, 2000)))}


@app.post(
    "/api/drills/{drill_id}/services/{name}/report",
    tags=["sample-callback"],
    summary="样例服务收尾报告回调（自动调用）",
)
async def service_report(drill_id: str, name: str, report: ServiceReport) -> dict[str, Any]:
    manager: DrillManager = app.state.manager
    drill = manager.get(drill_id)
    if drill is None:
        raise HTTPException(status_code=404, detail=f"drill '{drill_id}' not found")
    if name not in drill.services:
        raise HTTPException(status_code=404, detail=f"service '{name}' not found")
    payload = report.model_dump()
    manager.apply_report(drill, name, payload)
    return {"ok": True, "accepted": name, "receipts": len(report.receipts)}


@app.post(
    "/api/drills/{drill_id}/services/{name}/progress",
    tags=["sample-callback"],
    summary="样例服务进度回调（如收尾开始，自动调用）",
)
async def service_progress(drill_id: str, name: str, event: ProgressEvent) -> dict[str, Any]:
    manager: DrillManager = app.state.manager
    drill = manager.get(drill_id)
    if drill is None:
        raise HTTPException(status_code=404, detail=f"drill '{drill_id}' not found")
    if name not in drill.services:
        raise HTTPException(status_code=404, detail=f"service '{name}' not found")
    manager.apply_progress(drill, name, event.model_dump())
    return {"ok": True}


@app.post(
    "/api/drills/{drill_id}/services/{name}/write-result",
    tags=["sample-callback"],
    summary="样例服务增量回传单依赖写入结论（每完成一个依赖即调用，自动）",
)
async def service_write_result(
    drill_id: str, name: str, event: WriteResultEvent
) -> dict[str, Any]:
    """增量回执通道：样例每拿到一个依赖的最终结论（成功/重试耗尽）就立即上报。

    因此其他依赖还在等待或在途时，已完成的回执通过
    GET /api/drills/{id}/services/{name}/write-results 即可查询；
    即使进程随后被 SIGKILL，这些回执也已保存在控制面。
    """
    manager: DrillManager = app.state.manager
    drill = manager.get(drill_id)
    if drill is None:
        raise HTTPException(status_code=404, detail=f"drill '{drill_id}' not found")
    if name not in drill.services:
        raise HTTPException(status_code=404, detail=f"service '{name}' not found")
    manager.apply_write_result(drill, name, event.model_dump())
    return {"ok": True, "accepted": name, "target": event.target, "state": event.state}


@app.get(
    "/api/drills/{drill_id}/services/{name}/write-results",
    tags=["drills"],
    summary="按依赖查询某服务的最后一笔写入结果（强停后仍可查，未完成依赖显式标出）",
)
async def service_write_results(drill_id: str, name: str) -> dict[str, Any]:
    manager: DrillManager = app.state.manager
    drill = manager.get(drill_id)
    if drill is None:
        raise HTTPException(status_code=404, detail=f"drill '{drill_id}' not found")
    if name not in drill.services:
        raise HTTPException(status_code=404, detail=f"service '{name}' not found in drill '{drill_id}'")
    result = manager.get_write_results(drill, name)
    assert result is not None
    return result


# 便于 `python -m app.main` 直接启动
if __name__ == "__main__":
    import uvicorn

    uvicorn.run("app.main:app", host="127.0.0.1", port=8000, log_level="info")
