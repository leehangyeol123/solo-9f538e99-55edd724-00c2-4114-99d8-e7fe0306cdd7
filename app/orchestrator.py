"""演练编排核心。

职责：
1. 按配置为每个服务分配本地端口，并以“真实子进程”方式拉起 app/sample_service.py；
2. 等待所有样例服务 /health 就绪；
3. 按调用图调度关停：
   - 一个服务只有在它的全部 caller 进程都“实际退出并被 wait 回收”后才进入可关停集合；
   - asyncio.Semaphore(parallel_limit) 限制同时处于 SIGTERM→退出确认区间的进程数，
     信号量在进程回收、状态落盘之后才释放；
   - 从发出 SIGTERM 的单调时刻起算宽限期，超时仍存活则发 SIGKILL；
4. 采集样例服务回调的写入回执 / 收到的写入 / 退出原因，落盘 runs/<drill_id>/。
"""

from __future__ import annotations

import asyncio
import json
import os
import signal
import socket
import subprocess
import sys
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import httpx

from .graph import build_graph
from .schemas import DrillCreate, ServiceSpec

BASE_DIR = Path(__file__).resolve().parent.parent
APP_DIR = Path(__file__).resolve().parent
RUNS_DIR = Path(os.environ.get("DRILL_RUNS_DIR", str(BASE_DIR / "runs")))
# 样例子进程回调控制面用的地址。容器内控制面与样例同容器，走 127.0.0.1。
ORCH_BASE_URL = os.environ.get("ORCHESTRATOR_BASE_URL", "http://127.0.0.1:8000").rstrip("/")
SAMPLE_SCRIPT = APP_DIR / "sample_service.py"


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def iso_after_seconds(seconds: float) -> str:
    return (datetime.now(timezone.utc) + timedelta(seconds=seconds)).isoformat(timespec="microseconds")


def free_tcp_port() -> int:
    """分配一个当前空闲的 127.0.0.1 端口（演练场景，极小概率竞态可忽略）。"""
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])
    finally:
        sock.close()


@dataclass
class ServiceState:
    spec: ServiceSpec
    port: int
    log_path: Path
    pid: int | None = None
    proc: asyncio.subprocess.Process | None = None
    log_handle: Any = None
    status: str = "pending"
    error: str | None = None
    started_at: str | None = None
    ready_at: str | None = None
    sigterm_at: str | None = None
    grace_deadline_at: str | None = None
    sigkill_at: str | None = None
    exit_at: str | None = None
    exit_code: int | None = None
    exit_reason: str | None = None
    finalize_started_at: str | None = None
    receipts: list[dict] = field(default_factory=list)
    received_writes: list[dict] = field(default_factory=list)
    report_received: bool = False
    events: list[dict] = field(default_factory=list)

    def add_event(self, event: str, **detail: Any) -> None:
        self.events.append({"at": now_iso(), "event": event, **detail})

    def apply_report(self, payload: dict) -> None:
        if payload.get("receipts") is not None:
            self.receipts = list(payload["receipts"])
        if payload.get("received_writes") is not None:
            self.received_writes = list(payload["received_writes"])
        finalize = payload.get("finalize") or {}
        if finalize.get("started_at"):
            self.finalize_started_at = finalize["started_at"]
        self.report_received = True
        self.add_event("report_received", receipts=len(self.receipts),
                       received=len(self.received_writes))

    def to_dict(self) -> dict:
        return {
            "name": self.spec.name,
            "status": self.status,
            "pid": self.pid,
            "port": self.port,
            "config": self.spec.model_dump(),
            "error": self.error,
            "started_at": self.started_at,
            "ready_at": self.ready_at,
            "sigterm_at": self.sigterm_at,
            "grace_deadline_at": self.grace_deadline_at,
            "sigkill_at": self.sigkill_at,
            "exit_at": self.exit_at,
            "exit_code": self.exit_code,
            "exit_reason": self.exit_reason,
            "finalize_started_at": self.finalize_started_at,
            "write_receipts": self.receipts,
            "received_writes": self.received_writes,
            "report_received": self.report_received,
            "events": self.events,
        }


@dataclass
class Drill:
    id: str
    name: str
    config: DrillCreate
    created_at: str
    dir: Path
    services: dict[str, ServiceState]
    callers: dict[str, list[str]]
    callees: dict[str, list[str]]
    status: str = "created"
    error: str | None = None
    events: list[dict] = field(default_factory=list)
    task: asyncio.Task | None = None
    cancel_requested: bool = False
    started_at: str | None = None
    finished_at: str | None = None

    def add_event(self, event: str, **detail: Any) -> None:
        self.events.append({"at": now_iso(), "event": event, **detail})

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "name": self.name,
            "status": self.status,
            "error": self.error,
            "created_at": self.created_at,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "cancel_requested": self.cancel_requested,
            "parallel_limit": self.config.parallel_limit,
            "startup_timeout_seconds": self.config.startup_timeout_seconds,
            "edges": [e.model_dump() for e in self.config.edges],
            "callers": self.callers,
            "callees": self.callees,
            "orchestrator_base_url": ORCH_BASE_URL,
            "run_dir": str(self.dir),
            "services": [s.to_dict() for s in self.services.values()],
            "events": self.events,
        }


class DrillManager:
    def __init__(self) -> None:
        self.drills: dict[str, Drill] = {}

    # ------------------------------------------------------------------ 创建
    def create(self, config: DrillCreate) -> Drill:
        # 图校验失败会抛 GraphValidationError，由路由层转 400（整轮拒绝）
        callers, callees = build_graph(config)

        drill_id = uuid.uuid4().hex[:12]
        run_dir = RUNS_DIR / drill_id
        (run_dir / "logs").mkdir(parents=True, exist_ok=True)
        (run_dir / "reports").mkdir(parents=True, exist_ok=True)

        services: dict[str, ServiceState] = {}
        for spec in config.services:
            services[spec.name] = ServiceState(
                spec=spec,
                port=free_tcp_port(),
                log_path=run_dir / "logs" / f"{spec.name}.log",
            )

        drill = Drill(
            id=drill_id,
            name=config.name,
            config=config,
            created_at=now_iso(),
            dir=run_dir,
            services=services,
            callers=callers,
            callees=callees,
        )
        drill.add_event(
            "drill_created",
            service_count=len(services),
            edge_count=len(config.edges),
            parallel_limit=config.parallel_limit,
        )
        self.drills[drill_id] = drill
        self.persist(drill)
        return drill

    def get(self, drill_id: str) -> Drill | None:
        return self.drills.get(drill_id)

    def list_summaries(self) -> list[dict]:
        out = []
        for d in self.drills.values():
            out.append(
                {
                    "id": d.id,
                    "name": d.name,
                    "status": d.status,
                    "created_at": d.created_at,
                    "started_at": d.started_at,
                    "finished_at": d.finished_at,
                    "parallel_limit": d.config.parallel_limit,
                    "services": [
                        {"name": s.name, "status": s.status, "exit_reason": s.exit_reason}
                        for s in d.services.values()
                    ],
                }
            )
        return list(reversed(out))

    def persist(self, drill: Drill) -> None:
        """把当前状态快照写到 runs/<id>/drill.json，便于交付核对与排障。"""
        try:
            tmp = drill.dir / "drill.json.tmp"
            tmp.write_text(
                json.dumps(drill.to_dict(), ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
            tmp.replace(drill.dir / "drill.json")
        except Exception:  # 落盘失败不应影响演练本身
            pass

    # ------------------------------------------------------------- 报告回调
    def apply_report(self, drill: Drill, name: str, payload: dict) -> bool:
        st = drill.services.get(name)
        if st is None:
            return False
        st.apply_report(payload)
        self.persist(drill)
        return True

    def apply_progress(self, drill: Drill, name: str, payload: dict) -> bool:
        st = drill.services.get(name)
        if st is None:
            return False
        if payload.get("event") == "finalize_started":
            st.finalize_started_at = payload.get("at") or now_iso()
            st.add_event("finalize_started", delay_seconds=payload.get("delay_seconds"))
            self.persist(drill)
        return True

    def read_log_tail(self, drill: Drill, name: str, tail: int = 200) -> list[str]:
        st = drill.services.get(name)
        if st is None or not st.log_path.exists():
            return []
        try:
            lines = st.log_path.read_text(encoding="utf-8", errors="replace").splitlines()
            return lines[-tail:]
        except Exception:
            return []

    # --------------------------------------------------------------- 启动流水线
    async def run_pipeline(self, drill: Drill) -> None:
        """后台任务：拉起子进程 → 健康检查 → 调度关停。"""
        try:
            drill.status = "starting"
            drill.started_at = now_iso()
            drill.add_event("pipeline_started", orchestrator_base_url=ORCH_BASE_URL)
            self.persist(drill)

            await self._spawn_all(drill)

            drill.status = "running"
            drill.add_event("all_services_ready")
            self.persist(drill)

            await self._run_shutdown(drill)
        except asyncio.CancelledError:
            drill.status = "cancelled"
            drill.finished_at = now_iso()
            self.persist(drill)
            raise
        except Exception as exc:  # 拉起/健康检查失败等
            drill.status = "failed"
            drill.error = f"{type(exc).__name__}: {exc}"
            drill.finished_at = now_iso()
            drill.add_event("pipeline_failed", error=drill.error)
            await self._terminate_all(drill)
            self.persist(drill)

    async def _spawn_all(self, drill: Drill) -> None:
        """为每个服务启动一个真实 Python 子进程（样例 FastAPI 服务）。"""
        for st in drill.services.values():
            deps_env = [
                {"name": callee, "url": f"http://127.0.0.1:{drill.services[callee].port}"}
                for callee in drill.callees[st.spec.name]
            ]
            env = os.environ.copy()
            env.update(
                {
                    "SERVICE_NAME": st.spec.name,
                    "SERVICE_PORT": str(st.port),
                    "DRILL_ID": drill.id,
                    "ORCHESTRATOR_URL": ORCH_BASE_URL,
                    "DRILL_RUNS_DIR": str(RUNS_DIR),
                    "DEPS_JSON": json.dumps(deps_env, ensure_ascii=False),
                    "FINALIZE_DELAY_SECONDS": str(st.spec.finalize_delay_seconds),
                    "IGNORE_SIGTERM": "1" if st.spec.ignore_sigterm else "0",
                    "WRITE_ATTEMPTS": str(st.spec.write_attempts),
                    "WRITE_TIMEOUT_SECONDS": str(st.spec.write_timeout_seconds),
                    "PYTHONUNBUFFERED": "1",
                    "PYTHONPATH": str(BASE_DIR) + os.pathsep + env.get("PYTHONPATH", ""),
                }
            )

            st.log_path.parent.mkdir(parents=True, exist_ok=True)
            log_handle = st.log_path.open("wb")
            st.log_handle = log_handle
            st.started_at = now_iso()
            st.status = "starting"
            st.add_event("spawning", port=st.port, script=str(SAMPLE_SCRIPT))

            try:
                proc = await asyncio.create_subprocess_exec(
                    sys.executable,
                    str(SAMPLE_SCRIPT),
                    cwd=str(BASE_DIR),
                    env=env,
                    stdout=log_handle,
                    stderr=subprocess.STDOUT,
                    start_new_session=True,  # 独立进程组，便于整组清理
                )
            except Exception as exc:
                st.status = "spawn_failed"
                st.error = f"{type(exc).__name__}: {exc}"
                st.add_event("spawn_failed", error=st.error)
                raise

            st.proc = proc
            st.pid = proc.pid
            st.add_event("process_spawned", pid=proc.pid)
            self.persist(drill)

        # 轮询 /health，直到全部就绪或超时/提前退出
        deadline = time.monotonic() + drill.config.startup_timeout_seconds
        pending = dict(drill.services)
        async with httpx.AsyncClient(timeout=1.0) as client:
            while pending and time.monotonic() < deadline:
                for name in list(pending):
                    st = pending[name]
                    if st.proc is not None and st.proc.returncode is not None:
                        tail = self.read_log_tail(drill, name, 60)
                        raise RuntimeError(
                            f"服务 {name} 子进程提前退出(exit={st.proc.returncode})。"
                            f"日志末尾: {' | '.join(tail[-12:])}"
                        )
                    try:
                        resp = await client.get(f"http://127.0.0.1:{st.port}/health")
                        if resp.status_code == 200 and resp.json().get("ok") is True:
                            st.ready_at = now_iso()
                            st.status = "running"
                            st.add_event("health_ok")
                            del pending[name]
                    except Exception:
                        await asyncio.sleep(0.15)

            if pending:
                names = ", ".join(pending)
                for name, st in pending.items():
                    st.error = "health check timeout"
                    st.add_event("health_timeout")
                raise TimeoutError(
                    f"以下服务在 {drill.config.startup_timeout_seconds}s 内未通过健康检查: {names}"
                )

    async def _terminate_all(self, drill: Drill) -> None:
        for st in drill.services.values():
            if st.proc is not None and st.proc.returncode is None:
                try:
                    st.proc.send_signal(signal.SIGKILL)
                except ProcessLookupError:
                    pass
        for st in drill.services.values():
            if st.proc is not None:
                try:
                    await asyncio.wait_for(st.proc.wait(), timeout=3)
                except Exception:
                    pass
            try:
                if st.log_handle is not None:
                    st.log_handle.close()
            except Exception:
                pass

    # ------------------------------------------------------------- 关停调度
    async def _run_shutdown(self, drill: Drill) -> None:
        """按 caller 退出驱动 + 并行名额上限调度整轮关停。"""
        semaphore = asyncio.Semaphore(drill.config.parallel_limit)
        exited: set[str] = set()
        launched: set[str] = set()
        tasks: dict[str, asyncio.Task] = {}

        drill.add_event(
            "shutdown_scheduler_started",
            parallel_limit=drill.config.parallel_limit,
            initial_eligible=[
                name
                for name in drill.services
                if not drill.callers.get(name)
            ],
        )
        self.persist(drill)

        try:
            while len(exited) < len(drill.services):
                # 找出“所有 caller 均已实际退出”且尚未下发关停任务的服务
                for name, st in drill.services.items():
                    if name in launched:
                        continue
                    waiting = drill.callers.get(name, [])
                    if all(caller in exited for caller in waiting):
                        launched.add(name)
                        task = asyncio.create_task(
                            self._shutdown_one(drill, st, semaphore, exited)
                        )
                        tasks[name] = task
                        # 任务在拿到名额后才会把状态置为 signaling；此处先标记排队
                        st.status = "queued"
                        st.add_event("scheduled", waiting_on_callers=waiting)

                if not tasks:
                    raise RuntimeError("调度停滞：图为 DAG 却没有可执行的关停任务")

                # 任一下发的关停任务完成（进程已回收、名额已释放）即重新评估
                done, _ = await asyncio.wait(
                    set(tasks.values()), return_when=asyncio.FIRST_COMPLETED
                )
                for task in done:
                    name = next(n for n, t in tasks.items() if t is task)
                    tasks.pop(name, None)
                    if task.cancelled():
                        drill.add_event("shutdown_task_cancelled", service=name)
                    elif task.exception() is not None:
                        drill.add_event(
                            "shutdown_task_error",
                            service=name,
                            error=repr(task.exception()),
                        )

            if tasks:
                await asyncio.gather(*tasks.values(), return_exceptions=True)

            drill.status = "cancelled" if drill.cancel_requested else "completed"
            drill.add_event(drill.status, exited_count=len(exited))
        except asyncio.CancelledError:
            drill.status = "cancelled"
            drill.add_event("scheduler_cancelled")
            raise
        except Exception as exc:
            drill.status = "failed"
            drill.error = f"{type(exc).__name__}: {exc}"
            drill.add_event("shutdown_scheduler_failed", error=drill.error)
        finally:
            drill.finished_at = now_iso()
            self.persist(drill)

    async def _shutdown_one(
        self,
        drill: Drill,
        st: ServiceState,
        semaphore: asyncio.Semaphore,
        exited: set[str],
    ) -> None:
        """单个服务的关停全过程：占名额 → SIGTERM → 宽限等待 → 超时 SIGKILL → 回收。"""
        name = st.spec.name
        try:
            # 名额从这里占用；async with 退出发生在进程回收与状态记录之后，
            # 从而保证“确认进程退出才腾出关停名额”。
            async with semaphore:
                st.status = "signaling"
                st.add_event("slot_acquired", parallel_limit=drill.config.parallel_limit)
                proc = st.proc

                if proc is None:
                    st.status = "exited"
                    st.exit_reason = "no_managed_process"
                    st.exit_at = now_iso()
                    exited.add(name)
                    return

                grace = st.spec.grace_seconds
                st.grace_deadline_at = iso_after_seconds(grace)
                term_delivered = True
                try:
                    proc.send_signal(signal.SIGTERM)
                except ProcessLookupError:
                    # 进程可能已被 cancel 流程的 SIGKILL 提前结束
                    term_delivered = False
                if term_delivered:
                    st.sigterm_at = now_iso()
                    st.add_event(
                        "sigterm_sent",
                        pid=st.pid,
                        grace_seconds=grace,
                        grace_deadline_at=st.grace_deadline_at,
                    )
                else:
                    st.add_event("sigterm_skipped_process_already_gone", pid=st.pid)
                self.persist(drill)

                # 单独持有 wait 任务，宽限超时只取消等待、不影响进程与后续回收
                wait_task = asyncio.create_task(proc.wait())
                grace_expired = False
                try:
                    await asyncio.wait_for(asyncio.shield(wait_task), timeout=grace)
                except asyncio.TimeoutError:
                    grace_expired = True
                    st.sigkill_at = now_iso()
                    try:
                        proc.send_signal(signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    st.add_event(
                        "sigkill_sent",
                        reason="grace_expired",
                        grace_seconds=grace,
                        sigkill_at=st.sigkill_at,
                    )
                    self.persist(drill)

                return_code = await wait_task
                st.exit_code = return_code
                st.exit_at = now_iso()

                # 读取样例进程落盘的报告作为 HTTP 回调之外的兜底通道
                self._merge_report_file(drill, st)

                st.exit_reason = self._classify_exit(
                    st,
                    return_code,
                    grace_expired,
                    drill.cancel_requested,
                    has_deps=bool(drill.callees.get(name)),
                )
                st.status = "exited"
                st.add_event(
                    "process_exited",
                    exit_code=return_code,
                    exit_reason=st.exit_reason,
                    grace_expired=grace_expired,
                )
                self.persist(drill)
                exited.add(name)
        except asyncio.CancelledError:
            try:
                if st.proc is not None and st.proc.returncode is None:
                    st.proc.send_signal(signal.SIGKILL)
            except Exception:
                pass
            raise
        finally:
            try:
                if st.log_handle is not None:
                    st.log_handle.close()
                    st.log_handle = None
            except Exception:
                pass

    @staticmethod
    def _classify_exit(
        st: ServiceState,
        return_code: int,
        grace_expired: bool,
        cancel_requested: bool,
        has_deps: bool,
    ) -> str:
        if grace_expired:
            if st.spec.ignore_sigterm:
                return "sigkill_after_grace__sigterm_ignored"
            if st.finalize_started_at:
                return "sigkill_after_grace__finalize_incomplete"
            return "sigkill_after_grace__still_running"
        if cancel_requested and return_code == -signal.SIGKILL:
            return "cancelled_by_user_sigkill"
        if return_code == 0:
            receipts_ok = bool(st.receipts) and all(r.get("ok") for r in st.receipts)
            if receipts_ok or (not has_deps and not st.receipts):
                return "clean_exit_after_final_writes"
            return "clean_exit_but_receipts_incomplete"
        if return_code == 2:
            return "finalize_failed_write_not_acknowledged"
        if return_code < 0:
            return f"terminated_by_signal_{-return_code}"
        return f"exited_nonzero_code_{return_code}"

    def _merge_report_file(self, drill: Drill, st: ServiceState) -> None:
        # HTTP 回调已采集过报告时无需再用文件兜底（避免重复事件）
        if st.report_received:
            return
        report_path = drill.dir / "reports" / f"{st.spec.name}.json"
        if not report_path.exists():
            return
        try:
            payload = json.loads(report_path.read_text(encoding="utf-8"))
            st.apply_report(payload)
        except Exception:
            pass

    async def cancel(self, drill: Drill) -> Drill:
        """请求取消：对所有仍在运行的子进程直接发 SIGKILL。

        不强制取消调度任务：SIGKILL 后各关停协程会自然回收并推进图，
        最终状态为 cancelled（若整轮已结束则保持终态）。
        """
        drill.cancel_requested = True
        drill.add_event("cancel_requested")
        for st in drill.services.values():
            if st.proc is not None and st.proc.returncode is None:
                try:
                    st.proc.send_signal(signal.SIGKILL)
                    st.add_event("cancel_sigkill")
                except ProcessLookupError:
                    pass
        self.persist(drill)
        return drill

    async def shutdown_all_processes(self) -> None:
        """控制面进程退出时的兜底清理，避免样例子进程成为孤儿。"""
        for drill in self.drills.values():
            await self._terminate_all(drill)
