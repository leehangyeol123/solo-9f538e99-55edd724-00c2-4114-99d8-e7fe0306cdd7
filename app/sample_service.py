#!/usr/bin/env python3
"""样例服务：由控制面以“真实子进程”拉起的 FastAPI 服务。

环境变量（由 app/orchestrator.py 注入）：
  SERVICE_NAME              服务名
  SERVICE_PORT              监听端口（127.0.0.1）
  DRILL_ID                  演练 ID
  ORCHESTRATOR_URL          控制面地址，用于回传报告/进度
  DRILL_RUNS_DIR            运行产物根目录（报告文件兜底）
  DEPS_JSON                 依赖列表 [{"name": "orders", "url": "http://127.0.0.1:PORT"}]
  FINALIZE_DELAY_SECONDS    收到 SIGTERM 后、写依赖前的收尾延时
  IGNORE_SIGTERM            "1" 时忽略 SIGTERM
  WRITE_ATTEMPTS            写入失败重试次数（含首次，沿用原配置）
  WRITE_TIMEOUT_SECONDS     单次写入超时（沿用原配置）
  REJECT_WRITES             "1" 时本服务作为被依赖方一律拒收 /internal/last-write（503）
  LAST_WRITE_DELAY_SECONDS  本服务处理每笔 /internal/last-write 前的人为延时（慢响应演练）

关停行为：
  * 主线程安装 SIGTERM 处理器；uvicorn 跑在独立线程的独立事件循环里，
    因此不会覆盖我们的信号处理（uvicorn 仅在主线程安装信号处理器）。
  * 收到 SIGTERM（且未配置忽略）后，在 uvicorn 事件循环中执行收尾：
    可选延时 -> 并发向每个依赖 POST /internal/last-write（同一调用方最多
    MAX_IN_FLIGHT_WRITES=2 笔请求同时在途；单个依赖拒收/超时只占它自己的名额，
    其他依赖继续用空闲名额写入），每个依赖各自重试到成功或耗尽次数；
    每拿到一个依赖的最终结果就立即增量回传控制面并刷新落盘快照
    （因此随后被 SIGKILL，已拿到的回执也不会丢）-> 全部依赖均有成功回执才
    置 server.should_exit 以码 0 退出；有依赖未成功则以码 2 退出。
  * IGNORE_SIGTERM=1 时信号处理器为空操作，进程只能被 SIGKILL 结束。
"""

from __future__ import annotations

import asyncio
import json
import os
import signal
import sys
import threading
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx
import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


# ---------------------------------------------------------------- 配置
NAME = os.environ.get("SERVICE_NAME", "sample")
PORT = int(os.environ.get("SERVICE_PORT", "8091"))
DRILL_ID = os.environ.get("DRILL_ID", "")
ORCH_URL = os.environ.get("ORCHESTRATOR_URL", "").rstrip("/")
RUNS_DIR = os.environ.get(
    "DRILL_RUNS_DIR", str(Path(__file__).resolve().parent.parent / "runs")
)
FINALIZE_DELAY = float(os.environ.get("FINALIZE_DELAY_SECONDS", "0") or "0")
IGNORE_SIGTERM = os.environ.get("IGNORE_SIGTERM", "0") == "1"
WRITE_ATTEMPTS = max(1, int(os.environ.get("WRITE_ATTEMPTS", "3")))
WRITE_TIMEOUT = float(os.environ.get("WRITE_TIMEOUT_SECONDS", "5") or "5")
# 被依赖方行为：拒收（503）与慢响应（处理前 sleep），用于 /docs 演练
REJECT_WRITES = os.environ.get("REJECT_WRITES", "0") == "1"
LAST_WRITE_DELAY = float(os.environ.get("LAST_WRITE_DELAY_SECONDS", "0") or "0")
# 同一调用方（本进程）同时在途的最后一笔写入请求上限
MAX_IN_FLIGHT_WRITES = 2
try:
    DEPS: list[dict[str, str]] = json.loads(os.environ.get("DEPS_JSON", "[]") or "[]")
except json.JSONDecodeError:
    DEPS = []


def log(msg: str) -> None:
    print(f"[sample:{NAME} pid={os.getpid()} {now_iso()}] {msg}", flush=True)


# ---------------------------------------------------------------- HTTP 应用
app = FastAPI(title=f"sample-service-{NAME}", version="1.0.0")

_state_lock = threading.Lock()
received_writes: list[dict[str, Any]] = []
outgoing_receipts: list[dict[str, Any]] = []
# 按依赖名记录的写入状态：pending / in_flight / acknowledged /
# failed_attempts_exhausted / interrupted_by_force_stop
# 每完成一个依赖的写入（成功或重试耗尽）就立即增量落盘并回调控制面，
# 这样即使进程随后被 SIGKILL，已收到的回执仍然可查。
write_results: dict[str, dict[str, Any]] = {}
finalize_info: dict[str, Any] = {
    "started_at": None,
    "finished_at": None,
    "ok": False,
    "error": None,
}
_finalize_started = threading.Event()


def _init_write_results() -> None:
    """为每个依赖预置 pending 占位，等待中的依赖也能在状态接口里看到。"""
    with _state_lock:
        for dep in DEPS:
            name = dep.get("name", "?")
            write_results.setdefault(
                name,
                {
                    "target": name,
                    "state": "pending",
                    "ok": False,
                    "attempts": 0,
                    "requested_at": None,
                    "finished_at": None,
                    "status_code": None,
                    "latency_ms": None,
                    "response": None,
                    "error": None,
                },
            )


_init_write_results()


def _mark_interrupted() -> None:
    """收尾尚未结束又收到终止信号时，把 pending/in_flight 的依赖标记为
    interrupted_by_force_stop 并原子落盘（SIGKILL 前的最后一次状态留存）。"""
    snapshot: dict[str, Any] | None = None
    with _state_lock:
        changed = False
        for item in write_results.values():
            if item.get("state") in ("pending", "in_flight"):
                item["state"] = "interrupted_by_force_stop"
                item["ok"] = False
                item["error"] = "finalize interrupted by force stop before acknowledgement"
                item["finished_at"] = now_iso()
                changed = True
        if changed:
            finalize_info["error"] = "finalize interrupted by force stop"
            snapshot = build_report_payload_locked()
    if changed:
        log("收尾被强停打断：未完成依赖已标记 interrupted_by_force_stop 并落盘")
        write_report_file(snapshot)


@app.get("/health")
async def health() -> dict[str, Any]:
    return {
        "ok": True,
        "service": NAME,
        "pid": os.getpid(),
        "ignores_sigterm": IGNORE_SIGTERM,
        "reject_writes": REJECT_WRITES,
        "last_write_delay_seconds": LAST_WRITE_DELAY,
        "finalize_delay_seconds": FINALIZE_DELAY,
        "time": now_iso(),
    }


@app.post("/internal/last-write")
async def last_write(request: Request):
    """被依赖方接收调用方收尾时写出的“最后一笔数据”，返回成功回执。

    REJECT_WRITES=1 时一律 503 拒收（演练依赖拒收）；
    LAST_WRITE_DELAY_SECONDS>0 时先 sleep 再处理（演练依赖慢响应）。
    """
    if LAST_WRITE_DELAY > 0:
        await asyncio.sleep(LAST_WRITE_DELAY)
    try:
        body = await request.json()
    except Exception:
        body = {}
    if REJECT_WRITES:
        log(f"拒收最后一笔写入 from={body.get('from')}（reject_writes=1，返回 503）")
        return JSONResponse(
            status_code=503,
            content={
                "ok": False,
                "service": NAME,
                "rejected": True,
                "reason": "service configured to reject last-write during shutdown drill",
                "received_at": now_iso(),
            },
        )
    record = {
        "seq": len(received_writes) + 1,
        "received_at": now_iso(),
        "from": body.get("from"),
        "to": body.get("to"),
        "drill_id": body.get("drill_id"),
        "payload": body.get("data"),
    }
    with _state_lock:
        received_writes.append(record)
    log(f"收到最后一笔写入 from={body.get('from')} seq={record['seq']}")
    return {"ok": True, "service": NAME, "receipt_seq": record["seq"],
            "received_at": record["received_at"]}


@app.get("/internal/writes")
async def list_writes() -> dict[str, Any]:
    with _state_lock:
        return {"service": NAME, "writes": list(received_writes)}


@app.get("/internal/write-status")
async def write_status() -> dict[str, Any]:
    """按依赖返回写入状态。其他依赖还在等待/在途时，已完成的回执立即可见。"""
    with _state_lock:
        return {
            "service": NAME,
            "pid": os.getpid(),
            "max_in_flight_writes": MAX_IN_FLIGHT_WRITES,
            "write_results": [dict(v) for v in write_results.values()],
            "finalize": dict(finalize_info),
        }


@app.get("/internal/state")
async def internal_state() -> dict[str, Any]:
    with _state_lock:
        return {
            "service": NAME,
            "pid": os.getpid(),
            "received_writes": list(received_writes),
            "outgoing_receipts": list(outgoing_receipts),
            "write_results": [dict(v) for v in write_results.values()],
            "finalize": dict(finalize_info),
        }


# ---------------------------------------------------------------- 收尾逻辑
def build_report_payload_locked() -> dict[str, Any]:
    """构造报告快照；调用方必须已持有 _state_lock（避免不可重入锁自死锁）。"""
    return {
        "service": NAME,
        "pid": os.getpid(),
        "finalize": dict(finalize_info),
        "receipts": list(outgoing_receipts),
        "write_results": [dict(v) for v in write_results.values()],
        "received_writes": list(received_writes),
        "sent_at": now_iso(),
    }


def build_report_payload() -> dict[str, Any]:
    """构造当前状态的完整报告快照（自带加锁）。"""
    with _state_lock:
        return build_report_payload_locked()


def write_report_file(payload: dict[str, Any] | None = None) -> None:
    """把报告快照原子落盘（tmp + replace）。

    每个依赖的写入一结束就刷新一次，因此即使进程随后被 SIGKILL，
    控制面在回收时仍能从文件读到已完成依赖的回执。
    """
    try:
        report_dir = Path(RUNS_DIR) / DRILL_ID / "reports"
        report_dir.mkdir(parents=True, exist_ok=True)
        target = report_dir / f"{NAME}.json"
        tmp = report_dir / f"{NAME}.json.tmp.{os.getpid()}"
        tmp.write_text(
            json.dumps(payload or build_report_payload(), ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        tmp.replace(target)
    except Exception as exc:  # 兜底通道失败不影响主流程
        log(f"写报告文件失败: {exc!r}")


async def post_report(payload: dict[str, Any]) -> bool:
    """回传完整报告。HTTP 通道是主路径；失败也不阻塞退出——编排器在回收时会读
    runs/<drill>/reports/<service>.json 兜底，因此这里只做短重试。"""
    if not ORCH_URL or not DRILL_ID:
        return False
    url = f"{ORCH_URL}/api/drills/{DRILL_ID}/services/{NAME}/report"
    for attempt in range(1, 4):
        try:
            async with httpx.AsyncClient(timeout=2.0) as client:
                resp = await client.post(url, json=payload)
            if resp.status_code == 200:
                return True
            log(f"回传报告失败 status={resp.status_code} attempt={attempt}")
        except Exception as exc:
            log(f"回传报告异常 attempt={attempt}: {exc!r}")
        if attempt < 3:  # 最后一次失败后不再空等
            await asyncio.sleep(0.15 * attempt)
    return False


async def post_write_result(receipt: dict[str, Any]) -> None:
    """单个依赖的写入结束（成功或重试耗尽）时立即增量回传。

    这是“强停后回执仍可查”的主通道：不等整轮收尾结束，拿到一个回执就推一个。
    短重试失败也没关系，落盘快照 + 回收兜底仍会补上。
    """
    if not ORCH_URL or not DRILL_ID:
        return
    url = f"{ORCH_URL}/api/drills/{DRILL_ID}/services/{NAME}/write-result"
    event = {
        "target": receipt.get("target"),
        "ok": bool(receipt.get("ok")),
        "attempts": receipt.get("attempts", 1),
        "requested_at": receipt.get("requested_at"),
        "finished_at": receipt.get("finished_at"),
        "status_code": receipt.get("status_code"),
        "latency_ms": receipt.get("latency_ms"),
        "response": receipt.get("response"),
        "error": receipt.get("error"),
        "state": receipt.get("state"),
        "at": now_iso(),
    }
    for attempt in range(1, 4):
        try:
            async with httpx.AsyncClient(timeout=2.0) as client:
                resp = await client.post(url, json=event)
            if resp.status_code == 200:
                return
            log(f"增量回执回传失败 status={resp.status_code} attempt={attempt}")
        except Exception as exc:
            log(f"增量回执回传异常 attempt={attempt}: {exc!r}")
        if attempt < 3:
            await asyncio.sleep(0.1 * attempt)


async def post_progress(event: str, **extra: Any) -> None:
    if not ORCH_URL or not DRILL_ID:
        return
    try:
        async with httpx.AsyncClient(timeout=2.0) as client:
            await client.post(
                f"{ORCH_URL}/api/drills/{DRILL_ID}/services/{NAME}/progress",
                json={"event": event, "at": now_iso(), **extra},
            )
    except Exception:
        pass


async def write_to_dependency(
    dep: dict[str, str], in_flight: asyncio.Semaphore
) -> dict[str, Any]:
    """向单个依赖发最后一笔写入，直到拿到成功回执或重试耗尽。

    整个请求（含连接）在 in_flight 信号量内发出：同一调用方同时在途的写入
    请求数被严格限制为 MAX_IN_FLIGHT_WRITES。本协程只负责这一个依赖，
    它的拒收/超时只消耗自己的名额与重试，不影响其他依赖的写入任务。
    """
    dep_name = dep.get("name", "?")
    dep_url = dep.get("url", "").rstrip("/")
    receipt: dict[str, Any] = {
        "target": dep_name,
        "url": dep_url,
        "ok": False,
        "state": "in_flight",
        "attempts": 0,
        "requested_at": now_iso(),
        "finished_at": None,
        "status_code": None,
        "latency_ms": None,
        "response": None,
        "error": None,
    }
    with _state_lock:
        write_results[dep_name] = dict(receipt)
    last_error: str | None = None
    for attempt in range(1, WRITE_ATTEMPTS + 1):
        receipt["attempts"] = attempt
        started = time.perf_counter()
        try:
            # 名额在真正发请求前获取；依赖慢/超时期间该名额被它占用，
            # 但其他已就绪的依赖任务仍可使用剩余空闲名额（上限 2）。
            async with in_flight:
                async with httpx.AsyncClient(timeout=WRITE_TIMEOUT) as client:
                    resp = await client.post(
                        f"{dep_url}/internal/last-write",
                        json={
                            "drill_id": DRILL_ID,
                            "from": NAME,
                            "to": dep_name,
                            "ts": now_iso(),
                            "data": {
                                "message": f"last write from {NAME}",
                                "nonce": os.urandom(8).hex(),
                                "seq": attempt,
                            },
                        },
                    )
            receipt["latency_ms"] = round((time.perf_counter() - started) * 1000, 2)
            receipt["status_code"] = resp.status_code
            try:
                receipt["response"] = resp.json()
            except Exception:
                receipt["response"] = resp.text[:200]
            body = receipt["response"]
            if resp.status_code == 200 and isinstance(body, dict) and body.get("ok") is True:
                receipt["ok"] = True
                receipt["state"] = "acknowledged"
                last_error = None
                log(
                    f"写入依赖 {dep_name} 成功（attempt={attempt}, "
                    f"status=200, {receipt['latency_ms']}ms, 回执={body}）"
                )
                break
            last_error = f"意外响应 status={resp.status_code} body={str(body)[:160]}"
        except Exception as exc:
            receipt["latency_ms"] = round((time.perf_counter() - started) * 1000, 2)
            last_error = f"{type(exc).__name__}: {exc}"
            log(f"写入依赖 {dep_name} 第 {attempt} 次失败: {last_error}")
        receipt["error"] = last_error
        if attempt < WRITE_ATTEMPTS:
            # 退避期间不占在途名额，其他依赖可继续写入
            await asyncio.sleep(min(0.5 * attempt, 2.0))
    receipt["finished_at"] = now_iso()
    if not receipt["ok"]:
        receipt["state"] = "failed_attempts_exhausted"
        receipt["error"] = last_error or "unknown error"
        log(f"写入依赖 {dep_name} 最终未拿到成功回执: {receipt['error']}")
    return receipt


async def finalize(server: uvicorn.Server) -> None:
    """SIGTERM 后的收尾协程（运行在 uvicorn 线程的事件循环中）。

    关键语义：
      * 各依赖的写入作为独立任务并发执行，信号量把同一调用方的在途请求限制为 2；
      * 单个依赖拒收/超时只让它自己失败，绝不短路其他依赖（修复原 break 缺陷）；
      * 每个依赖一结束就增量回调 + 刷新落盘快照，随后被 SIGKILL 也不丢回执；
      * 全部依赖均有成功回执才算正常收尾（码 0），否则码 2。
    """
    if finalize_info["started_at"] is not None:
        return
    finalize_info["started_at"] = now_iso()
    log(
        f"收到 SIGTERM，开始收尾：delay={FINALIZE_DELAY}s, 依赖="
        f"{[d.get('name') for d in DEPS]}, 在途上限={MAX_IN_FLIGHT_WRITES}, "
        f"重试上限={WRITE_ATTEMPTS}, 单次超时={WRITE_TIMEOUT}s"
    )
    await post_progress("finalize_started", delay_seconds=FINALIZE_DELAY)

    try:
        if FINALIZE_DELAY > 0:
            log(f"收尾延时 {FINALIZE_DELAY}s（模拟刷盘/在途请求排空）")
            await asyncio.sleep(FINALIZE_DELAY)

        in_flight = asyncio.Semaphore(MAX_IN_FLIGHT_WRITES)

        async def write_one(dep: dict[str, str]) -> dict[str, Any]:
            receipt = await write_to_dependency(dep, in_flight)
            # 该依赖已有最终结论：立即登记、增量回调、刷新落盘快照，
            # 不等其他依赖（其他依赖可能仍在等待/在途/重试）。
            with _state_lock:
                outgoing_receipts.append(receipt)
                write_results[receipt["target"]] = dict(receipt)
                snapshot = build_report_payload_locked()
            write_report_file(snapshot)
            await post_write_result(receipt)
            return receipt

        # 所有依赖并发写；gather 不设 return_exceptions=False 之外的短路，
        # 一个依赖失败不会取消兄弟任务（任务内部已吞掉 HTTP 异常并转成回执）。
        results = await asyncio.gather(*(write_one(dep) for dep in DEPS))
        all_ok = all(r["ok"] for r in results) if results else True

        finalize_info["finished_at"] = now_iso()
        finalize_info["ok"] = all_ok

        payload = build_report_payload()
        write_report_file(payload)
        await post_report(payload)

        if not all_ok:
            failed = [r["target"] for r in results if not r["ok"]]
            finalize_info["error"] = (
                f"dependency writes not acknowledged: {failed}"
            )
            log(
                f"依赖 {failed} 写入未获成功回执（其余依赖仍已完成写入），"
                "以退出码 2 退出（不视为正常收尾）"
            )
            await asyncio.sleep(0.1)
            os._exit(2)

        log("全部依赖写入均已收到成功回执，通知 uvicorn 停止并以 0 退出")
        server.should_exit = True
    except Exception as exc:  # 收尾自身异常也要留下痕迹
        finalize_info["finished_at"] = now_iso()
        finalize_info["ok"] = False
        finalize_info["error"] = f"{type(exc).__name__}: {exc}"
        traceback.print_exc()
        try:
            write_report_file(build_report_payload())
            await post_report(build_report_payload())
        except Exception:
            pass
        os._exit(3)


# ---------------------------------------------------------------- 进程入口
def main() -> int:
    log(f"启动样例服务 port={PORT} deps={[d.get('name') for d in DEPS]} "
        f"ignore_sigterm={IGNORE_SIGTERM} drill={DRILL_ID}")

    config = uvicorn.Config(
        app,
        host="127.0.0.1",
        port=PORT,
        log_level="warning",
        access_log=False,
    )
    server = uvicorn.Server(config)

    # 专门的事件循环 + 线程跑 uvicorn；主线程保留给信号处理与进程生命周期
    loop = asyncio.new_event_loop()

    def serve_loop() -> None:
        asyncio.set_event_loop(loop)
        try:
            loop.run_until_complete(server.serve())
        except Exception:
            traceback.print_exc()

    server_thread = threading.Thread(target=serve_loop, name=f"uvicorn-{NAME}", daemon=True)
    server_thread.start()

    def handle_term(signum: int, frame: Any) -> None:
        if IGNORE_SIGTERM:
            # 配置为忽略 SIGTERM：不做任何收尾，等待宽限期后的 SIGKILL
            log("收到 SIGTERM，但配置为 ignore_sigterm，已忽略")
            return
        if _finalize_started.is_set():
            # 收尾进行中再次收到 SIGTERM（例如人工强停前的二次信号）：
            # 把仍未完成的依赖标成 interrupted_by_force_stop 并立即落盘，
            # 保证随后 SIGKILL 后控制面能区分“已收到回执”与“未完成”。
            _mark_interrupted()
            return
        _finalize_started.set()
        try:
            asyncio.run_coroutine_threadsafe(finalize(server), loop)
        except Exception:
            traceback.print_exc()

    # 只能在主线程注册信号处理器
    signal.signal(signal.SIGTERM, handle_term)
    signal.signal(signal.SIGINT, handle_term)

    # 主线程等待服务线程结束（正常收尾时 finalize 会置 should_exit）
    while server_thread.is_alive():
        server_thread.join(timeout=0.5)

    log(f"样例服务退出 finalize_ok={finalize_info['ok']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
