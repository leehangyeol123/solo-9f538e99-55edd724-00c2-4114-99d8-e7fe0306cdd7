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
  WRITE_ATTEMPTS            写入失败重试次数
  WRITE_TIMEOUT_SECONDS     单次写入超时

关停行为：
  * 主线程安装 SIGTERM 处理器；uvicorn 跑在独立线程的独立事件循环里，
    因此不会覆盖我们的信号处理（uvicorn 仅在主线程安装信号处理器）。
  * 收到 SIGTERM（且未配置忽略）后，在 uvicorn 事件循环中执行收尾：
    可选延时 -> 向每个依赖 POST /internal/last-write，重试直到收到 200 + ok 回执
    -> 回传报告（HTTP + 落盘双通道）-> 置 server.should_exit 干净退出 0。
  * 任何依赖最终都没拿到成功回执时，以退出码 2 退出（标记收尾失败）。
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
finalize_info: dict[str, Any] = {
    "started_at": None,
    "finished_at": None,
    "ok": False,
    "error": None,
}
_finalize_started = threading.Event()


@app.get("/health")
async def health() -> dict[str, Any]:
    return {
        "ok": True,
        "service": NAME,
        "pid": os.getpid(),
        "ignores_sigterm": IGNORE_SIGTERM,
        "finalize_delay_seconds": FINALIZE_DELAY,
        "time": now_iso(),
    }


@app.post("/internal/last-write")
async def last_write(request: Request) -> dict[str, Any]:
    """被依赖方接收调用方收尾时写出的“最后一笔数据”，返回成功回执。"""
    try:
        body = await request.json()
    except Exception:
        body = {}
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


@app.get("/internal/state")
async def internal_state() -> dict[str, Any]:
    with _state_lock:
        return {
            "service": NAME,
            "pid": os.getpid(),
            "received_writes": list(received_writes),
            "outgoing_receipts": list(outgoing_receipts),
            "finalize": dict(finalize_info),
        }


# ---------------------------------------------------------------- 收尾逻辑
def write_report_file(payload: dict[str, Any]) -> None:
    try:
        report_dir = Path(RUNS_DIR) / DRILL_ID / "reports"
        report_dir.mkdir(parents=True, exist_ok=True)
        (report_dir / f"{NAME}.json").write_text(
            json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8"
        )
    except Exception as exc:  # 兜底通道失败不影响主流程
        log(f"写报告文件失败: {exc!r}")


async def post_report(payload: dict[str, Any]) -> bool:
    """回传报告。HTTP 通道是主路径；失败也不阻塞退出——编排器在回收时会读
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


async def write_to_dependency(dep: dict[str, str]) -> dict[str, Any]:
    """向单个依赖发最后一笔写入，直到拿到成功回执或重试耗尽。"""
    dep_name = dep.get("name", "?")
    dep_url = dep.get("url", "").rstrip("/")
    receipt: dict[str, Any] = {
        "target": dep_name,
        "url": dep_url,
        "ok": False,
        "attempts": 0,
        "requested_at": now_iso(),
        "finished_at": None,
        "status_code": None,
        "latency_ms": None,
        "response": None,
        "error": None,
    }
    last_error: str | None = None
    for attempt in range(1, WRITE_ATTEMPTS + 1):
        receipt["attempts"] = attempt
        started = time.perf_counter()
        try:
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
            await asyncio.sleep(min(0.5 * attempt, 2.0))
    receipt["finished_at"] = now_iso()
    if not receipt["ok"]:
        receipt["error"] = last_error or "unknown error"
        log(f"写入依赖 {dep_name} 最终未拿到成功回执: {receipt['error']}")
    return receipt


async def finalize(server: uvicorn.Server) -> None:
    """SIGTERM 后的收尾协程（运行在 uvicorn 线程的事件循环中）。"""
    if finalize_info["started_at"] is not None:
        return
    finalize_info["started_at"] = now_iso()
    log(f"收到 SIGTERM，开始收尾：delay={FINALIZE_DELAY}s, 依赖={[d.get('name') for d in DEPS]}")
    await post_progress("finalize_started", delay_seconds=FINALIZE_DELAY)

    try:
        if FINALIZE_DELAY > 0:
            log(f"收尾延时 {FINALIZE_DELAY}s（模拟刷盘/在途请求排空）")
            await asyncio.sleep(FINALIZE_DELAY)

        all_ok = True
        for dep in DEPS:
            receipt = await write_to_dependency(dep)
            with _state_lock:
                outgoing_receipts.append(receipt)
            if not receipt["ok"]:
                all_ok = False
                break

        finalize_info["finished_at"] = now_iso()
        finalize_info["ok"] = all_ok

        with _state_lock:
            payload = {
                "service": NAME,
                "pid": os.getpid(),
                "finalize": dict(finalize_info),
                "receipts": list(outgoing_receipts),
                "received_writes": list(received_writes),
                "sent_at": now_iso(),
            }
        write_report_file(payload)
        await post_report(payload)

        if not all_ok:
            finalize_info["error"] = "one or more dependency writes not acknowledged"
            log("存在依赖写入未获成功回执，以退出码 2 退出（不视为正常收尾）")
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
            payload = {
                "service": NAME,
                "pid": os.getpid(),
                "finalize": dict(finalize_info),
                "receipts": list(outgoing_receipts),
                "received_writes": list(received_writes),
                "sent_at": now_iso(),
            }
            write_report_file(payload)
            await post_report(payload)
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
