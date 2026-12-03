"""直接驱动 DrillManager 的真实子进程集成测试（不经过 HTTP）。

验证：alpha -> beta 链路下，两个样例进程真实启动、alpha 向 beta 写入并拿到回执、
alpha 退出后 beta 才收到 SIGTERM，最终均为干净退出。
"""

from __future__ import annotations

import asyncio
from datetime import datetime

from app.orchestrator import DrillManager
from app.schemas import DrillCreate


def _ts(iso: str | None) -> float:
    return datetime.fromisoformat(iso).timestamp()


def test_real_subprocess_chain_with_receipts():
    config = DrillCreate(
        name="pytest-real-chain",
        parallel_limit=2,
        startup_timeout_seconds=25,
        services=[
            {"name": "alpha", "grace_seconds": 10, "finalize_delay_seconds": 0.2},
            {"name": "beta", "grace_seconds": 10, "finalize_delay_seconds": 0.1},
        ],
        edges=[{"caller": "alpha", "callee": "beta"}],
    )
    manager = DrillManager()
    drill = manager.create(config)

    asyncio.run(asyncio.wait_for(manager.run_pipeline(drill), timeout=70))

    assert drill.status == "completed", f"drill failed: {drill.error}"
    alpha = drill.services["alpha"]
    beta = drill.services["beta"]

    assert alpha.status == "exited" and alpha.exit_code == 0
    assert beta.status == "exited" and beta.exit_code == 0
    assert alpha.exit_reason == "clean_exit_after_final_writes", alpha.exit_reason
    assert beta.exit_reason == "clean_exit_after_final_writes", beta.exit_reason
    assert alpha.sigkill_at is None and beta.sigkill_at is None

    assert len(alpha.receipts) == 1
    receipt = alpha.receipts[0]
    assert receipt["target"] == "beta"
    assert receipt["ok"] is True
    assert receipt["status_code"] == 200

    assert {w.get("from") for w in beta.received_writes} == {"alpha"}

    # 顺序硬约束：beta 的 SIGTERM 不早于 alpha 进程实际退出
    # （时间戳为微秒精度，留 1ms 容差防止同一事件循环批次内的边界相等）
    assert _ts(beta.sigterm_at) + 0.001 >= _ts(alpha.exit_at)
