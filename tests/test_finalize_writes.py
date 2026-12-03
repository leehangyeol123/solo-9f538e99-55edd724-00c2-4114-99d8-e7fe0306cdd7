"""收尾写入修复的真实子进程集成测试 + 状态机单元测试。

覆盖本次修复的关键语义：
1. 单个依赖拒收（503）重试耗尽后不短路，其他依赖仍完成写入，进程码 2；
2. 慢响应触发宽限强停时，已拿到的回执保留可查，未完成依赖显式标
   interrupted_by_force_stop，退出原因为 finalize_interrupted_by_force_stop；
3. ServiceState 的增量回执合并（终态优先）与未完成标记逻辑。
"""

from __future__ import annotations

import asyncio
from datetime import datetime

import pytest

from app.orchestrator import DrillManager, ServiceState
from app.schemas import DrillCreate, ServiceSpec


def _ts(iso: str | None) -> float:
    return datetime.fromisoformat(iso).timestamp()


def _make_manager_and_drill(services: list[dict], edges: list[dict],
                            parallel_limit: int = 2) -> tuple[DrillManager, object]:
    config = DrillCreate(
        name="pytest-finalize",
        parallel_limit=parallel_limit,
        startup_timeout_seconds=25,
        services=services,
        edges=edges,
    )
    manager = DrillManager()
    drill = manager.create(config)
    return manager, drill


def test_rejecting_dependency_does_not_short_circuit_others():
    """依赖拒收：重试耗尽只让该依赖失败，健康依赖仍写入成功，最终码 2。"""
    manager, drill = _make_manager_and_drill(
        services=[
            {"name": "caller", "grace_seconds": 30, "write_attempts": 2,
             "write_timeout_seconds": 2.0},
            {"name": "rejecter", "grace_seconds": 10, "reject_writes": True},
            {"name": "healthy", "grace_seconds": 10},
        ],
        edges=[
            {"caller": "caller", "callee": "rejecter"},
            {"caller": "caller", "callee": "healthy"},
        ],
    )
    asyncio.run(asyncio.wait_for(manager.run_pipeline(drill), timeout=70))

    assert drill.status == "completed", drill.error
    caller = drill.services["caller"]
    results = {r["target"]: r for r in caller.write_results.values()}

    assert set(results) == {"rejecter", "healthy"}
    assert results["rejecter"]["state"] == "failed_attempts_exhausted"
    assert results["rejecter"]["ok"] is False
    assert results["rejecter"]["attempts"] == 2
    assert results["rejecter"]["status_code"] == 503
    # 关键修复：后面的健康依赖没有被失败依赖短路
    assert results["healthy"]["state"] == "acknowledged"
    assert results["healthy"]["ok"] is True
    assert caller.exit_code == 2
    assert caller.exit_reason == "finalize_failed_write_not_acknowledged"
    # 接收侧交叉核对
    assert {w.get("from") for w in drill.services["healthy"].received_writes} == {"caller"}
    assert drill.services["rejecter"].received_writes == []

    # 按依赖查询接口对应的管理器方法
    view = manager.get_write_results(drill, "caller")
    assert view is not None
    assert set(view["expected_targets"]) == {"rejecter", "healthy"}
    assert {r["target"]: r["state"] for r in view["write_results"]} == {
        "rejecter": "failed_attempts_exhausted",
        "healthy": "acknowledged",
    }


def test_force_stop_keeps_earned_receipts_and_marks_unfinished():
    """慢响应强停：健康依赖回执已拿到并保留，慢依赖在途被标 interrupted。"""
    manager, drill = _make_manager_and_drill(
        services=[
            {"name": "caller", "grace_seconds": 1.5, "write_attempts": 2,
             "write_timeout_seconds": 5.0},
            {"name": "sluggish", "grace_seconds": 10, "last_write_delay_seconds": 4.0},
            {"name": "healthy", "grace_seconds": 10},
        ],
        edges=[
            {"caller": "caller", "callee": "sluggish"},
            {"caller": "caller", "callee": "healthy"},
        ],
    )
    asyncio.run(asyncio.wait_for(manager.run_pipeline(drill), timeout=70))

    assert drill.status == "completed", drill.error
    caller = drill.services["caller"]
    assert caller.exit_code == -9
    assert caller.exit_reason == "finalize_interrupted_by_force_stop"
    results = caller.write_results

    assert results["healthy"]["state"] == "acknowledged"
    assert results["healthy"]["ok"] is True
    assert results["sluggish"]["state"] == "interrupted_by_force_stop"
    assert results["sluggish"]["ok"] is False
    # 不算正常收尾
    assert caller.exit_reason != "clean_exit_after_final_writes"
    # 落盘快照里同样保留
    import json
    snap = json.loads((drill.dir / "drill.json").read_text(encoding="utf-8"))
    snap_caller = next(s for s in snap["services"] if s["name"] == "caller")
    snap_states = {r["target"]: r["state"] for r in snap_caller["write_results"]}
    assert snap_states == {
        "healthy": "acknowledged",
        "sluggish": "interrupted_by_force_stop",
    }


def test_clean_shutdown_requires_all_receipts():
    """全部成功回执到齐才算正常收尾（无依赖服务也算）。"""
    manager, drill = _make_manager_and_drill(
        services=[
            {"name": "alpha", "grace_seconds": 10, "finalize_delay_seconds": 0.1},
            {"name": "beta", "grace_seconds": 10},
        ],
        edges=[{"caller": "alpha", "callee": "beta"}],
    )
    asyncio.run(asyncio.wait_for(manager.run_pipeline(drill), timeout=70))

    alpha = drill.services["alpha"]
    beta = drill.services["beta"]
    assert alpha.exit_reason == "clean_exit_after_final_writes"
    assert beta.exit_reason == "clean_exit_after_final_writes"
    assert alpha.write_results["beta"]["state"] == "acknowledged"
    # 顺序约束仍然成立
    assert _ts(beta.sigterm_at) + 0.001 >= _ts(alpha.exit_at)


# ------------------------------------------------- 纯状态机单元测试（无子进程）
def _state_with_targets(targets: list[str]) -> ServiceState:
    spec = ServiceSpec(name="svc", grace_seconds=5)
    st = ServiceState(spec=spec, port=1, log_path=None)  # type: ignore[arg-type]
    st.spec_dep_names = list(targets)
    for t in targets:
        st.write_results[t] = {"target": t, "state": "pending", "ok": False}
    return st


def test_apply_write_result_terminal_precedence():
    st = _state_with_targets(["a", "b"])
    st.apply_write_result({"target": "a", "ok": True, "state": "acknowledged",
                           "attempts": 1, "status_code": 200})
    # 迟到的在途更新不能覆盖终态
    st.apply_write_result({"target": "a", "ok": False, "state": "in_flight",
                           "attempts": 1})
    assert st.write_results["a"]["state"] == "acknowledged"
    assert st.write_results["a"]["ok"] is True

    st.apply_write_result({"target": "b", "ok": False,
                           "state": "failed_attempts_exhausted", "attempts": 3,
                           "status_code": 503})
    assert st.write_results["b"]["state"] == "failed_attempts_exhausted"
    # 兼容字段 receipts 同步维护
    assert {r["target"] for r in st.receipts} == {"a", "b"}


def test_mark_unfinished_only_touches_pending_and_inflight():
    st = _state_with_targets(["done", "running", "waiting"])
    st.write_results["done"] = {"target": "done", "state": "acknowledged", "ok": True}
    st.write_results["running"] = {"target": "running", "state": "in_flight", "ok": False}
    st.mark_unfinished_writes_interrupted("killed")
    assert st.write_results["done"]["state"] == "acknowledged"
    assert st.write_results["running"]["state"] == "interrupted_by_force_stop"
    assert st.write_results["waiting"]["state"] == "interrupted_by_force_stop"
    assert all(r["ok"] is False for t, r in st.write_results.items() if t != "done")


def test_apply_report_merges_write_results_and_legacy_receipts():
    st = _state_with_targets(["x"])
    # 新格式
    st.apply_report({"write_results": [
        {"target": "x", "state": "acknowledged", "ok": True, "attempts": 1}],
        "received_writes": []})
    assert st.write_results["x"]["state"] == "acknowledged"

    st2 = _state_with_targets(["y"])
    # 旧格式（只有 receipts）
    st2.apply_report({"receipts": [
        {"target": "y", "ok": True, "status_code": 200}],
        "received_writes": [{"seq": 1}]})
    assert st2.write_results["y"]["ok"] is True
    assert st2.received_writes == [{"seq": 1}]


def test_expected_targets_reflect_graph_even_without_callbacks():
    manager, drill = _make_manager_and_drill(
        services=[{"name": "a", "grace_seconds": 5},
                  {"name": "b", "grace_seconds": 5},
                  {"name": "c", "grace_seconds": 5}],
        edges=[{"caller": "a", "callee": "b"}, {"caller": "a", "callee": "c"}],
    )
    # 未启动演练、没有任何回调时，预期目标已由调用图预置为 pending
    st = drill.services["a"]
    assert st.expected_targets() == ["b", "c"]
    assert all(r["state"] == "pending" for r in st.write_results.values())
    view = manager.get_write_results(drill, "a")
    assert view["expected_targets"] == ["b", "c"]
    assert manager.get_write_results(drill, "ghost") is None
