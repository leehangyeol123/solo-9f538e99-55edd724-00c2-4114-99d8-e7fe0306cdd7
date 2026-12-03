#!/usr/bin/env python3
"""端到端实测脚本：对正在运行的控制面跑三轮场景并做硬断言。

用法：
    python3 scripts/e2e_check.py [base_url]
默认 base_url=http://127.0.0.1:8000

场景：
  1. 依赖成环（含自环）-> 创建必须 400 且给出环路径；
  2. 并行正常收尾 DAG（3 个入口 -> api -> db，parallel_limit=2）：
     - 所有服务 clean_exit_after_final_writes；
     - 每条写入都有 200+ok 回执，且被调方收到的写入与回执交叉一致；
     - api 必须等三个 caller 全部退出后才发 SIGTERM；db 等 api；
     - 时间区间证明真实并行（最大重叠 >=2）且任一时刻在关停数 <= parallel_limit；
     - 没有任何 SIGKILL；日志可见 SIGTERM/写入记录；
  3. 宽限超时强停 + 忽略 SIGTERM + 强停后下游仍被解锁：
     - slow(grace 1.2, delay 6) 约 1.2s 后被 SIGKILL；它对 down 的写入若在
       强停前完成则回执保留可查（新语义），未完成则标 interrupted；
     - stubborn(ignore_sigterm, grace 1.0) 约 1.0s 后被 SIGKILL；
     - slow 的下游 down 等 slow 被回收后正常收尾 -> store 正常。
  4. 下游拒收：一个依赖 503 拒收、一个慢响应、一个健康；
     拒收依赖重试耗尽失败不短路，健康/慢依赖仍完成写入；caller 最终码 2。
  5. 慢响应 + 强停：慢依赖在途时 caller 宽限到期被 SIGKILL；
     已完成依赖的回执强停后仍可查，慢依赖显式标 interrupted_by_force_stop。
"""

from __future__ import annotations

import os
import subprocess
import sys
import time
from datetime import datetime
from typing import Any

import httpx

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
TIMEOUT = 90.0

PASS = 0
FAIL = 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  ✅ {name}" + (f" — {detail}" if detail else ""))
    else:
        FAIL += 1
        print(f"  ❌ {name}" + (f" — {detail}" if detail else ""))


def parse_ts(iso: str | None) -> float | None:
    if not iso:
        return None
    return datetime.fromisoformat(iso).timestamp()


def wait_terminal(client: httpx.Client, drill_id: str, timeout: float = TIMEOUT) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        r = client.get(f"/api/drills/{drill_id}")
        r.raise_for_status()
        last = r.json()
        if last["status"] in ("completed", "failed", "cancelled"):
            return last
        time.sleep(0.25)
    raise AssertionError(f"drill {drill_id} 在 {timeout}s 内未到终态，最后状态={last and last['status']}")


def max_overlap(intervals: list[tuple[float, float]]) -> int:
    events: list[tuple[float, int]] = []
    for start, end in intervals:
        events.append((start, +1))
        events.append((end, -1))
    # 同一时刻先计开始后计结束，避免端点抖动漏算
    events.sort(key=lambda x: (x[0], -x[1]))
    cur = peak = 0
    for _, delta in events:
        cur += delta
        peak = max(peak, cur)
    return peak


def service_map(drill: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {s["name"]: s for s in drill["services"]}


# ---------------------------------------------------------------- 场景 1
def scenario_cycle(client: httpx.Client) -> None:
    print("\n[场景 1] 依赖成环必须拒绝整轮")
    cycle_cfg = {
        "name": "cycle-a-b",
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
    r = client.post("/api/drills", json=cycle_cfg)
    check("环配置返回 400", r.status_code == 400, f"status={r.status_code}")
    detail = r.json().get("detail", {})
    msg = detail.get("message", "") if isinstance(detail, dict) else str(detail)
    cycle = detail.get("cycle") if isinstance(detail, dict) else None
    check("错误信息指出环", "环" in msg and "a" in msg and "b" in msg, msg[:160])
    check("响应携带环路径", cycle == ["a", "b", "a"], f"cycle={cycle}")

    self_cfg = {
        "name": "self-loop",
        "services": [{"name": "x", "grace_seconds": 5}],
        "edges": [{"caller": "x", "callee": "x"}],
    }
    r2 = client.post("/api/drills", json=self_cfg)
    check("自环返回 400", r2.status_code == 400, f"status={r2.status_code}")

    bad_edge = {
        "name": "bad-edge",
        "services": [{"name": "a", "grace_seconds": 5}],
        "edges": [{"caller": "a", "callee": "ghost"}],
    }
    r3 = client.post("/api/drills", json=bad_edge)
    check("指向未定义服务的边返回 400", r3.status_code == 400, f"status={r3.status_code}")


# ---------------------------------------------------------------- 场景 2
def scenario_parallel(client: httpx.Client) -> None:
    print("\n[场景 2] 并行正常收尾 + 回执 + 顺序 + 名额")
    cfg = {
        "name": "parallel-clean",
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
    r = client.post("/api/drills", json=cfg)
    r.raise_for_status()
    did = r.json()["id"]
    print(f"  drill_id={did}")
    r = client.post(f"/api/drills/{did}/start")
    r.raise_for_status()

    drill = wait_terminal(client, did)
    check("演练到达 completed", drill["status"] == "completed", f"status={drill['status']} error={drill.get('error')}")
    sm = service_map(drill)

    for name in ["web", "worker", "ingest", "api", "db"]:
        s = sm[name]
        check(f"{name}: 进程已退出", s["status"] == "exited" and s["exit_code"] == 0,
              f"status={s['status']} code={s['exit_code']} reason={s['exit_reason']}")
        check(f"{name}: 正常收尾退出原因", s["exit_reason"] == "clean_exit_after_final_writes",
              f"reason={s['exit_reason']}")
        check(f"{name}: 已发 SIGTERM", bool(s["sigterm_at"]))
        check(f"{name}: 未发 SIGKILL", s["sigkill_at"] is None, f"sigkill_at={s['sigkill_at']}")

    # 写入回执
    def receipt_ok(name: str, target: str) -> dict[str, Any] | None:
        rs = [rc for rc in sm[name]["write_receipts"] if rc.get("target") == target]
        return rs[0] if rs else None

    for caller in ["web", "worker", "ingest"]:
        rc = receipt_ok(caller, "api")
        check(f"{caller} -> api 有成功回执", rc is not None and rc.get("ok") is True
              and rc.get("status_code") == 200 and (rc.get("response") or {}).get("ok") is True,
              f"receipt={rc}")
    rc_api = receipt_ok("api", "db")
    check("api -> db 有成功回执", rc_api is not None and rc_api.get("ok") is True, f"receipt={rc_api}")
    check("db 无下游写入（回执为空）", sm["db"]["write_receipts"] == [])

    # 交叉核对：被调方实际收到的写入
    api_froms = {w.get("from") for w in sm["api"]["received_writes"]}
    check("api 收到 web/worker/ingest 三笔写入", api_froms == {"web", "worker", "ingest"},
          f"froms={api_froms}")
    db_froms = {w.get("from") for w in sm["db"]["received_writes"]}
    check("db 收到 api 的一笔写入", db_froms == {"api"}, f"froms={db_froms}")

    # 顺序：api 的 SIGTERM 不早于三个 caller 的退出时刻（毫秒/微秒时间戳留 2ms 容差）
    api_term = parse_ts(sm["api"]["sigterm_at"])
    caller_exits = [parse_ts(sm[c]["exit_at"]) for c in ["web", "worker", "ingest"]]
    check("api 在所有 caller 实际退出后才收到 SIGTERM",
          all(api_term + 0.002 >= t for t in caller_exits),
          f"api_term={api_term:.6f} caller_exits={[round(t, 6) for t in caller_exits]}")
    db_term = parse_ts(sm["db"]["sigterm_at"])
    api_exit = parse_ts(sm["api"]["exit_at"])
    check("db 在 api 退出后才收到 SIGTERM", db_term + 0.002 >= api_exit,
          f"db_term={db_term:.6f} api_exit={api_exit:.6f}")

    # 并行度与名额上限：用 [SIGTERM, exit] 区间重建同时在关停中的进程数
    intervals = []
    for s in drill["services"]:
        st, en = parse_ts(s["sigterm_at"]), parse_ts(s["exit_at"])
        if st and en:
            intervals.append((st, en))
    peak = max_overlap(intervals)
    check("实测发生并行收尾（峰值重叠 >= 2）", peak >= 2, f"peak_overlap={peak}")
    check("任一时刻在关停进程数不超过 parallel_limit=2", peak <= 2, f"peak_overlap={peak}")

    # 信号时刻彼此不同但前两个入口近乎同时（并行下发）
    t_web = parse_ts(sm["web"]["sigterm_at"])
    t_worker = parse_ts(sm["worker"]["sigterm_at"])
    check("前两个入口 SIGTERM 几乎同时发出（<0.5s）", abs(t_web - t_worker) < 0.5,
          f"delta={abs(t_web-t_worker):.3f}s")

    # 日志可查
    logs = client.get(f"/api/drills/{did}/services/web/logs?tail=300").json()["lines"]
    log_text = "\n".join(logs)
    check("web 子进程日志含 SIGTERM 与写入成功记录",
          "SIGTERM" in log_text and "写入依赖 api 成功" in log_text,
          f"log_lines={len(logs)}")

    # /docs 与 openapi
    docs = client.get("/docs")
    spec = client.get("/openapi.json").json()
    check("/docs 可访问", docs.status_code == 200 and "swagger" in docs.text.lower(),
          f"status={docs.status_code}")
    check("OpenAPI 含创建/启动路由",
          "/api/drills" in spec["paths"] and "/api/drills/{drill_id}/start" in spec["paths"])
    return did


# ---------------------------------------------------------------- 场景 3
def scenario_kill(client: httpx.Client) -> None:
    print("\n[场景 3] 宽限超时 SIGKILL + 忽略 SIGTERM + 下游解锁")
    cfg = {
        "name": "grace-kill",
        "parallel_limit": 3,
        "startup_timeout_seconds": 20,
        "services": [
            {"name": "slow", "grace_seconds": 1.2, "finalize_delay_seconds": 6.0},
            {"name": "stubborn", "grace_seconds": 1.0, "ignore_sigterm": True},
            {"name": "down", "grace_seconds": 10, "finalize_delay_seconds": 0.3},
            {"name": "store", "grace_seconds": 10, "finalize_delay_seconds": 0.0},
        ],
        "edges": [
            {"caller": "slow", "callee": "down"},
            {"caller": "down", "callee": "store"},
        ],
    }
    r = client.post("/api/drills", json=cfg)
    r.raise_for_status()
    did = r.json()["id"]
    print(f"  drill_id={did}")
    r = client.post(f"/api/drills/{did}/start")
    r.raise_for_status()

    drill = wait_terminal(client, did, timeout=60)
    check("演练到达 completed（强停也是编排的预期终态）", drill["status"] == "completed",
          f"status={drill['status']} error={drill.get('error')}")
    sm = service_map(drill)

    slow = sm["slow"]
    delta_slow = parse_ts(slow["sigkill_at"]) - parse_ts(slow["sigterm_at"])
    check("slow: SIGTERM 后宽限 ~1.2s 发 SIGKILL", slow["sigkill_at"] is not None
          and 1.0 <= delta_slow <= 2.4, f"term->kill={delta_slow:.3f}s")
    check("slow: 退出码 -9 (SIGKILL)", slow["exit_code"] == -9, f"code={slow['exit_code']}")
    # 新语义：slow 收尾延时 6s 期间不会发起写入，因此对 down 的写入从未发出，
    # 写结果应被显式标为 interrupted_by_force_stop，退出原因精确到“收尾被强停打断”
    slow_results = {r["target"]: r for r in slow.get("write_results", [])}
    check("slow: 未完成的依赖被显式标出 interrupted_by_force_stop",
          "down" in slow_results
          and slow_results["down"].get("state") == "interrupted_by_force_stop",
          f"write_results={slow.get('write_results')}")
    check("slow: 退出原因=收尾被强停打断（精确分类）",
          slow["exit_reason"] == "finalize_interrupted_by_force_stop",
          f"reason={slow['exit_reason']} started_finalize={slow['finalize_started_at']}")
    check("slow: 强停前没有任何成功回执",
          all(not r.get("ok") for r in slow.get("write_results", [])),
          f"write_results={slow.get('write_results')}")
    check("slow: 事件流含 sigterm_sent 与 sigkill_sent",
          any(e["event"] == "sigterm_sent" for e in slow["events"])
          and any(e["event"] == "sigkill_sent" for e in slow["events"]))

    stub = sm["stubborn"]
    delta_stub = parse_ts(stub["sigkill_at"]) - parse_ts(stub["sigterm_at"])
    check("stubborn: 忽略 SIGTERM，宽限 ~1.0s 后 SIGKILL",
          stub["sigkill_at"] is not None and 0.8 <= delta_stub <= 2.2,
          f"term->kill={delta_stub:.3f}s")
    check("stubborn: 退出码 -9", stub["exit_code"] == -9, f"code={stub['exit_code']}")
    check("stubborn: 退出原因明确为 SIGTERM 被忽略",
          stub["exit_reason"] == "sigkill_after_grace__sigterm_ignored", f"reason={stub['exit_reason']}")

    # 顺序：down 的 SIGTERM 不早于 slow 被回收（SIGKILL 退出同样算实际退出）
    down = sm["down"]
    check("down: 在 slow 被回收之后才收到 SIGTERM",
          parse_ts(down["sigterm_at"]) + 0.002 >= parse_ts(slow["exit_at"]),
          f"down_term={parse_ts(down['sigterm_at']):.6f} slow_exit={parse_ts(slow['exit_at']):.6f}")
    check("down: 正常 clean 退出且有 -> store 回执",
          down["exit_reason"] == "clean_exit_after_final_writes"
          and any(rc.get("target") == "store" and rc.get("ok") for rc in down["write_receipts"]),
          f"reason={down['exit_reason']} receipts={down['write_receipts']}")
    store = sm["store"]
    check("store: 正常 clean 退出，收到 down 写入",
          store["exit_reason"] == "clean_exit_after_final_writes"
          and {w.get("from") for w in store["received_writes"]} == {"down"},
          f"reason={store['exit_reason']} received={store['received_writes']}")

    return did


# ---------------------------------------------------------------- 场景 4
def scenario_reject(client: httpx.Client) -> None:
    print("\n[场景 4] 下游拒收不短路：其他依赖仍用空闲名额写入，最终码 2")
    cfg = {
        "name": "downstream-reject",
        "parallel_limit": 2,
        "startup_timeout_seconds": 20,
        "services": [
            {"name": "caller", "grace_seconds": 30, "write_attempts": 3,
             "write_timeout_seconds": 2.0},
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
    r = client.post("/api/drills", json=cfg)
    r.raise_for_status()
    did = r.json()["id"]
    print(f"  drill_id={did}")
    r = client.post(f"/api/drills/{did}/start")
    r.raise_for_status()

    drill = wait_terminal(client, did, timeout=60)
    check("演练到达 completed", drill["status"] == "completed",
          f"status={drill['status']} error={drill.get('error')}")
    sm = service_map(drill)
    caller = sm["caller"]
    results = {r["target"]: r for r in caller.get("write_results", [])}
    check("caller: 三个依赖都有写结果（不只是失败的那个）",
          set(results) == {"flaky", "sluggish", "healthy"}, f"targets={list(results)}")

    flaky = results.get("flaky", {})
    check("flaky: 拒收导致重试耗尽（3 次尝试均 503）",
          flaky.get("state") == "failed_attempts_exhausted"
          and flaky.get("ok") is False
          and flaky.get("attempts") == 3
          and flaky.get("status_code") == 503,
          f"flaky={flaky}")

    healthy = results.get("healthy", {})
    check("healthy: 拒收不影响健康依赖，仍拿到成功回执",
          healthy.get("state") == "acknowledged" and healthy.get("ok") is True
          and healthy.get("status_code") == 200,
          f"healthy={healthy}")
    sluggish = results.get("sluggish", {})
    check("sluggish: 慢响应依赖同样完成写入",
          sluggish.get("state") == "acknowledged" and sluggish.get("ok") is True,
          f"sluggish={sluggish}")
    check("sluggish: 实测耗时反映 1.2s 慢响应",
          sluggish.get("latency_ms") is not None and sluggish["latency_ms"] >= 1100,
          f"latency_ms={sluggish.get('latency_ms')}")

    check("caller: 存在未获回执依赖 -> 退出码 2",
          caller["exit_code"] == 2, f"code={caller['exit_code']}")
    check("caller: 退出原因=finalize_failed_write_not_acknowledged",
          caller["exit_reason"] == "finalize_failed_write_not_acknowledged",
          f"reason={caller['exit_reason']}")

    # 健康/慢依赖确实收到了写入（接收侧交叉核对）
    check("healthy 实际收到 caller 的写入",
          {w.get("from") for w in sm["healthy"]["received_writes"]} == {"caller"},
          f"received={sm['healthy']['received_writes']}")
    check("sluggish 实际收到 caller 的写入",
          {w.get("from") for w in sm["sluggish"]["received_writes"]} == {"caller"},
          f"received={sm['sluggish']['received_writes']}")
    check("flaky 拒收模式下不留任何接收记录",
          sm["flaky"]["received_writes"] == [],
          f"received={sm['flaky']['received_writes']}")

    # 按依赖查询接口（终态后）
    q = client.get(f"/api/drills/{did}/services/caller/write-results")
    check("write-results 查询接口 200 且含 expected_targets",
          q.status_code == 200 and set(q.json().get("expected_targets", []))
          == {"flaky", "sluggish", "healthy"}, f"body={q.text[:200]}")
    check("write-results 查询含三种终态",
          {r["state"] for r in q.json()["write_results"]}
          == {"failed_attempts_exhausted", "acknowledged"},
          f"states={[r['state'] for r in q.json()['write_results']]}")

    # 在途上限证据：同一调用方最多 2 笔并发。健康依赖 ~50ms 完成，
    # 慢依赖占用一个名额 >1.1s；若上限是 1，healthy 必须等 sluggish 完成
    # （其 finished_at 会晚于 sluggish 开始后 1.2s）。这里验证 healthy
    # 在 sluggish 完成之前就已拿到回执，说明存在 2 个并行名额。
    h_fin = parse_ts(healthy.get("finished_at"))
    s_req = parse_ts(sluggish.get("requested_at"))
    s_fin = parse_ts(sluggish.get("finished_at"))
    check("同一调用方实测 2 笔在途：healthy 在 sluggish 慢响应结束前已完成",
          h_fin is not None and s_req is not None and s_fin is not None
          and h_fin < s_fin and h_fin >= s_req,
          f"healthy_fin={h_fin} sluggish_req={s_req} sluggish_fin={s_fin}")
    return did


# ---------------------------------------------------------------- 场景 5
def scenario_slow_force(client: httpx.Client) -> None:
    print("\n[场景 5] 慢响应触发强停：已得回执仍可查，未完成依赖显式标出")
    cfg = {
        "name": "slow-force-stop",
        "parallel_limit": 2,
        "startup_timeout_seconds": 20,
        "services": [
            {"name": "caller", "grace_seconds": 2.0, "write_attempts": 2,
             "write_timeout_seconds": 3.0},
            {"name": "sluggish", "grace_seconds": 10, "last_write_delay_seconds": 5.0},
            {"name": "healthy", "grace_seconds": 10},
        ],
        "edges": [
            {"caller": "caller", "callee": "sluggish"},
            {"caller": "caller", "callee": "healthy"},
        ],
    }
    r = client.post("/api/drills", json=cfg)
    r.raise_for_status()
    did = r.json()["id"]
    print(f"  drill_id={did}")
    r = client.post(f"/api/drills/{did}/start")
    r.raise_for_status()

    # 关键：在 caller 被强停之前/期间轮询按依赖查询接口，
    # 验证“其他请求还在等待时即可看到已收到的回执”。
    saw_healthy_early = False
    deadline = time.monotonic() + 8
    while time.monotonic() < deadline:
        q = client.get(f"/api/drills/{did}/services/caller/write-results")
        q.raise_for_status()
        body = q.json()
        states = {r["target"]: r.get("state") for r in body["write_results"]}
        if states.get("healthy") == "acknowledged" and states.get("sluggish") in (
            "in_flight",
            "pending",
        ):
            saw_healthy_early = True
            break
        time.sleep(0.1)
    check("运行中即可按依赖查到 healthy 回执，而 sluggish 仍在途",
          saw_healthy_early, f"last_states={states if 'states' in dir() else None}")

    drill = wait_terminal(client, did, timeout=30)
    check("演练到达 completed", drill["status"] == "completed",
          f"status={drill['status']} error={drill.get('error')}")
    sm = service_map(drill)
    caller = sm["caller"]
    check("caller: 宽限 ~2s 后被 SIGKILL（码 -9）",
          caller["exit_code"] == -9 and caller["sigkill_at"] is not None,
          f"code={caller['exit_code']} sigkill={caller['sigkill_at']}")
    check("caller: 退出原因=收尾被强停打断",
          caller["exit_reason"] == "finalize_interrupted_by_force_stop",
          f"reason={caller['exit_reason']}")

    results = {r["target"]: r for r in caller.get("write_results", [])}
    check("强停后 healthy 的成功回执仍可查",
          results.get("healthy", {}).get("state") == "acknowledged"
          and results["healthy"].get("ok") is True,
          f"healthy={results.get('healthy')}")
    check("未完成的 sluggish 被显式标 interrupted_by_force_stop",
          results.get("sluggish", {}).get("state") == "interrupted_by_force_stop"
          and results["sluggish"].get("ok") is False,
          f"sluggish={results.get('sluggish')}")
    check("全部成功回执未到齐 -> 不算正常收尾",
          caller["exit_reason"] != "clean_exit_after_final_writes")

    # drill.json 落盘证据：强停后磁盘快照仍含 healthy 回执
    import json as _json
    from pathlib import Path as _Path
    runs_dir = _Path(os.environ.get("DRILL_RUNS_DIR", "runs"))
    snap = _json.loads((runs_dir / did / "drill.json").read_text(encoding="utf-8"))
    snap_caller = next(s for s in snap["services"] if s["name"] == "caller")
    snap_states = {r["target"]: r["state"] for r in snap_caller["write_results"]}
    check("drill.json 落盘保留 healthy 回执且 sluggish 标 interrupted",
          snap_states == {"healthy": "acknowledged",
                          "sluggish": "interrupted_by_force_stop"},
          f"snap_states={snap_states}")
    return did


def check_no_leftover_processes() -> None:
    print("\n[收尾] 检查无遗留样例子进程")
    try:
        out = subprocess.run(["pgrep", "-af", "sample_service.py"], capture_output=True, text=True, timeout=10)
        leftover = [ln for ln in out.stdout.splitlines() if "e2e_check" not in ln]
        check("没有 sample_service.py 残留进程", not leftover, f"leftover={leftover}")
    except FileNotFoundError:
        print("  ⚠️  环境无 pgrep，跳过进程残留检查")


def main() -> int:
    print(f"目标控制面: {BASE}")
    with httpx.Client(base_url=BASE, timeout=30) as client:
        for _ in range(40):
            try:
                r = client.get("/api/health")
                if r.status_code == 200:
                    print(f"控制面就绪: {r.json()}")
                    break
            except Exception:
                time.sleep(0.5)
        else:
            print("控制面未就绪，请先启动: python3 -m uvicorn app.main:app --port 8000")
            return 2

        scenario_cycle(client)
        scenario_parallel(client)
        scenario_kill(client)
        scenario_reject(client)
        scenario_slow_force(client)

    check_no_leftover_processes()

    print(f"\n==== 结果：{PASS} 通过 / {FAIL} 失败 ====")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
