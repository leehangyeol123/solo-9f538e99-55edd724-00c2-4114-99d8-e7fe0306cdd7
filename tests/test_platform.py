"""图校验与控制面 API 的快速测试（不拉起子进程、不启动调度）。"""

from fastapi.testclient import TestClient

from app.graph import GraphValidationError, build_graph, find_cycle
from app.main import app
from app.schemas import DrillCreate


def cfg(services, edges, limit=3):
    return DrillCreate(
        name="unit",
        parallel_limit=limit,
        services=services,
        edges=edges,
    )


def svc(name, grace=5.0, delay=0.0, ignore=False):
    return {"name": name, "grace_seconds": grace,
            "finalize_delay_seconds": delay, "ignore_sigterm": ignore}


def test_find_cycle_basic():
    adj = {"a": ["b"], "b": ["c"], "c": ["a"]}
    cycle = find_cycle(["a", "b", "c"], adj)
    assert cycle == ["a", "b", "c", "a"]


def test_find_cycle_none_for_dag():
    adj = {"a": ["b"], "b": ["c"], "c": []}
    assert find_cycle(["a", "b", "c"], adj) is None


def test_build_graph_direction():
    c = cfg([svc("gateway"), svc("orders")], [{"caller": "gateway", "callee": "orders"}])
    callers, callees = build_graph(c)
    assert callees["gateway"] == ["orders"]
    assert callers["orders"] == ["gateway"]
    assert callers["gateway"] == []  # 入口没有调用方


def test_cycle_rejected_with_path():
    c = cfg([svc("a"), svc("b")], [{"caller": "a", "callee": "b"},
                                  {"caller": "b", "callee": "a"}])
    try:
        build_graph(c)
        assert False, "应当抛出 GraphValidationError"
    except GraphValidationError as e:
        assert e.cycle == ["a", "b", "a"]
        assert "环" in str(e)


def test_self_loop_rejected():
    c = cfg([svc("x")], [{"caller": "x", "callee": "x"}])
    try:
        build_graph(c)
        assert False
    except GraphValidationError as e:
        assert e.cycle == ["x", "x"]


def test_unknown_edge_endpoint_rejected():
    c = cfg([svc("a")], [{"caller": "a", "callee": "ghost"}])
    try:
        build_graph(c)
        assert False
    except GraphValidationError:
        pass


def test_duplicate_service_name_rejected():
    c = DrillCreate(services=[svc("a"), svc("a")], edges=[])
    try:
        build_graph(c)
        assert False
    except GraphValidationError:
        pass


def test_api_health_docs_and_examples():
    with TestClient(app) as client:
        assert client.get("/api/health").status_code == 200
        assert client.get("/docs").status_code == 200
        spec = client.get("/openapi.json").json()
        assert "/api/drills" in spec["paths"]
        ex = client.get("/api/examples").json()
        assert "parallel_clean" in ex


def test_api_create_cycle_returns_400():
    with TestClient(app) as client:
        r = client.post("/api/drills", json={
            "name": "cyc", "parallel_limit": 2,
            "services": [svc("a"), svc("b")],
            "edges": [{"caller": "a", "callee": "b"},
                      {"caller": "b", "callee": "a"}],
        })
        assert r.status_code == 400
        detail = r.json()["detail"]
        assert detail["rejected"] is True
        assert detail["cycle"] == ["a", "b", "a"]


def test_api_create_valid_then_get_and_404():
    with TestClient(app) as client:
        r = client.post("/api/drills", json={
            "name": "ok", "parallel_limit": 1,
            "services": [svc("a", grace=3)],
            "edges": [],
        })
        assert r.status_code == 201, r.text
        did = r.json()["id"]
        got = client.get(f"/api/drills/{did}")
        assert got.status_code == 200
        assert got.json()["status"] == "created"
        assert client.get("/api/drills/nope").status_code == 404
        assert client.post(f"/api/drills/{did}/start").status_code == 200
        # 已启动的演练再次启动应 409（后台流水线会真实拉起子进程，
        # 这里立即取消并等待收尾，避免遗留进程）
        assert client.post(f"/api/drills/{did}/start").status_code == 409
        client.post(f"/api/drills/{did}/cancel")
