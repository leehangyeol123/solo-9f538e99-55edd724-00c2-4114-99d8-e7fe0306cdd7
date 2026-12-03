"""调用图校验：端点合法性、重复边、环检测（DFS 三色标记）。

依赖成环时关停顺序无法成立（环上每个服务都在等另一个服务退出），
因此按照需求“依赖成环就拒绝整轮”，在创建演练阶段直接返回 400。
"""

from __future__ import annotations

from .schemas import DrillCreate


class GraphValidationError(ValueError):
    def __init__(self, message: str, cycle: list[str] | None = None):
        super().__init__(message)
        self.cycle = cycle or []


def find_cycle(nodes: list[str], adjacency: dict[str, list[str]]) -> list[str] | None:
    """返回一条环路径，形如 [a, b, c, a]；无环返回 None。"""
    color = {n: 0 for n in nodes}  # 0=未访问 1=在当前递归栈 2=已完成
    stack: list[str] = []

    def dfs(u: str) -> list[str] | None:
        color[u] = 1
        stack.append(u)
        for v in adjacency.get(u, []):
            if color.get(v) == 1:
                # 找到回边：从栈中 v 的位置截取到栈顶，再补上 v 闭合
                start = stack.index(v)
                return stack[start:] + [v]
            if color.get(v, 0) == 0:
                found = dfs(v)
                if found is not None:
                    return found
        stack.pop()
        color[u] = 2
        return None

    for n in nodes:
        if color[n] == 0:
            found = dfs(n)
            if found is not None:
                return found
    return None


def build_graph(config: DrillCreate) -> tuple[dict[str, list[str]], dict[str, list[str]]]:
    """校验配置并返回 (callers, callees)。

    callers[x] = 所有调用 x 的服务（x 必须等它们全部退出才能停）
    callees[x] = x 调用的所有依赖（x 收尾时向它们写最后一笔数据）
    """
    names = [s.name for s in config.services]
    if len(names) != len(set(names)):
        dup = sorted({n for n in names if names.count(n) > 1})
        raise GraphValidationError(f"服务名重复: {dup}")

    name_set = set(names)
    callers: dict[str, list[str]] = {n: [] for n in names}
    callees: dict[str, list[str]] = {n: [] for n in names}
    seen_edges: set[tuple[str, str]] = set()

    for edge in config.edges:
        if edge.caller not in name_set:
            raise GraphValidationError(
                f"调用关系的 caller '{edge.caller}' 不在 services 列表中",
                cycle=None,
            )
        if edge.callee not in name_set:
            raise GraphValidationError(
                f"调用关系的 callee '{edge.callee}' 不在 services 列表中",
                cycle=None,
            )
        if edge.caller == edge.callee:
            raise GraphValidationError(
                f"检测到自环依赖，整轮演练被拒绝: {edge.caller} -> {edge.callee}",
                cycle=[edge.caller, edge.caller],
            )
        key = (edge.caller, edge.callee)
        if key in seen_edges:
            raise GraphValidationError(
                f"重复的调用关系: {edge.caller} -> {edge.callee}",
                cycle=None,
            )
        seen_edges.add(key)
        callees[edge.caller].append(edge.callee)
        callers[edge.callee].append(edge.caller)

    cycle = find_cycle(names, callees)
    if cycle is not None:
        path = " -> ".join(cycle)
        raise GraphValidationError(
            f"调用关系存在环（{path}），环上服务互相等待对方退出，整轮演练被拒绝。"
            "请去掉环上的某条调用关系后重试。",
            cycle=cycle,
        )

    return callers, callees
