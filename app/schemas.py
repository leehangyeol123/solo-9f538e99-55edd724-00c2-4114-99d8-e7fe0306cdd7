"""请求/响应数据模型。

调用关系方向约定（全项目统一）：
    Edge(caller=A, callee=B) 表示 “A 调用 B”，即 A 是调用方、B 是被依赖方。

关停顺序由此推出：
    * A 收到 SIGTERM 后，在收尾阶段向它的每个 callee（B）发 HTTP 写入，
      收到成功回执才退出；
    * B 必须等所有 caller（所有调用 B 的进程）“实际退出并被回收”后，
      才会收到 SIGTERM。
因此图上的关停波次沿 caller -> callee 方向推进：先停入口/调用方，再停依赖。
"""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field


class ServiceSpec(BaseModel):
    """一个样例服务（对应一个真实子进程）的配置。"""

    name: str = Field(
        min_length=1,
        max_length=64,
        pattern=r"^[A-Za-z0-9_.-]+$",
        description="服务唯一名，同时作为进程标识与回调路径参数，例如 gateway、orders-db。",
        examples=["gateway"],
    )
    grace_seconds: float = Field(
        gt=0,
        le=600,
        default=10.0,
        description=(
            "宽限期（秒），从向该进程发出 SIGTERM 的时刻起算。"
            "到期进程仍未退出则立即发 SIGKILL。"
        ),
        examples=[5.0],
    )
    finalize_delay_seconds: float = Field(
        ge=0,
        le=600,
        default=0.0,
        description=(
            "样例服务收到 SIGTERM 后、开始向依赖写最后一笔数据之前的收尾延时（秒）。"
            "调大到超过 grace_seconds 可模拟“收尾太慢被强停”。"
        ),
        examples=[0.5],
    )
    ignore_sigterm: bool = Field(
        default=False,
        description="为 true 时样例进程显式忽略 SIGTERM，只能等宽限期到期后被 SIGKILL。",
        examples=[False],
    )
    write_attempts: int = Field(
        ge=1,
        le=20,
        default=3,
        description="向依赖发 HTTP 写入时，未拿到成功回执的最大重试次数（含首次）。",
    )
    write_timeout_seconds: float = Field(
        gt=0,
        le=60,
        default=5.0,
        description="单次写入 HTTP 请求超时（秒）。",
    )
    reject_writes: bool = Field(
        default=False,
        description=(
            "为 true 时该服务作为被依赖方，对 /internal/last-write 一律返回 503 拒收，"
            "用于演练“依赖拒收”：调用方重试到上限后该依赖标记失败，但不影响其他依赖。"
        ),
        examples=[False],
    )
    last_write_delay_seconds: float = Field(
        ge=0,
        le=60,
        default=0.0,
        description=(
            "该服务作为被依赖方处理每笔 /internal/last-write 前的人为延时（秒），"
            "用于演练“依赖慢响应”；调大到超过调用方宽限期可观察强停后已收到回执仍可查。"
        ),
        examples=[2.0],
    )


class EdgeSpec(BaseModel):
    """一条服务间调用关系。"""

    caller: str = Field(description="调用方服务名（先关停、收尾时向 callee 写数据）。", examples=["gateway"])
    callee: str = Field(description="被调用方/依赖服务名（等所有 caller 退出后才关停）。", examples=["orders"])


class DrillCreate(BaseModel):
    """创建一轮关停演练的完整配置（可直接在 /docs 的 POST /api/drills 中填写）。"""

    name: str = Field(default="local-drill", max_length=128, description="演练名称，仅用于展示。")
    parallel_limit: int = Field(
        ge=1,
        le=64,
        default=3,
        description=(
            "并行关停上限：同一时刻处于“已发 SIGTERM 但进程尚未确认退出”的服务数上限。"
            "关停名额只有在进程真正退出（wait 回收）后才释放。"
        ),
        examples=[2],
    )
    startup_timeout_seconds: float = Field(
        gt=0,
        le=120,
        default=15.0,
        description="所有样例子进程启动并通过 /health 检查的最长等待时间。",
    )
    services: list[ServiceSpec] = Field(min_length=1, description="本轮要关停的全部服务。")
    edges: list[EdgeSpec] = Field(
        default_factory=list,
        description="调用关系列表；存在环（含自环）时整轮创建被拒绝（HTTP 400）。",
    )


class ReportReceipt(BaseModel):
    """样例服务回传的一条写入回执（结构宽松，以实际采集为准）。"""

    target: str | None = None
    url: str | None = None
    ok: bool = False
    attempts: int = 1
    requested_at: str | None = None
    finished_at: str | None = None
    status_code: int | None = None
    latency_ms: float | None = None
    response: object | None = None
    error: str | None = None


class ServiceReport(BaseModel):
    """样例服务收尾结束后回调控制面的报告。"""

    service: str
    pid: int | None = None
    finalize: dict | None = None
    receipts: list[dict] = Field(default_factory=list)
    # 按依赖的写入状态（与 receipts 同源，优先使用；旧版样例可能只带 receipts）
    write_results: list[dict] = Field(default_factory=list)
    received_writes: list[dict] = Field(default_factory=list)
    sent_at: str | None = None


class ProgressEvent(BaseModel):
    event: str
    delay_seconds: float | None = None
    at: str | None = None


class WriteResultEvent(BaseModel):
    """样例服务在“单个依赖的写入结束（成功或重试耗尽）”时立即回传的增量回执。

    与收尾结束时一次性回传的 ServiceReport 不同：即使进程随后被 SIGKILL，
    已经拿到的回执也已通过本事件落到控制面，强停后仍可按依赖查询。
    """

    target: str = Field(description="被写入的依赖服务名。")
    ok: bool = Field(description="是否拿到 200 + {\"ok\": true} 成功回执。")
    attempts: int = Field(ge=1, description="实际发出的请求次数（含首次与各次重试）。")
    requested_at: str | None = None
    finished_at: str | None = None
    status_code: int | None = None
    latency_ms: float | None = None
    response: object | None = None
    error: str | None = None
    state: Literal["acknowledged", "failed_attempts_exhausted"] = Field(
        description="acknowledged=已收到成功回执；failed_attempts_exhausted=重试耗尽仍未成功。"
    )
    at: str | None = Field(default=None, description="样例侧产生该事件的时刻。")


class DrillStatusLiteral(str):
    """状态字面量仅用于文档展示。"""


DRILL_STATUSES = ("created", "starting", "running", "completed", "failed", "cancelled")
SERVICE_STATUSES = (
    "pending",
    "starting",
    "running",
    "queued",
    "signaling",
    "exited",
    "spawn_failed",
)
# 单依赖写入状态：等待中 / 请求在途 / 已获成功回执 / 重试耗尽失败 / 强停打断未完成
WRITE_STATES = (
    "pending",
    "in_flight",
    "acknowledged",
    "failed_attempts_exhausted",
    "interrupted_by_force_stop",
)
ExitReason = Literal[
    "clean_exit_after_final_writes",
    "clean_exit_but_receipts_incomplete",
    "finalize_failed_write_not_acknowledged",
    "finalize_interrupted_by_force_stop",
    "sigkill_after_grace__sigterm_ignored",
    "sigkill_after_grace__finalize_incomplete",
    "sigkill_after_grace__still_running",
    "cancelled_by_user_sigkill",
]
