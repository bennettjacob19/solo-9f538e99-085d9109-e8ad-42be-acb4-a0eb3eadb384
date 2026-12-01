"""API 请求 / 响应模型（Pydantic v2）。"""

from __future__ import annotations

from typing import Any, Literal, Optional

from pydantic import BaseModel, Field, model_validator


# 轮询编号的兼容别名：规范字段为 change_id / sample_seq；
# 值班台侧若已使用 ticket_id / seq 等命名，也能被接纳（成对归一化）。
_CHANGE_ID_ALIASES = (
    "change_no",
    "change_order_id",
    "change_order_no",
    "change_order",
    "ticket_id",
    "ticket_no",
    "order_id",
    "order_no",
    "work_order_id",
    "work_order_no",
    "job_id",
)
_SAMPLE_SEQ_ALIASES = (
    "sample_no",
    "sample_number",
    "sampling_seq",
    "sample_sequence",
    "seq",
    "seq_no",
    "sequence",
    "poll_seq",
)


class Member(BaseModel):
    """集群当前成员现状。"""

    id: str = Field(min_length=1, description="成员 ID（etcd 十六进制 ID 原样填写）")
    peer_url: str = Field(min_length=1, description="成员 peer URL，如 https://etcd-1:2380")
    online: bool = Field(default=True, description="当前是否在线")
    is_learner: bool = Field(default=False, description="是否为 learner")
    caught_up: Optional[bool] = Field(
        default=None,
        description="learner 是否已追平（raft index 与 leader 一致）；仅 learner 需要填写",
    )


class Replacement(BaseModel):
    """一组换机目标：旧成员 → 已连通的新机。"""

    old_member_id: str = Field(min_length=1, description="要替换下线的旧成员 ID")
    new_name: str = Field(min_length=1, description="新机成员名（已连通、待加入）")
    new_peer_url: str = Field(min_length=1, description="新机 peer URL；复用旧地址时填旧成员的 URL")
    new_member_id: Optional[str] = Field(
        default=None,
        description=(
            "新机已加入集群时的成员 ID（可选）。旧成员仍在、且新 peer URL 已被一个"
            "投票成员占用时，用于显式指认该成员就是新机，消除歧义"
        ),
    )


class PrecheckRequest(BaseModel):
    members: list[Member] = Field(min_length=1, description="当前全部成员现状")
    replacements: list[Replacement] = Field(
        min_length=1,
        max_length=2,
        description="换机目标，最多两组（受单 learner 限制，两组会串行加入）",
    )
    change_id: Optional[str] = Field(
        default=None,
        min_length=1,
        description=(
            "换机单号（轮询请求成对选填）。同一单号的轮询采样按 sample_seq 严格递增；"
            "带编号的请求进入单实例调度（最多 2 份在算、8 单等候、每单 1 在算 + 1 排队）。"
            "不传本字段时必须同时不传 sample_seq，接口行为与旧版完全一致（同步立即返回）"
        ),
    )
    sample_seq: Optional[int] = Field(
        default=None,
        description=(
            "递增采样号（轮询请求成对选填），对同一 change_id 严格递增；"
            "非递增、排队被更新采样原位替换、或旧回包前已有更新采样获接纳时返回 409，"
            "并在 latest_sample_seq 中回带最新已接纳采样号"
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _normalize_polling_aliases(cls, data: Any) -> Any:
        """把常见别名归一到规范字段；规范字段优先于别名。"""
        if not isinstance(data, dict):
            return data

        def pick(canonical: str, aliases: tuple[str, ...]) -> Any:
            value = data.get(canonical)
            if value is not None and value != "":
                return value
            for alias in aliases:
                value = data.get(alias)
                if value is not None and value != "":
                    return value
            return data.get(canonical)

        normalized = dict(data)
        cid = pick("change_id", _CHANGE_ID_ALIASES)
        seq = pick("sample_seq", _SAMPLE_SEQ_ALIASES)
        if cid is not None:
            normalized["change_id"] = cid
        if seq is not None:
            normalized["sample_seq"] = seq
        return normalized


class QuorumInfo(BaseModel):
    voters: int = Field(description="投票成员总数")
    online_voters: int = Field(description="在线投票成员数")
    required_online: int = Field(description="多数派要求的最少在线投票成员数")
    ok: bool = Field(description="当前是否满足多数派")


class Step(BaseModel):
    order: int
    action: Literal["member_remove", "member_add_learner", "member_promote"]
    description: str = Field(description="这一步做什么、为什么安全")
    command: str = Field(description="对应的 etcdctl 命令")
    executable_now: bool = Field(description="按提交的现状，此刻是否可执行")
    blockers: list[str] = Field(default_factory=list, description="该步骤的卡点说明")


class PrecheckResponse(BaseModel):
    status: Literal["ready", "waiting", "blocked"] = Field(
        description="ready=有当前可执行步骤；waiting=有计划但需等追平；blocked=找不到安全顺序"
    )
    summary: str
    quorum: QuorumInfo
    steps: list[Step]
    executable_commands: list[str] = Field(description="眼下可执行的 etcdctl 命令")
    blockers: list[str] = Field(description="卡点说明（等待追平 / 无法安全推进的原因）")
    warnings: list[str] = Field(description="需要留意但不阻塞的情况")


class PrecheckConflictResponse(BaseModel):
    """编号轮询采样冲突（HTTP 409）。刻意不含任何命令字段。"""

    status: Literal["conflict"] = "conflict"
    error: Literal["sample_conflict"] = "sample_conflict"
    reason: Literal[
        "seq_not_increasing",
        "queued_replaced",
        "superseded",
    ] = Field(description="冲突原因：采样号未递增 / 排队旧采样被原位替换 / 旧回包前已有更新采样接纳")
    change_id: str = Field(description="换机单号")
    request_sample_seq: Optional[int] = Field(
        default=None, description="本次请求携带的采样号（若有）"
    )
    latest_sample_seq: int = Field(description="该单号最新已接纳的采样号")
    detail: str = Field(description="面向值班员的中文说明")


class QueueFullResponse(BaseModel):
    """等候排位已满（HTTP 503）。"""

    status: Literal["rejected"] = "rejected"
    error: Literal["queue_full"] = "queue_full"
    detail: str
    max_waiting_orders: int = Field(description="允许同时等候的最大单号数")
