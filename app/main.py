"""etcd 换机预检服务（FastAPI）。

值班员提交当前成员现状 + 最多两组换机目标，接口返回：
  - 满足“每步前后在线投票成员过半”的安全操作顺序
  - 眼下可执行的 etcdctl 命令
  - 需要等待追平 / 找不到安全顺序时的卡点说明

服务对普通提交保持无状态、同步立即返回；值班台定时轮询的请求可携带成对的
``change_id``（换机单号）与 ``sample_seq``（递增采样号），进入单实例调度：
同单只接纳更大采样号、每单最多一份在算 + 一份排队、新采样原位顶替排队旧采样、
全局最多两份在算、最多八单等候；冲突返回 409（带最新已接纳采样号、省略命令），
排位已满返回 503。未带编号的调用与旧版行为完全一致。
"""

from __future__ import annotations

import os
import time
from typing import Any

from fastapi import Body, Depends, FastAPI, HTTPException
from fastapi.responses import JSONResponse, RedirectResponse
from typing_extensions import Annotated

from .planner import Goal, MemberState
from .scheduler import (
    Conflict,
    QueueFull,
    Scheduler,
    SchedulerConflict,
    get_scheduler,
)
from .schemas import (
    PrecheckConflictResponse,
    PrecheckRequest,
    PrecheckResponse,
    QueueFullResponse,
)
from .service import build_report

app = FastAPI(
    title="etcd 换机预检",
    description=(
        "为 Kubernetes 值班员规划 etcd 成员换机的安全操作顺序。\n\n"
        "**约束**：每步前后在线投票成员都须过半；同一时刻最多一个 learner，"
        "追平才能晋升；被占用的 peer URL 须先腾出再用。\n\n"
        "**用法**：提交当前成员现状与最多两组换机目标；执行部分操作或成员掉线后，"
        "把最新现状重新提交即可重排余下步骤。下方示例可直接 Try it out 演示。\n\n"
        "**值班台轮询去重**：轮询请求可成对携带 `change_id`（换机单号）与 "
        "`sample_seq`（同一单号内严格递增的采样号）。同一单号最多一份在算、一份排队，"
        "新采样原位替换排队旧采样；采样号未递增、排队被替换、或旧回包前已有更新采样"
        "获接纳时返回 **409** 与 `latest_sample_seq`（不含命令）；单实例最多两份预检"
        "同时计算、最多八单等候，需要新排位而队列满时返回 **503**。不带这两个字段的"
        "调用照旧同步返回完整报告。调度快照见 `GET /v1/precheck/scheduler`。"
    ),
    version="1.1.0",
)

# ---------------------------------------------------------------------------
# /docs 演示示例
# ---------------------------------------------------------------------------

_BASE_MEMBERS = [
    {"id": "a111", "peer_url": "https://etcd-1:2380", "online": True, "is_learner": False},
    {"id": "b222", "peer_url": "https://etcd-2:2380", "online": True, "is_learner": False},
    {"id": "c333", "peer_url": "https://etcd-3:2380", "online": True, "is_learner": False},
]

EXAMPLES = {
    "single-replace": {
        "summary": "单机替换：先补 learner 再晋升，最后移除旧机",
        "value": {
            "members": _BASE_MEMBERS,
            "replacements": [
                {
                    "old_member_id": "a111",
                    "new_name": "etcd-1-new",
                    "new_peer_url": "https://etcd-1-new:2380",
                }
            ],
        },
    },
    "reuse-peer-url": {
        "summary": "复用旧机 peer URL：须先移除旧成员腾出地址",
        "value": {
            "members": _BASE_MEMBERS,
            "replacements": [
                {
                    "old_member_id": "a111",
                    "new_name": "etcd-1-new",
                    "new_peer_url": "https://etcd-1:2380",
                }
            ],
        },
    },
    "two-replacements": {
        "summary": "两组替换：同一时刻最多一个 learner，自动串行",
        "value": {
            "members": _BASE_MEMBERS,
            "replacements": [
                {
                    "old_member_id": "a111",
                    "new_name": "etcd-1-new",
                    "new_peer_url": "https://etcd-1-new:2380",
                },
                {
                    "old_member_id": "b222",
                    "new_name": "etcd-2-new",
                    "new_peer_url": "https://etcd-2-new:2380",
                },
            ],
        },
    },
    "waiting-catchup": {
        "summary": "等待追平：learner 已加入但未追平，说明卡点",
        "value": {
            "members": _BASE_MEMBERS
            + [
                {
                    "id": "d999",
                    "peer_url": "https://etcd-1-new:2380",
                    "online": True,
                    "is_learner": True,
                    "caught_up": False,
                }
            ],
            "replacements": [
                {
                    "old_member_id": "a111",
                    "new_name": "etcd-1-new",
                    "new_peer_url": "https://etcd-1-new:2380",
                }
            ],
        },
    },
    "replan-after-partial": {
        "summary": "部分执行后重排：learner 已追平，给出余下步骤",
        "value": {
            "members": _BASE_MEMBERS
            + [
                {
                    "id": "d999",
                    "peer_url": "https://etcd-1-new:2380",
                    "online": True,
                    "is_learner": True,
                    "caught_up": True,
                }
            ],
            "replacements": [
                {
                    "old_member_id": "a111",
                    "new_name": "etcd-1-new",
                    "new_peer_url": "https://etcd-1-new:2380",
                }
            ],
        },
    },
    "replan-member-down": {
        "summary": "成员掉线后重排：晋升新机补票，再移除旧机",
        "value": {
            "members": [
                {"id": "a111", "peer_url": "https://etcd-1:2380", "online": True, "is_learner": False},
                {"id": "b222", "peer_url": "https://etcd-2:2380", "online": True, "is_learner": False},
                {"id": "c333", "peer_url": "https://etcd-3:2380", "online": False, "is_learner": False},
                {
                    "id": "d999",
                    "peer_url": "https://etcd-1-new:2380",
                    "online": True,
                    "is_learner": True,
                    "caught_up": True,
                },
            ],
            "replacements": [
                {
                    "old_member_id": "a111",
                    "new_name": "etcd-1-new",
                    "new_peer_url": "https://etcd-1-new:2380",
                }
            ],
        },
    },
    "quorum-lost": {
        "summary": "多数派受损：找不到安全顺序并说明卡点",
        "value": {
            "members": [
                {"id": "a111", "peer_url": "https://etcd-1:2380", "online": True, "is_learner": False},
                {"id": "b222", "peer_url": "https://etcd-2:2380", "online": False, "is_learner": False},
                {"id": "c333", "peer_url": "https://etcd-3:2380", "online": False, "is_learner": False},
            ],
            "replacements": [
                {
                    "old_member_id": "a111",
                    "new_name": "etcd-1-new",
                    "new_peer_url": "https://etcd-1-new:2380",
                }
            ],
        },
    },
    "confirm-joined-voter": {
        "summary": "新机已直接加入：用 new_member_id 指认后重排",
        "value": {
            "members": _BASE_MEMBERS
            + [
                {
                    "id": "d999",
                    "peer_url": "https://etcd-1-new:2380",
                    "online": True,
                    "is_learner": False,
                }
            ],
            "replacements": [
                {
                    "old_member_id": "a111",
                    "new_name": "etcd-1-new",
                    "new_peer_url": "https://etcd-1-new:2380",
                    "new_member_id": "d999",
                }
            ],
        },
    },
    "polling-numbered": {
        "summary": "轮询带编号：change_id + 递增 sample_seq，成功回包与原接口一致",
        "value": {
            "change_id": "CHG-20261201-001",
            "sample_seq": 1,
            "members": _BASE_MEMBERS,
            "replacements": [
                {
                    "old_member_id": "a111",
                    "new_name": "etcd-1-new",
                    "new_peer_url": "https://etcd-1-new:2380",
                }
            ],
        },
    },
    "polling-member-down-supersede": {
        "summary": "掉线清单顶积压：同单更大采样号携带 c333 掉线现状（seq=3）",
        "value": {
            "change_id": "CHG-20261201-001",
            "sample_seq": 3,
            "members": [
                {"id": "a111", "peer_url": "https://etcd-1:2380", "online": True, "is_learner": False},
                {"id": "b222", "peer_url": "https://etcd-2:2380", "online": True, "is_learner": False},
                {"id": "c333", "peer_url": "https://etcd-3:2380", "online": False, "is_learner": False},
                {
                    "id": "d999",
                    "peer_url": "https://etcd-1-new:2380",
                    "online": True,
                    "is_learner": True,
                    "caught_up": True,
                },
            ],
            "replacements": [
                {
                    "old_member_id": "a111",
                    "new_name": "etcd-1-new",
                    "new_peer_url": "https://etcd-1-new:2380",
                }
            ],
        },
    },
}


# ---------------------------------------------------------------------------
# 路由
# ---------------------------------------------------------------------------


@app.get("/", include_in_schema=False)
def index() -> RedirectResponse:
    return RedirectResponse(url="/docs")


@app.get("/healthz", include_in_schema=False)
def healthz() -> dict:
    return {"status": "ok"}


@app.get(
    "/v1/precheck/scheduler",
    summary="轮询调度快照（在算/排队/各单号最新采样号）",
    tags=["轮询调度"],
)
def scheduler_stats(sched: Annotated[Scheduler, Depends(get_scheduler)]) -> dict:
    """返回单实例轮询预检的调度状态，供值班台核对与演示脚本同步。"""
    stats = sched.stats()
    stats["compute_delay_ms"] = _compute_delay_ms()
    return stats


@app.post(
    "/v1/precheck",
    response_model=PrecheckResponse,
    responses={
        409: {
            "model": PrecheckConflictResponse,
            "description": "采样号未递增 / 排队旧采样被替换 / 旧回包前已有更新采样接纳",
        },
        503: {
            "model": QueueFullResponse,
            "description": "等候排位已满（最多 8 单等候），请稍后用新采样号重试",
        },
    },
    tags=["预检"],
)
def precheck(
    payload: Annotated[
        PrecheckRequest,
        Body(openapi_examples=EXAMPLES),
    ],
    sched: Annotated[Scheduler, Depends(get_scheduler)],
) -> Any:
    """根据提交的现状，返回安全操作顺序与当前可执行的 etcdctl 命令。

    不带 ``change_id`` / ``sample_seq``：与旧版完全一致，当前请求内同步计算并返回。
    成对携带编号：进入单实例调度，按规则排队 / 顶替；成功时回包仍是
    :class:`PrecheckResponse`，冲突时返回 409（带最新已接纳采样号、无命令），
    队列满时返回 503。
    """
    _validate(payload)

    members = [
        MemberState(
            id=m.id,
            peer_url=m.peer_url,
            online=m.online,
            is_learner=m.is_learner,
            caught_up=m.caught_up,
        )
        for m in payload.members
    ]
    goals = [
        Goal(
            old_member_id=r.old_member_id,
            new_name=r.new_name,
            new_peer_url=r.new_peer_url,
            new_member_id=r.new_member_id,
        )
        for r in payload.replacements
    ]

    # 未带编号的调用照常：不走调度器、不占 2 个轮询计算位、不受队列容量限制。
    if payload.change_id is None:
        return build_report(members, goals)

    change_id = payload.change_id
    sample_seq = payload.sample_seq  # _validate 已保证与 change_id 成对、非 None

    def work() -> dict:
        # 演示/压测开关：给编号轮询的“计算”加固定延迟，便于观察排队与顶替；
        # 默认 0，生产路径无额外开销。延迟期间 worker 位仍被占用（实际停算才腾位）。
        delay_ms = _compute_delay_ms()
        if delay_ms:
            time.sleep(delay_ms / 1000.0)
        return build_report(members, goals)

    try:
        job = sched.submit(change_id, sample_seq, work)
    except SchedulerConflict as exc:
        # 准入即冲突：采样号未递增。
        return _conflict_response(exc.conflict, request_seq=sample_seq)
    except QueueFull as exc:
        return JSONResponse(
            status_code=503,
            content={
                "status": "rejected",
                "error": "queue_full",
                "detail": (
                    f"轮询预检等候队列已满（最多 {exc.max_waiting_orders} 个单号等候，"
                    "且单实例最多同时计算 2 份）；请稍后用更大的 sample_seq 重试，"
                    "或等待在算预检完成"
                ),
                "max_waiting_orders": exc.max_waiting_orders,
            },
        )

    # 等待该采样的作业结束（可能正常算完、被替换、或算完后被判为过期）。
    job.wait()

    conflict = sched.resolve_conflict(job)
    if conflict is not None:
        return _conflict_response(conflict, request_seq=sample_seq)

    if job.error is not None:
        # 规划/渲染本身不应在合法输入上失败；交由 FastAPI 走 500。
        raise job.error

    return job.report


# ---------------------------------------------------------------------------
# 409 冲突回包（结构化 + 中文说明；刻意不包含 steps / executable_commands）
# ---------------------------------------------------------------------------

_CONFLICT_MESSAGES = {
    "seq_not_increasing": (
        "采样号未递增：单号 {cid} 最新已接纳采样号为 {latest}，"
        "本次采样号 {request} 不大于它，已拒绝且不会计算；请使用更大的采样号"
    ),
    "queued_replaced": (
        "该单号排队中的旧采样（seq={request}）已被更新的采样号 {latest} "
        "在原排位原位替换，旧预检不再计算；以最新采样号的回包为准"
    ),
    "superseded": (
        "旧预检（seq={request}）回包前，单号 {cid} 已有更新的采样号 {latest} "
        "获接纳，本次计算结果作废；请以最新采样号的结果为准"
    ),
}


def _conflict_response(conflict: Conflict, *, request_seq: int | None) -> JSONResponse:
    reason = conflict.reason.value
    message = _CONFLICT_MESSAGES[reason].format(
        cid=conflict.change_id,
        latest=conflict.latest_sample_seq,
        request=request_seq if request_seq is not None else "?",
    )
    # 规范字段为 latest_sample_seq；latest_seq / latest_sample_no 为兼容别名，
    # 方便值班台侧不同命名的轮询客户端直接读取。
    content = {
        "status": "conflict",
        "error": "sample_conflict",
        "reason": reason,
        "change_id": conflict.change_id,
        "request_sample_seq": request_seq,
        "latest_sample_seq": conflict.latest_sample_seq,
        "latest_seq": conflict.latest_sample_seq,
        "latest_sample_no": conflict.latest_sample_seq,
        "latest": conflict.latest_sample_seq,
        "detail": message,
        "message": message,
    }
    return JSONResponse(status_code=409, content=content)


def _compute_delay_ms() -> int:
    """读取演示用计算延迟（毫秒）；非法值按 0 处理。"""
    try:
        return max(0, int(os.getenv("PRECHECK_COMPUTE_DELAY_MS", "0")))
    except (TypeError, ValueError):
        return 0


# ---------------------------------------------------------------------------
# 输入一致性校验（业务规则，返回 422）
# ---------------------------------------------------------------------------


def _validate(payload: PrecheckRequest) -> None:
    problems: list[str] = []

    # 轮询编号成对选填：change_id 与 sample_seq 必须同时出现或同时缺席。
    if (payload.change_id is None) != (payload.sample_seq is None):
        missing = "sample_seq（递增采样号）" if payload.change_id is not None else "change_id（换机单号）"
        problems.append(
            f"轮询编号必须成对提供：已传 {('change_id' if payload.change_id is not None else 'sample_seq')}，"
            f"但缺少 {missing}；不带编号的普通提交请两者都不传"
        )

    member_ids = [m.id for m in payload.members]
    if len(member_ids) != len(set(member_ids)):
        problems.append("成员 ID 存在重复")

    peer_urls = [m.peer_url for m in payload.members]
    if len(peer_urls) != len(set(peer_urls)):
        problems.append("成员 peer URL 存在重复")

    old_ids = [r.old_member_id for r in payload.replacements]
    if len(old_ids) != len(set(old_ids)):
        problems.append("多组替换指向同一个旧成员 ID")

    new_urls = [r.new_peer_url for r in payload.replacements]
    if len(new_urls) != len(set(new_urls)):
        problems.append("多组替换使用了同一个新机 peer URL")

    new_names = [r.new_name for r in payload.replacements]
    if len(new_names) != len(set(new_names)):
        problems.append("多组替换使用了同一个新机名")

    id_set = set(member_ids)
    url_set = set(peer_urls)
    by_id = {m.id: m for m in payload.members}
    seen_new_ids: set[str] = set()
    for r in payload.replacements:
        # 旧成员已不在列表里时，新机必须已经加入（否则这组目标与现状对不上）。
        if (
            r.old_member_id not in id_set
            and r.new_peer_url not in url_set
            and (r.new_member_id is None or r.new_member_id not in id_set)
        ):
            problems.append(
                f"替换目标对不上现状：旧成员 {r.old_member_id} 不在成员列表中，"
                f"且新机 {r.new_name}（{r.new_peer_url}）也未加入；"
                "请核对旧成员 ID 或补上已移除旧成员、待加入新机的中间状态"
            )
        if r.new_member_id is not None:
            if r.new_member_id == r.old_member_id:
                problems.append(f"替换目标 {r.new_name}：new_member_id 不能与旧成员 ID 相同")
            elif r.new_member_id not in id_set:
                problems.append(
                    f"替换目标 {r.new_name}：new_member_id {r.new_member_id} 不在成员列表中"
                )
            elif by_id[r.new_member_id].peer_url != r.new_peer_url:
                problems.append(
                    f"替换目标 {r.new_name}：new_member_id {r.new_member_id} 的 peer URL "
                    f"（{by_id[r.new_member_id].peer_url}）与 new_peer_url 不一致"
                )
            if r.new_member_id in seen_new_ids:
                problems.append("多组替换指认了同一个 new_member_id")
            seen_new_ids.add(r.new_member_id)

    if problems:
        raise HTTPException(status_code=422, detail=problems)
