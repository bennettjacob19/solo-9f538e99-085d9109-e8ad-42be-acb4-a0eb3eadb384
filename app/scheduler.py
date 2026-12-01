"""轮询预检的单实例调度、去重与排队（纯线程协调，不依赖 FastAPI）。

值班台按固定节奏把 etcd 成员清单 POST 到 ``/v1/precheck``，并为同一换机单号
（``change_id``）携带严格递增的采样号（``sample_seq``）。成员掉线后，更新的清单
应当顶掉积压的旧预检。本模块实现以下规则：

* 每个单号同一时刻**最多一份在算（running）+ 一份排队（queued）**；
* 同一单号只接纳严格更大的采样号；非递增提交立即得到
  :class:`SchedulerConflict`（HTTP 层映射为 409，并回带最新已接纳采样号）；
* 新采样到达时若该单号已有排队项，**原位替换**队列中的旧采样（保持排位），
  旧请求以 ``queued_replaced`` 冲突回包；
* 全局最多 ``max_compute``（默认 2）份轮询预检同时计算；worker 线程真正执行完
  计算后才释放并发位；
* 等待队列是全局 FIFO，按排位启动；取作业时跳过“同单仍有在算”的暂不可开算项
  （其排位保留），因此即使全局还有空闲 worker，同一单号也不会出现两份在算；
  队列长度按“不同单号”计数，最多 ``max_waiting_orders``（默认 8）单等候；
  需要新排位而队列已满时抛 :class:`QueueFull`（HTTP 层映射为 503），且不推进
  该单号的最新采样号；
* 在算作业结束时（乃至 HTTP 回包前的最后一刻）若已有更新采样被接纳，旧作业
  改判为 ``superseded`` 冲突，不返回报告与命令。

状态全部保存在单进程内存中（与“单实例”部署前提一致；多副本需外部协调存储）。
"""

from __future__ import annotations

import threading
from collections import deque
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Optional


class ConflictReason(str, Enum):
    """409 冲突原因（稳定字符串，供调用方程序化判断）。"""

    SEQ_NOT_INCREASING = "seq_not_increasing"
    QUEUED_REPLACED = "queued_replaced"
    SUPERSEDED = "superseded"


@dataclass(frozen=True)
class Conflict:
    """一次采样被拒绝 / 被顶替的冲突信息。"""

    change_id: str
    latest_sample_seq: int
    reason: ConflictReason


class SchedulerConflict(Exception):
    """提交在准入阶段即被拒绝（采样号未递增）；携带 409 所需信息。"""

    def __init__(self, conflict: Conflict) -> None:
        self.conflict = conflict
        super().__init__(
            f"change_id={conflict.change_id} latest_sample_seq="
            f"{conflict.latest_sample_seq} reason={conflict.reason.value}"
        )


class QueueFull(Exception):
    """等待排位已满（最多 max_waiting_orders 单）；HTTP 层映射为 503。"""

    def __init__(self, max_waiting_orders: int) -> None:
        self.max_waiting_orders = max_waiting_orders
        super().__init__(f"waiting queue full: {max_waiting_orders} orders")


class JobState(str, Enum):
    QUEUED = "queued"
    RUNNING = "running"
    DONE = "done"


@dataclass
class Job:
    """一次被接纳的轮询采样；由提交方线程等待 ``event``。"""

    id: int
    change_id: str
    seq: int
    work: Callable[[], Any]
    event: threading.Event = field(default_factory=threading.Event)
    state: JobState = JobState.QUEUED
    report: Any = None
    error: Optional[BaseException] = None
    conflict: Optional[Conflict] = None

    def wait(self, timeout: Optional[float] = None) -> bool:
        """等待作业结束（计算完成、被顶替或被替换）。"""
        return self.event.wait(timeout)


@dataclass
class _OrderState:
    """单个换机单号的调度状态。"""

    latest_seq: int
    running: Optional[Job] = None
    queued: Optional[Job] = None


class Scheduler:
    """FIFO 排队 + 固定数量计算 worker 的轮询预检调度器。

    :param max_compute: 同时计算的轮询预检上限（默认 2）。
    :param max_waiting_orders: 等候队列中的单号上限（默认 8）。
    :param autostart: 是否立即启动 worker 线程（测试可传 False 自行控制）。
    """

    def __init__(
        self,
        max_compute: int = 2,
        max_waiting_orders: int = 8,
        autostart: bool = True,
    ) -> None:
        if max_compute < 1:
            raise ValueError("max_compute must be >= 1")
        if max_waiting_orders < 1:
            raise ValueError("max_waiting_orders must be >= 1")
        self.max_compute = max_compute
        self.max_waiting_orders = max_waiting_orders

        # 所有状态都在 _cond 保护下读写；用 RLock 便于同线程内复用。
        self._cond = threading.Condition(threading.RLock())
        self._queue: deque[Job] = deque()
        self._orders: dict[str, _OrderState] = {}
        self._active = 0
        self._next_job_id = 1
        self._shutdown = False
        self._workers: list[threading.Thread] = []

        if autostart:
            self.start()

    # ------------------------------------------------------------------
    # 生命周期
    # ------------------------------------------------------------------

    def start(self) -> None:
        """启动固定数量的计算 worker（幂等）。"""
        with self._cond:
            if self._workers or self._shutdown:
                return
            for i in range(self.max_compute):
                t = threading.Thread(
                    target=self._worker_loop,
                    name=f"precheck-compute-{i + 1}",
                    daemon=True,
                )
                t.start()
                self._workers.append(t)

    def shutdown(self, timeout: float = 2.0) -> None:
        """通知 worker 退出并等待（主要供测试使用；单例随进程退出）。"""
        with self._cond:
            self._shutdown = True
            self._cond.notify_all()
            workers = list(self._workers)
        for t in workers:
            t.join(timeout)
        with self._cond:
            self._workers.clear()

    # ------------------------------------------------------------------
    # 准入
    # ------------------------------------------------------------------

    def submit(
        self,
        change_id: str,
        sample_seq: int,
        work: Callable[[], Any],
    ) -> Job:
        """接纳一个编号轮询采样，返回对应的 :class:`Job`。

        可能抛出：
        * :class:`SchedulerConflict` —— 采样号未递增（409）；
        * :class:`QueueFull` —— 需要新排位但等候队列已满（503）。

        被原位替换的旧排队作业会被立即置为冲突并唤醒其等待线程。
        """
        with self._cond:
            order = self._orders.get(change_id)

            # 1) 采样号必须对同一单号严格递增（无论该单当前是否有在算/排队）。
            if order is not None and sample_seq <= order.latest_seq:
                raise SchedulerConflict(
                    Conflict(change_id, order.latest_seq,
                             ConflictReason.SEQ_NOT_INCREASING)
                )

            replacing_queued = order is not None and order.queued is not None

            # 2) 不替换既有排队项 = 需要一个新排位；队列按单号计数，满了就 503。
            if not replacing_queued and len(self._queue) >= self.max_waiting_orders:
                raise QueueFull(self.max_waiting_orders)

            # 3) 接纳：推进最新已接纳采样号（503/409 都不会走到这里）。
            if order is None:
                order = _OrderState(latest_seq=sample_seq)
                self._orders[change_id] = order
            else:
                order.latest_seq = sample_seq

            job = Job(
                id=self._next_job_id,
                change_id=change_id,
                seq=sample_seq,
                work=work,
            )
            self._next_job_id += 1

            if replacing_queued:
                old = order.queued  # type: ignore[union-attr]
                # 原位替换：保持旧采样在全局 FIFO 中的排位。
                try:
                    index = self._queue.index(old)
                except ValueError:
                    index = None
                if index is None:
                    self._queue.append(job)
                else:
                    self._queue[index] = job
                order.queued = job

                # 旧排队请求立即以 409（排队被替换）回包，其计算函数不会执行。
                old.conflict = Conflict(
                    change_id=change_id,
                    latest_sample_seq=sample_seq,
                    reason=ConflictReason.QUEUED_REPLACED,
                )
                old.state = JobState.DONE
                old.event.set()
            else:
                self._queue.append(job)
                order.queued = job

            self._cond.notify_all()
            return job

    # ------------------------------------------------------------------
    # 回包前的最终裁决（处理“算完到回包之间”的最后竞争）
    # ------------------------------------------------------------------

    def resolve_conflict(self, job: Job) -> Optional[Conflict]:
        """作业结束后、HTTP 回包前调用。

        返回应映射为 409 的冲突；返回 None 表示应正常返回作业报告。
        """
        with self._cond:
            if job.conflict is not None:
                return job.conflict
            if job.error is not None or job.report is None:
                return None
            order = self._orders.get(job.change_id)
            latest = order.latest_seq if order is not None else job.seq
            if latest > job.seq:
                conflict = Conflict(
                    change_id=job.change_id,
                    latest_sample_seq=latest,
                    reason=ConflictReason.SUPERSEDED,
                )
                job.conflict = conflict
                return conflict
            return None

    # ------------------------------------------------------------------
    # 观测
    # ------------------------------------------------------------------

    def stats(self) -> dict[str, Any]:
        """返回调度快照（供 /docs 演示与脚本同步，不包含任何请求体）。"""
        with self._cond:
            orders = []
            for cid, st in self._orders.items():
                if st.running is not None and st.queued is not None:
                    state = "running+queued"
                elif st.running is not None:
                    state = "running"
                elif st.queued is not None:
                    state = "queued"
                else:
                    state = "idle"
                orders.append(
                    {
                        "change_id": cid,
                        "latest_sample_seq": st.latest_seq,
                        "state": state,
                        "running_sample_seq": st.running.seq if st.running else None,
                        "queued_sample_seq": st.queued.seq if st.queued else None,
                    }
                )
            return {
                "max_compute": self.max_compute,
                "max_waiting_orders": self.max_waiting_orders,
                "active_compute": self._active,
                "waiting_jobs": len(self._queue),
                "waiting_orders": len(self._queue),
                "tracked_orders": len(self._orders),
                "orders": orders,
            }

    def reset(self) -> None:
        """清空全部状态（测试隔离用；worker 保留）。

        注意：仅在没有在途作业时调用；调用方应先确保作业都已结束。
        """
        with self._cond:
            self._queue.clear()
            self._orders.clear()
            self._active = 0
            self._cond.notify_all()

    # ------------------------------------------------------------------
    # worker
    # ------------------------------------------------------------------

    def _pop_next_locked(self) -> Optional[Job]:
        """按 FIFO 排位取第一个“此刻可开算”的作业（调用方持有 ``_cond``）。

        可开算条件：全局有空闲 worker（由调用方保证）且该单号当前**没有在算
        作业**（每单最多一份在算）。队首若属于仍有在算作业的单号（典型：同单
        更新采样在排队等旧预检停算），则**保留其排位并跳过**，继续向后找可开算
        的单；被跳过的作业仍在队列原位置，原位替换语义不受影响。
        """
        for index, job in enumerate(self._queue):
            order = self._orders.get(job.change_id)
            if order is not None and order.running is not None:
                continue
            del self._queue[index]
            if order is not None and order.queued is job:
                order.queued = None
            job.state = JobState.RUNNING
            self._active += 1
            if order is not None:
                order.running = job
            return job
        return None

    def _worker_loop(self) -> None:
        while True:
            with self._cond:
                job: Optional[Job] = None
                while not self._shutdown and job is None:
                    job = self._pop_next_locked()
                    if job is None:
                        self._cond.wait()
                if self._shutdown and job is None:
                    return

            # 计算在锁外执行，避免阻塞准入与状态查询。
            try:
                job.report = job.work()
            except BaseException as exc:  # noqa: BLE001 - 交回请求线程决定 500
                job.error = exc
            finally:
                with self._cond:
                    self._active -= 1
                    order = self._orders.get(job.change_id)
                    if order is not None and order.running is job:
                        order.running = None

                    # 计算期间已有更新采样接纳：旧回包改判 409（最终裁决在
                    # resolve_conflict 中还会再做一次，覆盖回包前的竞态）。
                    if job.conflict is None and job.error is None:
                        latest = order.latest_seq if order is not None else job.seq
                        if latest > job.seq:
                            job.conflict = Conflict(
                                change_id=job.change_id,
                                latest_sample_seq=latest,
                                reason=ConflictReason.SUPERSEDED,
                            )
                    job.state = JobState.DONE
                    self._cond.notify_all()
                    job.event.set()


# ---------------------------------------------------------------------------
# 单实例默认调度器。容量可用环境变量覆盖（默认即需求常量 2 / 8）。
# ---------------------------------------------------------------------------


def _env_int(name: str, default: int) -> int:
    import os

    try:
        value = int(os.getenv(name, str(default)))
        return value if value >= 1 else default
    except (TypeError, ValueError):
        return default


scheduler = Scheduler(
    max_compute=_env_int("PRECHECK_MAX_COMPUTE", 2),
    max_waiting_orders=_env_int("PRECHECK_MAX_WAITING_ORDERS", 8),
)


def get_scheduler() -> Scheduler:
    """FastAPI 依赖：返回进程内单例（测试可用 dependency_overrides 替换）。"""
    return scheduler
