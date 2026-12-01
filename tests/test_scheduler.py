"""调度器核心规则测试：严格递增、每单 1 在算 + 1 排队、原位替换、
FIFO 排位、2 份并发上限、8 单等候上限、503 准入、过期改判 409。

全部用真实线程 + 事件门控，避免固定 sleep 造成的时序竞态。
"""

from __future__ import annotations

import threading

import pytest

from app.scheduler import (
    ConflictReason,
    QueueFull,
    Scheduler,
    SchedulerConflict,
)


class Gate:
    """一个可控的计算占位：work() 进入后 set started，然后阻塞到 release。"""

    def __init__(self, result: object = "ok") -> None:
        self.started = threading.Event()
        self.release = threading.Event()
        self.ran = 0
        self.result = result

    def work(self):
        self.ran += 1
        self.started.set()
        if not self.release.wait(timeout=10):
            raise RuntimeError("gate release timeout")
        return self.result


def wait_for(predicate, timeout: float = 5.0, message: str = "condition") -> None:
    import time

    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if predicate():
            return
        time.sleep(0.005)
    raise AssertionError(f"timed out waiting for {message}")


def order_stats(sched: Scheduler, change_id: str) -> dict:
    return next(o for o in sched.stats()["orders"] if o["change_id"] == change_id)


@pytest.fixture
def sched():
    s = Scheduler(max_compute=2, max_waiting_orders=8)
    yield s
    s.shutdown(timeout=5)


# ---------------------------------------------------------------------------
# 采样号递增与 409 信息
# ---------------------------------------------------------------------------


def test_first_sample_accepted_and_returns_report(sched):
    calls = []

    def work():
        calls.append(1)
        return {"status": "ready"}

    job = sched.submit("T1", 1, work)
    assert job.wait(5)
    assert job.report == {"status": "ready"}
    assert calls == [1]


def test_non_increasing_seq_raises_conflict_with_latest(sched):
    s = Scheduler(max_compute=2, max_waiting_orders=8)
    try:
        j1 = s.submit("T1", 5, lambda: "r5")
        assert j1.wait(5) and j1.report == "r5"

        with pytest.raises(SchedulerConflict) as ei:
            s.submit("T1", 5, lambda: "dup")
        assert ei.value.conflict.change_id == "T1"
        assert ei.value.conflict.latest_sample_seq == 5
        assert ei.value.conflict.reason is ConflictReason.SEQ_NOT_INCREASING

        with pytest.raises(SchedulerConflict) as ei2:
            s.submit("T1", 4, lambda: "older")
        assert ei2.value.conflict.latest_sample_seq == 5
    finally:
        s.shutdown()


def test_higher_seq_after_idle_order_accepted(sched):
    assert sched.submit("T1", 1, lambda: "a").wait(5)
    j2 = sched.submit("T1", 2, lambda: "b")
    assert j2.wait(5)
    assert j2.report == "b"
    assert sched.stats()["orders"][0]["latest_sample_seq"] == 2


# ---------------------------------------------------------------------------
# 并发上限：最多 2 份在算，实际停算才腾位
# ---------------------------------------------------------------------------


def test_max_two_compute_slots_and_slot_freed_after_finish(sched):
    g1, g2, g3 = Gate("one"), Gate("two"), Gate("three")
    j1 = sched.submit("A", 1, g1.work)
    j2 = sched.submit("B", 1, g2.work)
    j3 = sched.submit("C", 1, g3.work)  # 必须排队

    assert g1.started.wait(5) and g2.started.wait(5)
    wait_for(lambda: sched.stats()["active_compute"] == 2, message="2 active")
    wait_for(lambda: sched.stats()["waiting_orders"] == 1, message="C queued")
    assert g3.started.is_set() is False

    g1.release.set()
    assert j1.wait(5)
    wait_for(lambda: g3.started.is_set(), message="C started after slot freed")
    # g1 已停算，位腾给 C；此刻 active 仍是 2（g2 + g3）。
    assert sched.stats()["active_compute"] == 2

    g2.release.set()
    g3.release.set()
    assert j2.wait(5) and j3.wait(5)
    wait_for(lambda: sched.stats()["active_compute"] == 0, message="all idle")
    assert (j1.report, j2.report, j3.report) == ("one", "two", "three")


# ---------------------------------------------------------------------------
# 每单最多 1 在算 + 1 排队；新采样原位替换排队旧采样
# ---------------------------------------------------------------------------


def test_queued_sample_replaced_in_place_old_job_gets_409(sched):
    # 占满两个计算位（不同单号），让 T 的采样稳定停在队列里。
    zb, za = Gate("z-b"), Gate("z-a")
    jz1 = sched.submit("Z1", 1, zb.work)
    jz2 = sched.submit("Z2", 1, za.work)
    assert zb.started.wait(5) and za.started.wait(5)

    old_gate = Gate("old-T1")
    t1 = sched.submit("T", 1, old_gate.work)
    wait_for(lambda: sched.stats()["waiting_orders"] == 1, message="T1 queued")

    new_gate = Gate("new-T2")
    t2 = sched.submit("T", 2, new_gate.work)

    # 旧排队请求立刻被唤醒，带 queued_replaced 冲突与最新采样号 2。
    assert t1.wait(5)
    assert t1.conflict is not None
    assert t1.conflict.reason is ConflictReason.QUEUED_REPLACED
    assert t1.conflict.latest_sample_seq == 2
    assert old_gate.ran == 0  # 旧采样的计算从未执行

    # 新作业继承旧排位：队列里只有 T2，且就在原位置（队首）。
    with sched._cond:
        assert list(sched._queue) == [t2]
    order = sched.stats()["orders"]
    t_order = next(o for o in order if o["change_id"] == "T")
    assert t_order["state"] == "queued"
    assert t_order["queued_sample_seq"] == 2

    # 释放占用位后，T2 按排位开算并正常回包。
    zb.release.set()
    za.release.set()
    assert jz1.wait(5) and jz2.wait(5)
    assert new_gate.started.wait(5)
    new_gate.release.set()
    assert t2.wait(5)
    assert t2.report == "new-T2"
    assert t2.conflict is None


def test_replacement_keeps_fifo_position_behind_other_orders(sched):
    """队列 [A, T1, B]；T 的新采样原位替换 T1，T 仍排在 B 前面。"""
    # max_compute=1 更易观察 FIFO 启动顺序。
    s = Scheduler(max_compute=1, max_waiting_orders=8)
    try:
        gates = {name: Gate(name) for name in ("A", "T", "B")}
        ja = s.submit("A", 1, gates["A"].work)
        assert gates["A"].started.wait(5)

        t1_gate = Gate("T1")
        t1 = s.submit("T", 1, t1_gate.work)
        jb = s.submit("B", 1, gates["B"].work)
        wait_for(lambda: s.stats()["waiting_orders"] == 2, message="T1,B queued")

        t2_gate = Gate("T2")
        started_order: list[str] = []

        def t2_work():
            started_order.append("T")
            return t2_gate.work()

        t2 = s.submit("T", 2, t2_work)  # 原位替换 T1
        assert t1.wait(5)
        assert t1.conflict.reason is ConflictReason.QUEUED_REPLACED

        with s._cond:
            assert [j.change_id for j in s._queue] == ["T", "B"]
            assert s._queue[0] is t2

        gates["A"].release.set()
        assert ja.wait(5)
        assert t2_gate.started.wait(5)  # T 先于 B 开算
        assert started_order == ["T"]
        t2_gate.release.set()
        assert t2.wait(5)
        assert gates["B"].started.wait(5)
        gates["B"].release.set()
        assert jb.wait(5)
        assert started_order == ["T"]
    finally:
        s.shutdown()


# ---------------------------------------------------------------------------
# 在算旧预检被更新采样顶替 → superseded 409
# ---------------------------------------------------------------------------


def test_running_old_job_returns_superseded_when_newer_accepted(sched):
    other = Gate("other")  # 占住第二个计算位
    zo = sched.submit("OTHER", 1, other.work)
    assert other.started.wait(5)

    t1_gate = Gate("T1")
    t1 = sched.submit("T", 1, t1_gate.work)  # 拿到第一个空闲 worker
    assert t1_gate.started.wait(5)

    t2_gate = Gate("T2")
    t2 = sched.submit("T", 2, t2_gate.work)  # 两位都满 → 排队
    wait_for(lambda: order_stats(sched, "T")["queued_sample_seq"] == 2,
              message="T2 queued")

    t3_gate = Gate("T3")
    t3 = sched.submit("T", 3, t3_gate.work)  # 原位替换排队的 T2
    assert t2.wait(5)
    assert t2.conflict.reason is ConflictReason.QUEUED_REPLACED
    assert t2.conflict.latest_sample_seq == 3
    assert t2_gate.ran == 0

    # 旧在算 T1 算完：回包前已有 seq=3 接纳 → superseded，最新采样号 3。
    t1_gate.release.set()
    assert t1.wait(5)
    conflict = sched.resolve_conflict(t1)
    assert conflict is not None
    assert conflict.reason is ConflictReason.SUPERSEDED
    assert conflict.latest_sample_seq == 3
    assert t1.report == "T1"  # 计算确实完成了（实际停算才腾位），但结果不回给客户端

    # OTHER 释放后，T3 按排位开算并成功。
    other.release.set()
    assert zo.wait(5)
    assert t3_gate.started.wait(5)
    t3_gate.release.set()
    assert t3.wait(5)
    assert t3.report == "T3"
    assert sched.resolve_conflict(t3) is None


def test_resolve_conflict_catches_accept_after_compute_finish(sched):
    """作业已算完、但请求线程裁决前更新采样被接纳：同样改判 superseded。"""
    gate = Gate("old")
    job = sched.submit("T", 1, gate.work)
    assert gate.started.wait(5)
    gate.release.set()
    assert job.wait(5)  # worker 已结束并写入 report

    # 模拟“回包前”窗口：更新采样在裁决前接纳（进入排队，等下一个 worker 轮次）。
    newer = sched.submit("T", 2, lambda: "new")
    # job 尚未经 resolve_conflict；此时裁决必须看到 latest=2。
    conflict = sched.resolve_conflict(job)
    assert conflict is not None
    assert conflict.reason is ConflictReason.SUPERSEDED
    assert conflict.latest_sample_seq == 2
    assert newer.wait(5)


# ---------------------------------------------------------------------------
# 队列容量：最多 8 单等候；满了新排位 503；原位替换不受容量限制
# ---------------------------------------------------------------------------


def test_queue_full_raises_503_and_replacement_still_accepted():
    s = Scheduler(max_compute=2, max_waiting_orders=8)
    try:
        blockers = [Gate(f"b{i}") for i in range(2)]
        jb = [s.submit(f"B{i}", 1, g.work) for i, g in enumerate(blockers)]
        for g in blockers:
            assert g.started.wait(5)

        # 8 个排队单号的计算函数立即返回（它们在放行前不会被 worker 取出）。
        queued_jobs = [s.submit(f"Q{i}", 1, lambda i=i: f"q{i}") for i in range(8)]
        wait_for(lambda: s.stats()["waiting_orders"] == 8, message="8 waiting")

        # 第 9 个不同单号需要新排位 → QueueFull，且不留状态。
        with pytest.raises(QueueFull) as ei:
            s.submit("Q9", 1, lambda: "q9")
        assert ei.value.max_waiting_orders == 8
        assert s.stats()["tracked_orders"] == 10  # B0,B1 + Q0..Q7

        # 满队时替换已排队单号 Q0 的旧采样：原位替换，仍然接纳，队列长度不变。
        old_q0 = queued_jobs[0]
        new_q0 = s.submit("Q0", 2, lambda: "q0-new")
        assert old_q0.wait(5)
        assert old_q0.conflict.reason is ConflictReason.QUEUED_REPLACED
        assert old_q0.conflict.latest_sample_seq == 2
        assert s.stats()["waiting_orders"] == 8
        with s._cond:
            assert s._queue[0] is new_q0

        # Q0 的 seq=2 已接纳，重复提交同号 → 409 且回带最新号 2。
        with pytest.raises(SchedulerConflict) as ce:
            s.submit("Q0", 2, lambda: "dup")
        assert ce.value.conflict.latest_sample_seq == 2

        # 放行两个在算 blocker，队列按 FIFO 全部排空。
        for g in blockers:
            g.release.set()
        for j in jb:
            assert j.wait(5)
        assert new_q0.wait(5)
        assert new_q0.report == "q0-new"
        for j in queued_jobs[1:]:
            assert j.wait(5)
            assert j.report.startswith("q")
        wait_for(lambda: s.stats()["active_compute"] == 0, message="drained")
    finally:
        s.shutdown(timeout=5)


def test_queue_full_does_not_advance_latest_seq():
    s = Scheduler(max_compute=1, max_waiting_orders=1)
    try:
        g = Gate("b")
        b = s.submit("B", 1, g.work)
        assert g.started.wait(5)
        q = s.submit("Q", 1, lambda: "q-done")  # 唯一排位
        wait_for(lambda: s.stats()["waiting_orders"] == 1, message="queue full")

        # 新单号 N 需要排位但满 → 503；N 不应被登记、latest_seq 不应推进。
        with pytest.raises(QueueFull):
            s.submit("N", 1, lambda: "n")
        assert all(o["change_id"] != "N" for o in s.stats()["orders"])

        g.release.set()
        assert b.wait(5)
        assert q.wait(5)
        assert q.report == "q-done"
        wait_for(lambda: s.stats()["active_compute"] == 0, message="drained")

        # 队列空后，N 的 seq=1 仍可正常接纳（证明上次 503 没有占用采样号）。
        n = s.submit("N", 1, lambda: "n-done")
        assert n.wait(5)
        assert n.report == "n-done"

        # Q 的 seq=1 已接纳过，重放 → 409 最新号 1。
        with pytest.raises(SchedulerConflict) as ce:
            s.submit("Q", 1, lambda: "replay")
        assert ce.value.conflict.latest_sample_seq == 1
    finally:
        s.shutdown(timeout=5)


# ---------------------------------------------------------------------------
# 每单最多一份在算（即使全局还有空闲 worker）；按排位跳过暂不可开算的单
# ---------------------------------------------------------------------------


def test_per_order_at_most_one_running_even_with_free_global_slot(sched):
    """T 的 seq=1 占一个 worker 时，T 的排队新采样不得被第二个空闲 worker 抢算。"""
    t1_gate = Gate("T1")
    j1 = sched.submit("T", 1, t1_gate.work)
    assert t1_gate.started.wait(5)
    wait_for(lambda: sched.stats()["active_compute"] == 1, message="T1 running")

    t2_gate = Gate("T2")
    j2 = sched.submit("T", 2, t2_gate.work)  # 同单已有在算 → 只能排队
    wait_for(lambda: order_stats(sched, "T")["queued_sample_seq"] == 2,
             message="T2 queued")

    # 给调度器一个窗口：若错误地让空闲 worker 直接取走 T2，started 会置位。
    assert t2_gate.started.wait(0.3) is False
    assert sched.stats()["active_compute"] == 1
    with sched._cond:
        assert [j.change_id for j in sched._queue] == ["T"]

    # 旧预检实际停算、位腾给同单排队采样后，T2 才开算。
    t1_gate.release.set()
    assert j1.wait(5)
    assert t2_gate.started.wait(5)
    wait_for(lambda: sched.stats()["active_compute"] == 1, message="only T2 active")

    t2_gate.release.set()
    assert j2.wait(5)
    assert j2.report == "T2"
    wait_for(lambda: sched.stats()["active_compute"] == 0, message="drained")


def test_pump_skips_order_with_running_job_and_starts_later_eligible_order(sched):
    """队列 [T(等同单旧算结束), A(空闲单)]：空闲 worker 按可开算原则先启动 A，
    T 保留队首排位，等 T 的在算结束后再启动。"""
    t1_gate = Gate("T1")
    t1 = sched.submit("T", 1, t1_gate.work)
    assert t1_gate.started.wait(5)
    wait_for(lambda: sched.stats()["active_compute"] == 1, message="T1 running")

    t2_gate = Gate("T2")
    t2 = sched.submit("T", 2, t2_gate.work)  # T 的跟随采样，被同单在算阻塞
    wait_for(lambda: order_stats(sched, "T")["queued_sample_seq"] == 2,
             message="T2 queued")

    a_gate = Gate("A")
    ja = sched.submit("A", 1, a_gate.work)  # 空闲单号，排在 T 后面但可立即开算
    assert a_gate.started.wait(5), "later eligible order A should start on free worker"

    assert t2_gate.started.wait(0.3) is False
    assert sched.stats()["active_compute"] == 2
    with sched._cond:
        assert [j.change_id for j in sched._queue] == ["T"]  # A 已出队，T 保留排位

    t1_gate.release.set()
    assert t1.wait(5)
    assert t2_gate.started.wait(5), "T2 should start after T1 stops"

    t2_gate.release.set()
    assert t2.wait(5)
    a_gate.release.set()
    assert ja.wait(5)
    assert t2.report == "T2" and ja.report == "A"


def test_replacement_of_blocked_followup_keeps_eligibility_chain(sched):
    """T1 在算；T2 排队被 T3 原位替换；T1 停算后开算的是 T3（不是已作废的 T2）。"""
    other_gate = Gate("Z")
    z = sched.submit("Z", 1, other_gate.work)  # 占第二个 worker，制造全局繁忙窗口
    assert other_gate.started.wait(5)

    t1_gate = Gate("T1")
    t1 = sched.submit("T", 1, t1_gate.work)
    assert t1_gate.started.wait(5)
    wait_for(lambda: sched.stats()["active_compute"] == 2, message="both slots busy")

    t2 = sched.submit("T", 2, Gate("T2").work)
    wait_for(lambda: order_stats(sched, "T")["queued_sample_seq"] == 2)
    t3_gate = Gate("T3")
    t3 = sched.submit("T", 3, t3_gate.work)  # 原位替换 T2
    assert t2.wait(5)
    assert t2.conflict.reason is ConflictReason.QUEUED_REPLACED

    t1_gate.release.set()
    assert t1.wait(5)
    # T1 停算后其 worker 按排位取队列中的 T3；Z 仍占另一 worker。
    assert t3_gate.started.wait(5)
    assert sched.resolve_conflict(t1).reason is ConflictReason.SUPERSEDED

    other_gate.release.set()
    assert z.wait(5)
    t3_gate.release.set()
    assert t3.wait(5)
    assert t3.report == "T3"
