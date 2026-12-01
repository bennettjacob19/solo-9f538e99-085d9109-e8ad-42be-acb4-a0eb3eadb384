"""API 层轮询调度测试（FastAPI TestClient + 真实线程 + 门控计算）。

覆盖：
- 未带编号调用与旧版完全一致（成功回包不变、含命令）；
- change_id / sample_seq 成对选填、别名归一；
- 编号成功回包与普通提交逐字一致；
- 409 三种原因的响应体（带 latest_sample_seq、省略命令）；
- 经 ASGI + 真实 HTTP 线程的“掉线清单顶替积压”“多单并行 / 队列满 503”。
"""

from __future__ import annotations

import threading
import uuid

import pytest
from fastapi.testclient import TestClient

import app.main as main_module
from app.main import app, get_scheduler
from app.scheduler import Scheduler

client = TestClient(app)


# ---------------------------------------------------------------------------
# 请求构造
# ---------------------------------------------------------------------------

HEALTHY_MEMBERS = [
    {"id": "a111", "peer_url": "https://etcd-1:2380", "online": True, "is_learner": False},
    {"id": "b222", "peer_url": "https://etcd-2:2380", "online": True, "is_learner": False},
    {"id": "c333", "peer_url": "https://etcd-3:2380", "online": True, "is_learner": False},
]

DOWN_MEMBERS = [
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
]


def replacement(new_name: str = "etcd-1-new", url: str = "https://etcd-1-new:2380") -> dict:
    return {
        "old_member_id": "a111",
        "new_name": new_name,
        "new_peer_url": url,
    }


def healthy_body(new_name: str = "etcd-1-new") -> dict:
    return {"members": HEALTHY_MEMBERS, "replacements": [replacement(new_name)]}


def down_body() -> dict:
    return {"members": DOWN_MEMBERS, "replacements": [replacement()]}


def numbered(change_id: str, seq: int, body: dict) -> dict:
    return {**body, "change_id": change_id, "sample_seq": seq}


def unique_cid(prefix: str = "CID") -> str:
    return f"{prefix}-{uuid.uuid4().hex[:12]}"


# ---------------------------------------------------------------------------
# 门控：把 build_report 包成可阻塞的计算，键为目标新机名
# ---------------------------------------------------------------------------


class ApiGate:
    def __init__(self) -> None:
        self.started = threading.Event()
        self.release = threading.Event()

    def wait_started(self, timeout: float = 5.0) -> None:
        assert self.started.wait(timeout), "gated compute did not start"

    def open(self) -> None:
        self.release.set()


@pytest.fixture
def gate_registry(monkeypatch: pytest.MonkeyPatch):
    real_build = main_module.build_report
    gates: dict[str, ApiGate] = {}

    def gated_build(members, goals):
        key = goals[0].new_name if goals else ""
        gate = gates.get(key)
        if gate is not None:
            gate.started.set()
            if not gate.release.wait(timeout=15):
                raise RuntimeError(f"gate {key} release timeout")
        return real_build(members, goals)

    monkeypatch.setattr(main_module, "build_report", gated_build)
    return gates


@pytest.fixture
def small_sched():
    s = Scheduler(max_compute=2, max_waiting_orders=2)
    app.dependency_overrides[get_scheduler] = lambda: s
    yield s
    app.dependency_overrides.pop(get_scheduler, None)
    s.shutdown(timeout=5)


@pytest.fixture
def normal_sched():
    s = Scheduler(max_compute=2, max_waiting_orders=8)
    app.dependency_overrides[get_scheduler] = lambda: s
    yield s
    app.dependency_overrides.pop(get_scheduler, None)
    s.shutdown(timeout=5)


def wait_stats(sched: Scheduler, *, active: int | None = None, waiting: int | None = None):
    import time

    end = time.monotonic() + 5
    while time.monotonic() < end:
        st = sched.stats()
        if (active is None or st["active_compute"] == active) and (
            waiting is None or st["waiting_orders"] == waiting
        ):
            return st
        time.sleep(0.005)
    raise AssertionError(f"stats not reached: {sched.stats()}")


def order_state(sched: Scheduler, cid: str) -> dict:
    return next(o for o in sched.stats()["orders"] if o["change_id"] == cid)


class Call:
    """在独立线程里发一次 TestClient 请求并收集结果。"""

    def __init__(self, payload: dict) -> None:
        self.payload = payload
        self.result: tuple | None = None
        self.thread = threading.Thread(target=self._run, daemon=True)

    def _run(self) -> None:
        try:
            resp = client.post("/v1/precheck", json=self.payload)
            self.result = (resp.status_code, resp.json())
        except BaseException as exc:  # noqa: BLE001
            self.result = ("EXC", repr(exc))

    def start(self) -> "Call":
        self.thread.start()
        return self

    def join(self, timeout: float = 20.0) -> tuple:
        self.thread.join(timeout)
        assert self.result is not None, f"call did not finish: {self.payload.get('change_id')}"
        return self.result


# ---------------------------------------------------------------------------
# 契约：未编号照常、编号成功回包不变、成对校验、别名、409 体
# ---------------------------------------------------------------------------


def test_unnumbered_call_unchanged():
    resp = client.post("/v1/precheck", json=healthy_body())
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "ready"
    assert body["executable_commands"] == [
        "etcdctl member add etcd-1-new --peer-urls=https://etcd-1-new:2380 --learner"
    ]
    assert "latest_sample_seq" not in body


def test_numbered_success_response_identical_to_unnumbered():
    cid = unique_cid()
    plain = client.post("/v1/precheck", json=healthy_body())
    numbered_resp = client.post(
        "/v1/precheck", json=numbered(cid, 1, healthy_body())
    )
    assert numbered_resp.status_code == 200, numbered_resp.text
    assert numbered_resp.json() == plain.json()
    assert numbered_resp.json()["executable_commands"]


def test_pair_must_be_provided_together():
    r1 = client.post("/v1/precheck", json={**healthy_body(), "change_id": unique_cid()})
    assert r1.status_code == 422
    assert any("成对" in str(d) for d in r1.json()["detail"])

    r2 = client.post("/v1/precheck", json={**healthy_body(), "sample_seq": 1})
    assert r2.status_code == 422
    assert any("成对" in str(d) for d in r2.json()["detail"])


def test_alias_field_names_are_normalized():
    cid1 = unique_cid("TKT")
    r1 = client.post(
        "/v1/precheck",
        json={**healthy_body(), "ticket_id": cid1, "sample_seq": 1},
    )
    assert r1.status_code == 200, r1.text

    r2 = client.post(
        "/v1/precheck",
        json={**healthy_body(), "change_id": unique_cid("ORD"), "seq": 2},
    )
    assert r2.status_code == 200, r2.text


def test_seq_not_increasing_returns_409_with_latest_and_no_commands():
    cid = unique_cid("CF")
    payload = numbered(cid, 1, healthy_body())
    assert client.post("/v1/precheck", json=payload).status_code == 200

    resp = client.post("/v1/precheck", json=numbered(cid, 1, healthy_body()))
    assert resp.status_code == 409
    body = resp.json()
    assert body["status"] == "conflict"
    assert body["error"] == "sample_conflict"
    assert body["reason"] == "seq_not_increasing"
    assert body["change_id"] == cid
    assert body["latest_sample_seq"] == 1
    assert body["latest_seq"] == 1  # 兼容别名
    # 省略命令：冲突体里不得出现任何命令 / 步骤字段。
    assert "executable_commands" not in body
    assert "steps" not in body
    assert "commands" not in body


def test_scheduler_stats_endpoint():
    resp = client.get("/v1/precheck/scheduler")
    assert resp.status_code == 200
    body = resp.json()
    assert body["max_compute"] == 2
    assert body["max_waiting_orders"] == 8
    assert body["active_compute"] == 0 or body["active_compute"] >= 0
    assert isinstance(body["orders"], list)
    assert "compute_delay_ms" in body


# ---------------------------------------------------------------------------
# 端到端并发：掉线清单顶掉积压 + 每单替换 + 队列满 503
# ---------------------------------------------------------------------------


def test_http_down_list_supersedes_backlog_and_queue_full_503(
    gate_registry, small_sched
):
    gates = gate_registry
    gates["gate-b1"] = ApiGate()
    gates["gate-b2"] = ApiGate()

    # 两个不同单号的在算预检占满 2 个计算位。
    b1 = Call(numbered("B1", 1, healthy_body("gate-b1"))).start()
    b2 = Call(numbered("B2", 1, healthy_body("gate-b2"))).start()
    gates["gate-b1"].wait_started()
    gates["gate-b2"].wait_started()
    wait_stats(small_sched, active=2)

    # 同单 T 的旧采样（健康清单 seq=1）进入排队。
    t1 = Call(numbered("T-DOWN", 1, healthy_body("etcd-1-old"))).start()
    wait_stats(small_sched, waiting=1)
    assert order_state(small_sched, "T-DOWN")["queued_sample_seq"] == 1

    # 掉线清单 seq=2 到达：原位替换 T1 → T1 的 HTTP 调用拿到 409。
    t2 = Call(numbered("T-DOWN", 2, down_body())).start()
    code, body = t1.join()
    assert code == 409, body
    assert body["reason"] == "queued_replaced"
    assert body["latest_sample_seq"] == 2
    assert "executable_commands" not in body

    # 队列容量为 2：再排入 Q1 后满。
    q1 = Call(numbered("Q1", 1, healthy_body("q1-name"))).start()
    wait_stats(small_sched, waiting=2)

    # 第 3 个等候单号 Q2 需要新排位 → 503（在请求线程内直接返回）。
    r503 = client.post("/v1/precheck", json=numbered("Q2", 1, healthy_body("q2-name")))
    assert r503.status_code == 503
    qb = r503.json()
    assert qb["error"] == "queue_full"
    assert qb["max_waiting_orders"] == 2

    # Q1 的更新采样 seq=2 原位替换排队的 Q1(seq=1)；满队也允许替换。
    q1r = Call(numbered("Q1", 2, healthy_body("q1-new"))).start()
    code, body = q1.join()
    assert code == 409, body
    assert body["reason"] == "queued_replaced"
    assert body["latest_sample_seq"] == 2
    assert wait_stats(small_sched, waiting=2)["waiting_orders"] == 2

    # 放行两个在算 blocker，队列按 FIFO 排空。
    gates["gate-b1"].open()
    gates["gate-b2"].open()

    assert b1.join()[0] == 200
    assert b2.join()[0] == 200

    code, report = t2.join()
    assert code == 200, report
    # 回来的是最新掉线清单的规划：c333 离线告警 + 先晋升 d999 再移除 a111。
    assert report["status"] == "ready"
    assert any("c333" in w for w in report["warnings"])
    assert [s["action"] for s in report["steps"]] == [
        "member_promote",
        "member_remove",
    ]
    assert report["executable_commands"] == ["etcdctl member promote d999"]

    assert q1r.join()[0] == 200
    wait_stats(small_sched, active=0, waiting=0)


def test_http_running_old_precheck_gets_superseded_409(gate_registry, normal_sched):
    gates = gate_registry
    gates["gate-z"] = ApiGate()
    gates["gate-t1"] = ApiGate()

    # Z 占住第二个计算位。
    z = Call(numbered("Z-PARALLEL", 1, healthy_body("gate-z"))).start()
    gates["gate-z"].wait_started()

    # T 的 seq=1 拿到第一个空闲位并在算（门控卡住）。
    t1 = Call(numbered("T-STALE", 1, healthy_body("gate-t1"))).start()
    gates["gate-t1"].wait_started()
    wait_stats(normal_sched, active=2)
    assert order_state(normal_sched, "T-STALE")["state"] == "running"

    # seq=2 排队（两位都满）。
    t2 = Call(numbered("T-STALE", 2, down_body())).start()
    wait_stats(normal_sched, waiting=1)
    assert order_state(normal_sched, "T-STALE")["queued_sample_seq"] == 2

    # seq=3（更新的掉线清单）原位替换排队的 seq=2 → seq=2 拿 409。
    t3 = Call(numbered("T-STALE", 3, down_body())).start()
    code, body = t2.join()
    assert code == 409
    assert body["reason"] == "queued_replaced"
    assert body["latest_sample_seq"] == 3

    # T 的旧在算 seq=1 实际算完时，seq=3 早已接纳 → 旧回包改判 superseded。
    gates["gate-t1"].open()
    code, body = t1.join()
    assert code == 409, body
    assert body["reason"] == "superseded"
    assert body["latest_sample_seq"] == 3
    assert "executable_commands" not in body

    # 释放 Z；T 的最新采样 seq=3 开算并返回掉线清单报告。
    gates["gate-z"].open()
    assert z.join()[0] == 200
    code, report = t3.join()
    assert code == 200, report
    assert [s["action"] for s in report["steps"]] == [
        "member_promote",
        "member_remove",
    ]
    assert any("c333" in w for w in report["warnings"])
    wait_stats(normal_sched, active=0, waiting=0)
