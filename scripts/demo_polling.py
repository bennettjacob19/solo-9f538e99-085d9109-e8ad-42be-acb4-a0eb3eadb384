#!/usr/bin/env python3
"""轮询顶替 / 多单并行 端到端自检（仅用 Python 标准库，直接打真实 HTTP）。

验证三条主线（与 tests/test_polling_api.py 的门控测试互补，这里走真实
uvicorn / Docker Compose 进程与真实线程）：

  1. 掉线清单顶替积压：同一换机单号 T，seq=1 健康清单在排队时，seq=2/seq=3
     （c333 掉线清单）先后到达；被原位替换的旧请求收到 409(queued_replaced)
     且回带最新采样号；最终 seq=3 的 200 回包是掉线清单的规划
     （先 promote d999 补票，再 remove a111）。
  2. 多单并行 + 在算旧回包被顶：两个计算位被不同单号占满后，T 的 seq=1 在算、
     seq=2 排队、seq=3 原位替换 seq=2；seq=1 算完时发现 seq=3 已接纳，
     收到 409(superseded)。
  3. 八单等候上限：占满 2 个计算位后排入 8 个不同单号；第 9 个新单号收到
     503(queue_full)；满队时同单更大采样号仍可原位替换。

用法：

  # 启动服务时给编号轮询计算加演示延迟（让排队窗口可被脚本同步观测）：
  PRECHECK_COMPUTE_DELAY_MS=1200 uvicorn app.main:app --host 0.0.0.0 --port 8000
  # 或用 Compose：
  PRECHECK_COMPUTE_DELAY_MS=1200 docker compose up --build

  python3 scripts/demo_polling.py [BASE_URL]
  # BASE_URL 默认 http://localhost:8000，也可用环境变量 BASE_URL。

注意：本脚本的时序同步依赖服务端 PRECHECK_COMPUTE_DELAY_MS >= 800（默认 0
时排队转瞬即逝，确定性规则由 pytest 套件覆盖）。
"""

from __future__ import annotations

import json
import os
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid

BASE_URL = (
    sys.argv[1]
    if len(sys.argv) > 1 and sys.argv[1] not in ("-h", "--help")
    else os.environ.get("BASE_URL", "http://localhost:8000")
)
if len(sys.argv) > 1 and sys.argv[1] in ("-h", "--help"):
    print(__doc__)
    sys.exit(0)
REQUIRED_DELAY_MS = int(os.environ.get("DEMO_REQUIRED_DELAY_MS", "800"))
RUN = uuid.uuid4().hex[:8]

failures: list[str] = []
checks = 0


def check(name: str, condition: bool, detail: str = "") -> None:
    global checks
    checks += 1
    mark = "PASS" if condition else "FAIL"
    print(f"  [{mark}] {name}" + (f"\n         -> {detail}" if detail and not condition else ""))
    if not condition:
        failures.append(name)


# ---------------------------------------------------------------------------
# HTTP 工具
# ---------------------------------------------------------------------------


def request(method: str, path: str, obj: dict | None = None, timeout: float = 30):
    data = json.dumps(obj).encode("utf-8") if obj is not None else None
    req = urllib.request.Request(
        BASE_URL.rstrip("/") + path,
        data=data,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode("utf-8"))


def wait_health() -> None:
    end = time.monotonic() + 15
    while time.monotonic() < end:
        try:
            status, _ = request("GET", "/healthz", timeout=3)
            if status == 200:
                return
        except Exception:  # noqa: BLE001 - 启动探测期间任何连接问题都重试
            pass
        time.sleep(0.3)
    raise SystemExit(f"服务不可达：{BASE_URL}（请先用 Docker Compose 或 uvicorn 启动）")


def stats() -> dict:
    status, body = request("GET", "/v1/precheck/scheduler")
    assert status == 200, body
    return body


def wait_stats(predicate, timeout: float = 15.0, label: str = "stats") -> dict:
    end = time.monotonic() + timeout
    last = {}
    while time.monotonic() < end:
        last = stats()
        if predicate(last):
            return last
        time.sleep(0.02)
    raise AssertionError(f"等待调度状态超时（{label}）：{json.dumps(last, ensure_ascii=False)}")


def order(cid: str) -> dict | None:
    return next((o for o in stats()["orders"] if o["change_id"] == cid), None)


def wait_order(cid: str, **fields) -> dict:
    def predicate(st):
        o = next((x for x in st["orders"] if x["change_id"] == cid), None)
        if o is None:
            return False
        return all(o.get(k) == v for k, v in fields.items())

    return wait_stats(predicate, label=f"order {cid} {fields}")


# ---------------------------------------------------------------------------
# 请求体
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


def body(members, new_name: str = "etcd-1-new") -> dict:
    return {
        "members": members,
        "replacements": [
            {
                "old_member_id": "a111",
                "new_name": new_name,
                "new_peer_url": f"https://{new_name}:2380",
            }
        ],
    }


def numbered(cid: str, seq: int, payload: dict) -> dict:
    return {**payload, "change_id": cid, "sample_seq": seq}


class Call(threading.Thread):
    """后台发一个 POST，保存 (status, json)。"""

    def __init__(self, payload: dict) -> None:
        super().__init__(daemon=True)
        self.payload = payload
        self.status: int | None = None
        self.response: dict | None = None
        self.exc: BaseException | None = None

    def run(self) -> None:
        try:
            self.status, self.response = request("POST", "/v1/precheck", self.payload)
        except BaseException as exc:  # noqa: BLE001
            self.exc = exc

    def start(self) -> "Call":  # type: ignore[override]
        super().start()
        return self

    def get(self, timeout: float = 60.0) -> tuple[int, dict]:
        self.join(timeout)
        if self.exc is not None:
            raise AssertionError(f"请求线程异常：{self.exc!r}")
        assert self.status is not None and self.response is not None
        return self.status, self.response


def show(title: str, status: int, resp: dict) -> None:
    print(f"    <- HTTP {status} {title}")
    if status == 200:
        print(
            "       status={status} summary={summary}\n"
            "       executable_commands={cmds}".format(
                status=resp.get("status"),
                summary=resp.get("summary"),
                cmds=resp.get("executable_commands"),
            )
        )
    else:
        print(f"       {json.dumps(resp, ensure_ascii=False)[:400]}")


# ---------------------------------------------------------------------------
# 场景
# ---------------------------------------------------------------------------


def scenario_1_down_list_supersedes_backlog() -> None:
    print("\n=== 场景 1：成员掉线，新清单原位顶掉积压旧预检（同单 T） ===")
    t_cid = f"T-DOWN-{RUN}"
    b1_cid, b2_cid = f"B1-{RUN}", f"B2-{RUN}"

    b1 = Call(numbered(b1_cid, 1, body(HEALTHY_MEMBERS, "demo-b1"))).start()
    b2 = Call(numbered(b2_cid, 1, body(HEALTHY_MEMBERS, "demo-b2"))).start()
    wait_stats(lambda s: s["active_compute"] == 2, label="两个 blocker 在算")
    print("    两个不同单号的预检已占满 2 个计算位")

    t1 = Call(numbered(t_cid, 1, body(HEALTHY_MEMBERS, "demo-t-old"))).start()
    wait_order(t_cid, state="queued", queued_sample_seq=1)
    print("    T seq=1（健康清单）已排队")

    t2 = Call(numbered(t_cid, 2, body(DOWN_MEMBERS))).start()
    s1, r1 = t1.get()
    show("T seq=1（被 seq=2 原位替换）", s1, r1)
    check("旧排队采样 T1 返回 409", s1 == 409, f"got {s1}")
    check("409 reason=queued_replaced", r1.get("reason") == "queued_replaced", str(r1))
    check("409 回带最新已接纳采样号 2", r1.get("latest_sample_seq") == 2, str(r1))
    check("409 省略命令", "executable_commands" not in r1 and "steps" not in r1)

    t3 = Call(numbered(t_cid, 3, body(DOWN_MEMBERS))).start()
    s2, r2 = t2.get()
    show("T seq=2（被 seq=3 原位替换）", s2, r2)
    check("T2 同样 409", s2 == 409 and r2.get("reason") == "queued_replaced", str(r2))
    check("T2 的 409 最新采样号为 3", r2.get("latest_sample_seq") == 3, str(r2))

    sb1, rb1 = b1.get()
    sb2, rb2 = b2.get()
    check("并行 blocker B1/B2 均 200", sb1 == 200 and sb2 == 200, f"{sb1}/{sb2}")

    s3, r3 = t3.get()
    show("T seq=3（最新掉线清单，最终回包）", s3, r3)
    check("最新采样 T3 返回 200", s3 == 200, f"got {s3} {r3}")
    check(
        "回包是掉线清单：含 c333 离线告警",
        s3 == 200 and any("c333" in w for w in r3.get("warnings", [])),
        str(r3.get("warnings") if s3 == 200 else r3),
    )
    actions = [st.get("action") for st in r3.get("steps", [])] if s3 == 200 else []
    check(
        "掉线重排顺序为 promote d999 → remove a111",
        actions == ["member_promote", "member_remove"],
        str(actions),
    )
    check(
        "当前可执行命令只有 promote d999",
        r3.get("executable_commands") == ["etcdctl member promote d999"],
        str(r3.get("executable_commands")),
    )


def scenario_2_parallel_running_superseded() -> None:
    print("\n=== 场景 2：多单并行，在算旧回包前已有更新采样接纳 → 409(superseded) ===")
    wait_stats(lambda s: s["active_compute"] == 0 and s["waiting_orders"] == 0,
               timeout=30, label="场景 1 排空")

    z_cid, r_cid = f"Z-{RUN}", f"R-{RUN}"
    z = Call(numbered(z_cid, 1, body(HEALTHY_MEMBERS, "demo-z"))).start()
    wait_stats(lambda s: s["active_compute"] == 1, label="Z 在算")

    r1 = Call(numbered(r_cid, 1, body(HEALTHY_MEMBERS, "demo-r-old"))).start()
    wait_order(r_cid, state="running", running_sample_seq=1)
    wait_stats(lambda s: s["active_compute"] == 2, label="R1 在算")
    print("    Z 与 R seq=1 各占一个计算位（最多 2 份）")

    r2 = Call(numbered(r_cid, 2, body(DOWN_MEMBERS))).start()
    wait_order(r_cid, state="running+queued", queued_sample_seq=2)
    print("    R seq=2 排队（每单第 2 份：一份在算 + 一份排队）")

    r3 = Call(numbered(r_cid, 3, body(DOWN_MEMBERS))).start()
    s2, b2 = r2.get()
    show("R seq=2（排队中被 seq=3 替换）", s2, b2)
    check("R2 返回 409 queued_replaced/latest=3",
          s2 == 409 and b2.get("reason") == "queued_replaced"
          and b2.get("latest_sample_seq") == 3, str(b2))

    s1, b1 = r1.get()
    show("R seq=1（在算完成时发现 seq=3 已接纳）", s1, b1)
    check("旧在算 R1 返回 409", s1 == 409, f"got {s1}")
    check("reason=superseded 且 latest=3",
          s1 == 409 and b1.get("reason") == "superseded"
          and b1.get("latest_sample_seq") == 3, str(b1))
    check("superseded 回包省略命令",
          s1 == 409 and "executable_commands" not in b1 and "steps" not in b1)

    sz, bz = z.get()
    check("并行单 Z 正常 200", sz == 200, f"got {sz}")

    s3, b3 = r3.get()
    show("R seq=3（最新掉线清单）", s3, b3)
    check("R3 返回 200 且为掉线重排",
          s3 == 200
          and [st.get("action") for st in b3.get("steps", [])] == [
              "member_promote", "member_remove"
          ],
          str(b3)[:300])


def scenario_3_queue_capacity_503() -> None:
    print("\n=== 场景 3：最多八单等候；满队需要新排位 → 503；满队仍可原位替换 ===")
    wait_stats(lambda s: s["active_compute"] == 0 and s["waiting_orders"] == 0,
               timeout=30, label="场景 2 排空")

    p1 = Call(numbered(f"P1-{RUN}", 1, body(HEALTHY_MEMBERS, "demo-p1"))).start()
    p2 = Call(numbered(f"P2-{RUN}", 1, body(HEALTHY_MEMBERS, "demo-p2"))).start()
    wait_stats(lambda s: s["active_compute"] == 2, label="两个排位占用者在算")

    q_calls: list[Call] = []
    for i in range(8):
        q_calls.append(
            Call(numbered(f"Q{i}-{RUN}", 1, body(HEALTHY_MEMBERS, f"demo-q{i}"))).start()
        )
    wait_stats(lambda s: s["waiting_orders"] == 8, timeout=15, label="8 单等候")
    print("    已有 8 个不同单号排队（上限）")

    s9, b9 = request("POST", "/v1/precheck",
                      numbered(f"Q9-{RUN}", 1, body(HEALTHY_MEMBERS, "demo-q9")))
    show("Q9（第 9 个新单号）", s9, b9)
    check("第 9 单返回 503", s9 == 503, f"got {s9}")
    check("503 error=queue_full 且 max_waiting_orders=8",
          b9.get("error") == "queue_full" and b9.get("max_waiting_orders") == 8, str(b9))

    q0_new = Call(numbered(f"Q0-{RUN}", 2, body(HEALTHY_MEMBERS, "demo-q0-new"))).start()
    s0, b0 = q_calls[0].get()
    show("Q0 seq=1（被同单 seq=2 原位替换）", s0, b0)
    check("满队时替换 Q0 旧采样 → 旧请求 409/latest=2",
          s0 == 409 and b0.get("reason") == "queued_replaced"
          and b0.get("latest_sample_seq") == 2, str(b0))
    check("替换后等候数仍为 8（原位不增位）",
          stats()["waiting_orders"] == 8, str(stats()))

    for c in (p1, p2):
        st, _ = c.get()
        check("占位单正常 200", st == 200, f"got {st}")
    for i, c in enumerate(q_calls[1:], start=1):
        st, rb = c.get(timeout=60)
        check(f"排队单 Q{i} 最终 200", st == 200, f"got {st} {str(rb)[:200]}")
    st, rb = q0_new.get(timeout=60)
    check("Q0 的新采样 seq=2 最终 200", st == 200, f"got {st} {str(rb)[:200]}")

    wait_stats(lambda s: s["active_compute"] == 0 and s["waiting_orders"] == 0,
               timeout=30, label="场景 3 排空")


def main() -> int:
    print(f"目标服务：{BASE_URL}")
    wait_health()
    snap = stats()
    print(
        f"调度配置：max_compute={snap['max_compute']} "
        f"max_waiting_orders={snap['max_waiting_orders']} "
        f"compute_delay_ms={snap.get('compute_delay_ms')}"
    )
    if int(snap.get("compute_delay_ms", 0)) < REQUIRED_DELAY_MS:
        print(
            f"\n[跳过] 服务端 PRECHECK_COMPUTE_DELAY_MS="
            f"{snap.get('compute_delay_ms', 0)} < {REQUIRED_DELAY_MS}。\n"
            "排队/顶替窗口需要演示延迟才能被本脚本确定性同步；请用以下方式重启后再跑：\n"
            "  PRECHECK_COMPUTE_DELAY_MS=1200 uvicorn app.main:app --host 0.0.0.0 --port 8000\n"
            "  或：PRECHECK_COMPUTE_DELAY_MS=1200 docker compose up --build"
        )
        return 2

    scenario_1_down_list_supersedes_backlog()
    scenario_2_parallel_running_superseded()
    scenario_3_queue_capacity_503()

    print(f"\n========== 自检结果：{checks - len(failures)}/{checks} 通过 ==========")
    if failures:
        print("失败项：")
        for name in failures:
            print(f"  - {name}")
        return 1
    print("全部通过：掉线清单替换、三种 409、2 份并行、8 单等候与 503 均符合预期。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
