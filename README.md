# etcd 换机预检（FastAPI）

给 Kubernetes 值班员用的 etcd 成员换机预检服务：提交**当前成员现状**和**最多两组换机目标**，
返回满足安全约束的**操作顺序**和**眼下可执行的 etcdctl 命令**；需要等 learner 追平或
找不到安全顺序时，给出明确的卡点说明。

## 快速开始

```bash
docker compose up --build
# 打开 http://localhost:8000/docs ，在 POST /v1/precheck 下选择内置示例直接 Try it out
# （含「轮询带编号」与「掉线清单顶替积压」两个新示例）
```

内置示例覆盖：单机替换、复用旧机 peer URL、两组替换串行、等待追平、部分执行后重排、
成员掉线后重排、多数派受损、新机已加入后的指认，以及轮询编号 `change_id` +
`sample_seq` 的正常提交与掉线清单顶替。

本地开发（无需 Docker）：

```bash
pip install -r requirements.txt
uvicorn app.main:app --reload
# 命令行演示完整换机流程（需 jq）：
./scripts/demo.sh
# 轮询顶替 / 多单并行 / 503 的真实 HTTP 自检（需先带演示延迟启动服务）：
PRECHECK_COMPUTE_DELAY_MS=1200 uvicorn app.main:app --port 8000 &
python3 scripts/demo_polling.py
```

> 本仓库的实现与全部自测在一个**没有 Docker 守护进程 / root / 用户命名空间**的
> 沙箱内完成：Compose 文件已用 Compose v2 `config` 渲染校验通过，应用以与
> Dockerfile 相同的 `uvicorn app.main:app` 命令在本地 Python 3.11 实跑并通过
> 全部自检；`docker compose up --build` 的镜像构建/容器运行需在有 Docker 的
> 环境执行（见文末「验证记录与待补项」）。

## 接口

### `POST /v1/precheck`

请求体：

| 字段 | 说明 |
| --- | --- |
| `members[]` | 当前全部成员：`id`、`peer_url`、`online`、`is_learner`、`caught_up`（learner 是否追平） |
| `replacements[]` | 最多两组：`old_member_id`、`new_name`（已连通的新机）、`new_peer_url`、可选 `new_member_id` |

响应要点：

| 字段 | 说明 |
| --- | --- |
| `status` | `ready` 有当前可执行步骤；`waiting` 有计划但需等追平；`blocked` 找不到安全顺序 |
| `steps[]` | 安全操作顺序，每步含 `command`（etcdctl）、`executable_now`、`blockers` |
| `executable_commands` | 眼下可执行的 etcdctl 命令 |
| `blockers` / `warnings` | 卡点说明（等追平、地址被占、多数派不足等）/ 提醒 |
| `quorum` | 投票成员总数、在线数、多数派要求、当前是否满足 |

### 安全约束（判定规则）

1. **多数派**：初始状态及每一步执行后，在线投票成员数都须 `> 投票成员总数 / 2`，否则该步不允许。
2. **单 learner**：同一时刻最多一个 learner；两组替换会自动串行（前一组晋升后，后一组才加入）。
3. **追平才能晋升**：learner 未提交 `caught_up=true` 时，晋升步骤标记卡点并给出核对命令
   （`etcdctl endpoint status --cluster -w table`）。
4. **地址腾出**：新机的 `peer_url` 被占用时，先安排移除占用者再加入（复用旧机地址的常见场景）。

### 新机识别与 `new_member_id`

- 新机按 `new_peer_url` 在成员列表中识别；learner 持有者直接认作加入中的新机。
- 若持有者是**投票成员**，无状态快照无法区分“新机已直接加入”与“地址被无关成员占用”，
  一律按冲突处理（`blocked`），绝不误判“替换完成”。确认是新机时，在替换目标里提交
  `"new_member_id": "<该成员ID>"` 即可消除歧义。

### 重排（规划逻辑无状态）

规划器本身不保存任何集群状态：执行了部分操作、或有成员掉线后，把 `etcdctl member list` /
`endpoint status` 看到的**最新现状**重新提交，即按现状重排余下步骤。典型流程见
`scripts/demo.sh` 或 `/docs` 中的 `replan-*` 示例。

> 注意：下面的轮询去重/排队会在**单进程内存**里保存调度状态（各单号最新采样号、
> 在算/排队作业）；它不保存集群现状，每次作业仍只依据当次请求体规划。

## 值班台轮询：`change_id` + `sample_seq`（排队与顶替）

值班台定时提交成员清单；成员掉线时，更新的清单必须顶掉积压的旧预检。为此轮询请求可
**成对选填**两个字段（都不传 = 旧版普通调用，行为完全不变；只传一个 = 422）：

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `change_id` | string | 换机单号（同一轮换机操作的工单号）；也接受兼容别名 `ticket_id` / `order_id` / `change_order_id` / `work_order_id` / `job_id` 等 |
| `sample_seq` | int | 该单号内**严格递增**的采样号（建议从 1 开始）；也接受别名 `seq` / `sample_no` / `sequence` / `poll_seq` 等 |

### 调度规则（单实例）

1. **同单只接纳更大的采样号**：服务为每个 `change_id` 记录进程内最新已接纳采样号；
   `sample_seq <= 最新号` 一律返回 **409** `reason=seq_not_increasing`。
2. **每单最多一份在算 + 一份排队**：新采样到达时若该单已有排队项，新采样**原位替换**
   队列中的旧采样（继承其 FIFO 排位），旧请求立即收到 **409**
   `reason=queued_replaced`；旧采样的计算不会执行。
3. **旧回包前被更新采样顶掉**：在算作业即使已算完，只要其 HTTP 回包裁决前该单已有
   更新采样获接纳，旧请求改收 **409** `reason=superseded`（计算确实跑完才腾位，
   但报告/命令作废）。
4. **并发与容量**：单实例最多 **2** 份编号轮询预检同时计算（两个 worker，计算真正
   结束才释放位）；全局 FIFO 等待队列按排位启动，最多 **8** 个不同单号等候。
   - 需要**新排位**而队列已满 → **503** `error=queue_full`（不推进最新采样号，
     稍后用更大的 `sample_seq` 重试即可）；
   - 对**已在队列中**的单号做原位替换不新增排位，队列满时也允许。
5. **成功回包不变**：被接纳并算完的编号请求，200 响应与普通提交逐字段一致
   （`PrecheckResponse`，含 `steps` / `executable_commands`）。
6. **409 回包省略命令**：响应体只含冲突信息，例如：

   ```json
   {
     "status": "conflict",
     "error": "sample_conflict",
     "reason": "queued_replaced",
     "change_id": "CHG-001",
     "request_sample_seq": 1,
     "latest_sample_seq": 3,
     "latest_seq": 3,
     "detail": "该单号排队中的旧采样（seq=1）已被更新的采样号 3 在原排位原位替换……"
   }
   ```

   `latest_sample_seq`（及兼容别名 `latest_seq` / `latest_sample_no` / `latest`）
   即最新已接纳采样号，值班台据此对齐水位、停止重发旧采样。

### 调度快照与演示自检

- `GET /v1/precheck/scheduler`：返回 `max_compute` / `max_waiting_orders` /
  `active_compute` / `waiting_orders` 以及每个单号的 `latest_sample_seq` 与状态
  （`running` / `queued` / `running+queued` / `idle`），已在 `/docs` 列出。
- `scripts/demo_polling.py`（仅标准库）对真实运行的服务跑三条主线并逐条断言：
  ① 掉线清单（`c333` 离线 + 已追平 learner）经 seq=2/3 连续顶替同单积压，旧请求
  收 409、最新 seq=3 的 200 回包给出 `promote d999 → remove a111`；
  ② 两计算位占满时在算旧采样被更新采样顶掉，收 `superseded` 409；
  ③ 8 单等候后第 9 单收 503、满队替换仍成功。脚本通过统计端点同步时序，要求服务端
  设置演示延迟 `PRECHECK_COMPUTE_DELAY_MS >= 800`（默认 0；确定性时序由 pytest
  门控测试覆盖）。

```bash
# 方式一：Compose（带演示延迟，便于观察排队窗口）
PRECHECK_COMPUTE_DELAY_MS=1200 docker compose up --build
python3 scripts/demo_polling.py

# 方式二：本地 uvicorn
PRECHECK_COMPUTE_DELAY_MS=1200 uvicorn app.main:app --host 0.0.0.0 --port 8000 &
python3 scripts/demo_polling.py
```

容量与延迟可用环境变量调整（Compose 已透传，默认即需求常量）：
`PRECHECK_MAX_COMPUTE`（默认 2）、`PRECHECK_MAX_WAITING_ORDERS`（默认 8）、
`PRECHECK_COMPUTE_DELAY_MS`（默认 0，仅演示/压测用）。

## 测试

```bash
pip install -r requirements.txt pytest httpx
pytest
```

共 62 个用例：原有 41 个规划器/API 用例保持不变；新增
`tests/test_scheduler.py`（13 个，门控线程确定性覆盖递增拒绝、原位替换保排位、
FIFO、2 并发位、每单至多 1 在算 + 1 排队（含全局有空位也不抢算）、按排位跳过
暂不可开算的单、8 单上限、503 不推进水位、superseded 改判）与
`tests/test_polling_api.py`（8 个，覆盖成对校验、别名、409 体契约，以及经
TestClient + 真实线程的掉线清单顶替 / 多单并行 / 503 端到端场景）。

另有对真实 uvicorn 进程的 `scripts/demo_polling.py`（31 项断言，已在本环境实跑
全部通过）与零延迟突发压测（10/24 单号并发、同单 30 采样突发，无 5xx、无死锁、
调度最终排空）。

## 项目结构

```
app/
  main.py        # FastAPI 入口、输入校验、/docs 示例、编号轮询准入与 409/503 映射
  scheduler.py   # 单实例调度器：FIFO 队列、2 worker 并发、每单 1 在算+1 排队、原位替换
  planner.py     # 纯逻辑：多数派判定、BFS 安全顺序搜索、卡点诊断
  service.py     # 把计划渲染成步骤 / etcdctl 命令 / 卡点说明
  schemas.py     # 请求 / 响应模型（含 change_id、sample_seq 与别名归一、409/503 模型）
tests/
  test_planner.py      # 规划器单测
  test_api.py          # 原 API 测试（未编号契约）
  test_scheduler.py    # 调度器并发规则测试
  test_polling_api.py  # 轮询 API 与端到端并发测试
scripts/
  demo.sh          # 命令行演示完整换机流程（未编号调用）
  demo_polling.py  # 轮询顶替 / 多单并行 / 503 真实 HTTP 自检（标准库）
docker-compose.yml # 单服务部署，透传调度容量与演示延迟环境变量
```

## 验证记录与待补项

**已实测（本沙箱，Python 3.11 + 锁定依赖版本，与 Dockerfile 同依赖）：**

- `pytest`：62 passed，调度器并发用例连续多轮运行无抖动（含 3 轮全量）。
- 以 Dockerfile 同款命令 `uvicorn app.main:app --host 0.0.0.0 --port 8000` 实跑，
  `scripts/demo_polling.py` 三场景 31/31 通过（含掉线清单 seq=3 的 200 回包断言、
  三种 409、503、满队替换）；`scripts/demo.sh` 完整换机流程 exit 0；
  另做过零延迟突发压测（10/24 单号并发、同单 30 采样突发），无 5xx、无死锁、
  调度最终排空，服务日志无 traceback。
- `/docs` 与 `/openapi.json` 正常：新字段、2 个新示例、409/503 响应模型、
  `GET /v1/precheck/scheduler` 均已注册。
- `docker compose -f docker-compose.yml config`（Compose v2.32.4）渲染通过，
  环境变量默认值与覆盖插值正确。

**待补 / 限制（据实说明）：**

- 本沙箱**没有 Docker 守护进程、无 root、用户命名空间不可用**，因此未能在此处
  实际执行 `docker compose up --build` 与容器内 `/docs` 点击演示；镜像构建与
  Compose 运行需在具备 Docker 的环境复验（应用代码与依赖已在同版本 Python 下
  实跑，Compose 配置已静态校验）。
- 轮询调度状态为**单进程内存态**，与题目“单实例”前提一致；若未来多副本/多 worker
  部署，需要把单号水位、队列与在算锁迁到 Redis/数据库等共享存储，并由单一调度者
  启动计算，否则 2 份并发 / 8 单等候 / 每单 1+1 的全局不变量不再成立。
- 排队中的请求线程会阻塞等待结果（FastAPI 线程池承载）；未给轮询请求设置服务端
  整体超时/取消，客户端断连后作业仍会算完并按规则裁决（与“实际停算才腾位”一致）；
  如需可再加 deadline 与取消传播。
- `PRECHECK_COMPUTE_DELAY_MS` 是演示/压测钩子，默认关闭；生产不要设置。
- 沿用既有边界：`etcdctl` 命令未带 `--endpoints` / 证书参数（默认值班环境已配置
  `ETCDCTL_*`）；“追平”由提交方 `caught_up` 断言，服务不主动查询集群；一次最多
  两组替换；成员变化以提交现状为准。
