# 实现与实测报告（REPORT）

- 项目：**DNS 答复溯源服务 `dns-answer-trace` v1.0.0**
- 交付形态：FastAPI 应用 + Dockerfile + docker-compose.yml + 36 个 pytest + 两套演示脚本 + 中文 README/OpenAPI 文档
- 工作目录：`/workspace`（git 初始提交为空树，全部代码为本次新增，未提交 commit——用户未要求提交）
- 验证时间：2026-12-06（沙箱内 Python 3.11.2 / Debian 12）

---

## 一、需求对照与实现落点

| 需求（原题要点） | 实现 |
| --- | --- |
| FastAPI 接收权威实例清单 | `PUT/POST /api/v1/instances`，`app/models.py::InstanceIn`（instance_id、名称、zones、端点、标签），`app/store.py::Store.upsert_instances` |
| 接收各版 DNS 答复的生效时段、原始 TTL | `VersionIn`（qname/qtype/value/ttl/valid_from/valid_to/version_id）；`POST /api/v1/history`、`POST /api/v1/history/{id}`；窗口在模型层校验 `valid_to > valid_from` |
| 批查同一递归解析器的抓包摘要 | `POST /api/v1/captures` 上报、`GET /api/v1/captures?resolver_id=` 按时刻排序批查、`GET /api/v1/resolvers`；排查请求以 `resolver_id` 绑定同一解析器 |
| 只看单地址 A、单跳 CNAME | 模型 `qtype: Literal["A","CNAME"]`；A 值按 `ipaddress` 单地址规范化，CNAME 按域名规范化；多跳 CNAME 给 `CNAME_MULTI_HOP_UNSUPPORTED`，目标 A 缺失给 `CNAME_TARGET_A_NOT_CAPTURED` |
| 每次观测带时刻、域名、记录值、剩余 TTL | `CaptureObservationIn` 四要素必填（+可选 observation_id），时间接受 ISO8601（`Z`/偏移/无时区按 UTC） |
| 按整秒扣减 TTL | `app/normalization.py` 统一 epoch 整秒（小数秒截断）；引擎恒等式 `E=t+r`、`R=E-T0`，并对每条观测输出 `remaining_expected vs actual` 校验 |
| 同一条缓存到期前不会刷新 | 先按 `(value, E)` 聚类缓存代；相邻代做重叠检测（新代首条时刻 < 旧代 E → `CAPTURE_CONFLICT_OVERLAPPING_GENERATIONS`）；候选匹配时要求 `R >= 旧代 E`，否则记 `REFRESH_BEFORE_PREVIOUS_EXPIRY` 拒绝 |
| 别名和目标 A 可分开从不同实例取回 | `engine._build_chain` 关联 CNAME 段与其目标 A 段，比较候选实例集合，输出 `CROSS_INSTANCE_RETRIEVAL` 与配对（实例/版本/两个取回时刻）；演示场景中为 `auth-cname-01` → `auth-a-02` |
| 为每段答复列出能解释整批抓包的实例、版本、取回时刻 | 每个段→缓存代→`explanations[]`（instance_id/name/version_id/revision/ttl_original/valid 窗口/retrieval_time/expiry_time/逐点 TTL 校验）；单代时段的 `segments[].explanations` 即“解释整批”的候选全集；多代（跨刷新）逐代列出 |
| 找不到时指出抓包冲突 / 漏报实例 / 对不上历史 | 诊断码体系见 `README §1` 与 `GET /api/v1/meta`：冲突三类码；`MISSING_INSTANCE_HISTORY` 点名清单内负责该 zone 却零报送的实例；`INSTANCE_NOT_LISTED_OR_NO_HISTORY`；`HISTORY_RECORD_MISMATCH` 附 `near_misses` 与每项失败原因（VALUE_MISMATCH / TTL_REMAINING_EXCEEDS_ORIGINAL / RETRIEVAL_OUTSIDE_EFFECTIVE_WINDOW / REFRESH_BEFORE_PREVIOUS_EXPIRY） |
| 可补报或更正单台实例历史；错误更新保留原历史 | 补报原子写入（未知实例 422、重复版本 409，整批回滚）；`PUT /history/{instance}/{version}` 更正把旧版完整快照写入 `revisions` 审计链、`revision+1`；校验失败 422 且当前记录不变，拒绝事件入 `/history/audit`。测试 `test_correction_keeps_original_and_new_batch_uses_new_set` 全链路锁定 |
| 整批排查使用同一份报告集合 | 每次排查取 `Store.current_report_set()` 内容哈希快照 `rs-<hash>`；内联请求用 `rs-inline-<hash>`；报告内嵌 `report_set_id` 并持久化，`GET /investigations/{id}` 可复现；更正产生新集合，旧报告不可变（测试断言旧报告仍为旧 TTL/旧 R/旧 rs） |
| Docker Compose 启动、从 /docs 演示 | `Dockerfile`（python:3.11-slim、非 root、HEALTHCHECK、CMD uvicorn）、`docker-compose.yml`（8000 端口、命名卷 `dns-trace-data`、`DNS_TRACE_STATE_FILE=/data/state.json`、`DNS_TRACE_SEED_DEMO=1`、healthcheck）；根路径中文落地页，`/docs` 为中文 Swagger UI，全部接口有中文 description 与示例；`scripts/demo_walkthrough.sh`、`scripts/demo_api.py` |
| 完工前核对改动、实测跨实例与冲突、写清实现/实测/余项 | 本报告；36 个测试全部真实运行；两个演示脚本对真实 uvicorn 进程跑通；Compose 文件用真实 Compose 解析器校验；过程中发现并修复 8 类问题（见 §4） |

---

## 二、实现结构与关键算法

```
app/normalization.py   域名/IP 规范化、ISO→UTC→整秒 epoch、iso_z、zone 包含
app/models.py          Pydantic v2 模型 + 语义校验（窗口、值类型、请求来源）
app/engine.py          纯函数溯源引擎（不依赖 FastAPI，可单测）
app/store.py           线程安全 Store：清单/历史/审计/抓包/报告/报告集合快照 + JSON 原子持久化
app/seed.py            确定性演示场景（固定 2026-12-06 UTC 时间线）
app/main.py            FastAPI 工厂 create_app(store=...)、21 个路由装饰器（OpenAPI 中 15 个路径 / 20 个操作）、统一错误体、lifespan 种子、中文 OpenAPI
scripts/demo_api.py    httpx 全流程演示
scripts/demo_walkthrough.sh  curl+jq 全流程演示
tests/                 36 个测试（4 个文件）
```

### 2.1 TTL 反推（服务的数学核心）

同一缓存代内，递归解析器只在取回时刻 `R` 拿到一次原始 TTL `T0`，之后按整秒
递减。对观测 `(t_i, r_i)`：

```
E_i = t_i + r_i            # 该观测反推的缓存到期时刻
同代必须 E_i 全相等          # 等价于 r_{i+1} = r_i - (t_{i+1}-t_i)
R = E - T0                 # 取回时刻（与具体观测无关）
r_expected(i) = E - t_i    # 逐点复核，必须等于实测 r_i
```

匹配历史版本时再校验 `R ∈ [valid_from, valid_to)`（默认半开，
`options.window_boundary="closed"` 可改闭区间）、`max(r_i) ≤ T0`、
`R ≥ 上一缓存代 E`。这样**批内多条观测共同把 `R` 钉死**，而不是用单条猜测。

### 2.2 聚类与冲突判定

- 排序后以 `(规范化记录值, E)` 为键有序切代：值变或 E 跳变即新一代
  （对应到期后重新取回，可能换到另一实例/版本）。
- 纯抓包冲突：同一 epoch 秒同段出现不同值/不同 E → `SAME_INSTANT`；
  相邻代时间重叠（新代首条早于旧代 E）→ `OVERLAPPING_GENERATIONS`；
  同代相邻斜率不符（防御分支）→ `TTL_SLOPE`。
- 有硬冲突的段状态为 `conflict`，仍输出各代候选与被拒原因，但诊断优先提示
  先核对抓包。

### 2.3 诊断分类的优先级

某代无候选时：若同段已有抓包冲突 → `NO_EXPLANATION_DUE_TO_CAPTURE_CONFLICT`；
否则找“清单中 zones 覆盖该域名、但对该 `(qname,qtype)` 零报送”的实例 →
`MISSING_INSTANCE_HISTORY`（点名）；若该段有历史但无一全匹配 →
`HISTORY_RECORD_MISMATCH`（返回 near_misses 及失败原因）；
若既无区域实例也无历史 → `INSTANCE_NOT_LISTED_OR_NO_HISTORY`。

### 2.4 存储与“同一份报告集合”

- 所有写操作在 `threading.RLock` 内先构造/校验全部新数据，再落内存与磁盘；
  `StoreError` 统一映射 HTTP 状态码与错误码，被拒写尝试写审计。
- JSON 持久化用 `*.json.tmp + os.replace` 原子替换；容器中挂命名卷。
- `current_report_set()` 以实例+记录的规范化 JSON 的 SHA256 前 12 位命名并缓存
  快照对象；排查报告保存完整结果，`GET /investigations/{id}` 随时取回。

---

## 三、实测记录（均为本会话真实执行）

### 3.1 自动化测试

命令：

```bash
PYTHONPATH=/tmp/pylibs python3 -m pytest tests -v
```

结果（完整 36 项全部 PASSED）：

```
============================= test session starts ==============================
platform linux -- Python 3.11.2, pytest-8.3.4, pluggy-1.7.0
configfile: pyproject.toml
collected 36 items
tests/test_api.py .............            (13)
tests/test_engine.py ............          (12)
tests/test_normalization.py .........      (9)
tests/test_persistence.py ..             (2)
============================== 36 passed in 0.75s ==============================
```

覆盖的关键场景（与题目要求直接对应）：

- `test_cross_instance_cname_and_target_a_from_different_instances`：内联主链路
  断言 CNAME 唯一候选 `auth-cname-01/c-v1 @ 2026-12-06T02:00:00Z`（T0=600），
  错误 A 唯一候选 `auth-a-02/a-bad-v1 @ 02:02:00Z`（T0=300，
  `is_wrong_value=true`），`chain.cross_instance=true`，
  `WRONG_ANSWER_ATTRIBUTED` 命中。
- `test_capture_conflict_overlapping_generations` 与
  `test_same_instant_different_values_is_hard_conflict`：两类抓包冲突；
  并断言第二代候选因 `REFRESH_BEFORE_PREVIOUS_EXPIRY` 被拒。
- `test_missing_instance_in_inventory_naming_ghost`：点名 `auth-ghost`。
- `test_history_record_mismatch_reports_closest_version`：`.9` vs 历史 `.1`，
  near_misses 带 `VALUE_MISMATCH`。
- `test_ttl_decay_pins_retrieval_time_with_whole_seconds`：含 `02:03:30`
  非整分钟观测，精确反推 `R=02:00:00`。
- `test_refresh_exactly_at_previous_expiry_is_legal`：`R2 == E1` 边界合法，
  两代分别归 `auth-bad`/`auth-good`。
- `test_effective_window_boundary_half_open_vs_closed`：`R` 恰等于 `valid_to`
  时默认拒绝、closed 选项接受。
- `test_two_instances_identical_history_yields_ambiguous_candidates`：等价双实例
  → `ambiguous` 且两个候选都列出。
- `test_correction_keeps_original_and_new_batch_uses_new_set`：TTL 300→240
  后取回时刻 `01:58:20Z → 01:59:20Z`；修订链保留 `previous.ttl=300`；
  非法窗口更正 422 且 revision 不变；不存在版本 404；旧报告不可变。
- `test_unknown_instance_history_rejected_and_original_store_kept`、
  `test_batch_atomic_on_duplicate_version`、
  `test_capture_idempotent_ingest_and_replace`、
  `test_store_state_file_roundtrip`、
  `test_compose_and_dockerfile_present_and_consistent`、
  `test_health_docs_and_openapi` 等 API/持久化/清单一致性测试。

运行时依赖按 `requirements.txt` 钉版安装并实测导入：
fastapi 0.115.6 / starlette 0.41.3 / uvicorn 0.34.0（standard  extras 含
uvloop 0.23、httptools 0.9、watchfiles 1.3、websockets 17.4）/
pydantic 2.10.4 / pydantic-core 2.27.2。

### 3.2 真实 uvicorn 进程 + HTTP 演示

以与 Docker CMD 相同的方式启动（`python -m uvicorn app.main:app
--host 127.0.0.1 --port 8000`，带 `DNS_TRACE_STATE_FILE` 与
`DNS_TRACE_SEED_DEMO=1`）：

```
GET /health → 200
{"status":"ok","version":"1.0.0","seed_on_start":true,
 "counts":{"instances":7,"history_versions":6,"resolvers":1,"reports":0,"revisions":0}}
GET /docs → 200 text/html（页面标题“DNS 答复溯源 API”）
GET /openapi.json → 200，OpenAPI 中 15 个路径（20 个方法操作）全部注册
```

`./scripts/demo_walkthrough.sh`（curl+jq）与
`PYTHONPATH=/tmp/pylibs python3 scripts/demo_api.py`（httpx）均以
`EXIT=0` 跑完全流程。核心实测输出摘录：

```
汇总：observation_count=15 segment_count=5 generation_count=7
      explained_segments=2 conflict_segments=1 unexplained_segments=2
      cross_instance_chains=1
findings_by_code: CAPTURE_CONFLICT_OVERLAPPING_GENERATIONS=1
                  CROSS_INSTANCE_RETRIEVAL=1
                  HISTORY_RECORD_MISMATCH=1
                  MISSING_INSTANCE_HISTORY=1
                  NO_EXPLANATION_DUE_TO_CAPTURE_CONFLICT=1
                  WRONG_ANSWER_ATTRIBUTED=1

[cdn.example.net A] 候选: auth-a-02/a-bad-v1 R=2026-12-06T02:02:00Z T0=300 wrong=true
[cdn.example.net A] 候选: auth-a-01/a-good-v1 R=2026-12-06T02:07:00Z T0=300
[www.example.test CNAME] 候选: auth-cname-01/c-v1 R=2026-12-06T02:00:00Z T0=600
链路 www.example.test -> cdn.example.net: cross_instance cross=true
  CNAME: auth-cname-01/c-v1 @ 02:00:00Z ==> A: auth-a-02/a-bad-v1 @ 02:02:00Z

[MISSING_INSTANCE_HISTORY] ... 实例 auth-ghost ... 没有报送 api.example.org A 的任何历史版本 ...
[HISTORY_RECORD_MISMATCH] ... mismatch.example.net ... 抓包值 198.51.100.9 ... 无法被任何已报送版本同时满足 ...
[CAPTURE_CONFLICT_OVERLAPPING_GENERATIONS] conflict.example.test ... 03:00:30 的观测出现在旧代到期 03:02:00 之前 ...
[WRONG_ANSWER_ATTRIBUTED] 错误地址 203.0.113.66 可归因于实例 auth-a-02 版本 a-bad-v1
                          （取回 02:02:00Z，到期 02:07:00Z，批内剩余 TTL 全部吻合）
```

冲突专项内联载荷（4 条观测）还实测触发了同一秒双值冲突：

```
[CAPTURE_CONFLICT_SAME_INSTANT] 2026-12-06T04:00:00Z 同一时刻对 dup.cf.test A
  出现不一致摘要（值 ['203.0.113.1','203.0.113.2']，到期 ['04:04:40','04:05:00']）
```

更正流程实测（脚本第 8 步，对独立实例 `auth-demo-fix/fix-v1`）：

```
更正前：T0=300 取回时刻=2026-12-06T01:58:20Z 报告集合=rs-e0742d6eaecb
更正响应：revision 1 -> 2
非法更正 HTTP 422：VALIDATION_ERROR（原历史保留）
更正后：T0=240 rev=2 取回时刻=2026-12-06T01:59:20Z 报告集合=rs-1dbf6c129e67
修订链保留原历史：previous.ttl=300 current.ttl=240
旧报告 inv-df8ee6a03713 不可变：仍为 T0=300 R=2026-12-06T01:58:20Z / 集合 rs-e0742d6eaecb
```

### 3.3 持久化/重启实测

用 `/tmp/dns-trace/state.json` 作为状态文件启动→跑演示产生数据→SIGTERM 停止→
同文件重启：`/health` 显示 `history_versions=7、resolvers=2、reports=5、
revisions=1`；`GET /investigations` 能列出 5 份报告，`/history/revisions`
能读到 `auth-demo-fix/fix-v1 rev1→2 ttl300→240`，两个解析器抓包计数
（15 / 2）完整恢复。另用全新目录 `/tmp/dns-trace-fresh` 以最终代码启动于
8011 端口：首启自动播种（7/6/1）、状态文件落盘 6.5KB、`/docs` 200、
内联主链路排查返回 `cross_instance=true、wrong=1`，且内联集合哈希
`rs-inline-1ea2a5cd1159` 与早先运行完全一致（内容寻址可复现）。

### 3.4 Docker Compose 清单校验（本沙箱无 daemon，见 §5 余项）

沙箱内没有 docker 二进制/ socket，且非特权 `unshare -Urm` 被
`Operation not permitted` 拒绝，无法运行 dockerd。为仍核对交付清单，从
`download.docker.com` 下载官方 `docker-compose-plugin_5.8.1` deb 并解包出
真实 Compose 二进制（`Docker Compose version v5.8.1`），执行：

```bash
docker-compose -f /workspace/docker-compose.yml config   # EXIT=0
```

渲染结果确认：服务 `dns-trace`、`build.context=/workspace dockerfile=Dockerfile`、
`ports: published "8000" target 8000`、环境变量三项、命名卷
`dns-trace-data → /data`、healthcheck（python urllib 访问 /health）、
`restart: unless-stopped` 均被解析接受。`tests/test_persistence.py` 也对
Compose/Dockerfile/requirements 的关键一致性做了断言并通过。

### 3.5 静态核对

- `python3 -m compileall app scripts tests` 全部通过；
- 最终 `pytest` 36 passed；
- 交付文件 22 个（见 `git status`：全部为新增未跟踪文件，`.gitignore` 已忽略
  `__pycache__/.pytest_cache` 等）。

---

## 四、自查中发现并修复的问题（核对改动的真实记录）

1. **演示种子 TTL 算术写错**：初版 `a-obs-5`（02:09:00）给了 `remaining=210`，
   与目标到期 E=02:12:00 不自洽（应为 180）；冒烟测试立刻产出一个多余的第三
   缓存代和假冲突。已改为 180，重跑后 cdn 段为干净的两代合法刷新。
2. **`iso_z()` 无参调用报错**：存储层用 `iso_z()` 取当前时间但函数要求参数；
   改为 `value=None` 时返回当前 UTC 秒级时间。
3. **内联报告集合用 `dataclasses.asdict` 处理 Pydantic 模型** →
   `TypeError: asdict() should be called on dataclass instances`（被
   `test_inline_investigation_endpoint` 与引擎跨实例测试捕获）；改用
   `model_dump(mode="json")`。
4. **根路径行为与测试预期不一致**：实现选择了更适合演示的中文 HTML 落地页
   （含 /docs 入口与步骤），把原“重定向”测试改为断言落地页内容。
5. **Dockerfile 断言字符串与 exec 形式 CMD 不匹配**：测试改为断言
   `'"app.main:app"'` 与 `'"uvicorn"'`。
6. **FastAPI `on_event("startup")` 弃用告警**：迁移到 `lifespan` 上下文。
7. **更正测试的抓包 TTL 与更正后 TTL 矛盾**：原观测首条 remaining=300，
   把 TTL 更正为 240 后会触发 `TTL_REMAINING_EXCEEDS_ORIGINAL`；重新设计为
   E=02:03:20、remaining 200/140，使 T0=300/240 都成立且取回时刻按预期
   从 01:58:20 移到 01:59:20。
8. **演示脚本误用 `PUT /instances` 追加实例**：PUT 语义是整体替换；重启
   持久化实测后 `/health` 出现 `instances=1`（只剩更正演示实例）暴露了该
   脚本错误。已把脚本改为 `POST`（merge），并新增
   `test_post_instances_merges_while_put_replaces` 锁定两种语义。

---

## 五、余项与限制（如实说明）

1. **Docker 镜像未在本沙箱实际 build/run**：环境无 Docker daemon、无 docker
   CLI、无 `/run/docker.sock`，且非特权用户命名空间被 seccomp/策略禁止
   （`unshare -Urm` → Operation not permitted），无法启动 rootless dockerd。
   已完成的替代验证：真实 Compose v5.8.1 解析 `config` 通过；Dockerfile 的
   基础镜像 `python:3.11-slim-bookworm` 与钉版依赖在本机 Python 3.11.2
   上按相同版本安装并由 uvicorn 实际运行、36 个测试通过；Dockerfile 仅使用
   标准写法与 slim 镜像内自带的 python。**在有 Docker 的环境执行
   `docker compose up --build` 即可做最终镜像级验证**（预期 8000 端口、
   `/docs`、自动种子均与本地一致）。
2. **Swagger UI 静态资源走 CDN**：FastAPI 默认从 jsdelivr 加载
   swagger-ui JS/CSS；本沙箱实测 CDN 可达（200），但若评审浏览器处于离线
   网络，/docs 页面框架仍在、OpenAPI JSON 与所有 API 可用；如需完全离线，
   可后续把 swagger-ui-dist  vendoring 进 `app/static` 并自定义 docs 路由。
3. **输入是“抓包摘要”而非原始 pcap**：服务不解析 pcap/不主动抓包；摘要由
   上游抓包管道生成后 POST。若需要，可加 `scripts/pcap_to_summaries.py`
   （tshark/scapy）把 DNS 响应转成 `CaptureObservationIn`。
4. **时间口径**：按整秒 epoch 精确匹配；若上游抓包时间戳与 TTL 扣减存在
   亚秒/时钟偏差，当前默认零容差（题目明确“按整秒扣减”）。已预留
   `options` 扩展位（窗口边界已实现），后续可加 `ttl_tolerance_seconds`。
5. **存储为单机 JSON 文件**（带锁、原子写、命名卷持久化），适合值班演示与
   中小批量；多副本/高可用与认证授权未包含在本次范围。
6. **归因输出是候选集而非司法结论**：当多台实例报送了完全等价的历史时服务
   标记 `ambiguous` 并全部列出；最终定责需结合权威侧访问日志/选路日志
   （这也是 `/api/v1/meta` 与结论中给出的建议）。
7. 未创建 git commit（用户未要求）；所有改动在工作区，可直接 `git add` 后
   按仓库规范提交。

---

## 六、复现实验的最短命令

```bash
# Docker（评审/交付环境）
docker compose up --build -d
open http://localhost:8000/docs            # 选 POST /api/v1/investigations 第一个示例

# 或本地
pip install -r requirements.txt -r requirements-dev.txt
DNS_TRACE_SEED_DEMO=1 uvicorn app.main:app --host 0.0.0.0 --port 8000
pytest -q
python3 scripts/demo_api.py
./scripts/demo_walkthrough.sh
```

---

## 七、第二轮修复：`/api/v1/captures` 观测 ID 冲突原子性与写盘故障（2026-12-06）

> 本轮任务（值班事故口径）：抓包追加返回观测 ID 冲突后，批次中“先处理的记录”
> 仍可能被查到、溯源据此误报冲突；替换摘要写盘报错时新批次仍可能出现在查询里。
> 要求：追加核对“本批 ID + 该解析器已有同号记录”，替换只核对本批；同号同内容
> 只存一条，同号异内容报冲突并整批退回；冲突或写盘失败后查询/溯源继续使用此前
> 名称与摘要，后续写盘与重启只保留成功批次；查询/溯源与上传交错时每次使用提交前
> 或提交后的整份摘要；用现有 Docker Compose 启动并从 /docs 试传摘要、发起溯源；
> 自测批内重号与写盘故障后的溯源并如实报告。

### 7.1 修复前缺陷（本会话真实复现，脚本 `/tmp/drill/repro_bug.py`）

在未改动的旧代码上复现到全部目标缺陷：

1. **批内重号存两条**：同一批两条 `observation_id=d1` 且内容完全相同，
   旧实现返回 `total=2`（期望 1）。
2. **冲突时先处理记录已落内存和磁盘**：解析器已有 `exist`；新批次顺序为
   `new-a`、`new-b`、与已有同号异内容的 `exist`。旧实现边遍历边 append，
   命中冲突抛 `409 CAPTURE_ID_CONFLICT` 时 `new-a/new-b` 已进入内存桶，
   且 `_reject()` 还把**已被部分修改的状态** `_persist_locked()` 落盘。
   实测冲突后 `GET /captures` 与 `state.json` 中 IDs 均为
   `['exist','new-a','new-b']`——值班员会查到这批先处理的记录，引擎会把
   `new-a`（与 `exist` 同秒不同值）判成 `CAPTURE_CONFLICT_SAME_INSTANT` 误报。
3. **全新解析器批内同号异内容**：旧实现不做批内核对，两条 `x1`（值
   `.1/.2`）都被存入，`GET` 返回 `(['x1','x1'], '解析器丙')`，且空名桶
   已通过 `setdefault` 建立。
4. **写盘失败内存不回滚**：旧实现先改内存再 `_persist_locked()`，`OSError`
   直接穿透为 500（无统一错误码），而内存已是新批次，查询会读到未落盘的新摘要。

### 7.2 修复内容（全部在应用层，未改 Dockerfile / compose / 依赖）

**`app/store.py`（核心）**

- 持久化重构：`_persist_locked()` 增加 `captures=/audit=` 候选覆盖参数，
  拆出 `_build_state_payload_locked()` 与 `_atomic_write_state_locked()`
  （仍为 `*.json.tmp + os.replace` 原子替换）；新增 `_audit_event()` 统一
  审计事件构造，保证候选写盘载荷与提交后内存审计是同一条事件。
- 重写 `Store.ingest_captures()` 为三阶段原子提交（全程持 `RLock`）：
  1. `canonical_observation` 规范化后，调用纯函数
     `_reconcile_capture_observations(existing, incoming, mode)` 做全部核对与
     结果列表构造，**不触碰 `self.captures`**；冲突走 `_reject`（审计 + 尽力
     落盘旧状态）并抛出；
  2. 构造“提交后整份” `new_captures`（`dict(self.captures)` 后替换目标桶）
     与含成功审计事件的候选载荷，**先原子写盘**；`OSError` 翻译为
     `StoreError("CAPTURE_PERSIST_FAILED", ..., 500)`，经 `_reject` 记录，
     内存保持旧桶、旧名称；
  3. 写盘成功后才 `self.captures = new_captures; self.audit = prospective_audit`
     一次性提交。
- 新增纯合并规则 `_reconcile_capture_observations()`：
  - `append`：先建“已有同号索引”，每条 incoming 先比对已有记录（同号同内容→
    `idempotent` 折叠；同号异内容→`CAPTURE_ID_CONFLICT`），再比对本批已见
    （同号同内容→`deduped`；同号异内容→冲突），新 ID 才加入；
  - `replace`：只建本批索引，同号同内容折叠一条、同号异内容冲突；**完全不读
    旧摘要**；
  - 冲突消息带双方 `ts/qname/qtype/value/ttl_remaining` 摘要与 scope
    （“与该解析器已有记录同号”/“在本批内重复出现”）。
- `query_captures()` 改为在锁内返回逐份 `dict(o)` 的整份快照副本；提交是桶
  整体替换，配合既有锁，保证查询/溯源并发时只看到提交前或提交后的整份摘要。
- 现场演练额外发现并修复一个关联缺口：**持续写盘故障期间
  `POST /investigations` 会因 `save_report()` 无条件落盘抛 `OSError` 而 500**
  （分析其实已完成、报告已入内存）。现 `save_report()` 把报告先入内存供
  `GET /investigations/{id}` 取回，落盘 `OSError` 降级为内存审计事件
  `REPORT_PERSIST_FAILED`，不阻断溯源；下次成功写盘会把报告一并持久化。
- 成功响应新增 `received / added / deduplicated / idempotent_matches`，
  保留 `accepted=len(incoming)` 与 `total` 向后兼容。

**`app/main.py` / `app/models.py`（接口契约与 /docs）**

- `POST /api/v1/captures` 增加中文 docstring（FastAPI 据此生成 OpenAPI
  description），写明两种模式的核对范围、去重/冲突/退回/写盘原子与并发快照语义；
- `GET /api/v1/meta` 的 `reason_codes` 新增 `CAPTURE_ID_CONFLICT`、
  `CAPTURE_PERSIST_FAILED`、`CAPTURES_NOT_FOUND`；
- `CapturesBatchIn.mode` 字段描述更新为新核对口径，/docs 的 schema 与接口
  说明均可直接看到。

**测试与可复现脚本**

- 新增 `tests/test_captures_atomicity.py`（**11 个测试**）：批内同号同内容
  只存一条；批内同号异内容整批退回且新解析器不出现；append 与已有同号冲突时
  先处理记录回滚且溯源不再误报 `SAME_INSTANT`；对已有同号同内容幂等；
  replace 不核对旧同号（允许同号异内容）、replace 批内冲突保留上次成功结果、
  replace 批内同号同内容折叠；`FlakyWriteStore` 故障注入下 store/API 两层的
  500、旧名称旧摘要、磁盘与重启只保留成功批次、恢复后成功批次持久化；持续故障
  期间溯源仍 200 且报告可取回；8 写线程 + 6 读/溯源线程交错下快照 ID 唯一、
  计数恒为某个已提交整份（`1+5k`）、引擎观测数与快照一致；OpenAPI/meta 契约。
- 新增 `scripts/verify_capture_atomicity.py`：对运行中服务的 **20 项 HTTP
  断言**（含 /docs、OpenAPI、/meta 与全部五条语义线），可直接对 Compose 栈
  运行：`BASE_URL=http://localhost:8000 python3 scripts/verify_capture_atomicity.py`。
- 更新 `README.md`：/docs 最短路径加入“先传摘要再溯源”；§4.4 重写为完整
  ID 原子性口径；接口表、目录树与测试数（36→47）同步。

### 7.3 实测结果（均为本会话真实执行）

**自动化测试**（依赖按 `requirements.txt` 钉版装入独立 `/tmp/pylibs`，
fastapi 0.115.6 / pydantic 2.10.4 / pytest 8.3.4，Python 3.11.2）：

```bash
PYTHONPATH=/tmp/pylibs:/workspace python3 -m pytest tests -q
# 修复前基线：36 passed
# 修复后最终：47 passed, 1 warning in 10.05s   （原 36 项无回归 + 新增 11 项）
python3 -m compileall app scripts tests        # COMPILE_OK
```

存储级修复验证脚本 `/tmp/drill/verify_fix.py` 六组断言全部 PASS：
批内同号同内容 `total=1 deduped=1`；与已有冲突后查询/磁盘 IDs 均为
`['exist']` 且名称不变；全新解析器批内异号后 `query=None`、解析器列表不含它；
replace 允许旧同号异内容（2 条/新名称）、replace 批内异号退回后旧结果保留；
故障注入写失败返回 `CAPTURE_PERSIST_FAILED/500` 且内存/重启均为旧批次 A，
恢复后 append B 成功并在再次重启后为 `['g1','g2']`。

**真实 uvicorn 进程 + 真实 HTTP（与 Dockerfile CMD 相同的启动方式、
compose 等价环境变量、独立状态文件模拟命名卷）**：

```bash
PYTHONPATH=/tmp/pylibs:/workspace \
DNS_TRACE_STATE_FILE=/tmp/dns-trace-live2/data/state.json DNS_TRACE_SEED_DEMO=1 \
TZ=UTC python3 -m uvicorn app.main:app --host 127.0.0.1 --port 8000 --proxy-headers
```

- `GET /health` → 200，首启自动播种 `instances=7 history_versions=6
  resolvers=1`；`GET /docs` → 200 `text/html`，标题
  “DNS 答复溯源 API - Swagger UI”；`/openapi.json` 中 POST
  `/api/v1/captures` 的 description 含新语义。
- `python3 scripts/demo_api.py` → **EXIT=0**（最终代码上复跑）：主链路汇总
  `observation_count=15 segment_count=5 generation_count=7
  cross_instance_chains=1`，六个诊断码（含 `CAPTURE_CONFLICT_OVERLAPPING_
  GENERATIONS`、`CROSS_INSTANCE_RETRIEVAL`、`WRONG_ANSWER_ATTRIBUTED` 等）
  齐备；更正流程 T0 300→240、R `01:58:20Z→01:59:20Z`、旧报告不可变断言
  输出正常。`./scripts/demo_walkthrough.sh`（curl+jq）→ **EXIT=0**。
- `python3 scripts/verify_capture_atomicity.py` → **20 通过 / 0 失败，
  EXIT=0**。关键输出：冲突后溯源
  `observation_count=1`、`codes=['INSTANCE_NOT_LISTED_OR_NO_HISTORY']`，
  无 `CAPTURE_CONFLICT_SAME_INSTANT` 误报、报告不含残留 `z-new-1`。
- **写盘故障真实文件系统演练**（`/tmp/drill/live_fault_drill.py`，对运行中的
  uvicorn；把状态目录 `chmod 0500` 使 `state.json.tmp` 无法创建，结束后
  恢复 `0700`）→ **10/10 PASS**：
  - 故障期替换批次 B1 返回 `500 {"error":{"code":"CAPTURE_PERSIST_FAILED",
    "message":"... PermissionError: [Errno 13] Permission denied:
    '/tmp/dns-trace-live2/data/state.json.tmp' ..."}}`；
  - 故障中 `GET /captures?resolver_id=r-live-fault` 仍为旧名称
    “写盘故障前-旧名称” + 仅 `a1`；
  - 故障中 `POST /investigations` → **200**，基于旧摘要
    `count=1、observed_values=['192.0.2.1']`（验证 save_report 降级修复）；
  - 磁盘 `state.json` 中仍是 A，失败批次 `b1/203.0.113.99` 未落盘；
  - 权限恢复后成功批次 C1（`c1/198.51.100.88`，名称“写盘恢复后-新名称”）
    写入 200，GET 与磁盘均只保留 C1。
- **重启核对**（SIGTERM 停服 → 同一 `state.json` 重新启动 uvicorn，
  `/tmp/drill/restart_check.py`）→ **9/9 PASS**：种子 7/6 仍在；
  `r-live-fault` 重启后为 C1/新名称且 B1 从未恢复；冲突场景旧批次 `z1`
  与 `r-verify-conf-ba215d3a` 仍在、`z-new-1` 不存在；审计链含
  `CAPTURE_PERSIST_FAILED` 与 `REPORT_PERSIST_FAILED`；重启后对 C1 发起
  溯源 200（`count=1、value=198.51.100.88`），新报告可按 ID 取回。

**Docker Compose 清单核对**：本会话沙箱无 docker 二进制 / daemon / socket
（`docker: command not found`、`/run/docker.sock` 不存在），uid=1001、
`CapEff=0`，`unshare -Urm` 即使关闭沙箱仍 `Operation not permitted`，
无法运行 dockerd / rootless Docker；GitHub 上的 Compose v2 插件二进制下载
在本网络下停滞/中断（curl exit 18），download.docker.com 连接被重置。
作为替代，从 PyPI 隔离安装真实的 `docker-compose==1.29.2` 解析器
（`/tmp/compose-libs`，不污染项目依赖）执行：

```bash
PYTHONPATH=/tmp/compose-libs:/tmp/pylibs \
  python3 /tmp/compose-libs/bin/docker-compose -f /workspace/docker-compose.yml config
# CONFIG_EXIT=0
```

渲染结果确认服务 `dns-trace`：`build.context=/workspace dockerfile=Dockerfile`、
`image=dns-answer-trace:1.0.0`、`container_name=dns-answer-trace`、
端口 `published 8000 target 8000`、四个环境变量（含
`DNS_TRACE_STATE_FILE=/data/state.json`、`DNS_TRACE_SEED_DEMO:'1'`）、
healthcheck（CMD python urllib 访问 `/health`，interval 10s/retries 6）、
`restart: unless-stopped`、命名卷 `dns-trace-data → /data:rw` 均被接受。
仓库自带 `tests/test_persistence.py::test_compose_and_dockerfile_present_and_
consistent` 也在 47 项中通过。Compose 文件与 Dockerfile 本轮未改动。

### 7.4 未完成项与限制（如实说明）

1. **未在本沙箱实际执行 `docker compose up --build`**：环境无 Docker
   daemon、无 root 权限且禁止用户命名空间，容器镜像级运行无法在此完成。
   已用与 Dockerfile `CMD` 完全相同的 uvicorn 命令、与 compose 等价的环境
   变量和独立状态文件完成真实进程 + 真实 HTTP 全流程（含 /docs 页面与
   OpenAPI 契约核对、批内重号、冲突退回、权限故障、重启恢复），并用真实
   Compose 解析器校验了清单。在有 Docker 的环境执行以下命令即可做最终
   容器级复核（预期与本地一致）：

   ```bash
   docker compose up --build -d
   # 浏览器打开 http://localhost:8000/docs ，按 README §1“最短演示路径”
   # 上传 /api/v1/captures 并发起 /api/v1/investigations；然后：
   python3 scripts/verify_capture_atomicity.py   # 20 项断言，应全部 PASS
   docker compose logs -f dns-trace              # 观察启动与请求日志
   ```

2. 本轮为应用层修复，**未新增依赖、未改 Compose/Dockerfile**；`/docs`
   Swagger 静态资源仍走 CDN（见 §5 第 2 条），离线浏览器下页面框架与
   OpenAPI/API 仍可用。
3. 存储仍是单机 JSON + 锁 + 原子替换；多副本/高可用不在范围。故障演练使用
   `chmod 0500` 模拟写盘失败，与磁盘满/`ENOSPC` 在代码路径上同为 `OSError`
   （pytest 用 `FlakyWriteStore` 同时覆盖了一次性与持续故障）。
4. 未创建 git commit（用户未要求）；本轮新增/修改均在工作区：修改
   `app/store.py`、`app/main.py`、`app/models.py`、`README.md`、
   `REPORT.md`，新增 `tests/test_captures_atomicity.py`、
   `scripts/verify_capture_atomicity.py`。

