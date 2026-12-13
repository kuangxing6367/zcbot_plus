# opencode 续跑简报（每次先读这个）

## 硬约束（不可违反）

1. 这是**新仓库** zcbot-mp，zcbot 原仓库保持单进程且一行不改。
2. 基线是 **zcbot 本来的功能**，在此之上做修改与架构魔改，不是另写一套无关框架。
3. **用户明确要求之前只能打 alpha 版本**：当前 `0.1.0-alpha.0`；禁止 beta / RC / 正式版 / 1.0，
   禁止打非 alpha 的 tag 或 Release。不得自行判断可以升级。
4. 不改 `TASK.md` 的版本策略与阶段验收标准。
5. 阶段一还没完成前，不要跨阶段动手。本轮只做下面「本轮任务」这一小步。

## 续跑顺序（每次照做）

1. 读 `TASK.md`（身份、边界、版本、阶段验收、继承的坑）。
2. 读 `docs/阶段一设计决议.md`（草图固化：三通道、事件主链、幂等注入、日志背压、黑匣子）。
3. 读下面的「已有接口事实」，按真实签名接入，不要重造。
4. 读要改的源码——**只读小摘录（约 120 行）**，不要整文件 read 大文件，容易卡。

## 已有接口事实（已实现并测试通过，直接接入）

- `zcbot_mp/ipc/envelope.py::Envelope`：`t/id/method/params/result/error/worker_id/route_key/request_id/seq/msg_type`，
  `to_dict/to_json/from_dict/from_json/with_next_seq`。
- `zcbot_mp/ipc/datagram.py::DatagramChannel`：`bind(port)`、`send(envelope, nonce, target) -> seq`、
  `receive(timeout) -> (Envelope, nonce, sender) | None`、`acknowledge(nonce, ReceiptRecord)`、
  `flush(target) -> int`、`pending_count`、`address`。重传幂等由内部 `NonceTable` 承担。
- `zcbot_mp/sdk/receipt.py::Receipt`：`CONTINUE/SHORT_CIRCUIT/REDISPATCH`，`coerce(value)` 归一 handler 返回值。
- `zcbot_mp/sdk/event.py`：`Event(event_id, round, kind, payload)`、`RedispatchKey`、
  `RedispatchGuard(max_round=3)` 的 `allow(event, plugin_id)/is_replay/exceeds_round`。
- `zcbot_mp/sdk/manifest.py::PluginManifest`、`zcbot_mp/sdk/context.py::Context`
  （`on(kind)` 注册、`handlers_of(kind)` 取回、`command`、`log`、`Context.redispatch`）。
- `zcbot_mp/core/dispatcher.py::EventDispatcher`：`register(kind, plugin_id, handler)`、
  `register_context(ctx, kinds)`、`dispatch(Event | Envelope, *, kind, event_id, round) -> DispatchOutcome`；
  `event_from_envelope(envelope, *, kind, event_id, round)`、`DispatchOutcome(events, redispatched)`。
- `zcbot_mp/provider/sampler.py::LogSampler`：`accept(record) -> bool`、`stats()`（seen/accepted/dropped_sample）、
  `window_stats()`、`rate`；保护级默认 `{"ERROR","WARN","AUDIT"}` 恒放行且不占预算。采样判定确定性、时钟可注入。
- `Context.log(level, message, **fields)` 的合法 level 为 `DEBUG/INFO/WARN/ERROR`（见 context.py）；
  采样器的保护级需覆盖 `ERROR/WARN`，并为 `AUDIT` 预留（SDK 暂无该级，但采样器参数要能配）。
- `zcbot_mp/provider/spool.py::BoundedLogQueue`：`push(record)->bool`、`pop()->dict|None`、
  `drain_spool()->Iterator[dict]`（spool 优先、游标去重）、`ack_spool(n)`、`clear_spool()`；
  `stats()`（size/spooled/dropped_full/spool_errors/pending_spool）。capacity 硬上限，保护级满时溢写 JSONL spool。
- `zcbot_mp/provider/batch.py::BatchWriter`：`feed(record)->None`、`tick(now=None)->int`、`flush()->int`、
  `stats()/pending/written/batches/max_batch_seen`。攒够 batch_size 或到 flush_interval 整批交 sink 一次写。
- `zcbot_mp/provider/watermark.py::DiskWatermark`：`level()`（normal/low/critical）、`budget_scale()`（1/0.5/0）、
  `allow_noncritical()`（critical 为 False）。注入 free_bytes_fn，capacity<=0 按 critical 不除零。
- 现有测试：`tests/test_envelope.py`、`tests/test_sdk.py`、`tests/test_datagram.py`、`tests/test_dispatcher.py`、
  `tests/test_sampler.py`、`tests/test_spool.py`、`tests/test_batch.py`、`tests/test_watermark.py`，全量 `116 passed`。
- **环境注意**：本机 pytest 收尾清理旧临时目录会被安全策略拦截，导致裸 `python -m pytest tests -q` 退出码 1
  而实际测试全过。验收时用 `PYTEST_DEBUG_TEMPROOT` 指向一个全新空目录再跑（PowerShell 示例）：
  `$root = Join-Path $env:TEMP ("pytest-root-" + [guid]::NewGuid().ToString('N')); New-Item -ItemType Directory -Path $root | Out-Null; $env:PYTEST_DEBUG_TEMPROOT = $root; python -m pytest tests -q`
  这是环境问题，不许为此改测试或仓库配置。

## 本轮任务（只做这一小步：黑匣子 Provider）

实现决议第 6 节**黑匣子**——这是阶段一设计决议的最后一块 Provider。
定位：黑匣子是**低频、可靠、只记关键跃迁**的回溯流，与高频有损的日志流分开。
之前用户提过"黑匣子每次记录开销高"，所以设计原则是**绝不逐事件写**，只在身份跃迁点落一条。

1. 新建 `zcbot_mp/provider/blackbox.py`（可在 `provider/__init__.py` 导出）：
   - 跃迁类型用字符串枚举（如 `Transition(str, Enum)`），至少覆盖决议第 6 节点名的六类：
     `ENTER`（进入）、`SHORT_CIRCUIT`、`REDISPATCH`、`CRASH`、`RESTART`、`CIRCUIT_BREAK`（熔断）。
     允许未来扩展，不限制死。
   - 黑匣子类（如 `BlackBox`），构造参数：`sink`（真正落盘的可调用对象，注入以便测试，
     签名 `Callable[[dict], None]`）、可选 `clock: Callable[[], float]`（默认 `time.monotonic`）、
     可选 `max_entries`（有界环形缓冲上限，默认 0 表示不限；设为正数后超出只保留最近 N 条并计入丢弃指标）。
     只依赖标准库，不碰 socket / 文件 / 网络 / 数据库；落盘由注入的 sink 决定。
   - 记录方法 `record(kind: str, event_id: str, round: int, plugin_id: str, transition: Transition,
     detail: dict | None = None) -> None`：
     * 每条记录含固定字段：`seq`（单调递增，从 1 起）、`ts`（注入时钟）、`kind`、`event_id`、`round`、
       `plugin_id`、`transition`（字符串值）、`detail`（摘要，禁止塞大对象/正文，调用方负责）。
     * **开销恒定**：不查采样预算、不做字符串解析、不做内容路由；一条跃迁只调 sink 一次。
     * **不进采样、不受 budget 约束**：这是与日志流的硬隔离，黑匣子不能因为日志洪泛而丢跃迁。
   - 读取：`records()` 返回已记录条的只读快照（tuple 或 list 副本，外部改不动内部）。
   - 指标 `stats()`：至少 `entries`（累计记录数）、`seq`（当前序号）、`dropped_overflow`（环形溢出丢弃数）。
   - **可靠语义**：每条关键跃迁恰好落一条、顺序单调；sink 抛异常要计入 `sink_errors` 并且不静默吞掉
     （计数可见即可，不要求重试队列——本轮不做补发）。
2. 与现有组件联合（不改动已验收文件，只读调用）：
   - 与 `EventDispatcher` 联合：dispatch 走到串行链时记 `ENTER`，handler 返回 `SHORT_CIRCUIT` 记一条、
     返回 `REDISPATCH` 且 guard 放行记一条；证明黑匣子记的是"跃迁"而非"每个 handler"。
   - 与 `LogSampler` 联合：洪泛普通级日志把采样器预算打满，黑匣子的记录条数不受影响（不进采样）。
3. 新建 `tests/test_blackbox.py`：真跑用例，覆盖
   - 六类跃迁都能记、字段齐全、seq 从 1 单调递增、transition 为字符串值；
   - `records()` 返回副本，外部修改不影响内部；
   - 环形缓冲 max_entries 生效、超出计入 dropped_overflow、entries 仍累计真实总数；
   - sink 抛异常计入 sink_errors 且不静默（记录仍进入 records，计数可见）；
   - detail 只存摘要（测试塞一个小 dict 断言原样保存，不塞正文）；
   - 与 EventDispatcher 联合：一次 ENTER + 一次 SHORT_CIRCUIT / REDISPATCH，条数精确断言；
   - 与 LogSampler 联合：洪泛日志后黑匣子记录数不变；
   - pytest 用例不许 skip、不许空转断言，不写真实文件。

## 禁止

- 不读 zcbot 原仓库源码；设计依据以 `docs/阶段一设计决议.md` 为准。
- 不引入第三方依赖，不做跨机网络，不碰数据库，不创建 tag / Release。
- 不改 `TASK.md` 正文、`VERSION`、`README.md`、`docs/阶段一设计决议.md`；
  **唯一例外**：完成后在 `TASK.md` 的「进度记录」追加一行。
- 不改已验收文件（`sampler.py` / `spool.py` / `batch.py` / `watermark.py` / `dispatcher.py` / `datagram.py` /
  `envelope.py` / `sdk/*`）；联合用例里只读调用即可。
- 不做补发队列 / 真实文件落盘 / Logger 进程串联——那是后续小步。本轮只交付决议第 6 节黑匣子记账层。

## 验收（必须真跑，缺一不可）

```bash
cd C:/zc-repos/zcbot-mp
python -m pytest tests -q
python -m ruff check --isolated --select F821 .
python -m ruff check --select UP009,I001,UP032,F541,PIE790,RET501,PLR1711,RUF022,FURB167,UP006,UP045,RUF100 .
```

pytest 必须用 `PYTEST_DEBUG_TEMPROOT` 指向全新空目录（见「已有接口事实」末尾示例）。
三条都要真跑通过，测试全绿、ruff 双门禁无输出。不许只跑新增文件，要跑全量 `tests`。

## 完成后

在 `TASK.md`「进度记录」追加一行（日期 / 做了什么 / 验收结果 / 当前版本），然后回答一句 Done，并写明最终 `pytest passed` 数。
