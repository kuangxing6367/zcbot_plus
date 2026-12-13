# zcbot_plus

zcbot 的多进程运行时。单进程版 zcbot 保持原样，本仓库独立演进。

目标只有一句：把「一个插件能把整个进程拖垮」变成「一个 Worker 崩了只影响它承载的插件，Core 自动隔离或重启，协议接入与后台不中断」。

## 现状

阶段一骨架，alpha。已落地的是一套可独立验证的核心构件，全部有测试覆盖：

- 插件 SDK：三态回执（继续 / 短路 / 重分发）、事件身份与去重、声明式清单、受约束的 `Context`；
- 可靠 UDP 注入通道：seq + 待确认表 + 重传 + 幂等 nonce 表，重传包不重复执行事件；
- 事件分发：按 kind 的串行 handler 链、三重终止条件、异常 fail-closed；
- 日志背压三闸：分级采样、有界队列加 spool 兜底、攒批写加磁盘水位线；
- 黑匣子：只记关键跃迁，恒定开销，不进采样。

尚未落地：Core 进程与 Worker 进程的真实宿主、监督器自动拉起、协议适配器、数据库代理。这些属于阶段一后续。

## 设计

完整架构见 [docs/架构.md](docs/架构.md)。要点：

- Core 持有唯一数据库写连接、路由表、注册表与监督器，不加载任何插件代码；
- Worker 执行插件，全部跨进程能力经 SDK 的 `Context`，看不到宿主引用；
- 三条通道各管一段：平台接入走 WS/TCP，事件注入走可靠 UDP，日志与黑匣子走分级背压通道；
- 取消与超时、重分发、幂等注入都在 Core 侧集中解决，插件侧只关心回执三态。

## 目录

```
zcbot_plus/
  ipc/        信封与可靠 UDP 通道
  sdk/        插件 SDK：回执、事件、清单、Context
  core/       事件分发器
  provider/   日志采样、有界队列、攒批写、水位线、黑匣子
tests/        全量测试
docs/         架构文档
```

## 运行测试

需要 Python 3.9 及以上，测试只依赖 pytest。

```bash
pip install pytest
python -m pytest tests -q
```

代码检查：

```bash
ruff check --isolated --select F821 .
ruff check --select UP009,I001,UP032,F541,PIE790,RET501,PLR1711,RUF022,FURB167,UP006,UP045,RUF100 .
```

## 版本

当前 `0.1.0-alpha.0`。在明确宣布稳定之前只发 alpha 版本，不打正式版标签。

## 许可

GNU General Public License v3.0，见 [LICENSE](LICENSE)。
