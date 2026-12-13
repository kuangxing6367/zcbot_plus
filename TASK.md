# 路线图与约定

本文件是 zcbot_plus 的长期约定与阶段路线。设计细节见 [docs/架构.md](docs/架构.md)。

## 身份与边界

- 本仓库是 zcbot 的多进程运行时，独立仓库、独立发布、独立版本号。
- 单进程版 zcbot 保持原样，一行不改，本仓库不复用其运行时代码。
- 以 zcbot 本来的功能为基线（命令、事件、插件、后台、权限、数据库、协议适配），在此之上把单进程运行时改造成 1 Core + N Worker 的多进程运行时。功能连续性优先，架构可以大改。

## 版本策略

在明确宣布稳定之前只发 alpha 版本。

- 当前基线 `0.1.0-alpha.0`（见 `VERSION`）。
- 允许 `0.1.0-alpha.N`，按补丁号递增；需要新特性时用 `0.1.N-alpha.0`。
- 不打 beta、RC、正式版标签，不发布非 alpha 的 Release。

## 阶段与验收

### 阶段一 · 骨架

Core 持真实数据库、协议、后台、注册表、监督器；Worker 执行插件，全部跨进程能力经 SDK 代理。

验收：能收发一条消息；kill Worker 后 Core 自动拉起，接入不中断。

### 阶段二 · 隔离

N Worker、插件到 Worker 的分组与分片、命令注册表聚合、崩溃隔离。

验收：kill 一个 Worker，其它插件继续工作，被杀插件的注册项消失。

### 阶段三 · 生产化

背压、逐 Worker 可观测、单 Worker 热替换、熔断。

验收：压测下慢 Worker 不拖垮 Core；可不停机替换单个 Worker。

## 从第一天就要设计对的事

1. 同步与异步触发必须同语义，短路型 handler 返回假要真短路。
2. Guard 类 handler 抛异常按 fail-closed 处理，不静默放行事件。
3. 不向插件暴露全局框架引用，宿主级接口走显式、带权限的 API。
4. 数据库 `close()` 不得关闭共享连接池；关池只能走停机路径。
5. 短命线程的数据库连接必须在运行期回收，不能等到停机。

## 明确不做

- 跨机分布式集群、Core 多实例；
- 安全沙箱（进程隔离不等于安全边界）；
- 改动单进程版 zcbot 仓库；
- 在宣布稳定前发布非 alpha 版本。

## 进度记录

- 2026-11-26：建立仓库骨架、版本基线 `0.1.0-alpha.0`，架构文档入库。
- 2026-11-26：完成最小 IPC 信封 `zcbot_plus/ipc/envelope.py`。验收：`19 passed`。
- 2026-12-12：完成插件 SDK `zcbot_plus/sdk/`（三态回执、事件身份与去重、清单、Context）。验收：`45 passed`。
- 2026-12-12：完成可靠 UDP 注入通道 `zcbot_plus/ipc/datagram.py`（seq、待确认表、重传、幂等 nonce）。验收：`50 passed`。
- 2026-12-12：完成事件分发 `zcbot_plus/core/dispatcher.py`（串行链、三重终止、fail-closed）。验收：`60 passed`。
- 2026-12-12：完成日志第一闸 `zcbot_plus/provider/sampler.py`（分级采样）。验收：`76 passed`。
- 2026-12-12：完成日志第二闸 `zcbot_plus/provider/spool.py`（有界队列与 spool 兜底）。验收：`89 passed`。
- 2026-12-12：完成日志第三闸 `zcbot_plus/provider/batch.py` + `watermark.py`（攒批写与磁盘水位线）。验收：`116 passed`。
- 2026-12-12：完成黑匣子 `zcbot_plus/provider/blackbox.py`（只记关键跃迁）。验收：`127 passed`。
