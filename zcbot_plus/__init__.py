"""zcbot_plus：Core + N Worker 的多进程运行时（alpha）。

插件级故障隔离：插件跑在独立 Worker 进程，崩溃不拖垮 Core 与协议接入。
本包为阶段一骨架，已落地 SDK、可靠 UDP 注入通道、事件分发、日志背压与黑匣子。
"""

__version__ = "0.1.0-alpha.0"
