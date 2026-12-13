"""Provider 侧能力：限流、采样与落盘/背压。

提供日志分级采样器、有界队列 + spool 兜底、攒批写与磁盘水位线，
以及只记关键跃迁的黑匣子；不涉及 socket 或网络。
"""

from zcbot_plus.provider.batch import BatchWriter
from zcbot_plus.provider.blackbox import BlackBox, Transition
from zcbot_plus.provider.sampler import LogSampler
from zcbot_plus.provider.spool import BoundedLogQueue
from zcbot_plus.provider.watermark import DiskWatermark

__all__ = [
    "BatchWriter",
    "BlackBox",
    "BoundedLogQueue",
    "DiskWatermark",
    "LogSampler",
    "Transition",
]
