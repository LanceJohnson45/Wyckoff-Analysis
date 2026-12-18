"""日更检查 PG 数据盘余量。历史回填还须在每个批次前检查。"""

import argparse
import logging
import os

from integrations.postgres_base import fetch_one, psycopg
from scripts.market_data_notification import DataNotice, send_notice

GIB = 1024**3
WARN_BYTES = 8 * GIB
STOP_BYTES = 5 * GIB
MAX_AGE = 180
DATABASE_ERRORS = (OSError, ValueError, RuntimeError) + (
    (psycopg.Error,) if psycopg else ()
)
STATUS = """
SELECT free_bytes, extract(epoch FROM clock_timestamp() - sampled_at) AS age
FROM public.market_disk_status WHERE singleton
"""
logger = logging.getLogger(__name__)


class DiskGuard:
    def __init__(self) -> None:
        self.notified = set()

    def check(self, *, backfill: bool, read_only: bool = False) -> None:
        try:
            sample = fetch_one(STATUS)
        except DATABASE_ERRORS as exc:
            # 数据库异常可能携带连接信息，飞书和公开日志仅保留类型。
            logger.error("磁盘监控查询失败 %s", type(exc).__name__)
            sample = None
        if not sample or not 0 <= sample["age"] <= MAX_AGE:
            level = "失联"
            message = "采样缺失或超过 3 分钟，请检查主机采样服务与数据库连接。"
        else:
            free = sample["free_bytes"]
            logger.info(
                "行情数据盘可用 %.2f GiB，样本年龄 %.0f 秒", free / GIB, sample["age"]
            )
            if free >= WARN_BYTES:
                self.notified.clear()
                return
            level = "紧急" if free < STOP_BYTES else "预警"
            message = f"行情库所在磁盘剩余 {free / GIB:.2f} GiB，请清理空间。"
        if read_only:
            raise RuntimeError(message)
        stop = backfill and level != "预警"
        if stop:
            message += " 历史回填已停止，恢复后可按原窗口重新运行。"
        if level not in self.notified:
            logger.warning("行情磁盘%s · %s", level, message)
            try:
                send_notice(
                    os.environ["FEISHU_WEBHOOK_URL"],
                    DataNotice(f"行情磁盘{level}", message),
                )
            except (OSError, KeyError, ValueError, RuntimeError, AttributeError) as exc:
                logger.error("飞书磁盘告警发送失败 %s", type(exc).__name__)
                raise RuntimeError("无法发送磁盘告警") from None
            else:
                self.notified.add(level)
        if stop:
            raise RuntimeError(message)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--read-only", action="store_true")
    DiskGuard().check(backfill=False, read_only=parser.parse_args().read_only)
