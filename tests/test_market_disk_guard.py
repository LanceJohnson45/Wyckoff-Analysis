from unittest.mock import Mock

import pytest

from scripts import market_disk_guard as disk
from scripts import us_yfinance_backfill as us


@pytest.fixture
def notices(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    messages = []
    monkeypatch.setenv("FEISHU_WEBHOOK_URL", "offline")
    monkeypatch.setattr(
        disk, "send_notice", lambda url, notice: messages.append(notice.title)
    )
    return messages


def test_boundary_disk_levels(
    monkeypatch: pytest.MonkeyPatch, notices: list[str]
) -> None:
    """【边界值】恰好 5 GiB 只提醒，升级和恢复后的新事件分别提醒。"""
    guard = disk.DiskGuard()
    sample = {"free_bytes": disk.WARN_BYTES, "age": 180}
    monkeypatch.setattr(disk, "fetch_one", lambda query: sample)
    guard.check(backfill=True)
    for value in (
        disk.STOP_BYTES,
        disk.STOP_BYTES,
        disk.WARN_BYTES,
        disk.WARN_BYTES - 1,
    ):
        sample["free_bytes"] = value
        guard.check(backfill=True)
    sample["free_bytes"] = disk.STOP_BYTES - 1
    with pytest.raises(RuntimeError, match="回填已停止"):
        guard.check(backfill=True)
    assert notices == ["行情磁盘预警", "行情磁盘预警", "行情磁盘紧急"]


@pytest.mark.parametrize(
    "sample", [None, {"age": 181}, {"age": -1}, TimeoutError("sensitive")]
)
def test_error_telemetry(
    monkeypatch: pytest.MonkeyPatch, notices: list[str], sample, caplog
) -> None:
    """【异常值】日更可继续，过期或失联不能启动回填。"""
    monkeypatch.setattr(disk, "fetch_one", Mock(side_effect=[sample, sample]))
    guard = disk.DiskGuard()
    guard.check(backfill=False)
    with pytest.raises(RuntimeError, match="回填已停止"):
        guard.check(backfill=True)
    assert notices == ["行情磁盘失联"]
    assert "sensitive" not in caplog.text


def test_read_only_never_notifies(monkeypatch, notices):
    monkeypatch.setattr(disk, "fetch_one", lambda query: None)
    with pytest.raises(RuntimeError, match="采样缺失"):
        disk.DiskGuard().check(backfill=False, read_only=True)
    assert not notices


def test_notification_failure_is_redacted(monkeypatch, caplog):
    monkeypatch.setenv("FEISHU_WEBHOOK_URL", "offline")
    monkeypatch.setattr(
        disk, "fetch_one", lambda query: {"free_bytes": 6 * disk.GIB, "age": 0}
    )
    monkeypatch.setattr(disk, "send_notice", Mock(side_effect=OSError("sensitive")))
    with pytest.raises(RuntimeError, match="无法发送磁盘告警") as error:
        disk.DiskGuard().check(backfill=True)
    assert "sensitive" not in str(error.value) + caplog.text


@pytest.mark.parametrize("batch", [1, 2])
def test_error_pause_before_download(
    monkeypatch: pytest.MonkeyPatch, notices: list[str], batch: int
) -> None:
    """【异常值】预检后余量骤降，两种下载入口均在发请求之前退出。"""
    monkeypatch.setenv("MARKET_DISK_GUARD", "1")
    samples = [{"free_bytes": gib * disk.GIB, "age": 1} for gib in (12, 4)]
    monkeypatch.setattr(disk, "fetch_one", Mock(side_effect=samples))
    monkeypatch.setattr(
        us,
        "_iter_backfill_task_batches",
        lambda *a, **k: [([{"symbol": "AAPL"}], 1, 0, 1)],
    )
    for name in ("_download_batch", "backfill_symbol"):
        monkeypatch.setattr(us, name, lambda *a, **k: pytest.fail("未拦截行情请求"))
    args = us.build_parser().parse_args(
        [
            "--symbols",
            "AAPL",
            "--start-date",
            "2026-11-05",
            "--end-date",
            "2026-11-06",
            "--batch-size",
            str(batch),
        ]
    )
    with pytest.raises(RuntimeError, match="回填已停止"):
        us.run_backfill(args)
    assert notices == ["行情磁盘紧急"]
