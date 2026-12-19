from __future__ import annotations

import pytest

import integrations.market_tags as tags
from integrations.market_tags import (
    TAG_CONCEPT,
    TAG_INDEX_FUND,
    TAG_INDUSTRY_SW,
    TAG_OTHER,
    TAG_REGION,
    TAG_STYLE,
)
from scripts import cn_tag_sync as sync


@pytest.mark.parametrize(
    ("name", "board_type", "precise", "expected"),
    [
        ("白酒Ⅱ", "行业", False, TAG_INDUSTRY_SW),
        ("贵州板块", "板块", False, TAG_REGION),
        ("白酒", "", True, TAG_CONCEPT),
        ("沪股通", "", False, TAG_INDEX_FUND),
        ("机构重仓", "", False, TAG_INDEX_FUND),
        ("上证50_", "", False, TAG_INDEX_FUND),
        ("大盘股", "", False, TAG_STYLE),
        ("消费风格", "", False, TAG_STYLE),
        ("行业龙头", "", False, TAG_STYLE),
        ("昨日涨停", "", False, TAG_OTHER),
        ("2026中报预增", "", False, TAG_OTHER),
    ],
)
def test_classify_tag(name, board_type, precise, expected):
    assert tags.classify_tag(name, board_type, precise) == expected


def test_industry_from_em2016_takes_the_second_level():
    assert tags.industry_from_em2016("食品饮料-饮料-白酒") == "饮料"
    assert tags.industry_from_em2016("银行") == "银行"
    assert tags.industry_from_em2016(None) == ""


def test_industry_rows_skip_non_cn_codes_and_empty_industries():
    dataset = sync.DATASETS[0]
    rows = [
        {"SECURITY_CODE": "600519", "EM2016": "食品饮料-饮料-白酒"},
        {"SECURITY_CODE": "00700", "EM2016": "信息技术-软件服务"},
        {"SECURITY_CODE": "600520", "EM2016": ""},
    ]
    out = sync.industry_rows(dataset, rows)

    assert out == [("cn", "600519", "饮料", "industry", dataset.source, False)]


def test_board_rows_mark_precision_and_type():
    dataset = sync.DATASETS[1]
    rows = [
        {"SECURITY_CODE": "600519", "BOARD_NAME": "白酒", "BOARD_TYPE": "", "IS_PRECISE": "1"},
        {"SECURITY_CODE": "600519", "BOARD_NAME": "大盘股", "BOARD_TYPE": "", "IS_PRECISE": "0"},
        {"SECURITY_CODE": "600519", "BOARD_NAME": "食品饮料", "BOARD_TYPE": "行业", "IS_PRECISE": "0"},
    ]
    out = {row[2]: (row[3], row[5]) for row in sync.board_rows(dataset, rows)}

    assert out == {"白酒": (TAG_CONCEPT, True), "大盘股": (TAG_STYLE, False), "食品饮料": (TAG_INDUSTRY_SW, False)}


def test_resolve_dsn_prefers_pg_dsn(monkeypatch):
    monkeypatch.setenv("PG_DSN", "host=example dbname=wcykoff1")
    monkeypatch.setenv("WYCKOFF_MARKET_DSN", "host=other")
    assert tags.resolve_dsn() == "host=example dbname=wcykoff1"


def test_resolve_dsn_builds_from_pg_fields(monkeypatch):
    monkeypatch.delenv("PG_DSN", raising=False)
    monkeypatch.setenv("PG_HOST", "127.0.0.1")
    monkeypatch.setenv("PG_PORT", "5432")
    monkeypatch.setenv("PG_DATABASE", "wcykoff1")
    monkeypatch.setenv("PG_USER", "wcykoff1")
    monkeypatch.setenv("PG_PASSWORD", "secret")

    assert tags.resolve_dsn() == (
        "host=127.0.0.1 port=5432 dbname=wcykoff1 user=wcykoff1 password=secret sslmode=disable"
    )


def test_resolve_dsn_reports_missing_configuration(monkeypatch):
    for name in ("PG_DSN", "PG_HOST", "WYCKOFF_MARKET_DSN"):
        monkeypatch.delenv(name, raising=False)

    with pytest.raises(RuntimeError, match="未配置"):
        tags.resolve_dsn()


def test_current_period_is_year_month():
    assert len(sync.current_period()) == 6
    assert sync.current_period().isdigit()
