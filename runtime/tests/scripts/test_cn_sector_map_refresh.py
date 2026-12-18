from __future__ import annotations

import json

import pytest

import scripts.cn_sector_map_refresh as refresh


def test_fetch_all_pages_until_total_and_keeps_last_row(monkeypatch):
    page1 = [{"SECURITY_CODE": f"6000{index:02d}", "EM2016": "食品饮料-饮料-白酒"} for index in range(100)]
    page1[0] = {"SECURITY_CODE": "600519", "EM2016": "食品饮料-饮料-白酒"}
    page2 = [{"SECURITY_CODE": f"9200{index:02d}", "EM2016": "医药生物-医疗器械-医疗设备"} for index in range(50)]
    pages = {1: (page1, 150), 2: (page2, 150)}

    monkeypatch.setattr(refresh, "fetch_page", lambda page: pages[page])
    monkeypatch.setattr(refresh, "PAGE_SLEEP", 0)
    monkeypatch.setattr(refresh, "PAGE_SIZE", 100)

    sectors, total = refresh.fetch_all()

    assert total == 150
    assert len(sectors) == 150
    assert sectors["600519"] == "饮料"
    assert sectors["920000"] == "医疗器械"


def test_industry_of_prefers_level_two_then_falls_back():
    assert refresh.industry_of({"EM2016": "食品饮料-饮料-白酒"}) == "饮料"
    assert refresh.industry_of({"EM2016": "银行"}) == "银行"
    assert refresh.industry_of({"EM2016": "", "INDUSTRYCSRC1": "制造业-酒、饮料和精制茶制造业"}) == "制造业"
    assert refresh.industry_of({}) == ""


def test_validate_rejects_half_finished_snapshots():
    with pytest.raises(SystemExit, match="低于下限"):
        refresh.validate({"600519": "白酒Ⅱ"}, total=0)

    good = {f"60000{index}": f"行业{index % 45}" for index in range(4500)}
    refresh.validate(good, total=5000)

    with pytest.raises(SystemExit, match="行业"):
        refresh.validate({f"60000{index}": "单一行业" for index in range(4500)}, total=4500)


def test_payload_records_metadata(tmp_path):
    sectors = {"600519": "白酒Ⅱ", "000001": "银行"}
    payload = refresh.build_payload(sectors)

    assert payload["count"] == 2
    assert payload["industries"] == 2
    assert payload["source"].startswith("eastmoney")
    path = tmp_path / "cn_sector_map.json"
    path.write_text(json.dumps(payload), encoding="utf-8")
    assert json.loads(path.read_text(encoding="utf-8"))["sectors"] == sectors
