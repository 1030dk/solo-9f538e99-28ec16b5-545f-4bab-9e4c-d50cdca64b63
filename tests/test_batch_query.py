"""分批读取、临时盘 spill、全局排序与清理/失败语义。

覆盖本次优化的核心要求：
- 底表按可配置行数分批读，批大小同时约束组装内存；
- 明细经请求专属临时目录 spill + k 路归并，仍按 alarm_id 全局排序；
- 原有 JSON 字段与行组裁剪/读盘记账保持不变，并新增分批记账；
- 末组（最后一个所需行组）读失败 -> 整次 500，临时文件清理干净；
- 暂存目录不可用 -> 整次 500；
- 跨行组大查询结果与期望完全一致。
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient

from app import storage as storage_mod
from app.main import app
from app.storage import VersionStore, write_base_table

BASE_TIME = datetime(2026, 12, 1, 9, 0, tzinfo=timezone.utc)


def _t(minutes: int) -> datetime:
    return BASE_TIME + timedelta(minutes=minutes)


def _idc_rows(idc: str, prefix: str, n: int) -> list[dict]:
    return [
        {
            "alarm_id": f"{prefix}-{i:06d}",
            "idc": idc,
            "level": (i % 3) + 1,
            "occurred_at": _t(i),
        }
        for i in range(n)
    ]


# ---------- 小库：分批参数与记账 ----------

def test_batch_rows_param_splits_batches_and_keeps_results(client):
    """batch_rows=1 时每个底表行切多批；结果与默认批次完全一致且全局有序。"""
    for idc in ("BJ-A", "SH-B", "GZ-C"):
        default = client.get(f"/alarms/by-idc/{idc}").json()
        tiny = client.get(f"/alarms/by-idc/{idc}?batch_rows=1").json()

        assert tiny["version"] == default["version"]
        assert [a["alarm_id"] for a in tiny["alarms"]] == [
            a["alarm_id"] for a in default["alarms"]
        ]
        # 原字段逐行保留（含类型经 JSON 往返后的等价性）
        assert tiny["count"] == default["count"]
        assert tiny["alarms"] == default["alarms"]
        ids = [a["alarm_id"] for a in tiny["alarms"]]
        assert ids == sorted(ids)

        rep = tiny["read_report"]
        assert rep["batch_rows"] == 1
        assert rep["spill_enabled"] is True
        assert rep["external_sort_key"] == "alarm_id"
        assert rep["temp_files_cleaned"] is True
        # batch_rows=1：每个批次一行，批次数 == 实际读取行组的行数总和
        read_rows = sum(r["rows"] for r in rep["body_read_row_groups"])
        assert rep["batches_read"] == read_rows
        assert rep["spill_rows"] == tiny["count"]
        assert rep["spill_runs"] >= 1 if tiny["count"] else True
        # 原有记账字段语义不变
        assert [r["row_group"] for r in rep["body_read_row_groups"]] == [
            r["row_group"] for r in default["read_report"]["body_read_row_groups"]
        ]
        assert [r["row_group"] for r in rep["stats_pruned_row_groups"]] == [
            r["row_group"] for r in default["read_report"]["stats_pruned_row_groups"]
        ]


def test_default_batch_config_reported(client):
    """不带参数时使用环境/配置默认批大小；批次数与按批大小切分的理论值一致。"""
    import math

    body = client.get("/alarms/by-idc/SH-B").json()
    rep = body["read_report"]
    configured = storage_mod.settings.query_batch_rows
    assert rep["batch_rows"] == configured
    # SH-B 读行组 0(4 行) 与 2(4 行)；每个行组按 ceil(rows / batch_rows) 切批
    expected_batches = sum(math.ceil(4 / configured) for _ in (0, 2))
    assert rep["batches_read"] == expected_batches
    assert [b["row_group"] for b in rep["row_group_batches"]] == [0, 2]
    assert [b["batches"] for b in rep["row_group_batches"]] == [
        math.ceil(4 / configured), math.ceil(4 / configured)
    ]


def test_batch_size_alias_accepted(client):
    """batch_size / read_batch_rows 都是 batch_rows 的兼容别名。"""
    for param in ("batch_size", "read_batch_rows"):
        r = client.get(f"/alarms/by-idc/GZ-C?{param}=2")
        assert r.status_code == 200, r.text
        assert r.json()["read_report"]["batch_rows"] == 2
        # GZ-C 行组 3 行，batch=2 -> 2 批
        assert r.json()["read_report"]["batches_read"] == 2


def test_env_batch_alias_and_validation(monkeypatch):
    """环境变量候选名按优先级解析，非法值抛 ValueError。"""
    from app.config import _env_int

    monkeypatch.delenv("QUERY_BATCH_ROWS", raising=False)
    monkeypatch.delenv("QUERY_READ_BATCH_ROWS", raising=False)
    monkeypatch.setenv("BATCH_ROWS", "77")
    assert _env_int("QUERY_BATCH_ROWS", "READ_BATCH_ROWS", "BATCH_ROWS", default=2000) == 77

    monkeypatch.setenv("QUERY_BATCH_ROWS", "3")
    assert _env_int("QUERY_BATCH_ROWS", "BATCH_ROWS", default=2000) == 3

    monkeypatch.setenv("QUERY_BATCH_ROWS", "not-an-int")
    with pytest.raises(ValueError):
        _env_int("QUERY_BATCH_ROWS", default=2000)

    monkeypatch.setenv("QUERY_BATCH_ROWS", "0")
    with pytest.raises(ValueError):
        _env_int("QUERY_BATCH_ROWS", default=2000)


def test_invalid_batch_rows_rejected(client):
    assert client.get("/alarms/by-idc/GZ-C?batch_rows=0").status_code == 422
    assert client.get("/alarms/by-idc/GZ-C?batch_rows=abc").status_code == 422


# ---------- 临时目录生命周期 ----------

def test_request_temp_dir_cleaned_after_success(client, tmp_path):
    spill_root = tmp_path / "spill"
    storage_mod.store.reader.update_query_config(tmp_dir=str(spill_root))
    try:
        r = client.get("/alarms/by-idc/SH-B?batch_rows=1")
        assert r.status_code == 200, r.text
        assert r.json()["read_report"]["temp_files_cleaned"] is True
        # 请求专属子目录已整体删除，暂存根目录留空
        assert spill_root.is_dir()
        assert list(spill_root.iterdir()) == []
        assert list(tmp_path.rglob("idc-byidc-*")) == []
    finally:
        storage_mod.store.reader.reset_query_config()


def test_last_row_group_failure_500_and_temp_cleaned(client, tmp_path):
    """末组（SH-B 读取集合 [0,2] 的最后一个行组 2）读失败：整次 500 且清理。"""
    spill_root = tmp_path / "spill"
    storage_mod.store.reader.update_query_config(tmp_dir=str(spill_root))
    try:
        # 先用小批跑一次成功查询，确认暂存目录机制正常
        ok = client.get("/alarms/by-idc/SH-B?batch_rows=1")
        assert ok.status_code == 200, ok.text
        assert list(spill_root.iterdir()) == []

        assert client.post("/admin/faults/inject?row_groups=2").status_code == 200
        r = client.get("/alarms/by-idc/SH-B?batch_rows=1")
        assert r.status_code == 500
        assert "读取失败" in r.json()["detail"]
        # 失败路径也必须清理本次临时文件
        assert list(spill_root.iterdir()) == []
        assert list(tmp_path.rglob("idc-byidc-*")) == []

        client.delete("/admin/faults")
        recovered = client.get("/alarms/by-idc/SH-B?batch_rows=1")
        assert recovered.status_code == 200
        assert list(spill_root.iterdir()) == []
    finally:
        storage_mod.store.reader.clear_failures()
        storage_mod.store.reader.reset_query_config()


def test_spill_root_unusable_fails_whole_query(client, tmp_path):
    """暂存根路径是一个普通文件时，建目录失败 -> 整次 500（暂存失败语义）。"""
    blocker = tmp_path / "spill-blocker"
    blocker.write_text("i am a file, not a directory", encoding="utf-8")
    storage_mod.store.reader.update_query_config(tmp_dir=str(blocker))
    try:
        r = client.get("/alarms/by-idc/GZ-C")
        assert r.status_code == 500
        assert "暂存" in r.json()["detail"]
        assert list(tmp_path.rglob("idc-byidc-*")) == []
    finally:
        storage_mod.store.reader.reset_query_config()


def test_temp_dir_default_system_temp_also_cleaned(client, tmp_path, monkeypatch):
    """未配置 QUERY_TMP_DIR 时用系统临时目录；请求后不留 idc-byidc-* 目录。"""
    monkeypatch.setenv("TMPDIR", str(tmp_path))
    # 直接让 tempfile 以 TMPDIR 为根（tempfile 在首次使用时缓存 tempdir）
    import tempfile
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    storage_mod.store.reader.reset_query_config()
    try:
        r = client.get("/alarms/by-idc/BJ-A?batch_rows=2")
        assert r.status_code == 200, r.text
        leftovers = [p for p in tmp_path.glob("idc-byidc-*")]
        assert leftovers == []
    finally:
        storage_mod.store.reader.reset_query_config()


# ---------- 跨行组大查询 ----------

@pytest.fixture()
def big_store(tmp_path):
    """4 个机房行组、每组 4000 行；v1 把 A/B 各 300 条更正移入 IDC-CORE。"""
    root = str(tmp_path / "big-store")
    vs = VersionStore(root)
    vs.ensure_layout()
    n = 4000
    rows_by_idc = {
        "IDC-A": _idc_rows("IDC-A", "AA", n),
        "IDC-B": _idc_rows("IDC-B", "BB", n),
        "IDC-CORE": _idc_rows("IDC-CORE", "CC", n),
        "IDC-D": _idc_rows("IDC-D", "DD", n),
    }
    write_base_table(vs.base_path, rows_by_idc)

    corrections = []
    for i in range(300):
        corrections.append({
            "alarm_id": f"AA-{i:06d}",
            "new_idc": "IDC-CORE",
            "old_idc": "IDC-A",
            "event_seq": i + 1,
            "event_time": _t(i),
        })
        corrections.append({
            "alarm_id": f"BB-{i:06d}",
            "new_idc": "IDC-CORE",
            "old_idc": "IDC-B",
            "event_seq": i + 1,
            "event_time": _t(i),
        })
    withdrawals = [
        {"alarm_id": "CC-000000", "event_seq": 1, "event_time": _t(999)}
    ]
    vs.bootstrap_v1("v1", corrections, withdrawals)
    return vs


def test_large_cross_rowgroup_query_global_sort_and_report(big_store, tmp_path):
    """跨行组大查询：小批读取 + spill 归并，结果数量/顺序/记账全部正确。"""
    spill_root = tmp_path / "big-spill"
    storage_mod.store.root = big_store.root
    storage_mod.store.reader.clear_failures()
    storage_mod.store.reader.update_query_config(tmp_dir=str(spill_root))
    try:
        with TestClient(app) as c:
            r = c.get("/alarms/by-idc/IDC-CORE?batch_rows=128")
        assert r.status_code == 200, r.text
        body = r.json()

        # 行组按机房名字典序：IDC-A=0, IDC-B=1, IDC-CORE=2, IDC-D=3
        rep = body["read_report"]
        assert [g["row_group"] for g in rep["stats_matched_row_groups"]] == [2]
        assert [g["row_group"] for g in rep["extra_read_row_groups"]] == [0, 1]
        assert [g["row_group"] for g in rep["body_read_row_groups"]] == [0, 1, 2]
        assert [g["row_group"] for g in rep["stats_pruned_row_groups"]] == [3]

        ids = [a["alarm_id"] for a in body["alarms"]]
        expected = (
            [f"AA-{i:06d}" for i in range(300)]
            + [f"BB-{i:06d}" for i in range(300)]
            + [f"CC-{i:06d}" for i in range(1, 4000)]  # CC-000000 已撤警
        )
        assert ids == expected
        assert body["count"] == len(expected) == 4599
        assert ids == sorted(ids)

        # 分批确实把 4000 行的行组切成了多批（128/批 -> 每行组 32 批）
        assert rep["batch_rows"] == 128
        assert rep["batches_read"] == 96
        assert [(b["row_group"], b["batches"], b["rows"]) for b in rep["row_group_batches"]] == [
            (0, 32, 4000), (1, 32, 4000), (2, 32, 4000)
        ]
        # 每个非空批次至少一个 run；spill 行数与最终条数一致
        assert rep["spill_rows"] == 4599
        assert rep["spill_runs"] >= 3
        assert rep["spill_bytes"] > 0
        assert rep["temp_files_cleaned"] is True
        assert list(spill_root.iterdir()) == []

        # 抽查明细字段（含跨机房更正后的有效机房与来源行组）
        moved_a = next(a for a in body["alarms"] if a["alarm_id"] == "AA-000123")
        assert moved_a["idc"] == "IDC-CORE"
        assert moved_a["base_idc"] == "IDC-A"
        assert moved_a["source_row_group"] == 0
        assert moved_a["last_event_kind"] == "correction"
        home = next(a for a in body["alarms"] if a["alarm_id"] == "CC-003999")
        assert home["idc"] == "IDC-CORE" and home["source_row_group"] == 2
        assert not any(a["alarm_id"] == "CC-000000" for a in body["alarms"])
    finally:
        storage_mod.store.reader.reset_query_config()
        storage_mod.store.reader.clear_failures()


def test_large_query_last_row_group_failure(big_store, tmp_path):
    """大查询读末组（行组 2 = IDC-CORE 本体）时注入失败 -> 500 且清理。"""
    spill_root = tmp_path / "big-spill-fail"
    storage_mod.store.root = big_store.root
    storage_mod.store.reader.clear_failures()
    storage_mod.store.reader.update_query_config(tmp_dir=str(spill_root))
    try:
        # read_set=[0,1,2]，末组是 2
        storage_mod.store.reader.inject_failure([2])
        with TestClient(app) as c:
            r = c.get("/alarms/by-idc/IDC-CORE?batch_rows=128")
        assert r.status_code == 500
        assert "行组 2" in r.json()["detail"]
        assert list(spill_root.iterdir()) == []
        assert list(tmp_path.rglob("idc-byidc-*")) == []
    finally:
        storage_mod.store.reader.clear_failures()
        storage_mod.store.reader.reset_query_config()
