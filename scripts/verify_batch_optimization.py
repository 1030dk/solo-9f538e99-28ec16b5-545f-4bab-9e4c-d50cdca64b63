#!/usr/bin/env python3
"""交付前核对脚本：跨行组大查询 + 末组读失败 + 临时文件清理的端到端演练。

两个子命令：

1. ``build``：在指定根目录构造一个 6 机房行组、每组 30000 行的大底表，
   并发布 v1（把 A0/B1/D3 三个行组各 2000 条告警更正移入 IDC-CORE）。
   这会产生一个需要读 4 个行组（0/1/3/4）、跨多个批次的大查询场景。

2. ``http-check``：对已启动的服务（uvicorn / docker compose 映射端口均可）
   执行：/health、/docs、/openapi.json 检查；两种批大小的 IDC-CORE 大查询
   （数量、全局排序、读盘记账、spill 记账逐项核对）；注入“末组（行组 4）”
   读取失败验证整次 500 与临时目录清理；清除故障后恢复 200。

示例（本地 uvicorn）：

    python scripts/verify_batch_optimization.py build --root /tmp/idc-work/large-store
    STORE_ROOT=/tmp/idc-work/large-store QUERY_TMP_DIR=/tmp/idc-work/spill \\
        python -m uvicorn app.main:app --host 127.0.0.1 --port 8011
    python scripts/verify_batch_optimization.py http-check \\
        --base-url http://127.0.0.1:8011 --spill-root /tmp/idc-work/spill

退出码 0 表示全部核对通过。
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

# 允许直接 `python scripts/verify_batch_optimization.py` 运行
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO_ROOT)

BASE_TIME = datetime(2026, 12, 1, 9, 0, tzinfo=timezone.utc)

# 大库布局（write_base_table 按机房名字典序写行组，顺序必须与此一致）：
#   行组0 IDC-A0   前缀 A0-   30000 行，其中前 MOVED 条更正移入 IDC-CORE
#   行组1 IDC-B1   前缀 B1-   30000 行，其中前 MOVED 条更正移入 IDC-CORE
#   行组2 IDC-C2   前缀 C2-   30000 行（查询 IDC-CORE 时被统计值裁剪）
#   行组3 IDC-CORE 前缀 CORE- 30000 行（目标机房本躯体，CC... 不，CORE 前缀）
#   行组4 IDC-D3   前缀 D3-   30000 行，其中前 MOVED 条更正移入 IDC-CORE（末组）
#   行组5 IDC-E4   前缀 E4-   30000 行（被统计值裁剪）
ROW_GROUPS = [
    ("IDC-A0", "A0"),
    ("IDC-B1", "B1"),
    ("IDC-C2", "C2"),
    ("IDC-CORE", "CORE"),
    ("IDC-D3", "D3"),
    ("IDC-E4", "E4"),
]
ROWS_PER_RG = 30_000
MOVED_PER_SOURCE = 2_000
TARGET = "IDC-CORE"
TARGET_RG = 3
EXTRA_RGS = [0, 1, 4]
READ_RGS = [0, 1, 3, 4]
PRUNED_RGS = [2, 5]
LAST_READ_RG = 4
WITHDRAWN_CORE = "CORE-000000"

EXPECTED_COUNT = ROWS_PER_RG - 1 + MOVED_PER_SOURCE * 3  # 35999


def _t(minutes: int) -> datetime:
    return BASE_TIME + timedelta(minutes=minutes)


def expected_ids() -> list[str]:
    # 全局按 alarm_id 字典序：前缀首字母 A0 < B1 < CORE(C) < D3(D)
    ids = [f"A0-{i:06d}" for i in range(MOVED_PER_SOURCE)]
    ids += [f"B1-{i:06d}" for i in range(MOVED_PER_SOURCE)]
    ids += [f"CORE-{i:06d}" for i in range(1, ROWS_PER_RG)]  # CORE-000000 撤警
    ids += [f"D3-{i:06d}" for i in range(MOVED_PER_SOURCE)]
    return ids


def cmd_build(args: argparse.Namespace) -> int:
    from app.storage import VersionStore, write_base_table

    root = os.path.abspath(args.root)
    if os.path.isdir(root) and os.listdir(root) and not args.force:
        print(f"[skip] 根目录非空：{root}（加 --force 重建）")
        return 0
    if args.force and os.path.isdir(root):
        import shutil

        shutil.rmtree(root)
    os.makedirs(root, exist_ok=True)

    vs = VersionStore(root)
    vs.ensure_layout()
    rows_by_idc = {}
    for idc, prefix in ROW_GROUPS:
        rows_by_idc[idc] = [
            {
                "alarm_id": f"{prefix}-{i:06d}",
                "idc": idc,
                "level": (i % 5) + 1,
                "occurred_at": _t(i % 1440),
            }
            for i in range(ROWS_PER_RG)
        ]
    t0 = time.perf_counter()
    write_base_table(vs.base_path, rows_by_idc)
    print(f"[ok] 底表写出：{vs.base_path}（{len(ROW_GROUPS)} 行组 × {ROWS_PER_RG} 行，"
          f"共 {len(ROW_GROUPS) * ROWS_PER_RG} 行，{time.perf_counter() - t0:.1f}s）")

    corrections = []
    seq = 1
    for rg in EXTRA_RGS:
        idc, prefix = ROW_GROUPS[rg]
        for i in range(MOVED_PER_SOURCE):
            corrections.append({
                "alarm_id": f"{prefix}-{i:06d}",
                "new_idc": TARGET,
                "old_idc": idc,
                "event_seq": seq,
                "event_time": _t(60 + seq),
            })
            seq += 1
    withdrawals = [{"alarm_id": WITHDRAWN_CORE, "event_seq": 1, "event_time": _t(600)}]
    result = vs.bootstrap_v1("v1", corrections, withdrawals)
    print(f"[ok] v1 已发布激活；建索引读正文行组："
          f"{[r['row_group'] for r in result['body_read_row_groups']]}")
    print(f"[ok] ACTIVE={vs.get_active_version_name()}；期望 {TARGET} 查询条数="
          f"{EXPECTED_COUNT}，读取行组={READ_RGS}，补读={EXTRA_RGS}，裁剪={PRUNED_RGS}")
    return 0


class Checker:
    def __init__(self, base_url: str, spill_root: str | None) -> None:
        import httpx

        self.http = httpx.Client(base_url=base_url.rstrip("/"), timeout=120.0)
        self.spill_root = Path(spill_root) if spill_root else None
        self.failures: list[str] = []
        self.passes: list[str] = []

    def check(self, name: str, ok: bool, detail: str = "") -> None:
        (self.passes if ok else self.failures).append(name)
        flag = "PASS" if ok else "FAIL"
        print(f"[{flag}] {name}" + (f" -- {detail}" if detail else ""))

    def spill_leftovers(self) -> list[str]:
        if self.spill_root is None or not self.spill_root.exists():
            return []
        return sorted(p.name for p in self.spill_root.iterdir() if p.name.startswith("idc-byidc-"))

    def close(self) -> None:
        self.http.close()


def cmd_http_check(args: argparse.Namespace) -> int:
    chk = Checker(args.base_url, args.spill_root)
    try:
        # ---- 元信息 / 文档 ----
        r = chk.http.get("/health")
        chk.check("GET /health 200", r.status_code == 200 and r.json().get("status") == "ok",
                  f"status={r.status_code} body={r.text[:120]}")

        r = chk.http.get("/docs")
        chk.check("GET /docs 200 且为 HTML",
                  r.status_code == 200 and "text/html" in r.headers.get("content-type", ""),
                  f"status={r.status_code}")

        r = chk.http.get("/openapi.json")
        spec = r.json() if r.status_code == 200 else {}
        params = {p["name"] for p in spec.get("paths", {})
                  .get("/alarms/by-idc/{idc}", {})
                  .get("get", {}).get("parameters", [])}
        chk.check("OpenAPI 暴露 batch_rows 参数", r.status_code == 200 and "batch_rows" in params,
                  f"params={sorted(params)}")

        r = chk.http.get("/")
        root_info = r.json() if r.status_code == 200 else {}
        chk.check("根接口报告分批配置",
                  r.status_code == 200 and root_info.get("query_batch_rows") is not None,
                  f"query_batch_rows={root_info.get('query_batch_rows')} tmp={root_info.get('query_tmp_dir')}")

        # ---- 跨行组大查询：两种批大小 ----
        expected = expected_ids()
        for batch in (args.batch_rows, args.small_batch):
            t0 = time.perf_counter()
            r = chk.http.get(f"/alarms/by-idc/{TARGET}", params={"batch_rows": batch})
            elapsed = time.perf_counter() - t0
            ok_status = r.status_code == 200
            body = r.json() if ok_status else {}
            chk.check(f"大查询 batch_rows={batch} 返回 200", ok_status,
                      f"{elapsed:.2f}s" + ("" if ok_status else f" body={r.text[:200]}"))
            if not ok_status:
                continue
            ids = [a["alarm_id"] for a in body.get("alarms", [])]
            rep = body.get("read_report", {})
            chk.check(f"batch={batch} 版本固定为 v1", body.get("version") == "v1",
                      f"version={body.get('version')}")
            chk.check(f"batch={batch} 条数={EXPECTED_COUNT}", body.get("count") == EXPECTED_COUNT
                      and len(ids) == EXPECTED_COUNT, f"count={body.get('count')}")
            chk.check(f"batch={batch} 明细与期望集合/顺序完全一致", ids == expected,
                      f"first={ids[:3]} last={ids[-3:]}")
            chk.check(f"batch={batch} 全局按 alarm_id 排序", ids == sorted(ids))
            body_read = [g["row_group"] for g in rep.get("body_read_row_groups", [])]
            extra = [g["row_group"] for g in rep.get("extra_read_row_groups", [])]
            pruned = [g["row_group"] for g in rep.get("stats_pruned_row_groups", [])]
            matched = [g["row_group"] for g in rep.get("stats_matched_row_groups", [])]
            chk.check(f"batch={batch} 行组记账 body={READ_RGS}", body_read == READ_RGS,
                      f"body_read={body_read}")
            chk.check(f"batch={batch} 补读 extra={EXTRA_RGS}", extra == EXTRA_RGS, f"extra={extra}")
            chk.check(f"batch={batch} 裁剪 pruned={PRUNED_RGS}", pruned == PRUNED_RGS, f"pruned={pruned}")
            chk.check(f"batch={batch} 统计命中 matched=[{TARGET_RG}]", matched == [TARGET_RG],
                      f"matched={matched}")
            chk.check(f"batch={batch} 报告 batch_rows 回显", rep.get("batch_rows") == batch,
                      f"batch_rows={rep.get('batch_rows')}")
            expected_batches = sum((ROWS_PER_RG + batch - 1) // batch for _ in READ_RGS)
            chk.check(f"batch={batch} 批次数={expected_batches}",
                      rep.get("batches_read") == expected_batches,
                      f"batches_read={rep.get('batches_read')} row_group_batches="
                      f"{[(b['row_group'], b['batches']) for b in rep.get('row_group_batches', [])]}")
            chk.check(f"batch={batch} spill 行数=条数且已清理",
                      rep.get("spill_rows") == EXPECTED_COUNT and rep.get("spill_enabled") is True
                      and rep.get("temp_files_cleaned") is True and rep.get("spill_runs", 0) > 0,
                      f"spill_runs={rep.get('spill_runs')} spill_bytes={rep.get('spill_bytes')} "
                      f"cleaned={rep.get('temp_files_cleaned')}")
            leftovers = chk.spill_leftovers()
            chk.check(f"batch={batch} 暂存根无请求残留目录", leftovers == [], f"leftovers={leftovers}")
            # 原 JSON 字段完整性抽查
            sample = next((a for a in body["alarms"] if a["alarm_id"] == "D3-000123"), None)
            chk.check("移入告警字段保留（D3-000123 -> IDC-CORE / rg4 / correction）",
                       sample is not None and sample["idc"] == TARGET
                       and sample["base_idc"] == "IDC-D3" and sample["source_row_group"] == 4
                       and sample["last_event_kind"] == "correction"
                       and {"alarm_id", "idc", "level", "occurred_at", "base_idc",
                            "source_row_group", "withdrawn", "last_event_seq",
                            "last_event_kind"} <= set(sample),
                       json.dumps(sample, ensure_ascii=False)[:200] if sample else "missing")

        # ---- 末组读失败 ----
        r = chk.http.post("/admin/faults/inject", params={"row_groups": LAST_READ_RG})
        chk.check(f"注入末组行组 {LAST_READ_RG} 故障", r.status_code == 200, r.text[:120])
        t0 = time.perf_counter()
        r = chk.http.get(f"/alarms/by-idc/{TARGET}", params={"batch_rows": args.batch_rows})
        elapsed = time.perf_counter() - t0
        chk.check("末组读失败 -> HTTP 500（整次报错，无部分结果）", r.status_code == 500,
                  f"status={r.status_code} {elapsed:.2f}s detail={r.text[:200]}")
        chk.check("500 错误信息指向末组行组", f"行组 {LAST_READ_RG}" in r.text or "读取失败" in r.text,
                  r.text[:200])
        leftovers = chk.spill_leftovers()
        chk.check("失败后本次临时目录已清理", leftovers == [], f"leftovers={leftovers}")

        r = chk.http.delete("/admin/faults")
        chk.check("清除故障注入", r.status_code == 200, r.text[:120])
        r = chk.http.get(f"/alarms/by-idc/{TARGET}", params={"batch_rows": args.batch_rows})
        chk.check("清除故障后大查询恢复 200 且条数正确",
                  r.status_code == 200 and r.json().get("count") == EXPECTED_COUNT,
                  f"status={r.status_code}")
        leftovers = chk.spill_leftovers()
        chk.check("恢复查询后临时目录同样清理", leftovers == [], f"leftovers={leftovers}")

        print("\n================ 核对汇总 ================")
        print(f"PASS {len(chk.passes)} 项，FAIL {len(chk.failures)} 项")
        if chk.failures:
            print("失败项：")
            for name in chk.failures:
                print(f"  - {name}")
            return 1
        print("全部核对通过 ✅")
        return 0
    finally:
        chk.close()


def main() -> int:
    parser = argparse.ArgumentParser(description="分批查询优化的大库构造与端到端核对")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_build = sub.add_parser("build", help="构造跨行组大库")
    p_build.add_argument("--root", default="/tmp/idc-work/large-store", help="存储根目录")
    p_build.add_argument("--force", action="store_true", help="已存在则清空重建")
    p_build.set_defaults(func=cmd_build)

    p_check = sub.add_parser("http-check", help="对运行中的服务做 HTTP 核对")
    p_check.add_argument("--base-url", default="http://127.0.0.1:8000")
    p_check.add_argument("--spill-root", default="/tmp/idc-work/spill",
                         help="服务端 QUERY_TMP_DIR（用于核对临时目录清理）")
    p_check.add_argument("--batch-rows", type=int, default=4096)
    p_check.add_argument("--small-batch", type=int, default=256)
    p_check.set_defaults(func=cmd_http_check)

    args = parser.parse_args()
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
