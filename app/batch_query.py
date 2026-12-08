"""按行分批读取 + 本地暂存盘外部归并排序的按机房查询管线。

背景
----
旧实现把所有命中行组的正文表（``Dict[rg, pa.Table]``）同时留在内存，再逐行
组装明细；机房告警量上去后，“命中行组 + 全部返回明细”的内存峰值随行组行数
线性增长。

本模块的处理流水线（``GET /alarms/by-idc/{idc}`` 专用）：

1. 只读 Parquet 页脚统计值做行组裁剪（语义与旧实现完全一致）；
2. 装载受理时固定的版本视图状态（跨机房更正 / 撤警按该版本处理），算出
   因“更正移入目标机房”而需要额外补读的行组；
3. 对每个所需行组用 ``ReadController.iter_row_group_batches`` 按
   ``batch_rows`` 行切批读取——同一时刻内存里只有一个 RecordBatch；
4. 每批完成过滤（撤警 / 有效机房 != 目标）与字段组装后，在**批内**按
   ``alarm_id`` 排序，写成一个有序 JSONL run 文件，spill 到本次请求专属
   临时目录（本地临时盘）；批大小因此同时约束读取与组装内存；
5. 所有有序 run 用 ``heapq.merge`` 做 k 路流式归并，得到 ``alarm_id``
   全局有序的完整明细；归并完成、完整响应字典备妥后才返回（路由随后才发
   200）；
6. 任何正文读取失败或暂存读写失败都抛 :class:`StoreError`，整次请求 500，
   不返回部分结果；临时目录在成功或失败路径上都会被整体清理。

输出 JSON 字段与旧实现逐字段一致；``read_report`` 在原字段之外追加分批 /
暂存记账字段（Pydantic 模型中均为可选）。

暂存文件格式（每个 run 一个 JSONL，每行是一个**定长数组**而非对象，
避免归并读回时为每行重新分配 9 个键字符串；数组列顺序见
:data:`SPILL_COLUMNS`）：

    [alarm_id, idc, level, occurred_at_iso, base_idc,
     source_row_group, withdrawn, last_event_seq, last_event_kind]

归并输出时再用代码里的常量键重建响应字典，最终明细的键与旧实现同构。
"""
from __future__ import annotations

import heapq
import json
import logging
import os
import shutil
import tempfile
from datetime import datetime
from typing import Any, Dict, Iterator, List, Optional, Sequence, Set, TYPE_CHECKING

import pyarrow.parquet as pq

from .storage import StoreError, _rg_ref

if TYPE_CHECKING:  # 避免运行期循环导入
    from .storage import VersionView

logger = logging.getLogger("app.batch_query")

# 单次请求允许的分批行数上限，防止查询参数把 batch 设成天文数字
_MAX_BATCH_ROWS = 10_000_000

# 暂存数组的列顺序（与 AlarmRow 字段一一对应；occurred_at 以 ISO 字符串落盘）
SPILL_COLUMNS: tuple[str, ...] = (
    "alarm_id",
    "idc",
    "level",
    "occurred_at",
    "base_idc",
    "source_row_group",
    "withdrawn",
    "last_event_seq",
    "last_event_kind",
)
# 数组下标 -> 响应字典键（除 occurred_at 需还原 datetime 外，其余原样）
_IDX_ALARM_ID = 0
_IDX_OCCURRED_AT = 3


def resolve_batch_rows(configured: int, override: Optional[int]) -> int:
    """请求级 ``batch_rows`` 覆盖优先，否则用配置值；统一做正数与上限校验。"""
    value = configured if override is None else override
    if not isinstance(value, int) or value < 1:
        raise StoreError(f"分批行数必须为正整数，实际：{value!r}")
    if value > _MAX_BATCH_ROWS:
        raise StoreError(f"分批行数超过上限 {_MAX_BATCH_ROWS}，实际：{value}")
    return int(value)


def _row_to_spill_array(row: Dict[str, Any]) -> List[Any]:
    """响应形状的明细字典 -> 定长暂存数组（时间转 ISO 字符串）。"""
    occurred = row["occurred_at"]
    occurred_iso = occurred.isoformat() if isinstance(occurred, datetime) else str(occurred)
    return [
        row["alarm_id"],
        row["idc"],
        row["level"],
        occurred_iso,
        row["base_idc"],
        row["source_row_group"],
        row["withdrawn"],
        row["last_event_seq"],
        row["last_event_kind"],
    ]


def _spill_array_to_row(arr: Sequence[Any]) -> Dict[str, Any]:
    """归并后的暂存数组 -> 响应明细字典（时间还原为 datetime，键为代码常量）。"""
    occurred = arr[_IDX_OCCURRED_AT]
    if isinstance(occurred, str):
        occurred = datetime.fromisoformat(occurred)
    return {
        "alarm_id": arr[0],
        "idc": arr[1],
        "level": arr[2],
        "occurred_at": occurred,
        "base_idc": arr[4],
        "source_row_group": arr[5],
        "withdrawn": bool(arr[6]),
        "last_event_seq": arr[7],
        "last_event_kind": arr[8],
    }


def _jsonl_run_iter(path: str) -> Iterator[List[Any]]:
    """逐行读取一个有序 JSONL run，yield 定长数组；解析失败按暂存失败整次报错。"""
    try:
        with open(path, "r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                yield json.loads(line)
    except StoreError:
        raise
    except (OSError, json.JSONDecodeError, ValueError) as exc:
        raise StoreError(f"暂存 run 读取失败（{path}）：{exc}") from exc


class RequestSpill:
    """一次查询请求专属的临时目录与有序 run 写入器。

    目录位于配置的 ``query_tmp_dir`` 下（未配置则用系统临时目录），
    前缀 ``idc-byidc-``；:meth:`cleanup` 幂等，删除整个请求目录。
    """

    def __init__(self, tmp_root: str) -> None:
        try:
            self.tmp_dir = tempfile.mkdtemp(prefix="idc-byidc-", dir=tmp_root or None)
        except OSError as exc:
            raise StoreError(f"请求临时目录创建失败（暂存盘不可用）：{exc}") from exc
        self._run_seq = 0
        self.run_paths: List[str] = []
        self.run_rows: List[int] = []
        self.spill_bytes = 0
        self.spilled_rows = 0

    def write_sorted_run(self, sorted_rows: List[Dict[str, Any]]) -> str:
        """把一批已按 ``alarm_id`` 排序的明细写成一个有序 JSONL（数组）run。"""
        self._run_seq += 1
        path = os.path.join(self.tmp_dir, f"run-{self._run_seq:05d}.jsonl")
        try:
            with open(path, "w", encoding="utf-8") as fh:
                for row in sorted_rows:
                    fh.write(json.dumps(_row_to_spill_array(row), ensure_ascii=False))
                    fh.write("\n")
                size = os.path.getsize(path)
        except OSError as exc:
            raise StoreError(f"明细暂存写入失败（{path}）：{exc}") from exc
        self.run_paths.append(path)
        self.run_rows.append(len(sorted_rows))
        self.spill_bytes += size
        self.spilled_rows += len(sorted_rows)
        return path

    def merged_arrays(self) -> Iterator[List[Any]]:
        """k 路归并所有有序 run，输出全局按 ``alarm_id`` 有序的数组流。"""
        if not self.run_paths:
            return iter(())
        run_iters = [_jsonl_run_iter(path) for path in self.run_paths]
        return heapq.merge(*run_iters, key=lambda arr: arr[_IDX_ALARM_ID])

    def cleanup(self) -> bool:
        """删除本次请求临时目录；失败只记录日志并返回 False（不掩盖主异常）。"""
        if not self.tmp_dir or not os.path.isdir(self.tmp_dir):
            return True
        try:
            shutil.rmtree(self.tmp_dir)
            return True
        except OSError as exc:
            logger.warning("清理请求临时目录失败 %s：%s", self.tmp_dir, exc)
            return False


def _assemble_batch(
    batch: Any,
    row_group: int,
    target_idc: str,
    state: Any,
) -> List[Dict[str, Any]]:
    """把一个 RecordBatch（至多 batch_rows 行）过滤并组装成响应明细行。

    语义与旧实现逐行一致：撤警剔除；有效机房以受理版本内最后一次更正为准；
    有效机房不等于目标机房（含被移出）的旧行不返回。
    """
    rows: List[Dict[str, Any]] = []
    for row in batch.to_pylist():
        alarm_id = row["alarm_id"]
        if state.is_withdrawn(alarm_id):
            continue
        effective_idc = state.effective_idc(alarm_id, row["idc"])
        if effective_idc != target_idc:
            continue
        last_corr = state.corrections.get(alarm_id)
        rows.append(
            {
                "alarm_id": alarm_id,
                "idc": effective_idc,
                "level": row["level"],
                "occurred_at": row["occurred_at"],
                "base_idc": row["idc"],
                "source_row_group": row_group,
                "withdrawn": False,
                "last_event_seq": last_corr["event_seq"] if last_corr else None,
                "last_event_kind": "correction" if last_corr else None,
            }
        )
    return rows


def _plan_row_groups(pf: pq.ParquetFile, target_idc: str) -> tuple[List[int], List[int], Dict[int, str]]:
    """只读页脚统计值裁剪行组，返回 (统计命中, 统计排除, rg->机房描述)。"""
    n_rg = pf.num_row_groups
    idc_col = pf.schema_arrow.names.index("idc")
    meta = pf.metadata
    matched: List[int] = []
    pruned: List[int] = []
    rg_idc: Dict[int, str] = {}
    for rg in range(n_rg):
        stats = meta.row_group(rg).column(idc_col).statistics
        if stats is None or not stats.has_min_max:
            # 没有统计值则保守读取（本项目写表保证有统计值）
            matched.append(rg)
            rg_idc[rg] = "UNKNOWN"
            continue
        mn, mx = stats.min, stats.max
        label = mn if mn == mx else f"{mn}..{mx}"
        rg_idc[rg] = label
        if mn <= target_idc <= mx:
            matched.append(rg)
        else:
            pruned.append(rg)
    return matched, pruned, rg_idc


def query_idc_batched(
    view: "VersionView",
    target_idc: str,
    batch_rows_override: Optional[int] = None,
) -> Dict[str, Any]:
    """分批 + spill 版 ``VersionView.query_idc``，返回与旧版同构的响应字典。"""
    store = view._store
    reader = store.reader
    cfg = reader.config
    batch_rows = resolve_batch_rows(cfg.query_batch_rows, batch_rows_override)
    tmp_root = (cfg.query_tmp_dir or "").strip()

    try:
        pf = pq.ParquetFile(store.base_path)
    except Exception as exc:
        raise StoreError(f"底表无法打开：{exc}") from exc

    meta = pf.metadata

    # 1) 行组统计值裁剪（只读页脚，被排除行组不读正文）
    matched, pruned, rg_idc = _plan_row_groups(pf, target_idc)

    # 2) 装载受理时固定版本的合并增量：跨机房更正 / 撤警一律按该版本处理
    state = view._load_state()
    index: Dict[str, int] = view.manifest["alarm_index"]

    # 3) 更正后“移入”目标机房、但底表行组被统计值裁掉的 -> 额外补读
    extra: Set[int] = set()
    for alarm_id, corr in state.corrections.items():
        if corr["new_idc"] != target_idc:
            continue
        source_rg = index.get(alarm_id)
        if source_rg is None:
            raise StoreError(f"版本清单缺少告警 {alarm_id} 的行组索引")
        if source_rg not in matched:
            extra.add(source_rg)

    read_set = sorted(set(matched) | extra)
    # 统计值原本排除、但因增量移入而补读的行组不算“没读正文”；
    # stats_pruned 只保留最终确实没有读正文的行组
    final_pruned = sorted(set(pruned) - extra)

    # 暂存根目录提前建：不可写时在读正文之前就整次失败
    if tmp_root:
        try:
            os.makedirs(tmp_root, exist_ok=True)
        except OSError as exc:
            raise StoreError(f"暂存目录不可用 {tmp_root}：{exc}") from exc

    spill = RequestSpill(tmp_root)
    cleanup_ok = False
    try:
        # 4) 逐行组、逐批次读正文；每批组装 -> 批内排序 -> 写有序 run
        batches_read = 0
        row_group_batch_info: List[Dict[str, int]] = []
        for rg in read_set:
            rg_batches = 0
            rg_rows = 0
            for batch in reader.iter_row_group_batches(
                pf, rg, batch_rows=batch_rows
            ):
                rg_batches += 1
                batches_read += 1
                rg_rows += batch.num_rows
                assembled = _assemble_batch(batch, rg, target_idc, state)
                if assembled:
                    assembled.sort(key=lambda alarm: alarm["alarm_id"])
                    spill.write_sorted_run(assembled)
            row_group_batch_info.append(
                {"row_group": rg, "batches": rg_batches, "rows": rg_rows}
            )

        # 5) k 路归并：全局 alarm_id 有序；归并输出数组即时重建为响应字典，
        #    至此完整明细全部备妥（同一时刻内存中只有最终结果列表 + 归并游标）
        alarms = [_spill_array_to_row(arr) for arr in spill.merged_arrays()]

        # 归并结果应全局有序（各 run 均有序）；这里做一次防御性校验，
        # 不通过说明管线内部不变量被破坏，按整次失败处理而非返回乱序数据。
        ids = [a["alarm_id"] for a in alarms]
        if ids != sorted(ids):
            raise StoreError("明细归并后未按 alarm_id 全局排序")

        def refs(rgs: List[int]) -> List[Dict[str, Any]]:
            return [
                _rg_ref(rg, rg_idc[rg], meta.row_group(rg).num_rows)
                for rg in rgs
            ]

        report = {
            "body_read_row_groups": refs(read_set),
            "stats_pruned_row_groups": refs(final_pruned),
            "stats_matched_row_groups": refs(matched),
            "extra_read_row_groups": refs(sorted(extra)),
            "slow_read_enabled": reader.slow_enabled,
            "slow_read_seconds": reader.slow_seconds,
            # —— 本次分批 / 暂存优化新增的实际读盘记账（原字段语义不变）——
            "batch_rows": batch_rows,
            "batches_read": batches_read,
            "row_group_batches": row_group_batch_info,
            "spill_enabled": True,
            "spill_runs": len(spill.run_paths),
            "spill_rows": spill.spilled_rows,
            "spill_bytes": spill.spill_bytes,
            "external_sort_key": "alarm_id",
        }
        result = {
            "idc": target_idc,
            "version": view.version,
            "count": len(alarms),
            "alarms": alarms,
            "read_report": report,
        }
        cleanup_ok = spill.cleanup()
        report["temp_files_cleaned"] = cleanup_ok
        if not cleanup_ok:
            # 清理失败不改变查询结果，但要在日志里留下痕迹；响应字段如实反映
            logger.error("请求 %s 的临时目录清理未成功", spill.tmp_dir)
        return result
    except BaseException:
        # 读盘 / 暂存 / 归并任何失败：清理本次临时文件后继续抛出，
        # 由 FastAPI 异常处理映射为 500（绝不返回部分响应）。
        spill.cleanup()
        raise
