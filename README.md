# 机房告警查询 API（FastAPI + PyArrow + Parquet）

值班员按机房查看**尚未解除**的告警。底表是按机房分行组的 Parquet，机房更正与撤警
以增量 Parquet 另存为不可变版本；每个告警号以查询版本里**最后一次变更**为准。

## 一、已实现的功能

### 存储模型
- **底表** `base/alarms.parquet`：一个机房一个行组（写表关闭字典编码，保证 `idc` 列
  min/max 统计值可用于裁剪），列为 `alarm_id, idc, level, occurred_at`。
- **增量另存**：每个版本目录 `versions/vN/` 下两个 Parquet——
  `corrections.parquet`（机房更正）与 `withdrawals.parquet`（撤警），外加
  `manifest.json`（合并后的全量事件、`alarm_id -> 行组` 索引、底表指纹）。
- **版本不可变 + 原子发布**：新版本先写临时目录再 `rename`，最后用 `os.replace`
  原子切换 `ACTIVE` 指针；发布失败不留半版本、活动指针不动。

### 查询语义（`GET /alarms/by-idc/{idc}`）
- 每个告警号以受理版本内 `event_seq` 最大的一次变更为准；
- **撤警**的告警任何机房都不返回；**移出**目标机房后底表旧行不返回；
- 行组统计值（只读页脚）先做机房裁剪，被排除的行组**不读正文**；
- 更正后移入目标机房、但底表行组被统计值裁掉的，按清单索引**额外补读**该行组；
- 任一正文读取失败 → **整次查询 500**，不返回部分结果；
- 响应里分别列出实际读过正文的行组、统计值最终排除的行组、统计命中行组、补读行组。
- `version` 查询参数可指定历史版本；缺省用活动版本。**版本视图在受理时固定**，
  查询进行中发布新版不影响在途请求。

### 分批读取 + 临时盘归并（`GET /alarms/by-idc/{idc}` 内存优化）
- 底表正文不再把所有命中行组整组读入并同时持有：`ReadController.iter_row_group_batches`
  用 `ParquetFile.iter_batches(batch_size=...)` 在每个所需行组内按**可配置行数**切
  RecordBatch（环境变量 `QUERY_BATCH_ROWS`，默认 2000；请求可用 `?batch_rows=N`
  或隐藏别名 `?batch_size=N` 覆盖，范围 1–10,000,000）。同一时刻内存里只有一个批次，
  批大小同时约束正文读取与明细组装；慢读睡眠与故障注入仍按“每个行组一次”生效，
  原有行组时序与故障语义不变。
- 每批完成过滤（撤警剔除、以受理版本内最后一次更正为准、移出目标机房的旧行不返回）
  并组装成与旧版**逐字段一致**的明细后，在批内按 `alarm_id` 排序，写成一个有序
  JSONL run（每行是定长数组，编解码见 `app/batch_query.py`），spill 到**本次请求
  专属临时目录**（`QUERY_TMP_DIR`，留空则用系统临时目录；前缀 `idc-byidc-`）。
- 所有有序 run 用 `heapq.merge` 做 k 路流式归并，得到 `alarm_id` **全局排序**的
  完整明细，并做一次有序性防御校验。所需行组全部读完、完整响应字典备妥后接口才
  返回（FastAPI 随后才发 200），不流式发送半成品。
- 任一批正文读取失败、临时目录/run 创建或读写失败、归并异常 → `StoreError` →
  **整次 HTTP 500**，不返回部分结果；成功与失败路径都会在请求结束时
  `shutil.rmtree` 本次临时目录（响应 `read_report.temp_files_cleaned` 如实反映）。
- `read_report` **保留全部原有字段与语义**，新增分批/暂存记账：`batch_rows`、
  `batches_read`、`row_group_batches[{row_group,batches,rows}]`、`spill_enabled`、
  `spill_runs`、`spill_rows`、`spill_bytes`、`external_sort_key`、
  `temp_files_cleaned`。

### 发布（`POST /versions/publish`）
- 基于父版本叠加本批次更正/撤警，落盘自包含的新版本目录；
- 校验：父版本存在（404）、版本号不重复（409）、增量告警必须存在于底表（400）、
  同告警事件序号必须严格递增（400）；
- 只为校验增量读取相关底表行组正文（父索引命中的行组），响应同样列出
  `body_read_row_groups` 与 `stats_pruned_row_groups`。

### 慢读开关与故障注入
- `GET/POST /admin/slow-read`：运行期开关，开启后每个行组正文读取前睡眠 N 秒，
  便于制造“慢读期间发布新版”的时间窗；
- `POST /admin/faults/inject`、`DELETE /admin/faults`：注入/清除指定行组的
  正文读取失败，用于演练“读取失败整次报错”。

## 二、目录结构

```
app/
  config.py        # 环境变量配置（STORE_ROOT / SLOW_READ_* / QUERY_BATCH_ROWS / QUERY_TMP_DIR）
  models.py        # Pydantic 请求/响应模型（ReadReport 含分批/spill 记账字段）
  storage.py       # Parquet 读写、行组裁剪、版本库、读取控制器（含行组批迭代器）
  batch_query.py   # 分批读取 + JSONL run 暂存 + k 路归并排序的按机房查询管线
  main.py          # FastAPI 路由与异常映射（查询支持 ?batch_rows= 按请求覆盖）
scripts/
  generate_sample.py           # 生成底表 + v1，并写出 v2 发布请求样例
  verify_batch_optimization.py # 交付核对：构造跨行组大库 + 39 项 HTTP 核对/末组失败演练
tests/             # 29 个 pytest 用例（原 18 个 + 分批优化新增 11 个）
Dockerfile, docker-compose.yml, requirements.txt
```

## 三、启动方式

### Docker Compose（推荐演示路径）

```bash
docker compose up --build
# 浏览器打开 http://localhost:8000/docs
```

容器启动时自动生成样例数据（已存在则跳过），然后启动 uvicorn。

### 本地直接运行（本次实测使用）

```bash
pip install -r requirements.txt
python scripts/generate_sample.py --root ./data/store --force
STORE_ROOT=./data/store uvicorn app.main:app --host 127.0.0.1 --port 8000
# 打开 http://127.0.0.1:8000/docs
```

## 四、/docs 演示脚本（两版样例）

样例底表 11 条告警、3 个机房行组（BJ-A=行组0，GZ-C=行组1，SH-B=行组2）：

| 版本 | 变更 |
|---|---|
| v1（自动激活） | AL-1003 更正 BJ-A→SH-B；AL-3001 撤警 |
| v2（手动发布，请求体在 `data/store/sample-publish-v2.json`） | AL-2002 更正 SH-B→GZ-C；AL-1004 连续两次更正 BJ-A→SH-B→GZ-C（最后一次为准）；AL-1001 撤警 |

1. `GET /alarms/by-idc/GZ-C`：只行组 1 读正文，行组 0/2 被统计值裁剪；
2. `GET /alarms/by-idc/SH-B`：命中行组 2，补读行组 0（移入的 AL-1003）；
3. `POST /admin/slow-read?enabled=true&seconds=1.2` 打开慢读；
4. 慢读期间 `POST /versions/publish`（用样例 JSON）发布 v2；
5. 在途查询仍返回 v1，发布后的新请求自动走 v2；
6. `GET /alarms/by-idc/BJ-A?version=v1` 显式查历史版本，结果固定不变。

## 五、实测结果（2026-12-07，本地 uvicorn + pytest）

- **pytest：18/18 通过**（查询语义、行组裁剪、发布校验、读取失败、慢读换版、并发发布）。
- **机房更正**：v1 查 SH-B 返回 5 条，含移入的 AL-1003（`base_idc=BJ-A`，
  来源行组 0）；BJ-A 不再返回 AL-1003 旧行；读取记账 `body_read=[0,2]`、
  `extra=[0]`、`pruned=[1]`。
- **撤警**：AL-3001 在 v1 各机房查询中均不出现；v2 撤 AL-1001 后 BJ-A 仅剩 AL-1002。
- **链式更正**：AL-1004 两次更正后仅出现在 v2 的 GZ-C（seq=3），BJ-A/SH-B 均无旧行。
- **统计值裁剪**：GZ-C 查询只读行组 1；不存在的机房查询零正文读取、返回 0 条。
- **慢读期间换版**：开启 1.2s/行组慢读，在途 SH-B 查询受理于 v1，期间成功发布 v2，
  在途响应 `version=v1` 且 5 条齐全；发布后的新请求 `version=v2`、4 条（AL-2002 已移走）。
- **读取失败**：注入行组 2 故障后查询返回 HTTP 500 且无部分数据；发布期读取失败同样
  整次 500、版本不落地；清除故障后恢复 200。
- **发布校验**：重复版本 409、未知告警 400、序号倒退 400、未知父版本 404。
- **发布记账**：v2 增量只涉及行组 0/2，发布响应 `body_read=[0,2]`、`pruned=[1]`。
- `/docs` 与 `/openapi.json` 均 200，9 个接口全部可见可试。

## 六、分批读取 + 临时盘归并优化：实现与实测（2026-12-08）

### 6.1 改动清单（交付前已逐项核对）
- **新增 `app/batch_query.py`**：`query_idc_batched()` 管线（页脚裁剪 → 固定版本状态 →
  补读行组计算 → 逐行组逐批读取 → 批内排序写 run → `heapq.merge` 全局归并 → 防御性
  有序校验 → 组装响应）；`RequestSpill` 管理请求专属临时目录与 JSONL（定长数组）run；
  所有失败路径都清理临时目录并抛 `StoreError`。
- **`app/config.py`**：新增 `QUERY_BATCH_ROWS`（候选名 `QUERY_BATCH_ROWS` /
  `QUERY_READ_BATCH_ROWS` / `QUERY_BATCH_SIZE`，默认 2000，正整数校验）与
  `QUERY_TMP_DIR`（默认空 → `tempfile` 系统临时目录）。
- **`app/storage.py`**：`ReadController` 新增 `iter_row_group_batches()`
  （`pf.iter_batches(batch_size=..., row_groups=[rg])`，复用同一套行组故障注入与
  每行组一次的慢读睡眠）；新增 `config` 属性与 `update_query_config/reset_query_config`；
  `update_slow()` 改用 `dataclasses.replace`，切换慢读不再丢失新配置；
  `VersionView.query_idc(idc, batch_rows=None)` 改为委托新管线。**发布与首版初始化
  仍走 `read_row_group`，语义与记账不变。**
- **`app/models.py` / `app/main.py`**：`ReadReport` 新增 9 个可选记账字段与
  `RowBatchRef`；查询接口新增 `batch_rows` 查询参数（`ge=1, le=10_000_000`）及隐藏
  别名 `batch_size`；`GET /` 回显 `query_batch_rows` / `query_tmp_dir`。
- **`tests/test_batch_query.py`（新增 11 例）**，`tests/conftest.py` 每例重置查询配置；
  **`scripts/verify_batch_optimization.py`（新增）** 为可复跑的大库构造 + HTTP 核对脚本；
  **`Dockerfile` / `docker-compose.yml`** 注入两个新环境变量（`QUERY_BATCH_ROWS=2000`、
  `QUERY_TMP_DIR=/tmp/idc-query-spill`）。

### 6.2 自动化测试
- `pytest tests`：**29/29 通过**（原 18 例全绿 + 分批优化新增 11 例），Python 3.11.2，
  依赖按 `requirements.txt` 锁定版本安装（fastapi 0.165.2 / pyarrow 26.0.1 /
  pydantic 2.14.4 / pytest 9.2.0 / httpx 0.29.0）。
- 另以 `QUERY_BATCH_ROWS=1 QUERY_TMP_DIR=<tmp>` 跑全量：**29/29 通过**，验证环境
  配置路径与极小批次；`QUERY_BATCH_ROWS` 还接受 `QUERY_READ_BATCH_ROWS` /
  `QUERY_BATCH_SIZE` / `READ_BATCH_ROWS` / `BATCH_ROWS` 别名，查询参数另支持
  `read_batch_rows` / `batch_size` 别名（均有测试覆盖）。
- 新用例覆盖：`batch_rows=1` 与默认批次的响应逐字段一致且全局有序；批次数等于
  `Σceil(行组行数/批大小)`；`batch_size` 别名；`batch_rows=0/abc` → 422；成功与
  末组失败后临时目录均清空；暂存根是普通文件 → 500 且提示“暂存”；未配置
  `QUERY_TMP_DIR` 时回退系统临时目录并清理；4 行组 × 4000 行 + 600 条移入更正的
  跨行组大查询（精确期望 4599 条、`batch_rows=128` 时 96 批、顺序与记账全对）；
  大查询末组（行组 2）注入失败 → 500 且无残留。

### 6.3 跨行组大查询 + 末组读失败（真实 uvicorn / HTTP 实测）
构造：`python scripts/verify_batch_optimization.py build --root /tmp/idc-work/large-store`
→ 6 个机房行组 × 30,000 行 = **180,000 行**底表；v1 把行组 0(`IDC-A0`)、
1(`IDC-B1`)、4(`IDC-D3`) 各 2,000 条更正移入 `IDC-CORE`（行组 3），并撤警
`CORE-000000`（行组 2 `IDC-C2`、行组 5 `IDC-E4` 与查询无关）。
以与容器 CMD 相同的方式启动：
`STORE_ROOT=/tmp/idc-work/large-store QUERY_TMP_DIR=/tmp/idc-work/spill uvicorn app.main:app --port 8011`，
然后 `python scripts/verify_batch_optimization.py http-check --base-url http://127.0.0.1:8011`
→ **39/39 项 PASS**，关键实测：
- `GET /docs` → 200 `text/html`（Swagger 标题“机房告警查询 API - Swagger UI”）；
  `/openapi.json` → 200，8 个路径，查询接口参数含 `batch_rows`。
- `GET /alarms/by-idc/IDC-CORE?batch_rows=4096` → **200，总耗时 1.08s**（含
  FastAPI/Pydantic 对 35,999 条响应的校验与 JSON 编码）；`count=35999`；明细 id 序列
  与期望**逐位一致**且全局排序：`A0-000000..001999` → `B1-000000..001999` →
  `CORE-000001..029999`（`CORE-000000` 已撤警）→ `D3-000000..001999`。
- 读盘记账：`stats_matched=[3]`、`extra_read=[0,1,4]`、`body_read=[0,1,3,4]`、
  `stats_pruned=[2,5]`；`batch_rows=4096` 时每个 30k 行行组切 8 批、合计
  **`batches_read=32`**；spill 11 个有序 run、`spill_rows=35999`、
  `spill_bytes=3,175,653`（数组编码后约 3.0 MB）、`temp_files_cleaned=true`。
- `?batch_rows=256`：同样 35,999 条与精确顺序，**`batches_read=472`**（每 RG 118 批）、
  142 个 run —— 证明批大小真实切分底表且不影响结果。
- **末组读失败**：`POST /admin/faults/inject?row_groups=4`（read_set `[0,1,3,4]`
  的最后一组）后大查询 → **HTTP 500**，响应 `{"detail":"注入的读取失败：底表行组 4
  正文不可读"}`；`QUERY_TMP_DIR` 根目录下无任何 `idc-byidc-*` 残留；
  `DELETE /admin/faults` 后同一查询恢复 200、条数 35,999，临时目录仍为空。

### 6.4 /docs 两版样例演示流程（端口 8000，Compose 映射端口）
用 `scripts/generate_sample.py --root /tmp/idc-work/sample-store` 生成标准样例后，
以容器同款命令启动 uvicorn（`--host 0.0.0.0 --port 8000`），完整复跑第四节脚本：
- `/docs` 200；`/openapi.json` 8 个接口全部可见；
- `GZ-C`(v1) → `[AL-3002, AL-3003]`，`body_read=[1]`、`pruned=[0,2]`；
- `SH-B?batch_rows=1` → 5 条 `[AL-1003, AL-2001, AL-2002, AL-2003, AL-2004]`，
  `body=[0,2]`、`extra=[0]`、8 批、`spill_rows=5`；
- `MARS-X` → 0 条、零正文读取、`pruned=[0,1,2]`；
- 开慢读（0.3s/行组）后用 `sample-publish-v2.json` 发布 v2 → 201，
  发布记账 `body_read=[0,2]`、`pruned=[1]`；
- 发布后默认 `SH-B` 走 **v2** = 4 条（`AL-2002` 已更正到 GZ-C）；
  `SH-B?version=v1` 仍为 5 条（受理版本固定，跨机房更正/撤警按受理版本处理）；
- `GZ-C`(v2) = `[AL-1004, AL-2002, AL-3002, AL-3003]`（`AL-1004` 两次更正以
  seq=3 落 GZ-C；`body=[0,1,2]`、`extra=[0,2]`）；
- 注入行组 2 故障查 `SH-B`（读取集合 `[0,2]` 的末组）→ 500；spill 目录空；
  清故障 → 200。

### 6.5 内存/耗时对比（独立进程 `ru_maxrss`，全新进程只跑一次查询）
驱动脚本（`/tmp/idc-work/drivers/bench_query.py`，工作区外）分别用**改动前基线代码**
（`git worktree` 检出 HEAD）与**新管线**、同一存储库测量：

| 底表规模 / 结果条数 | 实现 | 峰值 RSS | 单次耗时 | 批次 / run |
|---|---|---:|---:|---|
| 180,000 行 / 35,999 条 | 旧基线：4 个命中行组表全部驻留 + 逐 RG `to_pylist` | 170.8 MB | 0.53 s | — |
| 同上 | 新管线 `batch_rows=4096` | **134.0 MB** | 0.81 s | 32 / 11 |
| 同上 | 新管线 `batch_rows=256` | **131.5 MB** | 0.99 s | 472 / 142 |
| 1,800,000 行 / 449,999 条 | 旧基线 | 768.0 MB | 4.04 s | — |
| 同上 | 新管线 `batch_rows=4096` | **653.9 MB** | 7.13 s | 296 / 113 |
| 同上 | 新管线 `batch_rows=512` | **657.3 MB** | 7.78 s | 2344 / 880 |

结论（如实记录）：
- 新管线消除了“命中行组正文表 + 整 RG 行字典”与返回明细的同时驻留；两个规模下
  进程峰值 RSS 分别下降约 22% / 15%。批大小 4096→512 对峰值 RSS 影响很小，因为
  **完整响应列表本身是主要常驻项**——这是“完整响应备妥后才发 200”与不变 JSON
  契约的必然成本；批大小约束的是读取/组装的**单批工作集**（批次数随批大小线性
  上升已由记账证明），中间明细不再以行组/全表粒度驻留。
- 代价是 JSONL 暂存 + k 路归并的额外编解码与本地盘 IO：耗时约为旧实现的
  1.3–1.9 倍（数据量越大、批越小越明显）。实测所有请求的临时 run 目录在结束后
  删除，五个 spill 根目录事后核对均为空。
- 极端大库顺带暴露基线既有的清单缩放问题：`manifest.json` 内嵌全量
  `alarm_index`（1.8M 条目时文件 70 MB），其 JSON 解析峰值约 417 MB RSS，新旧
  实现共有；属版本清单/索引改造范畴（见第七节），本次未改。

### 6.6 Docker Compose 核对
- 本沙箱**无 Docker daemon、无 `/var/run/docker.sock`，且禁止 user namespace
  （`unshare` → Operation not permitted，CapEff=0）**，无法在沙箱内真正
  `docker compose up --build`（与上一版 README 记录的环境限制一致）。
- 已下载 Docker Compose **v2.39.1** 独立二进制执行
  `docker-compose -f docker-compose.yml config`：**退出码 0**，渲染结果包含
  build context（`/workspace`）、`8000:8000` 端口、`alert-store` 命名卷、
  healthcheck 与全部环境变量（含 `QUERY_BATCH_ROWS` / `QUERY_TMP_DIR`）；
  `ps` 确认唯一阻塞是 `Cannot connect to the Docker daemon`。
- 容器启动命令（先生成样例再 `uvicorn app.main:app --host 0.0.0.0 --port 8000`）
  已用锁定依赖的 venv 在本地以**相同命令**实测通过（6.3/6.4）；Dockerfile 仅新增
  两个 `ENV`，构建步骤与依赖未变。在带 Docker 的环境执行
  `docker compose up --build` 后即可打开 http://localhost:8000/docs 按第四节演示。

## 七、待补事项 / 已知限制

1. 本交付沙箱**没有 Docker daemon 且禁止 user namespace**，`docker compose up
   --build` 未在沙箱内实跑；Compose 文件已用 Compose v2.39.1 `config` 校验通过，
   容器启动命令已在本地 uvicorn 路径完整实测（含 /docs 与全部核对脚本）。
   交付到有 Docker 的环境后请先跑一次 `docker compose up --build` 做容器内复核。
2. 分批 spill 用 JSONL + 外部归并，换取内存上限但增加约 1.3–1.9 倍查询耗时与
   临时盘写读；后续可按数据特征换 Arrow IPC/Parquet run 或在结果较小时走内存
   快路径（当前为行为一致与可清理性统一采用 spill 路径）。
3. 即使分批，最终 `alarms` 完整列表仍在响应备妥时驻留内存并由 FastAPI 序列化为
   单个 JSON（需求要求完整响应备妥才发 200、且保持原 JSON 字段）；若未来需要
   百万级结果的端到端低内存，需要改成分页/游标或流式响应协议（会改变响应契约）。
4. `QUERY_TMP_DIR` 应指向容量充足的本地盘（容器内为可写层 `/tmp`，compose 已
   显式指定 `/tmp/idc-query-spill`）；当前清理为尽力 `rmtree`，清理失败只在日志
   与 `temp_files_cleaned=false` 中体现，不影响已备妥的 200 响应。
5. 增量当前为“每版本全量快照 + 父版本合并”，且 `manifest.json` 内嵌全量
   `alarm_index`；版本/告警量很大时清单与索引会线性膨胀（1.8M 告警时 manifest
   70 MB、加载峰值显著）。可改为只存批次差异、查询时沿 parent 链归并，并把
   行组索引移出 manifest（如独立索引文件/SQLite）。
6. 故障注入与慢读管理接口无鉴权，仅适合内网演示；上线前需加访问控制。
7. 底表按设计不可变（发布时校验指纹）；底表重建需要配套新版本链迁移工具，尚未提供。
8. 时间戳统一毫秒精度；如后续接入真实数据源，需要在写表侧补去重与迟到事件策略。
