# 配送日报报表 API（按件数 → 按重量，口径可切换）

FastAPI + PostgreSQL 实现的配送日报服务。口径（metric）可在 **按件数** 与
**按重量(kg)** 之间发布新版本；查询在**受理时即锁定口径**，排队等连接期间
即使发布新版，也按受理时的旧口径执行。

## 核心约束与实现

| 约束 | 实现 |
| --- | --- |
| 池里只有两条连接，超出排队 | `app/pool.py` 固定 `size=2`，第三条请求在 `asyncio.Queue` 上 FIFO 等待 |
| 受理时认定口径，排队换版不影响在途查询 | `GET /reports/daily` 在获取连接**之前**抓取 `Caliber` 快照（不可变 dataclass） |
| 旧版在跑时新版可用空闲连接 | 两条连接相互独立，发布口径不影响已借出的连接；新请求直接取空闲连接 |
| 每条连接最多保留一条 PostgreSQL 预备语句 | 每条 `PooledConnection` 只缓存一个口径的语句；换口径先 `DEALLOCATE ALL` 再 `PREPARE`；并关闭 psycopg 自动 prepare（`prepare_threshold=None`），数据库侧 `pg_prepared_statements` 可见且仅有一条 |
| 同连接同口径连续查询复用预备语句 | 命中 `prepared_caliber == caliber.version` 时直接 `EXECUTE`，不再 `PREPARE` |
| 报错返回错误且池恢复可用名额 | 异常向上抛为 HTTP 500；`finally` 中关闭坏连接并用**同一 conn_no 重开**，随后请求照常 |
| 样例查询可持连接延时 | `?delay_ms=` 在持有连接时执行 `pg_sleep`，用于复现排队 |

口径本身落库在 `report_calibers` 表，每次发布 `version + 1`，重启后从库里
读取当前版本。

## 用 Docker Compose 启动

```bash
docker compose up --build
# API:   http://localhost:8000
# 文档:  http://localhost:8000/docs   （可直接在页面上试用）
# PostgreSQL 映射到宿主机 55432
```

启动时自动建表并写入 9 条运单样例（站点 SHA / BJ / GZ）和两个口径
（v1 按件数、v2 按重量）。

## 接口

| 方法/路径 | 说明 |
| --- | --- |
| `GET /health` | 健康检查 |
| `GET /waybills` | 内置运单样例 |
| `GET /calibers/current` | 当前口径 |
| `POST /calibers/publish` | 发布新口径（body 可空 = 件数/重量互换；也可传 `{"metric":"total_weight_kg"}`） |
| `GET /reports/daily?site_code=SHA` | 按站点查日报，返回汇总值、口径、数据库连接号 |
| `GET /reports/daily?site_code=SHA&delay_ms=3000` | 持连接延时，复现排队 |
| `GET /reports/daily?site_code=SHA&fail=true` | 触发一次报错，验证池恢复 |
| `POST /drills/recovery` | **恢复演练**：同一快照备份运单表+口径表，临时库实际还原并逐站/口径核对 |
| `POST /debug/waybills/bulk?count=300000` | 调试：服务端批量灌运单（不经过应用内存），验证大表流式备份 |
| `GET /debug/pool` | 池状态；含每条连接在 `pg_prepared_statements` 里的真实语句名 |

## 恢复演练（换库前确认备份可恢复）

`POST /drills/recovery` 供值班员换库前一键演练，步骤如下：

1. **同一快照取数**：向原库开一条独立的 `REPEATABLE READ READ ONLY`
   事务，先在该快照上算出核对基准——逐站点 `count(*)` 与
   `sum(weight_kg)`、最新口径的 `version/metric/label`；再用
   `COPY ... TO STDOUT` 把 `waybills`、`report_calibers` 流式备份到临时
   CSV。事务结束快照立即释放，连接关闭。
2. **临时库还原**：同一实例 `CREATE DATABASE` 一个随机命名的临时库，
   建表后 `COPY ... FROM STDIN` 流式还原两张表。
3. **核对**：临时库重算逐站点件数/总重量、读取最新口径，与原快照基准
   逐项比对。`passed=false` 时 `checks` 里给出差异站点或口径字段，以及
   **原快照值与临时库值**。
4. **清理**：无论成功失败，`finally` 中都 `DROP DATABASE ... WITH (FORCE)`
   并删除临时目录；清理结果在 `cleanup` 字段如实回报。

关键性质：

- **大表不爆内存**：COPY 按 1 MiB 分块读写（`app/recovery.py` 的
  `COPY_CHUNK`），文件读放在线程池，运单表大于应用可用内存也能备份；
  自测 30 万行（约 18 MB CSV、表 45 MB）演练期间 API 进程 RSS 波动仅几十 KB。
- **不影响线上接单**：演练用独立连接，不碰固定两条的报表连接池；只读
  快照不与口径发布互斥。自测演练期间 8 个日报请求全部成功、6 次口径发布
  照常提交。
- **基准与备份同一快照**：备份期间即使发布新口径，基准仍锁定发布前版本
  （自测用 `backup_delay_ms` 制造窗口验证），不会出现"基准和备份不是同一时刻"。
- **错误标明阶段**：`stage` 取 `snapshot_backup` / `temp_restore` /
  `verify` / `completed`，失败原因在 `error`。

自测用查询参数（生产留空即可）：

| 参数 | 作用 |
| --- | --- |
| `fail_stage=snapshot_backup` | 备份取数后注入失败，验证阶段标记与清理 |
| `fail_stage=temp_restore` | 还原中注入失败（事务回滚），验证临时库被删除 |
| `tamper_temp=true` | 还原后篡改临时库一行运单和口径 label，验证差异上报 |
| `backup_delay_ms=2500` | 快照已取、COPY 前挂起，便于在备份窗口内发布口径 |

查询响应示例：

```json
{
  "site_code": "SHA",
  "report_value": "51.500",
  "caliber": {"version": 2, "metric": "total_weight_kg", "label": "按重量(kg)统计"},
  "connection": {"conn_no": 1, "backend_pid": 1018},
  "prepared_statement_reused": true,
  "prepares_on_connection": 1,
  "executions_on_connection": 5,
  "queued": false,
  "delay_ms": 0
}
```

## 目录结构

```
app/
  main.py       FastAPI 路由、口径发布、受理时快照、恢复演练接口
  pool.py       固定 2 条连接的异步池、排队、故障恢复
  service.py    预备语句 PREPARE/EXECUTE 与复用逻辑
  calibers.py   口径定义与各口径 SQL
  db.py         建表与样例数据
  recovery.py   恢复演练：同快照流式备份、临时库还原、逐站/口径核对、清理
scripts/
  selftest.py   端到端自测（仅用标准库，可重复运行，不写死版本号）
Dockerfile
docker-compose.yml
```

## 自测

```bash
python scripts/selftest.py            # 默认打 http://127.0.0.1:8000
python scripts/selftest.py <base_url>
```

覆盖：排队期间换版仍按受理口径执行、旧版在跑时新版走空闲连接、每连接至多
一条预备语句且同口径复用、报错后池名额恢复且后续查询正常；以及恢复演练的
同快照备份/临时库还原/逐站与口径核对/差异双值上报/分阶段故障注入/成功失败
都清理/备份期间发布口径不影响快照基准。共 57 项断言。
