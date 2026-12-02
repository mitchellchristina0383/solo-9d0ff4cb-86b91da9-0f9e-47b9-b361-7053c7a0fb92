"""恢复演练（recovery drill）：备份 → 临时库还原 → 逐站/口径核对。

值班员换库前用它确认配送日报能从备份恢复。流程：

1. **同一快照取数**：在原库开一条独立的
   ``REPEATABLE READ READ ONLY`` 事务，先在该快照上算出核对基准
   （逐站点件数/总重量、最新口径版本与指标），再用 ``COPY ... TO STDOUT``
   把 ``waybills`` 和 ``report_calibers`` 流式备份到临时文件，事务一结束
   快照即释放。COPY 按块（默认 1 MiB）读写，运单表大于应用可用内存也能处理。
2. **临时库还原**：在同一 PostgreSQL 实例上 ``CREATE DATABASE`` 一个临时库，
   建表后用 ``COPY ... FROM STDIN`` 流式还原两张表。
3. **核对**：临时库逐站点件数/总重量与原快照基准比对；最新口径的
   version/metric/label 比对。差异会带上原快照值和临时库值。
4. **清理**：无论成功失败都 DROP 临时库并删除临时文件。

演练全程不占用报表连接池（池里固定两条连接照常接单），也不阻塞原库发布
新口径（只读快照不与写事务互斥）。备份/还原出错时返回里标明失败阶段。
"""
from __future__ import annotations

import asyncio
import logging
import os
import tempfile
import time
import uuid
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Optional

import psycopg
from psycopg import sql

from .db import SCHEMA_SQL

logger = logging.getLogger("report.recovery")

#: 演练各阶段，出错时原样回填到结果里。
STAGE_SNAPSHOT = "snapshot_backup"
STAGE_RESTORE = "temp_restore"
STAGE_VERIFY = "verify"
STAGE_CLEANUP = "cleanup"

#: 仅自测用的故障注入点（见 POST /drills/recovery 的 fail_stage 参数）。
FAIL_STAGES = (STAGE_SNAPSHOT, STAGE_RESTORE)

TABLES = ("waybills", "report_calibers")

COPY_COLUMNS = {
    "waybills": "id, waybill_no, site_code, weight_kg, created_at",
    "report_calibers": "version, metric, label, published_at",
}

#: COPY 读写块大小：常量内存占用，运单表再大也不会整体进内存。
COPY_CHUNK = 1024 * 1024


class DrillError(Exception):
    """演练失败，携带阶段标识。"""

    def __init__(self, stage: str, message: str, details: Optional[dict] = None):
        super().__init__(message)
        self.stage = stage
        self.message = message
        self.details = details or {}


@dataclass
class _Targets:
    tmp_dir: str
    backup_paths: dict[str, str]
    tmp_db: str


async def _stream_copy_to_file(cur, table: str, path: str) -> int:
    """COPY 一张表到本地文件，分块流式，返回导出的行数。"""
    query = sql.SQL("COPY (SELECT {cols} FROM {tbl}) TO STDOUT WITH (FORMAT csv)").format(
        cols=sql.SQL(COPY_COLUMNS[table]), tbl=sql.Identifier(table)
    )
    async with cur.copy(query) as cp:
        rows = 0
        with open(path, "wb") as fp:
            async for chunk in cp:
                fp.write(chunk)
                # CSV 每行以换行结束（含最后一行），按块计数，不缓存全表。
                rows += bytes(chunk).count(b"\n")
    return rows


async def _stream_copy_from_file(cur, table: str, path: str) -> int:
    """把本地备份文件流式 COPY 回一张表，返回导入的行数。"""
    query = sql.SQL("COPY {tbl} ({cols}) FROM STDIN WITH (FORMAT csv)").format(
        tbl=sql.Identifier(table), cols=sql.SQL(COPY_COLUMNS[table])
    )

    async def feed():
        # 在线程里做阻塞式文件分块读，事件循环（报表接单）不被卡住；
        # 每次只持有一个 1 MiB 块，大表也不会整体进内存。
        with open(path, "rb") as fp:
            while True:
                chunk = await asyncio.to_thread(fp.read, COPY_CHUNK)
                if not chunk:
                    break
                yield chunk

    async with cur.copy(query) as cp:
        async for chunk in feed():
            await cp.write(chunk)
    return cur.rowcount


async def _snapshot_backup(
    admin_dsn: str,
    targets: _Targets,
    inject_failure: bool,
    backup_delay_ms: int = 0,
) -> dict[str, Any]:
    """在原库的一个只读快照事务里取基准并流式备份，返回备份信息与基准。"""
    conn = await psycopg.AsyncConnection.connect(admin_dsn)
    started = time.monotonic()
    snapshot_id: Optional[str] = None
    try:
        # REPEATABLE READ READ ONLY：整条事务（基准查询 + 两次 COPY）看到
        # 同一个快照；只读事务不会与原库的口径发布互相阻塞。
        await conn.set_isolation_level(psycopg.IsolationLevel.REPEATABLE_READ)
        await conn.set_read_only(True)
        async with conn.transaction():
            async with conn.cursor() as cur:
                await cur.execute("SELECT pg_export_snapshot()")
                snapshot_id = (await cur.fetchone())[0]

                # --- 核对基准，与备份取自同一快照 ---
                await cur.execute(
                    "SELECT site_code, count(*), coalesce(sum(weight_kg), 0) "
                    "FROM waybills GROUP BY site_code ORDER BY site_code"
                )
                baseline_sites = {
                    row[0]: {"piece_count": row[1], "total_weight_kg": str(row[2])}
                    for row in await cur.fetchall()
                }
                await cur.execute(
                    "SELECT version, metric, label FROM report_calibers "
                    "ORDER BY version DESC LIMIT 1"
                )
                row = await cur.fetchone()
                if row is None:
                    raise DrillError(STAGE_SNAPSHOT, "report_calibers 为空，快照中没有口径")
                baseline_caliber = {"version": row[0], "metric": row[1], "label": row[2]}

                if backup_delay_ms:
                    # 自测用：在快照已取、COPY 未开始时挂起，给“备份期间
                    # 发布新口径”留出可观测窗口；快照事务仍然打开。
                    await asyncio.sleep(backup_delay_ms / 1000.0)

                # --- 流式备份两张表 ---
                backups: dict[str, Any] = {}
                for table in TABLES:
                    path = os.path.join(targets.tmp_dir, f"{table}.csv")
                    targets.backup_paths[table] = path
                    rows = await _stream_copy_to_file(cur, table, path)
                    backups[table] = {"rows": rows, "bytes": os.path.getsize(path)}
                    logger.info("snapshot backup %s: %s rows -> %s", table, rows, path)

                if inject_failure:
                    # 自测用：模拟备份阶段取数后写备份失败。基准已在同一
                    # 快照取得，随异常带回，仍可核对“备份期间发布”的隔离性。
                    raise DrillError(
                        STAGE_SNAPSHOT,
                        "injected failure after snapshot backup",
                        details={
                            "snapshot_id": snapshot_id,
                            "backups": backups,
                            "baseline_sites": baseline_sites,
                            "baseline_caliber": baseline_caliber,
                        },
                    )
        # 事务结束：快照在此释放（连接随后关闭）。
    except DrillError:
        raise
    except Exception as exc:
        raise DrillError(STAGE_SNAPSHOT, f"原库快照/备份失败: {exc}") from exc
    finally:
        await conn.close()
        logger.info("snapshot connection closed, snapshot %s released", snapshot_id)

    return {
        "snapshot_id": snapshot_id,
        "elapsed_ms": int((time.monotonic() - started) * 1000),
        "backups": backups,
        "baseline_sites": baseline_sites,
        "baseline_caliber": baseline_caliber,
    }


async def _create_temp_db(admin_dsn: str, tmp_db: str) -> None:
    """在同一实例上建临时库（autocommit，CREATE DATABASE 不能在事务里跑）。"""
    conn = await psycopg.AsyncConnection.connect(admin_dsn, autocommit=True)
    try:
        await conn.execute(
            sql.SQL("CREATE DATABASE {}").format(sql.Identifier(tmp_db))
        )
    finally:
        await conn.close()


async def _drop_temp_db(admin_dsn: str, tmp_db: str) -> None:
    """删临时库；FORCE 兜底踢掉残留连接（正常路径我们自己先关）。"""
    conn = await psycopg.AsyncConnection.connect(admin_dsn, autocommit=True)
    try:
        await conn.execute(
            sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(
                sql.Identifier(tmp_db)
            )
        )
    finally:
        await conn.close()


async def _restore(temp_dsn: str, targets: _Targets, inject_failure: bool) -> dict[str, Any]:
    """临时库建表并从备份文件流式还原，返回每张表的导入行数。"""
    conn = await psycopg.AsyncConnection.connect(temp_dsn)
    try:
        async with conn.transaction():
            async with conn.cursor() as cur:
                await cur.execute(SCHEMA_SQL)
                restored: dict[str, int] = {}
                for table in TABLES:
                    rows = await _stream_copy_from_file(
                        cur, table, targets.backup_paths[table]
                    )
                    restored[table] = rows
                    logger.info("restore into temp db %s: %s rows", table, rows)
                if inject_failure:
                    # 自测用：模拟还原阶段失败（事务回滚，临时库留空表，
                    # 清理阶段负责把它删掉）。
                    raise DrillError(STAGE_RESTORE, "injected failure during restore")
    except DrillError:
        raise
    except Exception as exc:
        raise DrillError(STAGE_RESTORE, f"临时库还原失败: {exc}") from exc
    finally:
        await conn.close()
    return restored


async def _tamper_temp_db(temp_dsn: str) -> dict[str, str]:
    """自测用：还原后篡改临时库，制造站点与口径两类差异，返回篡改摘要。"""
    conn = await psycopg.AsyncConnection.connect(temp_dsn, autocommit=True)
    try:
        async with conn.cursor() as cur:
            await cur.execute(
                "DELETE FROM waybills WHERE ctid IN ("
                "SELECT ctid FROM waybills ORDER BY id LIMIT 1) RETURNING site_code"
            )
            tampered_site = (await cur.fetchone())[0]
            await cur.execute(
                "UPDATE report_calibers SET label = '被篡改的口径' "
                "WHERE version = (SELECT max(version) FROM report_calibers)"
            )
    finally:
        await conn.close()
    return {"site_code": tampered_site}


async def _verify(
    temp_dsn: str,
    baseline_sites: dict[str, dict[str, Any]],
    baseline_caliber: dict[str, Any],
) -> dict[str, Any]:
    """临时库逐站点件数/重量、最新口径与原快照基准比对。"""
    conn = await psycopg.AsyncConnection.connect(temp_dsn)
    try:
        async with conn.cursor() as cur:
            await cur.execute(
                "SELECT site_code, count(*), coalesce(sum(weight_kg), 0) "
                "FROM waybills GROUP BY site_code ORDER BY site_code"
            )
            temp_sites = {
                row[0]: {"piece_count": row[1], "total_weight_kg": str(row[2])}
                for row in await cur.fetchall()
            }
            await cur.execute(
                "SELECT version, metric, label FROM report_calibers "
                "ORDER BY version DESC LIMIT 1"
            )
            row = await cur.fetchone()
            temp_caliber = (
                {"version": row[0], "metric": row[1], "label": row[2]}
                if row
                else None
            )
    except Exception as exc:
        raise DrillError(STAGE_VERIFY, f"临时库核对查询失败: {exc}") from exc
    finally:
        await conn.close()

    site_checks: list[dict[str, Any]] = []
    all_sites = sorted(set(baseline_sites) | set(temp_sites))
    sites_ok = True
    for site in all_sites:
        base = baseline_sites.get(site)
        temp = temp_sites.get(site)
        diffs: list[dict[str, Any]] = []
        if base is None or temp is None:
            sites_ok = False
            diffs.append(
                {"field": "site_presence", "snapshot": base, "temp_db": temp}
            )
        else:
            for field in ("piece_count", "total_weight_kg"):
                bv, tv = base[field], temp[field]
                if field == "total_weight_kg":
                    equal = Decimal(str(bv)) == Decimal(str(tv))
                else:
                    equal = bv == tv
                if not equal:
                    sites_ok = False
                    diffs.append({"field": field, "snapshot": bv, "temp_db": tv})
        site_checks.append(
            {
                "site_code": site,
                "passed": not diffs,
                "snapshot": base,
                "temp_db": temp,
                "differences": diffs,
            }
        )

    caliber_diffs: list[dict[str, Any]] = []
    caliber_ok = True
    if temp_caliber is None:
        caliber_ok = False
        caliber_diffs.append(
            {"field": "caliber_presence", "snapshot": baseline_caliber, "temp_db": None}
        )
    else:
        for field in ("version", "metric", "label"):
            if baseline_caliber[field] != temp_caliber[field]:
                caliber_ok = False
                caliber_diffs.append(
                    {
                        "field": field,
                        "snapshot": baseline_caliber[field],
                        "temp_db": temp_caliber[field],
                    }
                )

    return {
        "sites_ok": sites_ok,
        "site_checks": site_checks,
        "caliber_ok": caliber_ok,
        "caliber_check": {
            "passed": caliber_ok,
            "snapshot": baseline_caliber,
            "temp_db": temp_caliber,
            "differences": caliber_diffs,
        },
    }


async def run_recovery_drill(
    admin_dsn: str,
    fail_stage: Optional[str] = None,
    tamper_temp: bool = False,
    backup_delay_ms: int = 0,
) -> dict[str, Any]:
    """执行一次完整恢复演练，返回结构化结果（任何失败都不抛出）。"""
    drill_id = "drill_" + uuid.uuid4().hex[:12]
    tmp_db = f"report_recovery_{uuid.uuid4().hex[:12]}"
    tmp_dir = tempfile.mkdtemp(prefix=f"{drill_id}_")
    targets = _Targets(tmp_dir=tmp_dir, backup_paths={}, tmp_db=tmp_db)
    started = time.monotonic()

    result: dict[str, Any] = {
        "drill_id": drill_id,
        "passed": False,
        "stage": None,
        "error": None,
        "temp_database": tmp_db,
        "backup": None,
        "restored_rows": None,
        "tamper": None,
        "baseline": None,
        "checks": None,
        "cleanup": {"temp_database_dropped": False, "temp_files_removed": False,
                    "errors": []},
        "elapsed_ms": None,
    }

    try:
        backup_info = await _snapshot_backup(
            admin_dsn,
            targets,
            inject_failure=fail_stage == STAGE_SNAPSHOT,
            backup_delay_ms=backup_delay_ms,
        )
        result["backup"] = {
            "snapshot_id": backup_info["snapshot_id"],
            "snapshot_released": True,
            "streamed_chunk_bytes": COPY_CHUNK,
            "elapsed_ms": backup_info["elapsed_ms"],
            "tables": backup_info["backups"],
            "backup_dir": tmp_dir,
        }
        # 同时记下基准，便于失败注入时仍能核对快照口径。
        result["baseline"] = {
            "sites": backup_info["baseline_sites"],
            "caliber": backup_info["baseline_caliber"],
        }

        try:
            await _create_temp_db(admin_dsn, tmp_db)
        except Exception as exc:
            raise DrillError(STAGE_RESTORE, f"创建临时库失败: {exc}") from exc

        temp_dsn = psycopg.conninfo.make_conninfo(admin_dsn, dbname=tmp_db)
        result["restored_rows"] = await _restore(
            temp_dsn, targets, inject_failure=fail_stage == STAGE_RESTORE
        )
        if tamper_temp:
            # 自测用：故意篡改临时库，验证核对阶段能指出站点/口径差异。
            result["tamper"] = await _tamper_temp_db(temp_dsn)

        result["checks"] = await _verify(
            temp_dsn,
            backup_info["baseline_sites"],
            backup_info["baseline_caliber"],
        )
        checks = result["checks"]
        result["stage"] = STAGE_VERIFY
        result["passed"] = checks["sites_ok"] and checks["caliber_ok"]
    except DrillError as exc:
        result["stage"] = exc.stage
        result["error"] = exc.message
        if exc.details:
            # 备份阶段的故障注入：基准与备份已在同一快照取得，随结果返回。
            if "backups" in exc.details:
                result["backup"] = {
                    "snapshot_id": exc.details.get("snapshot_id"),
                    "snapshot_released": True,
                    "streamed_chunk_bytes": COPY_CHUNK,
                    "elapsed_ms": None,
                    "tables": exc.details["backups"],
                    "backup_dir": tmp_dir,
                }
            if "baseline_caliber" in exc.details:
                result["baseline"] = {
                    "sites": exc.details.get("baseline_sites"),
                    "caliber": exc.details["baseline_caliber"],
                }
        logger.warning("drill %s failed at stage %s: %s", drill_id, exc.stage, exc.message)
    except Exception as exc:  # 兜底：任何意外也标明阶段并走清理
        result["stage"] = result["stage"] or STAGE_CLEANUP
        result["error"] = f"未预期错误: {exc}"
        logger.exception("drill %s unexpected error", drill_id)
    finally:
        # 清理临时库与临时文件，成功失败都执行；清理错误只记录，不掩盖主结论。
        try:
            await _drop_temp_db(admin_dsn, tmp_db)
            result["cleanup"]["temp_database_dropped"] = True
        except Exception as exc:
            result["cleanup"]["errors"].append(f"drop temp database: {exc}")
            logger.exception("drill %s cleanup: drop database failed", drill_id)
        try:
            for path in list(targets.backup_paths.values()):
                if os.path.exists(path):
                    os.remove(path)
            os.rmdir(tmp_dir)
            result["cleanup"]["temp_files_removed"] = True
        except OSError as exc:
            result["cleanup"]["errors"].append(f"remove temp files: {exc}")

        result["elapsed_ms"] = int((time.monotonic() - started) * 1000)
        if result["passed"]:
            result["stage"] = "completed"
    return result
