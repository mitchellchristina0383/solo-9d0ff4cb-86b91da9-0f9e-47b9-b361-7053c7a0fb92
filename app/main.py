"""FastAPI application: delivery daily-report API.

Key behavior:

* ``GET /reports/daily`` snapshots the current caliber **at admission time**,
  before waiting for a pool connection, so a caliber change while queued does
  not affect the admitted query.
* ``POST /calibers/publish`` publishes a new caliber version (piece count ->
  weight, or vice versa); queries already admitted keep their old caliber.
"""
from __future__ import annotations

import logging
import os
from contextlib import asynccontextmanager
from typing import Optional

import asyncio
import psycopg
from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, Field

from .calibers import Caliber, next_caliber
from .db import init_db
from .pool import TwoConnectionPool
from .service import run_report

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logger = logging.getLogger("report.api")

DATABASE_URL = os.getenv(
    "DATABASE_URL", "postgresql://report:report@db:5432/report"
)


class CaliberOut(BaseModel):
    version: int
    metric: str
    label: str


class PublishIn(BaseModel):
    metric: Optional[str] = Field(default=None, pattern="^(piece_count|total_weight_kg)$")
    label: Optional[str] = None


class ReportOut(BaseModel):
    site_code: str
    report_value: str
    caliber: CaliberOut
    connection: dict
    prepared_statement_reused: bool
    prepares_on_connection: int
    executions_on_connection: int
    queued: bool
    delay_ms: int


state: dict = {}


@asynccontextmanager
async def lifespan(app: FastAPI):
    admin = await psycopg.AsyncConnection.connect(DATABASE_URL, autocommit=True)
    admin.prepare_threshold = None  # only the pool's report statements are prepared
    await init_db(admin)
    pool = TwoConnectionPool(DATABASE_URL, size=2)
    state["admin"] = admin
    state["pool"] = pool
    state["caliber_lock"] = asyncio.Lock()
    state["caliber"] = await _load_current_caliber(admin)
    logger.info("startup complete, current caliber: %s", state["caliber"])
    yield
    await pool.close()
    await admin.close()


app = FastAPI(
    title="配送日报报表 API",
    description="按站点查询配送日报；口径可从按件数切换为按重量。连接池固定 2 条连接。",
    version="1.0.0",
    lifespan=lifespan,
)


async def _load_current_caliber(admin) -> Caliber:
    cur = await admin.execute(
        "SELECT version, metric, label FROM report_calibers "
        "ORDER BY version DESC LIMIT 1"
    )
    row = await cur.fetchone()
    if row is None:  # pragma: no cover - init_db always seeds calibers
        raise RuntimeError("no caliber found in report_calibers")
    return Caliber(version=row[0], metric=row[1], label=row[2])


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.get("/calibers/current", response_model=CaliberOut)
async def current_caliber():
    return state["caliber"]


@app.post("/calibers/publish", response_model=CaliberOut)
async def publish_caliber(body: PublishIn):
    """Publish a new caliber version.

    Default: toggle between piece count and weight. Already-admitted (queued
    or running) queries are unaffected because they hold a caliber snapshot.
    """
    lock = state["caliber_lock"]
    admin = state["admin"]
    async with lock:
        current: Caliber = state["caliber"]
        if body.metric and body.metric != current.metric:
            metric, label = body.metric, body.label or (
                "按重量(kg)统计" if metric == "total_weight_kg" else "按件数统计"
            )
        elif body.metric == current.metric:
            raise HTTPException(409, f"caliber {body.metric} is already the current metric")
        else:
            metric, label = next_caliber(current)
        new_version = current.version + 1
        await admin.execute(
            "INSERT INTO report_calibers(version, metric, label) VALUES (%s, %s, %s)",
            (new_version, metric, label),
        )
        new_caliber = Caliber(version=new_version, metric=metric, label=label)
        state["caliber"] = new_caliber
        logger.info("published new caliber: %s", new_caliber)
        return new_caliber


@app.get("/reports/daily", response_model=ReportOut)
async def daily_report(
    site_code: str = Query(..., description="站点编码，如 SHA / BJ / GZ"),
    delay_ms: int = Query(0, ge=0, le=30000, description="持有连接的延时（毫秒），便于试排队"),
    fail: bool = Query(False, description="置 true 触发一次报错，验证连接池名额恢复"),
):
    pool: TwoConnectionPool = state["pool"]
    # 受理即认定口径：在排队等连接之前抓取口径快照。
    caliber: Caliber = state["caliber"]
    admitted_version = caliber.version
    queued = pool.checked_out >= pool.size and pool.idle_count == 0
    logger.info(
        "admit query site=%s caliber=v%s queued=%s (checked_out=%s)",
        site_code,
        admitted_version,
        queued,
        pool.checked_out,
    )
    try:
        result = await run_report(pool, caliber, site_code, delay_ms=delay_ms, fail=fail)
    except Exception as exc:
        logger.exception("report query failed: %s", exc)
        raise HTTPException(status_code=500, detail=f"query execution error: {exc}")

    if result.caliber.version != state["caliber"].version:
        logger.info(
            "query executed under admitted v%s while current caliber is v%s",
            result.caliber.version,
            state["caliber"].version,
        )

    return ReportOut(
        site_code=site_code,
        report_value=str(result.value),
        caliber=CaliberOut(
            version=result.caliber.version,
            metric=result.caliber.metric,
            label=result.caliber.label,
        ),
        connection={
            "conn_no": result.conn_no,
            "backend_pid": result.backend_pid,
        },
        prepared_statement_reused=result.prepared_reused,
        prepares_on_connection=result.prepares,
        executions_on_connection=result.executions,
        queued=queued,
        delay_ms=delay_ms,
    )


@app.get("/waybills")
async def list_waybills():
    admin = state["admin"]
    cur = await admin.execute(
        "SELECT waybill_no, site_code, weight_kg FROM waybills ORDER BY id"
    )
    rows = await cur.fetchall()
    return [
        {"waybill_no": r[0], "site_code": r[1], "weight_kg": str(r[2])} for r in rows
    ]


@app.get("/debug/pool")
async def pool_status():
    """Inspect pool slots and the (single) prepared statement per connection.

    Server-side statement names come straight from pg_prepared_statements,
    proving each physical connection holds at most one prepared statement.
    """
    return await state["pool"].astatus()
