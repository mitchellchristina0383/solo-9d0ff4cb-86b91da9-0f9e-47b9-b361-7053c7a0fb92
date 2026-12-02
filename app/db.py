"""Database schema and sample data for the delivery daily-report service."""

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS waybills (
    id          BIGSERIAL PRIMARY KEY,
    waybill_no  TEXT NOT NULL UNIQUE,
    site_code   TEXT NOT NULL,
    weight_kg   NUMERIC(12, 3) NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_waybills_site ON waybills(site_code);

CREATE TABLE IF NOT EXISTS report_calibers (
    version      INTEGER PRIMARY KEY,
    metric       TEXT NOT NULL CHECK (metric IN ('piece_count', 'total_weight_kg')),
    label        TEXT NOT NULL,
    published_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""

# Built-in waybill sample: three sites, several shipments each.
SEED_WAYBILLS = [
    # (waybill_no, site_code, weight_kg)
    ("WB-1001", "SHA", 12.5),
    ("WB-1002", "SHA", 3.25),
    ("WB-1003", "SHA", 27.0),
    ("WB-1004", "SHA", 8.75),
    ("WB-2001", "BJ",  5.0),
    ("WB-2002", "BJ",  19.4),
    ("WB-2003", "BJ",  2.1),
    ("WB-3001", "GZ",  33.625),
    ("WB-3002", "GZ",  7.875),
]

SEED_CALIBERS = [
    # version 1: 按件数（旧口径）
    (1, "piece_count", "按件数统计"),
    # version 2: 按重量（新口径，配送日报切换口径）
    (2, "total_weight_kg", "按重量(kg)统计"),
]


async def init_db(conn) -> None:
    """Create schema and seed sample data. Idempotent."""
    async with conn.transaction():
        await conn.execute(SCHEMA_SQL)
        async with conn.cursor() as cur:
            await cur.executemany(
                "INSERT INTO waybills(waybill_no, site_code, weight_kg) "
                "VALUES (%s, %s, %s) ON CONFLICT (waybill_no) DO NOTHING",
                SEED_WAYBILLS,
            )
            await cur.executemany(
                "INSERT INTO report_calibers(version, metric, label) "
                "VALUES (%s, %s, %s) ON CONFLICT (version) DO NOTHING",
                SEED_CALIBERS,
            )
