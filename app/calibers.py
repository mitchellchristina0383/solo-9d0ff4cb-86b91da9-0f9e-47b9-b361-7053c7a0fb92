"""Report caliber (口径) definitions.

A caliber snapshot is taken *before* a connection is acquired, so a query
keeps executing under the caliber that was current at admission time even if
a new caliber is published while the query is queued.
"""
from dataclasses import dataclass


@dataclass(frozen=True)
class Caliber:
    version: int
    metric: str
    label: str

    @property
    def statement_name(self) -> str:
        # One prepared statement name per caliber; each connection keeps at
        # most one of them prepared at any time.
        return f"report_stmt_v{self.version}"

    @property
    def prepare_sql(self) -> str:
        if self.metric == "piece_count":
            aggregate = "count(*)"
        elif self.metric == "total_weight_kg":
            aggregate = "coalesce(sum(weight_kg), 0)"
        else:  # pragma: no cover - guarded by CHECK constraint in DB
            raise ValueError(f"unknown metric: {self.metric}")
        return (
            f"PREPARE {self.statement_name} (text) AS "
            f"SELECT {aggregate} AS report_value "
            "FROM waybills WHERE site_code = $1"
        )


# The next metric to use when a new caliber is published.
_NEXT_METRIC = {
    "piece_count": "total_weight_kg",
    "total_weight_kg": "piece_count",
}
_NEXT_LABEL = {
    "piece_count": "按重量(kg)统计",
    "total_weight_kg": "按件数统计",
}


def next_caliber(current: "Caliber") -> tuple[str, str]:
    return _NEXT_METRIC[current.metric], _NEXT_LABEL[current.metric]
