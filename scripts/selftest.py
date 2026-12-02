"""End-to-end self-test for the delivery-report API.

Verifies the behaviors required by the task:

1. Caliber switch while a query is queued: the admitted query keeps its
   admission-time caliber; later queries use the new caliber.
2. While an old-version query is running on one of the two connections, the
   new version can run on the other (idle) connection.
3. Each connection keeps at most one prepared statement; repeated queries of
   the same caliber reuse it (no re-PREPARE on a connection revisit).
4. A failing query returns an error and the pool recovers the slot, so later
   queries still work.

The script is state-robust: it never hard-codes caliber version numbers or
cumulative prepare counters, but takes baselines and compares relative to
them, so it can run repeatedly against the same service.

Uses only the Python standard library.

Usage:
    python scripts/selftest.py [base_url]
"""
from __future__ import annotations

import json
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
SITE = "SHA"
PASS = 0
FAIL = 0


def call(method: str, path: str, body: dict | None = None, timeout: float = 30):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read().decode())


def check(name: str, ok: bool, detail: str = "") -> None:
    global PASS, FAIL
    if ok:
        PASS += 1
        print(f"  [PASS] {name}")
    else:
        FAIL += 1
        print(f"  [FAIL] {name} {detail}")


def get(path: str):
    return call("GET", path)


def pool_snapshot() -> dict:
    _, snap = get("/debug/pool")
    return snap


def conn_index(snap: dict) -> dict:
    return {c["conn_no"]: c for c in snap["idle_connections"]}


def current_caliber() -> dict:
    return get("/calibers/current")[1]


def ensure_metric(metric: str) -> dict:
    """Publish until the current caliber uses ``metric``; return it."""
    cur = current_caliber()
    if cur["metric"] == metric:
        return cur
    _, cur = call("POST", "/calibers/publish", {})
    assert cur["metric"] == metric, f"expected {metric}, got {cur}"
    return cur


def wait_healthy() -> None:
    for _ in range(60):
        try:
            status, _ = get("/health")
            if status == 200:
                return
        except Exception:
            pass
        time.sleep(0.5)
    raise RuntimeError("API did not become healthy")


def main() -> int:
    print(f"== self-test against {BASE} ==")
    wait_healthy()
    piece = ensure_metric("piece_count")
    print(f"    baseline caliber: v{piece['version']} ({piece['metric']})")

    # ------------------------------------------------------------------ data
    print("[1] sample data & caliber basics")
    _, waybills = get("/waybills")
    sha = [w for w in waybills if w["site_code"] == SITE]
    expected_pieces = len(sha)
    expected_weight = round(sum(float(w["weight_kg"]) for w in sha), 3)
    check("sample waybills seeded (>= 9 rows)", len(waybills) >= 9, str(len(waybills)))

    status, r = get(f"/reports/daily?site_code={SITE}")
    check("piece-caliber report returns piece count",
          status == 200 and r["report_value"] == str(expected_pieces), f"{status} {r}")
    check("metric is piece_count", r["caliber"]["metric"] == "piece_count")

    weight = ensure_metric("total_weight_kg")
    status, rw = get(f"/reports/daily?site_code={SITE}")
    check("weight-caliber report returns sum of weights",
          status == 200
          and rw["caliber"]["metric"] == "total_weight_kg"
          and float(rw["report_value"]) == expected_weight,
          f"{status} {rw} vs {expected_weight}")
    check("other sites are queryable",
          get("/reports/daily?site_code=BJ")[0] == 200
          and get("/reports/daily?site_code=GZ")[0] == 200)

    # ----------------------------------------- prepared statement reuse (1/con)
    print("[2] at most one prepared statement per connection; reuse on revisit")
    before = pool_snapshot()
    check("pool size is 2", before["size"] == 2, str(before))
    # Burst enough same-caliber queries that each connection is revisited.
    burst = [get(f"/reports/daily?site_code={SITE}")[1] for _ in range(4)]
    check("all burst queries use the same caliber",
          all(b["caliber"]["version"] == weight["version"] for b in burst),
          str([b["caliber"]["version"] for b in burst]))
    reused = [b for b in burst if b["prepared_statement_reused"]]
    check("revisited connections REUSE their prepared statement",
          len(reused) >= 2, f"reused responses: {len(reused)} / 4")
    after = pool_snapshot()
    b_idx, a_idx = conn_index(before), conn_index(after)
    check("every opened connection caches exactly 1 prepared statement",
          len(a_idx) >= 1
          and all(isinstance(c["prepared_caliber"], int) for c in a_idx.values()),
          str(after))
    check("no connection re-PREPARED during same-caliber burst",
          all(a_idx[no]["prepares"] == b_idx[no]["prepares"] for no in a_idx),
          f"before={b_idx} after={a_idx}")
    check("execution counters advanced while prepare counters did not",
          sum(a_idx[no]["executions"] - b_idx[no]["executions"] for no in a_idx) == 4,
          f"before={b_idx} after={a_idx}")
    check("each connection's cached statement is the current caliber",
          all(c["prepared_caliber"] == weight["version"] for c in a_idx.values()),
          str(after))
    check("server-side: each connection holds exactly ONE prepared statement",
          all(len(c["server_prepared_statements"]) == 1
              and c["server_prepared_statements"][0] == f"report_stmt_v{weight['version']}"
              for c in after["idle_connections"]),
          str([c["server_prepared_statements"] for c in after["idle_connections"]]))

    # --------------------------------------- new version runs on idle connection
    print("[3] old version running on conn#1; new version takes idle conn#2")
    piece = ensure_metric("piece_count")
    # Warm both connections under the old caliber so both have it prepared.
    get(f"/reports/daily?site_code={SITE}")
    get(f"/reports/daily?site_code={SITE}")
    admitted_v = current_caliber()["version"]
    with ThreadPoolExecutor(max_workers=1) as ex:
        fut_old = ex.submit(
            call, "GET", f"/reports/daily?site_code={SITE}&delay_ms=2500", timeout=30
        )
        time.sleep(0.8)  # old-caliber query now occupies one connection
        busy = pool_snapshot()
        check("one connection checked out while old query runs",
              busy["checked_out"] == 1, str(busy))

        status, new_cal = call("POST", "/calibers/publish", {})
        check("new caliber published (weight)",
              status == 200 and new_cal["metric"] == "total_weight_kg"
              and new_cal["version"] == admitted_v + 1, f"{status} {new_cal}")

        status, new_q = get(f"/reports/daily?site_code={SITE}")
        old_status, old_q = fut_old.result()
        check("new-caliber query succeeds while old one is still running",
              status == 200, str(new_q))
        check("new query uses the new caliber (weight)",
              new_q["caliber"]["version"] == new_cal["version"]
              and new_q["caliber"]["metric"] == "total_weight_kg", str(new_q["caliber"]))
        check("new query value equals sum of weights",
              float(new_q["report_value"]) == expected_weight, str(new_q["report_value"]))
        check("old and new queries run on DIFFERENT connections",
              old_q["connection"]["conn_no"] != new_q["connection"]["conn_no"],
              f"{old_q['connection']} vs {new_q['connection']}")
        check("running old query kept its ADMITTED caliber",
              old_status == 200 and old_q["caliber"]["version"] == admitted_v
              and old_q["caliber"]["metric"] == "piece_count",
              f"{old_status} {old_q['caliber']}")

    # --------------------------------------------- queue + switch while waiting
    print("[4] queued query keeps admission-time caliber after a switch")
    weight = ensure_metric("total_weight_kg")
    with ThreadPoolExecutor(max_workers=3) as ex:
        busy_futs = [
            ex.submit(call, "GET", f"/reports/daily?site_code={SITE}&delay_ms=3000",
                      timeout=40)
            for _ in range(2)
        ]
        time.sleep(0.8)
        full = pool_snapshot()
        check("both connections busy (third query will queue)",
              full["checked_out"] == 2 and full["opened"] == 2, str(full))

        # Admission happens here: snapshot is taken before waiting for a slot.
        admitted = current_caliber()
        queued_fut = ex.submit(
            call, "GET", f"/reports/daily?site_code={SITE}&delay_ms=0", timeout=40
        )
        time.sleep(0.5)
        waiting = pool_snapshot()
        check("third query is queued (waiters >= 1)", waiting["waiters"] >= 1,
              str(waiting))

        status, switched = call("POST", "/calibers/publish", {})
        check("new caliber published while query waits",
              status == 200 and switched["version"] == admitted["version"] + 1
              and switched["metric"] == "piece_count", str(switched))

        q_status, queued = queued_fut.result()
        for f in busy_futs:
            f.result()
        check("queued query returns 200", q_status == 200, str(queued))
        check("queued query executed under its ADMITTED caliber, not the new one",
              queued["caliber"]["version"] == admitted["version"]
              and queued["caliber"]["metric"] == "total_weight_kg",
              f"admitted=v{admitted['version']} got={queued['caliber']}")
        _, after_q = get(f"/reports/daily?site_code={SITE}")
        check("subsequent query uses the new current caliber",
              after_q["caliber"]["version"] == switched["version"]
              and after_q["caliber"]["metric"] == "piece_count",
              str(after_q["caliber"]))

    # ------------------------- caliber switch replaces the single prepared stmt
    print("[5] switching caliber replaces (never stacks) prepared statements")
    piece = ensure_metric("piece_count")
    base = conn_index(pool_snapshot())
    weight = call("POST", "/calibers/publish", {})[1]
    _, switched_q = get(f"/reports/daily?site_code={SITE}")
    check("first query after switch re-PREPARES (cannot reuse old statement)",
          switched_q["prepared_statement_reused"] is False
          and switched_q["caliber"]["version"] == weight["version"],
          str(switched_q))
    # Revisit every connection under the new caliber. The first touch of a
    # connection still caching the old statement must re-PREPARE; afterwards
    # every revisit reuses.
    revisit = [get(f"/reports/daily?site_code={SITE}")[1] for _ in range(4)]
    check("first touch per connection re-prepares, no more than one per conn",
          sum(1 for q in revisit if not q["prepared_statement_reused"]) <= 2,
          str([q["prepared_statement_reused"] for q in revisit]))
    reuse_round = [get(f"/reports/daily?site_code={SITE}")[1] for _ in range(2)]
    check("later same-caliber queries reuse the new statement",
          all(q["prepared_statement_reused"] for q in reuse_round),
          str([q["prepared_statement_reused"] for q in reuse_round]))
    final = conn_index(pool_snapshot())
    check("each connection prepared the new caliber exactly once more",
          all(final[no]["prepares"] == base[no]["prepares"] + 1 for no in final),
          f"base={base} final={final}")
    check("each connection caches only the new caliber statement",
          all(c["prepared_caliber"] == weight["version"] for c in final.values()),
          str(final))
    check("server-side: no psycopg auto statements, only the report statement",
          all(c["server_prepared_statements"] == [f"report_stmt_v{weight['version']}"]
              for c in pool_snapshot()["idle_connections"]),
          str([c["server_prepared_statements"]
               for c in pool_snapshot()["idle_connections"]]))

    # ----------------------------------------------------------- error recovery
    print("[6] failing query returns error and pool slot is recovered")
    status, err = get("/reports/daily?site_code=SHA&fail=true")
    check("failing query returns HTTP 500 with error detail",
          status == 500 and "query execution error" in err["detail"], f"{status} {err}")
    time.sleep(0.3)
    recovered_pool = pool_snapshot()
    check("pool keeps 2 usable slots after the error",
          recovered_pool["opened"] == 2
          and recovered_pool["checked_out"] == 0
          and recovered_pool["waiters"] == 0, str(recovered_pool))
    status, recovered = get(f"/reports/daily?site_code={SITE}")
    check("query after the failure works normally", status == 200, f"{status} {recovered}")
    with ThreadPoolExecutor(max_workers=2) as ex:
        rs = list(ex.map(
            lambda _: get(f"/reports/daily?site_code={SITE}&delay_ms=500"), range(2)))
    check("two concurrent queries both succeed after recovery",
          all(s == 200 for s, _ in rs), str([s for s, _ in rs]))
    check("pool still reports exactly 2 connections",
          pool_snapshot()["opened"] == 2)

    print(f"\n== result: {PASS} passed, {FAIL} failed ==")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
