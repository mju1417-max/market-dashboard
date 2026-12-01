"""Measured-latency audit: can the current collector actually deliver a 'timely' scan?

Uses the live UP snapshot's receipts (received_at) for 2026-11-20..11-24:
  for every 5-minute decision slot (bar close), take the freshest bar a scan
  could legally use at cutoff = decision - lag, and check whether that bar had
  been received by the decision time. Reports availability per lag and the
  reached latency percentiles, plus how many candidate signals would have been
  actionable in real time.
"""
import json, os
import duckdb

HERE = os.path.dirname(os.path.abspath(__file__))
BASE = os.path.dirname(HERE)
ART = os.path.join(BASE, "artifacts")


def main():
    con = duckdb.connect()
    con.execute("SET memory_limit='900MB'")
    con.execute("SET threads=2")
    con.execute(f"SET temp_directory='{os.path.join(BASE,'duckdb_tmp')}'")
    bars = f"{BASE}/parquet_store/bars/market=UP/src=live/date=*/*.parquet"
    rec = f"{BASE}/parquet_store/receipts/market=UP/src=live/date=*/*.parquet"
    out = {"period": None, "per_lag": {}}
    rng = con.execute(f"SELECT min(to_timestamp(ts)), max(to_timestamp(ts)) FROM read_parquet('{bars}')").fetchone()
    rrng = con.execute(f"SELECT min(to_timestamp(ts)), max(to_timestamp(ts)) FROM read_parquet('{rec}')").fetchone()
    out["bars_range"] = [str(rng[0]), str(rng[1])]
    out["receipts_range"] = [str(rrng[0]), str(rrng[1])]
    # decision slots: bars on the 5-minute grid inside the receipt period
    for lag in (60, 300, 600):
        q = f"""
        WITH grid AS (
          SELECT symbol, ts AS sig_ts, ts + 60 AS decision_ts
          FROM read_parquet('{bars}')
          WHERE ts % 300 = 0 AND ts + 60 BETWEEN epoch(TIMESTAMP '{rrng[0]}') AND epoch(TIMESTAMP '{rrng[1]}')
        ), used AS (
          SELECT g.symbol, g.decision_ts,
                 (SELECT max(b2.ts) FROM read_parquet('{bars}') b2
                   WHERE b2.symbol = g.symbol AND b2.ts <= g.decision_ts - {lag} - 60) AS used_ts
          FROM grid g
        )
        SELECT count(*) n_slots,
               count(used_ts) n_with_bar,
               sum(CASE WHEN r.received_at IS NOT NULL AND r.received_at <= u.decision_ts THEN 1 ELSE 0 END) n_available,
               median(u.decision_ts - r.received_at) FILTER (WHERE r.received_at <= u.decision_ts) med_headroom_sec
        FROM used u
        LEFT JOIN read_parquet('{rec}') r ON r.symbol = u.symbol AND r.ts = u.used_ts
        """
        row = con.execute(q).fetchone()
        out["per_lag"][str(lag)] = {"slots": row[0], "with_bar": row[1], "available": row[2],
                                    "available_pct": round(100.0 * (row[2] or 0) / max(1, row[0]), 2),
                                    "median_headroom_sec": row[3]}
        print(lag, out["per_lag"][str(lag)], flush=True)
    # actual receipt delay distribution for the period
    d = con.execute(f"""
      SELECT count(*),
             quantile_cont(received_at - ts - 60, 0.5),
             quantile_cont(received_at - ts - 60, 0.9),
             sum(CASE WHEN received_at - ts - 60 <= 60 THEN 1 ELSE 0 END)
      FROM read_parquet('{rec}')""").fetchone()
    out["delay"] = {"rows": d[0], "p50_sec": d[1], "p90_sec": d[2],
                    "within_60s_pct": round(100.0 * d[3] / max(1, d[0]), 2)}
    with open(os.path.join(ART, "latency_audit.json"), "w") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
    print(json.dumps(out, ensure_ascii=False, indent=1)[:1500])


if __name__ == "__main__":
    main()
