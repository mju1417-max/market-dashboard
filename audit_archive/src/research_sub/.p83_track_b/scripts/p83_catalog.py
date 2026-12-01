"""p83 data catalog: holdings vs actual research use, per market and source.

Reads the parquet store (fast, same numbers as the parity-checked SQLite) and
writes research/.p83_track_b/artifacts/data_catalog.json + a markdown table.
"""
import json, os, glob

HERE = os.path.dirname(os.path.abspath(__file__))
BASE = os.path.dirname(HERE)
STORE = os.path.join(BASE, "parquet_store")


def duck():
    import duckdb
    con = duckdb.connect()
    con.execute("SET memory_limit='900MB'")
    con.execute("SET threads=2")
    con.execute(f"SET temp_directory='{os.path.join(BASE,'duckdb_tmp')}'")
    return con


def main():
    con = duck()
    out = {"generated_hint": "2026-11-24 KST", "sources": {}, "official_up_90d": {}, "utilization": {}}
    for mk in ["UP", "KR", "US"]:
        srcdirs = sorted(glob.glob(os.path.join(STORE, "bars", f"market={mk}", "src=*")))
        for src in [os.path.basename(d).split("=", 1)[1] for d in srcdirs]:
            g = os.path.join(STORE, "bars", f"market={mk}", f"src={src}", "date=*", "*.parquet")
            if not glob.glob(g):
                continue
            r = con.execute(f"""
              SELECT count(*), count(DISTINCT symbol), min(ts), max(ts), count(DISTINCT session_date),
                     sum(CASE WHEN volume>0 THEN 1 ELSE 0 END)
              FROM read_parquet('{g}')""").fetchone()
            days = con.execute(
                f"SELECT CAST(session_date AS VARCHAR), count(*), count(DISTINCT symbol) FROM read_parquet('{g}') "
                f"GROUP BY 1 ORDER BY 1").fetchall()
            rgb = os.path.join(STORE, "receipts", f"market={mk}", f"src={src}", "date=*", "*.parquet")
            rec = None
            if glob.glob(rgb):
                try:
                    rec = con.execute(f"""
                      SELECT count(*), count(DISTINCT symbol), min(ts), max(ts),
                             quantile_cont(received_at - ts - 60, 0.5),
                             quantile_cont(received_at - ts - 60, 0.9),
                             quantile_cont(received_at - ts - 60, 0.99),
                             sum(CASE WHEN received_at - ts - 60 <= 60 THEN 1 ELSE 0 END)
                      FROM read_parquet('{rgb}')""").fetchone()
                    cov = con.execute(f"""
                      SELECT count(*) FROM read_parquet('{g}') b
                      WHERE EXISTS (SELECT 1 FROM read_parquet('{rgb}') r WHERE r.symbol=b.symbol AND r.ts=b.ts)""").fetchone()[0]
                except Exception as e:
                    rec = ("err", str(e)[:120])
                    cov = None
            size = sum(os.path.getsize(p) for p in glob.glob(g)) + (sum(os.path.getsize(p) for p in glob.glob(rgb)) if glob.glob(rgb) else 0)
            out["sources"][f"{mk}/{src}"] = {
                "bars": r[0], "symbols": r[1], "first_ts": r[2], "last_ts": r[3],
                "session_days": r[4], "bars_with_volume": r[5], "per_day": [[d[0], d[1], d[2]] for d in days],
                "parquet_bytes": size,
                "receipts": ({"rows": rec[0], "symbols": rec[1], "first_ts": rec[2], "last_ts": rec[3],
                              "lag_p50_sec": rec[4], "lag_p90_sec": rec[5], "lag_p99_sec": rec[6],
                              "lag_le_60s": rec[7], "bars_with_receipt": cov,
                              "coverage_pct": round(100.0 * cov / r[0], 3) if cov is not None else None}
                             if rec and rec[0] != "err" else rec),
            }
            print(mk, src, r, "receipts", (rec[0] if rec else None), flush=True)

    # official UP 90-day archive (already parquet from the 64th round)
    man = os.path.join("<WORKSPACE>/research/.p64_long_data", "manifest.jsonl")
    covp = "<WORKSPACE>/research/.p64_long_data/coverage.json"
    if os.path.exists(covp):
        cov = json.load(open(covp))
        out["official_up_90d"] = {
            "path": "<WORKSPACE>/research/.p64_long_data/bars (12 parquet files)",
            "totals": cov.get("totals"),
            "source": "crix-data.upbit.com official daily 1m zips, checksum-matched (manifest.jsonl)",
            "manifest_lines": sum(1 for _ in open(man)) if os.path.exists(man) else None,
        }
    out["utilization"] = {
        "UP_live_1m": "GEN3/UPBIT_S1 forward ledgers (read every 5 min since 2026-11-18), ZVOL, shadow scans",
        "UP_official_90d": "64th round OOS (WATCH 90-day +5% AUC), 65th/79th event studies; 13,638,640 bars 2026-08-24~2026-11-21",
        "KR_1m_live_archive": "KR intraday surge_miner --stage / S3; live since 2026-11-18, archive 2026-11-10~2026-11-23",
        "KR_daily_S16_VCP": "daily bars only: kr_s16_data.db 340,174 rows / 2,740 symbols; kr_vcp_data.db 707,694 rows / 1,000 symbols — the 1-minute KR bars are NOT used by these daily strategies",
        "US_1m": "US_GEN16 / wave forward ledgers and strategy_lab; frozen 81st snapshot 5,360,371 bars / 2,210 symbols",
        "not_used": "KR 1m bars are held but no validated intraday formula uses them beyond exploratory scans; US pre-market bars are research-only (no volume/execution proof)",
    }
    os.makedirs(os.path.join(BASE, "artifacts"), exist_ok=True)
    with open(os.path.join(BASE, "artifacts", "data_catalog.json"), "w") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
    print(json.dumps({k: {"bars": v.get("bars"), "symbols": v.get("symbols"),
                          "days": v.get("session_days"),
                          "receipt_cov": (v.get("receipts") or {}).get("coverage_pct") if isinstance(v.get("receipts"), dict) else None}
                      for k, v in out["sources"].items()}, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
