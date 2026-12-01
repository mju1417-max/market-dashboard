#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""88차 19:14 감사 — 원장 통합 테이블 구축 (읽기 전용).

- GEN3: forward_trades_gen3.json(closed 600) + forward_trades_closed_archive.jsonl(전량) 병합·중복 제거
- ZVOL: forward_trades_zvol.json
- GEN2: forward_trades_gen2.json
- 산출: research/.p88b_1914/trades.pkl, ledger_counts.json
"""
from __future__ import annotations
import json, os, pickle
from datetime import datetime, timedelta, timezone
import pandas as pd
import numpy as np

WS = "<WORKSPACE>"
FS = os.environ.get("FT_STATE_DIR") or os.path.join(WS, "scheduled-actions", "📊-업비트-전진검증-채점", "state")
OUT = os.path.join(WS, "research", ".p88b_1914")
KST = timezone(timedelta(hours=9))
FEE, SLIP = 0.0005, 0.0005


def ep(s):
    return int(datetime.fromisoformat(s).replace(tzinfo=KST).timestamp())


def load_g3():
    d = json.load(open(os.path.join(FS, "forward_trades_gen3.json")))
    rows = {t["id"]: t for t in d.get("closed", [])}
    src = {"live": len(d.get("closed", []))}
    n_arch = 0
    for line in open(os.path.join(FS, "forward_trades_closed_archive.jsonl")):
        line = line.strip()
        if not line:
            continue
        o = json.loads(line)
        n_arch += 1
        src.setdefault(o.get("status"), 0)
        if o["id"] not in rows:
            rows[o["id"]] = o
            src[o.get("status")] = src.get(o.get("status"), 0) + 1
    return d, list(rows.values()), {"archive_lines": n_arch, "added_from_archive": src}


def load_other(name):
    d = json.load(open(os.path.join(FS, name)))
    return d, list(d.get("closed", [])), {}


def main():
    os.makedirs(OUT, exist_ok=True)
    g3s, g3all, g3meta = load_g3()
    zs, zall, _ = load_other("forward_trades_zvol.json")
    g2s, g2all, _ = load_other("forward_trades_gen2.json")

    def norm(t, book):
        o = dict(t)
        o["book"] = book
        o["strategy"] = t.get("strategy") or t.get("track") or book
        return o

    recs = []
    for t in g3all:
        if t.get("status") == "closed" and t.get("pnl_pct") is not None:
            recs.append(norm(t, "GEN3"))
    for t in zall:
        if t.get("status") == "closed" and t.get("pnl_pct") is not None:
            recs.append(norm(t, "ZVOL"))
    df = pd.DataFrame(recs)
    df["win"] = df["pnl_pct"] > 0
    df["exit_epoch"] = df["exit_ts_epoch"]
    df["settled_epoch"] = pd.to_datetime(df["settled_at"], format="mixed", errors="coerce").astype("int64") // 10**9
    df["day_kst"] = pd.to_datetime(df["settled_at"], format="mixed", utc=True).dt.tz_convert(KST).dt.strftime("%Y-%m-%d")
    df.to_pickle(os.path.join(OUT, "trades.pkl"))

    # ---------- 기준 시각별 건수 ----------
    cuts = ["2026-11-26T17:15:00", "2026-11-26T17:45:00", "2026-11-26T18:00:00", "2026-11-26T18:20:00",
            "2026-11-26T18:30:00", "2026-11-26T18:35:00", "2026-11-26T18:40:00", "2026-11-26T19:00:00",
            "2026-11-26T19:10:00", "2026-11-26T19:14:00", "2026-11-26T19:15:00", "2026-11-26T19:20:00"]
    counts = {}
    for w in cuts:
        e = ep(w)
        row = {}
        for b in ("GEN3", "ZVOL"):
            sub = df[(df.book == b) & (df.exit_epoch <= e)]
            row[b] = {"n": int(len(sub)), "wins": int(sub.win.sum()), "sum": round(float(sub.pnl_pct.sum()), 3)}
        row["total"] = row["GEN3"]["n"] + row["ZVOL"]["n"]
        row["total_wins"] = row["GEN3"]["wins"] + row["ZVOL"]["wins"]
        row["total_sum"] = round(row["GEN3"]["sum"] + row["ZVOL"]["sum"], 3)
        counts[w] = row

    meta = {
        "built_at": datetime.now(KST).isoformat(timespec="seconds"),
        "ledger_files": {
            "GEN3_state_last_run": g3s.get("last_run_at"),
            "GEN3_stats": {k: v for k, v in g3s.get("stats", {}).items() if k not in ("migration", "exit_reasons")},
            "GEN3_exit_reasons": g3s.get("stats", {}).get("exit_reasons"),
            "ZVOL_stats": {k: v for k, v in zs.get("stats", {}).items() if k not in ("migration", "exit_reasons")},
            "ZVOL_exit_reasons": zs.get("stats", {}).get("exit_reasons"),
            "GEN2_stats": {k: v for k, v in g2s.get("stats", {}).items() if k != "migration"},
            "merge": g3meta,
        },
        "merged_rows": {"GEN3": int((df.book == "GEN3").sum()), "ZVOL": int((df.book == "ZVOL").sum())},
        "counts_by_cutoff": counts,
        "coverage": {"exit_min": str(df.exit_epoch.min()), "exit_max": str(df.exit_epoch.max()),
                     "settled_max": str(df.settled_epoch.max())},
    }
    json.dump(meta, open(os.path.join(OUT, "ledger_counts.json"), "w"), ensure_ascii=False, indent=1)
    print(json.dumps(meta, ensure_ascii=False, indent=1)[:4000])


if __name__ == "__main__":
    main()
