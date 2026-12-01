#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""89차 20:19 감사 증분 — 원장 고정 사본 + 1,401건 기준 테이블 (읽기 전용).

- 입력: scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_* (운영 원장)
- 출력: research/.p89c_2019/ro/ (사본, sha256 고정), trades.pkl, snapshot.json
운영 파일은 읽기만 한다.
"""
from __future__ import annotations
import json, os, shutil, hashlib, pickle
from datetime import datetime, timedelta, timezone
import pandas as pd

WS = "<WORKSPACE>"
FS = os.path.join(WS, "scheduled-actions", "📊-업비트-전진검증-채점", "state")
OUT = os.path.join(WS, "research", ".p89c_2019")
RO = os.path.join(OUT, "ro")
KST = timezone(timedelta(hours=9))

FILES = ["forward_trades_gen3.json", "forward_trades_closed_archive.jsonl",
         "forward_trades_zvol.json", "forward_trades_gen2.json"]


def sha(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def main():
    os.makedirs(RO, exist_ok=True)
    shas = {}
    for f in FILES:
        src = os.path.join(FS, f)
        dst = os.path.join(RO, f)
        shutil.copy2(src, dst)
        shas[f] = {"sha256": sha(dst), "bytes": os.path.getsize(dst),
                   "src_mtime_kst": datetime.fromtimestamp(os.path.getmtime(src), KST).isoformat(timespec="seconds")}

    g3 = json.load(open(os.path.join(RO, "forward_trades_gen3.json")))
    rows = {t["id"]: dict(t, store="live") for t in g3.get("closed", [])}
    arc_stat = {}
    n_arch = 0
    for line in open(os.path.join(RO, "forward_trades_closed_archive.jsonl")):
        line = line.strip()
        if not line:
            continue
        o = json.loads(line)
        n_arch += 1
        arc_stat[o.get("status")] = arc_stat.get(o.get("status"), 0) + 1
        if o["id"] not in rows:
            rows[o["id"]] = dict(o, store="archive")
    zv = json.load(open(os.path.join(RO, "forward_trades_zvol.json")))
    z2 = json.load(open(os.path.join(RO, "forward_trades_gen2.json")))

    recs = []
    for t in rows.values():
        if t.get("status") == "closed" and t.get("pnl_pct") is not None:
            recs.append(dict(t, book="GEN3"))
    for t in zv.get("closed", []):
        if t.get("status") == "closed" and t.get("pnl_pct") is not None:
            recs.append(dict(t, book="ZVOL"))
    df = pd.DataFrame(recs)
    df["num"] = df.id.str.extract(r"-(\d+)$")[0].astype(int)
    df["win"] = df.pnl_pct > 0
    df["entry_epoch"] = pd.to_numeric(df.entry_ts_epoch, errors="coerce")
    df["exit_epoch"] = pd.to_numeric(df.exit_ts_epoch, errors="coerce")
    df["gap_pct"] = (df.entry_price.astype(float) / df.signal_bar_close.astype(float) - 1) * 100
    df["ret60"] = df.metrics.map(lambda m: m.get("ret_60m_pct") if isinstance(m, dict) else None)
    df["turnover60"] = df.metrics.map(lambda m: m.get("turnover_60m_krw") if isinstance(m, dict) else None)
    df["exit_kst"] = pd.to_datetime(df.exit_epoch, unit="s", utc=True).dt.tz_convert(KST)
    df["entry_kst"] = pd.to_datetime(df.entry_epoch, unit="s", utc=True).dt.tz_convert(KST)
    df["settled_ts"] = pd.to_datetime(df.settled_at.astype(str), format="mixed", errors="coerce")
    df.to_pickle(os.path.join(OUT, "trades.pkl"))

    base = df[(df.book == "GEN3") & (df.num <= 1398)]
    snap = {
        "built_at_kst": datetime.now(KST).isoformat(timespec="seconds"),
        "ledger_gen3_last_run": g3.get("last_run_at"),
        "ledger_gen3_stats": {k: v for k, v in g3.get("stats", {}).items() if k != "migration"},
        "ledger_zvol_stats": {k: v for k, v in zv.get("stats", {}).items() if k != "migration"},
        "ledger_gen2_stats": {k: v for k, v in z2.get("stats", {}).items() if k != "migration"},
        "archive_lines": n_arch, "archive_status": arc_stat,
        "merged": {"GEN3": int((df.book == "GEN3").sum()), "ZVOL": int((df.book == "ZVOL").sum())},
        "basis_1401": {
            "GEN3_num_le_1398": int(len(base)),
            "GEN3_last_id_in_basis": "UPBIT_GEN3-01398",
            "ZVOL": int((df.book == "ZVOL").sum()),
            "total": int(len(base) + (df.book == "ZVOL").sum()),
            "wins": int(base.win.sum() + df[df.book == "ZVOL"].win.sum()),
            "sum_pct": round(float(base.pnl_pct.sum() + df[df.book == "ZVOL"].pnl_pct.sum()), 3),
            "note": "GPT 1,390 기준(GEN3 ID≤01387 1,311 + ZVOL 79)에 확인된 GEN3 11건(01388~01398) 추가",
        },
        "beyond_basis_closed": {
            "n": int(((df.book == "GEN3") & (df.num > 1398)).sum()),
            "ids": sorted(df[(df.book == "GEN3") & (df.num > 1398)].id.tolist()),
            "wins": int(df[(df.book == "GEN3") & (df.num > 1398)].win.sum()),
            "sum_pct": round(float(df[(df.book == "GEN3") & (df.num > 1398)].pnl_pct.sum()), 3),
        },
        "sha256": shas,
        "read_only": "ro/ 사본에서만 계산. 운영 원장·전략·발송 잠금 쓰기 0건.",
    }
    json.dump(snap, open(os.path.join(OUT, "snapshot.json"), "w"), ensure_ascii=False, indent=1)
    print(json.dumps(snap["basis_1401"], ensure_ascii=False, indent=1))
    print(json.dumps(snap["beyond_basis_closed"], ensure_ascii=False, indent=1))
    print("gen3<=1387:", int(len(df[(df.book == 'GEN3') & (df.num <= 1387)])))


if __name__ == "__main__":
    main()
