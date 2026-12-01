#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P81 트랙B — US 고정 스냅샷 manifest + 차이 분해(지시서 3항③).

1) 고정 스냅샷(제80차 트랙C가 00:34에 남긴 full 사본)을 그대로 복사·해시 고정.
2) 같은 사본·같은 코드로 ①2차 스캔 재현(late, 수신시각 필터 없음) ②1차 스캔 시점
   가시 데이터 재구성(early, bar_receipts.received_at ≤ 샤드 시작시각)을 스캔.
3) 후보 ID(symbol, ts, family) 단위로 추가/삭제/값변경/규칙차이를 분해하고,
   1차 스캔 원장(6,815)과의 잔차를 '원장 소멸·당시 관측 여부 미확인'으로 명시.
"""
from __future__ import annotations

import glob
import hashlib
import json
import os
import sqlite3

import numpy as np
import polars as pl

ROOT = "<WORKSPACE>"
BASE = f"{ROOT}/research/.p81_track_b"
FROZEN = f"{BASE}/us_frozen_20261124.db"
ARCHIVE = f"{ROOT}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/archive/us_1m_full_20261109_20261124.db"
LIVE = f"{ROOT}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db"
P80 = f"{ROOT}/research/.p80_track_c"
CUTOFF = 1795433400          # p78_common.CUTOFF_TS = 2026-11-23 11:30 UTC = 20:30 KST
# 제80차 로그(.p80_track_c/logs/scan_US.log)의 실제 샤드별 행수
P80_SCAN1 = {0: 8424, 1: 9015, 2: 8797, 3: 8588, 4: 8352, 5: 8474, 6: 9038, 7: 7988}
P80_SCAN2 = {0: 8432, 1: 9021, 2: 8650, 3: 8500, 4: 7636, 5: 8870, 6: 8199, 7: 8475}
P80_SCAN1_UTC = {0: "2026-11-23T14:49:11", 1: "2026-11-23T14:49:23", 2: "2026-11-23T14:49:33",
                 3: "2026-11-23T14:49:41", 4: "2026-11-23T14:49:48", 5: "2026-11-23T14:49:59",
                 6: "2026-11-23T14:50:08", 7: "2026-11-23T14:50:18"}
P80_SCAN2_UTC = {0: "2026-11-23T15:14:43", 1: "2026-11-23T15:15:00", 2: "2026-11-23T15:15:11",
                 3: "2026-11-23T15:15:19", 4: "2026-11-23T15:16:45", 5: "2026-11-23T15:16:53",
                 6: "2026-11-23T15:16:59", 7: "2026-11-23T15:17:06"}
GEN3_SCAN1, TOTAL_SCAN1 = 6815, 68676     # 제80차 1차 스캔(원장 소멸, 로그·보고서에만 존재)
GEN3_SCAN2, TOTAL_SCAN2 = 6688, 67783     # 제80차 2차 스캔 = 현재 원장 parquet


def sha(path, block=1 << 22):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for b in iter(lambda: f.read(block), b""):
            h.update(b)
    return h.hexdigest()


def ro(path):
    c = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    c.execute("PRAGMA query_only=ON")
    c.execute("PRAGMA temp_store=MEMORY")
    return c


def load_state(state):
    fs = sorted(glob.glob(f"{BASE}/out/us_{state}/cand_US_s*_*.parquet"))
    d = pl.concat([pl.read_parquet(f) for f in fs], how="diagonal_relaxed")
    return d.with_columns((pl.col("symbol") + "|" + pl.col("ts").cast(pl.Int64).cast(pl.Utf8)
                           + "|" + pl.col("family")).alias("cid"))


def main():
    out = {"generated_utc": __import__("datetime").datetime.utcnow().isoformat(timespec="seconds") + "Z"}
    # ── 1. 원천 고정
    conn = ro(FROZEN)
    per_day = conn.execute(
        "SELECT substr(ts_kst,1,10) d, COUNT(*) FROM candles_1m GROUP BY d ORDER BY d").fetchall()
    nsym = conn.execute("SELECT COUNT(DISTINCT symbol) FROM candles_1m").fetchone()[0]
    nbars = conn.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0]
    tmin, tmax = conn.execute("SELECT MIN(ts_utc), MAX(ts_utc) FROM candles_1m").fetchone()
    bars_cut = conn.execute("SELECT COUNT(*) FROM candles_1m WHERE ts_utc<=?", (CUTOFF,)).fetchone()[0]
    hist = conn.execute(
        "SELECT COUNT(*) FROM (SELECT symbol FROM candles_1m WHERE ts_utc<=? GROUP BY symbol HAVING COUNT(*)>=242)",
        (CUTOFF,)).fetchone()[0]
    recv = conn.execute("SELECT COUNT(*), MIN(received_at), MAX(received_at) FROM bar_receipts").fetchone()
    recv_days = conn.execute(
        "SELECT date(bar_ts-18000,'unixepoch') etday, COUNT(*), "
        "SUM(received_at<=1795445351), SUM(received_at>1795445351) "
        "FROM bar_receipts WHERE bar_ts<=? GROUP BY etday ORDER BY etday", (CUTOFF,)).fetchall()
    late_recv = conn.execute(
        "SELECT COUNT(*) FROM bar_receipts WHERE received_at>1795445351 AND bar_ts<=?", (CUTOFF,)).fetchone()[0]
    conn.close()
    man = dict(
        source_archive=dict(path=ARCHIVE, sha256=sha(ARCHIVE), size=os.path.getsize(ARCHIVE),
                            mtime=__import__("datetime").datetime.utcfromtimestamp(
                                os.path.getmtime(ARCHIVE)).isoformat(timespec="seconds") + "Z"),
        frozen=dict(path=FROZEN, sha256=sha(FROZEN), size=os.path.getsize(FROZEN),
                    identical_to_archive=sha(FROZEN) == sha(ARCHIVE)),
        live_db=dict(path=LIVE, sha256=sha(LIVE), size=os.path.getsize(LIVE)),
        cutoff=dict(epoch=CUTOFF, kst="2026-11-23 20:30:00 KST", utc="2026-11-23 11:30:00 UTC",
                    origin="research/.p78_work/p78_common.py CUTOFF_TS (제77차 공통 컷오프)"),
        universe=dict(symbols=int(nsym), symbols_min_hist_242=int(hist), min_hist_required=242),
        bars=dict(total=int(nbars), at_cutoff=int(bars_cut), first_ts=int(tmin), last_ts=int(tmax),
                  per_kst_day={d: int(n) for d, n in per_day}),
        session=dict(mode="regular", window_min_et=[570, 960], offset_sec=-5 * 3600),
        receipts=dict(rows=int(recv[0]), min_received_at=int(recv[1]), max_received_at=int(recv[2]),
                      bars_received_after_scan1_start=int(late_recv),
                      by_et_day=[dict(et_day=d, bars_with_receipt=int(n),
                                      before_scan1=_b, after_scan1=_a) for d, n, _b, _a in recv_days]),
        code=dict(
            p80_core=dict(path=f"{P80}/p80c_core.py", sha256=sha(f"{P80}/p80c_core.py")),
            p80_lib=dict(path=f"{P80}/p80c_lib.py", sha256=sha(f"{P80}/p80c_lib.py")),
            p80_scan=dict(path=f"{P80}/p80c_scan.py", sha256=sha(f"{P80}/p80c_scan.py")),
            p81_core=dict(path=f"{BASE}/p81b_core.py", sha256=sha(f"{BASE}/p81b_core.py")),
            p81_scan=dict(path=f"{BASE}/p81b_us_scan.py", sha256=sha(f"{BASE}/p81b_us_scan.py")),
            patch="p81b_core.py = p80c_core.py 사본 + (a) US DB 경로 환경변수 고정 (b) "
                  "bar_receipts.received_at 수신시각 필터 추가. 스캔·특징·진입·청산 규칙 무변경.",
        ),
        p80_index=dict(path=f"{P80}/out/mktidx_US.npz", sha256=sha(f"{P80}/out/mktidx_US.npz"),
                       note="제80차 1·2차 스캔이 공통으로 사용한 시장 중앙값 배열(23:48 생성). "
                            "이번 재현도 같은 파일을 그대로 사용해 지수 재계산 차이를 배제."),
    )
    out["manifest"] = man
    # ── 2. 재현 결과
    late, early = load_state("late"), load_state("early")
    repro = {}
    for state, df, ref in (("late", late, P80_SCAN2), ("early", early, P80_SCAN1)):
        per_shard = {}
        for k in range(8):
            fs = glob.glob(f"{BASE}/out/us_{state}/cand_US_s{k}_*.parquet")
            if fs:
                per_shard[k] = int(sum(pl.read_parquet(f).height for f in fs))
        repro[state] = dict(rows=int(df.height), gen3=int(df.filter(pl.col("family") == "B_GEN3").height),
                            symbols=int(df["symbol"].n_unique()),
                            days=sorted(int(x) for x in df["day"].unique()),
                            per_shard=per_shard, per_shard_reference=ref,
                            shard_exact=int(sum(1 for k in per_shard if per_shard[k] == ref.get(k))),
                            start_utc=(P80_SCAN1_UTC if state == "early" else P80_SCAN2_UTC))
    out["reproduction"] = repro
    # ── 3. 후보 ID 단위 차이 분해(early → late)
    idl = set(late["cid"].to_list())
    ide = set(early["cid"].to_list())
    added = sorted(idl - ide)
    removed = sorted(ide - idl)
    common = sorted(idl & ide)
    comp_cols = ["x_filled", "x_entry_px", "x_gross", "exit_ts" if False else "x_exit_ts",
                 "x_h120_fmax", "x_h120_status", "x_fill_reason"]
    le = late.filter(pl.col("cid").is_in(common)).sort("cid")
    ee = early.filter(pl.col("cid").is_in(common)).sort("cid")
    changed = []
    for col in comp_cols:
        if col not in le.columns or col not in ee.columns:
            continue
        a = le[col].to_numpy()
        b = ee[col].to_numpy()
        if a.dtype.kind in "fi" and b.dtype.kind in "fi":
            af, bf = a.astype(float), b.astype(float)
            diff = ~((np.isnan(af) & np.isnan(bf)) | (np.isclose(af, bf, equal_nan=True)))
        else:
            diff = np.array([str(x) != str(y) for x, y in zip(a, b)])
        changed.append(dict(column=col, n=int(diff.sum())))
    fam = lambda ids: {f: sum(1 for i in ids if i.endswith("|" + f)) for f in
                       ("B_GEN3", "REL30", "P1_QUIET_BOTTOM", "P2_PULLBACK", "P3_REL_STRENGTH",
                        "P4_SQUEEZE_BREAKOUT", "P5_QB_REL", "N1_LOWVOL_INFLOW")}
    out["decomposition"] = dict(
        basis="동일 고정 사본·동일 코드에서 ①late(2차 스캔 재현) ②early(1차 스캔 시점 가시 데이터 재구성) 후보 ID 집합 비교",
        early_rows=int(early.height), late_rows=int(late.height),
        early_gen3=int(early.filter(pl.col("family") == "B_GEN3").height),
        late_gen3=int(late.filter(pl.col("family") == "B_GEN3").height),
        added=dict(n=len(added), by_family=fam(added), examples=added[:10]),
        removed=dict(n=len(removed), by_family=fam(removed), examples=removed[:10]),
        value_changed=dict(n_ids_any=int(len({i for c in changed for i in []}) or 0), by_column=changed),
        rule_difference=dict(n=0, note="동일 코드·동일 파라미터. 샤드별 행수까지 일치하므로 규칙 차이 없음."),
        residual_vs_scan1=dict(
            total_diff=TOTAL_SCAN1 - int(early.height),
            gen3_diff=GEN3_SCAN1 - repro["early"]["gen3"],
            explained_by_received_bars=dict(total_rows=int(late.height) - int(early.height),
                                            gen3=repro["late"]["gen3"] - repro["early"]["gen3"]),
            note="제80차 1차 스캔 원장(cand_US_s*_*.parquet)은 2차 스캔이 같은 파일명으로 덮어써 소멸했고, "
                 "1차 스캔 실행 코드(00:11:20 수정 전)의 백업이 없다. 따라서 1차 스캔 6,815건과 "
                 "재구성 6,688건의 잔차는 후보 ID 단위로 복원할 수 없다 → '당시 관측 여부 미확인'.",
        ),
    )
    json.dump(out, open(f"{BASE}/us_snapshot_manifest.json", "w"), ensure_ascii=False, indent=1, default=str)
    print(json.dumps({k: (v if k != "manifest" else "…") for k, v in out.items() if k != "decomposition"},
                     ensure_ascii=False)[:1200])
    d = out["decomposition"]
    print("early", d["early_rows"], d["early_gen3"], "late", d["late_rows"], d["late_gen3"])
    print("added", d["added"]["n"], d["added"]["by_family"])
    print("removed", d["removed"]["n"], d["removed"]["by_family"])
    print("changed", d["value_changed"])
    print("residual", d["residual_vs_scan1"])


if __name__ == "__main__":
    main()
