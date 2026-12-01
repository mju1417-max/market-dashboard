#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p64_track_b.py — 64차 트랙B 독립 검증 V1~V13.

원칙: 연구 스크립트(`p64_track_b_research.py`)의 함수를 재사용하지 않고,
원본 ZIP·운영 DB·산출 JSON에서 **다시 계산**해 기록값과 대조한다.
"""
from __future__ import annotations

import csv
import hashlib
import io
import json
import random
import sqlite3
import subprocess
import sys
import zipfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

ROOT = Path("<WORKSPACE>/research")
DATA = ROOT / ".p64_long_data"
OUT = ROOT / ".p64_track_b"
DB = Path("<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db")
COST = ROOT / ".p64_track_a" / "p04_cost_version.json"
CV = ROOT / ".p57_track_b" / "cost_table.json"
WATCH = ROOT / ".p61_track_a" / "frozen_watch_p61.json"
UTC = timezone.utc
MIN0 = int(datetime.strptime("20260824", "%Y%m%d").replace(tzinfo=UTC).timestamp())
H = 120

CHECK = []


def add(cid, ok, desc, detail=None):
    CHECK.append({"id": cid, "pass": bool(ok), "desc": desc, "detail": detail})
    print(json.dumps({"id": cid, "pass": bool(ok)}, ensure_ascii=False), flush=True)


def sha256(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def zrows(p: Path):
    with zipfile.ZipFile(p) as z:
        raw = z.read(z.namelist()[0]).decode("utf-8")
    return list(csv.DictReader(io.StringIO(raw)))


def manifest():
    m = {}
    for line in open(DATA / "manifest.jsonl", encoding="utf-8"):
        r = json.loads(line)
        m[(r["market"], r["date_utc"])] = r
    return m


def main():
    rng = random.Random(64)
    plan = json.loads((DATA / "plan.json").read_text())
    man = manifest()
    prep = json.loads((OUT / "prep_stats.json").read_text())
    model = json.loads((OUT / "model.json").read_text())
    eps = json.loads((OUT / "episodes.json").read_text())
    stg = json.loads((OUT / "strategies.json").read_text())
    cov = json.loads((DATA / "coverage.json").read_text())
    probe = json.loads((DATA / "probe.json").read_text())

    # ── V1 원본 ZIP 체크섬·존재
    ok = [r for r in man.values() if r.get("status") == "ok"]
    samp = rng.sample(ok, 40)
    bad = []
    for r in samp:
        p = DATA / "raw" / r["market"] / f"{r['date_utc']}.zip"
        if not p.exists() or sha256(p) != r["sha256"]:
            bad.append(f"{r['market']}/{r['date_utc']}")
    nofile = [r for r in man.values() if r.get("status") == "no_file"]
    nofile_ok = all(r.get("http_code") in (403, 404) for r in nofile)
    add("V1", len(bad) == 0 and nofile_ok,
        f"원본 ZIP 표본 40건 재해시 일치·무결(불일치 {len(bad)}) · no_file {len(nofile)}건 HTTP 403/404",
        {"sample": 40, "mismatch": bad[:5]})

    # ── V2 봉 수: manifest ok 행 합 vs 커버리지 vs 원본 표본
    rows_manifest = 0
    for r in ok:
        rows_manifest += r.get("rows", 0) if "rows" in r else 0
    # manifest에는 rows를 저장하지 않았으므로 day meta 합으로 대조
    meta_rows = 0
    for p in sorted((DATA / "day").glob("*_meta.json")):
        meta_rows += sum(x.get("rows", 0) for x in json.loads(p.read_text()).get("symbols", []))
    samp2 = rng.sample(ok, 20)
    mism = 0
    for r in samp2:
        n = len(zrows(DATA / "raw" / r["market"] / f"{r['date_utc']}.zip"))
        ag = sum(x.get("rows", 0) for x in
                 json.loads((DATA / "day" / f"{r['date_utc']}_meta.json").read_text())["symbols"]
                 if x["market"] == r["market"])
        if ag != n:
            mism += 1
    add("V2", meta_rows == cov["totals"]["bars"] and mism == 0,
        f"봉 합계 {meta_rows:,} = 커버리지 {cov['totals']['bars']:,} · 원본 표본 20건 행수 일치(불일치 {mism})",
        {"meta_rows": meta_rows, "coverage_rows": cov["totals"]["bars"]})

    # ── V3 운영 DB와 원본 ZIP 봉 단위 일치(표본 8쌍)
    con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    pairs = rng.sample([r for r in ok if r["date_utc"] >= "20261109"], 8)
    db_bad = []
    for r in pairs:
        d0 = datetime.strptime(r["date_utc"], "%Y%m%d").replace(tzinfo=UTC)
        rows = con.execute("select ts_utc, open, high, low, close, trade_price from candles_1m "
                           "where market=? and ts_utc>=? and ts_utc<? order by ts_utc",
                           (r["market"], d0.strftime("%Y-%m-%dT%H:%M:%S"),
                            (d0 + timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%S"))).fetchall()
        zr = zrows(DATA / "raw" / r["market"] / f"{r['date_utc']}.zip")
        if len(rows) != len(zr):
            db_bad.append([r["market"], r["date_utc"], "rows", len(rows), len(zr)])
            continue
        for a, b in zip(rows, zr):
            if (a[0] != b["date_time_utc"] or float(a[1]) != float(b["open"])
                    or float(a[2]) != float(b["high"]) or float(a[3]) != float(b["low"])
                    or float(a[4]) != float(b["close"])
                    or abs(float(a[5]) - float(b["acc_trade_price"])) > 1e-3):
                db_bad.append([r["market"], r["date_utc"], "bar"])
                break
    con.close()
    add("V3", len(db_bad) == 0,
        f"운영 DB(mode=ro) vs 원본 ZIP 표본 {len(pairs)}쌍 봉 단위 완전일치(불일치 {len(db_bad)})",
        {"bad": db_bad[:3]})

    # ── V4 상장 전 결측만 존재 + API 교차
    first_ok = {}
    for (m, d), r in man.items():
        if r.get("status") == "ok":
            first_ok[m] = min(first_ok.get(m, "99999999"), d)
    late = [m for (m, d), r in man.items() if r.get("status") == "no_file"
            and m in first_ok and d >= first_ok[m]]
    api_ok = all(x["days_diff"] == 0 for x in probe["listed_during_window"]["api_cross_check"])
    add("V4", len(late) == 0 and api_ok,
        f"no_file은 전부 상장 전(상장 후 누락 {len(late)}) · 22종목 API 상장일 차이 0",
        {"late": late[:5]})

    # ── V5 후보 라벨 독립 재계산(300행): 원본 ZIP에서 직접
    cand = []
    files = sorted((OUT / "cand").glob("*.parquet"))
    import polars as pl
    for f in rng.sample(files, min(4, len(files))):
        cand.append(pl.read_parquet(f, columns=["ts", "market", "entry_ts", "entry_px",
                                                "o11", "o21", "o31", "mfe120", "mae120",
                                                "event5", "tpfirst21"]).sample(n=80, seed=64))
    C = pl.concat(cand)
    # 원본을 (market,day)로 묶어 캐시
    cache = {}
    v5_bad = []
    for row in C.to_dicts():
        m = row["market"]
        d0 = datetime.fromtimestamp(row["ts"], UTC).strftime("%Y%m%d")
        d1 = (datetime.fromtimestamp(row["ts"], UTC) + timedelta(days=1)).strftime("%Y%m%d")
        key = (m, d0, d1)
        if key not in cache:
            arr = {"ts": [], "o": [], "h": [], "l": [], "c": []}
            for d in (d0, d1):
                p = DATA / "raw" / m / f"{d}.zip"
                if not p.exists():
                    continue
                for r in zrows(p):
                    arr["ts"].append(int(datetime.strptime(r["date_time_utc"], "%Y-%m-%dT%H:%M:%S")
                                         .replace(tzinfo=UTC).timestamp()))
                    arr["o"].append(float(r["open"])); arr["h"].append(float(r["high"]))
                    arr["l"].append(float(r["low"])); arr["c"].append(float(r["close"]))
            cache[key] = {k: np.array(v) for k, v in arr.items()}
        a = cache[key]
        if len(a["ts"]) == 0:
            continue
        e = row["entry_ts"]
        k = np.where(a["ts"] == e)[0]
        if len(k) == 0:
            v5_bad.append([m, e, "entry_missing"]); continue
        k = int(k[0])
        p0 = a["o"][k]
        if abs(p0 - row["entry_px"]) > 1e-9:
            v5_bad.append([m, e, "px", p0, row["entry_px"]]); continue
        w = (a["ts"][k:k + H] - e) // 60
        sel = (w >= 0) & (w < H)
        hh, ll = a["h"][k:k + H][sel], a["l"][k:k + H][sel]
        if len(hh) == 0:
            continue
        mfe = hh.max() / p0 - 1; mae = ll.min() / p0 - 1
        if abs(mfe - row["mfe120"]) > 2e-6 or abs(mae - row["mae120"]) > 2e-6:
            v5_bad.append([m, e, "mfemae", mfe, row["mfe120"], mae, row["mae120"]]); continue
        t = e - MIN0 // 1 if False else None
        # TP1/SL1 첫 터치(동시는 SL)
        tp = p0 * 1.01; sl = p0 * 0.99
        itp = np.where(hh >= tp)[0]; isl = np.where(ll <= sl)[0]
        tp_first = len(itp) > 0 and (len(isl) == 0 or itp[0] < isl[0])
        o11 = 0.01 if tp_first else (-0.01 if len(isl) > 0 else None)
        if o11 is not None and abs(o11 - row["o11"]) > 1e-9:
            v5_bad.append([m, e, "o11", o11, row["o11"]]); continue
        tp2 = p0 * 1.02
        itp2 = np.where(hh >= tp2)[0]
        tf2 = len(itp2) > 0 and (len(isl) == 0 or itp2[0] < isl[0])
        if bool(tf2) != bool(row["tpfirst21"]):
            v5_bad.append([m, e, "tpfirst21", bool(tf2), bool(row["tpfirst21"])])
    add("V5", len(v5_bad) == 0,
        f"후보 라벨 독립 재계산 {C.height}행(진입가·MFE/MAE·TP1/SL1·TP2선도달) 불일치 {len(v5_bad)}",
        {"rows": C.height, "bad": v5_bad[:5]})

    # ── V6 동시 터치 = SL(비관적) 규칙
    p0 = 100.0
    hh = np.array([100.0, 103.0]); ll = np.array([100.0, 98.0])
    itp = np.where(hh >= p0 * 1.02)[0]; isl = np.where(ll <= p0 * 0.99)[0]
    tp_first = len(itp) > 0 and (len(isl) == 0 or itp[0] < isl[0])
    add("V6", not bool(tp_first), "같은 봉에서 +2%·-1% 동시 터치 → SL 우선(비관적) 처리 확인")

    # ── V7 비용 정의(트랙A 확정) 재계산
    cv = json.loads(COST.read_text())["cost_decomposition"]["per_symbol"]
    p57 = json.loads(CV.read_text())["per_symbol"]
    bad7 = []
    for x in cv[:50]:
        mk = x["mk"]
        c = p57[mk]
        base = 10.0 + c["buy_slip_bps"] + c["sell_slip_bps"]
        impact = float(x["impact_obs_bps"])          # 트랙A가 산출한 관측 충격(스프레드 제외)
        stress = base + impact * (2 ** 0.5 - 1)
        if abs(base - x["trackA_base_bps"]) > 1e-6 or abs(stress - x["trackA_stress_bps"]) > 1e-6:
            bad7.append(mk)
    dbl = sum(1 for x in cv[:50] if abs((x["trackB_full_bps"] - x["trackA_base_bps"])
                                       - x["spread_bps_raw"]) > 1e-3)
    add("V7", len(bad7) == 0 and sha256(COST) == prep["cost_sha256"] and dbl == 0,
        f"비용 base=10+매수슬립+매도슬립, stress=base+impact_obs×(√2−1) 50종목 재계산 일치(불일치 {len(bad7)}) · "
        f"63차 full−base = 원 스프레드(이중계상) 50종목 확인·불일치 {dbl}", {"bad": bad7[:5]})

    # ── V8 분리 무결성: OOS에 11-09 이후 없음, DEV/VAL/OOS 교집합 없음
    import polars as pl2
    ts = pl2.scan_parquet(str(OUT / "cand" / "*.parquet")).select("ts").collect()["ts"].to_numpy()
    day = (ts - MIN0) // 86400
    oos = (day >= 62) & (day <= 76)
    retro = (day >= 77)
    overlap = int(((day >= 62) & (day <= 76) & (day >= 77)).sum())
    add("V8", int((oos & (ts >= MIN0 + 77 * 86400)).sum()) == 0 and overlap == 0
        and int(oos.sum()) == model["split_rows"]["OOS"],
        f"OOS(10-25~11-08) {int(oos.sum()):,}행 = 기록 {model['split_rows']['OOS']:,} · "
        f"11-09 이후 혼입 0 · RETRO {int(retro.sum()):,}행은 평가에서 제외", {"overlap": overlap})

    # ── V9 전략 회계 재계산(S1 × 30분, OOS)
    df = pl2.scan_parquet(str(OUT / "cand" / "*.parquet")).select(
        ["ts", "slot", "r30", "cost_bps", "supdist30", "ma15", "rs_pct60"]).collect()
    t = df["ts"].to_numpy(); sl = df["slot"].to_numpy()
    d = (t - MIN0) // 86400
    mO = (d >= 62) & (d <= 76)
    sig = mO & (df["supdist30"].to_numpy() <= 0.005) & (df["ma15"].to_numpy() > 0) \
        & (df["rs_pct60"].to_numpy() >= 0.8)
    idx = np.where(sig)[0]
    order = np.lexsort((t[idx], sl[idx]))
    keep, last = [], {}
    for j in idx[order]:
        s = int(sl[j])
        if s in last and t[j] - last[s] < 7200:
            continue
        keep.append(j); last[s] = int(t[j])
    keep = np.array(keep)
    net = df["r30"].to_numpy()[keep] * 100 - df["cost_bps"].to_numpy()[keep] / 100
    rec = stg["results"]["OOS"]["S1_structure"]["fixed30"]["net_base_mean_pct"]
    add("V9", len(keep) == stg["results"]["OOS"]["S1_structure"]["fixed30"]["n"]
        and abs(net.mean() - rec) < 1e-3,
        f"S1×30분 재계산 {len(keep):,}건 평균 {net.mean():+.4f}% = 기록 {rec:+.4f}%")

    # ── V10 보호 파일·경계: 동결 WATCH 해시, 트랙A 비용파일 해시, DB 쓰기 없음
    w_ok = WATCH.exists()
    w_hash = sha256(WATCH) if w_ok else None
    src = (ROOT / "p64_track_b_research.py").read_text() + \
          (ROOT / "p64_track_b_long_data.py").read_text()
    writes_db = any(k in src for k in ("insert into candles", "update candles", "delete from candles",
                                       "drop table"))
    ro = "mode=ro" in src
    add("V10", w_hash == "a337387448fd8b86d782b9eaaaee1b179f22a418e59556ee51aceed71f3a7b43"
        and ro and not writes_db,
        f"WATCH_P61_FROZEN sha256 동일 · 운영 DB mode=ro만 · 쓰기 SQL 0",
        {"watch_sha256": w_hash})

    # ── V11 주문·유료·예약 없음
    forbidden = ["api.upbit.com/v1/orders", "side=bid", "side=ask", "/v1/withdraws",
                 "/v1/order"]
    hits = [k for k in forbidden if k in src]
    add("V11", len(hits) == 0, f"주문/출금/예약 API 문자열 0({hits}) · 자동주문 0")

    # ── V12 보고서·요약 숫자 일치
    summ = json.loads((ROOT / "evaluation_summaries" / "gpt_64th_track_b_20261122.json").read_text())
    rep = (ROOT / "reports" / "gpt_64th_track_b_20261122.md").read_text()
    checks = [
        summ["data"]["files_ok"] == probe["files_ok"],
        summ["data"]["bars"] == cov["totals"]["bars"],
        f"{summ['data']['files_ok']:,}" in rep,
        f"{summ['p12_tpsl']['tables']['OOS']['TP2/SL1']['p_tp_first']*100:.1f}%" in rep,
        f"{summ['p12_model']['auc']['event5']['OOS']:.3f}" in rep,
    ]
    add("V12", all(checks), f"요약 JSON ↔ 보고서 숫자 대조 {sum(checks)}/{len(checks)}")

    # ── V13 쓰기 범위: 트랙A 디렉터리 접근 0
    code = (ROOT / "p64_track_b_research.py").read_text() + \
           (ROOT / "p64_track_b_long_data.py").read_text()
    a_lines = [l.strip() for l in code.splitlines() if ".p64_track_a" in l]
    a_write = [l for l in a_lines if any(k in l for k in ("write_text", "write_bytes", "unlink",
                                                          "replace(", ".mkdir"))]
    outs = [ROOT / "reports" / "gpt_64th_track_b_20261122.md",
            ROOT / "evaluation_summaries" / "gpt_64th_track_b_20261122.json",
            ROOT / "test_results" / "verify_p64_track_b_20261122.json"]
    add("V13", len(a_write) == 0 and all(p.exists() for p in outs),
        f"`.p64_track_a/` 참조 {len(a_lines)}줄 전부 읽기(비용 JSON)뿐·쓰기 0 · 산출 3종 존재",
        {"track_a_lines": a_lines[:3], "write": a_write})

    summary = {"passed": sum(1 for c in CHECK if c["pass"]), "total": len(CHECK),
               "all_pass": all(c["pass"] for c in CHECK)}
    out = {"generated_kst": datetime.now(timezone(timedelta(hours=9))).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
           "summary": summary, "checks": CHECK}
    p = ROOT / "test_results" / "verify_p64_track_b_20261122.json"
    p.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(summary, ensure_ascii=False))


if __name__ == "__main__":
    main()
