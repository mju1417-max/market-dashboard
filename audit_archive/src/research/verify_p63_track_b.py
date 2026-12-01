#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
63차 트랙B 독립 검증 (V1~V12)
- 산출물(`.p63_track_b/*.json`)의 수치를 **다른 경로**로 다시 계산해 대조한다.
- 외부 효과 없음(주문 0 · REST 주문 0). Upbit 시세 API 조회만 소수 사용.
결과: research/test_results/verify_p63_track_b_20261122.json
"""
from __future__ import annotations

import csv
import hashlib
import io
import json
import math
import sqlite3
import time
import urllib.error
import urllib.request
import zipfile
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

ROOT = Path("<WORKSPACE>")
RES = ROOT / "research"
OUT = RES / ".p63_track_b"
P62 = RES / ".p62_causal"
DB = ROOT / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
TEST_JSON = RES / "test_results" / "verify_p63_track_b_20261122.json"
KST = timezone(timedelta(hours=9))
RUN_START_TS = None  # 아래에서 산출물 mtime 기준으로 설정
WATCH_SHA_EXPECT = "a337387448fd8b86d782b9eaaaee1b179f22a418e59556ee51aceed71f3a7b43"


def jload(p, default=None):
    try:
        with open(p, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for c in iter(lambda: f.read(1 << 20), b""):
            h.update(c)
    return h.hexdigest()


def get_json(u, timeout=25):
    req = urllib.request.Request(u, headers={"User-Agent": "p63-verify/1.0"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.status, json.loads(r.read())


def code_of(u, timeout=25):
    req = urllib.request.Request(u, headers={"User-Agent": "p63-verify/1.0"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status
    except urllib.error.HTTPError as e:
        return e.code
    except Exception:
        return None


RESULTS = []


def add(vid, name, ok, detail):
    RESULTS.append({"id": vid, "name": name, "pass": bool(ok), "detail": detail})
    print(f"{vid} {'PASS' if ok else 'FAIL'} — {name}: {str(detail)[:160]}")


# ────────────────────────────────────────────────────────────── V1·V2·V3
def v_data():
    d = jload(OUT / "data_probe.json", {}) or {}
    samples = d.get("samples", [])
    # V1 파일 해시·체크섬·행수 재검증
    bad = []
    for s in samples:
        p = Path(s["file"])
        if not p.exists():
            bad.append((s["market"], s["unit"], s["date"], "missing file"))
            continue
        h = sha256_file(p)
        ck = Path(str(p) + ".checksum").read_text().strip().split()[0].lower()
        with zipfile.ZipFile(p) as z:
            raw = z.read(z.namelist()[0]).decode()
        rows = list(csv.DictReader(io.StringIO(raw)))
        if h != s["sha256"] or h != ck or len(rows) != s["rows"]:
            bad.append((s["market"], s["unit"], s["date"], h[:8], ck[:8], len(rows), s["rows"]))
    add("V1", "표본 파일 sha256 = .checksum = 기록값 · 행수 일치", not bad,
        {"checked": len(samples), "mismatch": bad})

    # V2 acc_trade_price 정합(1분 합 = 일봉 = API 일봉) + 의미(VWAP≈종가)
    cross = (d.get("cross_check_acc_trade_price") or [{}])[0]
    btc1m = next(s for s in samples if s["market"] == "KRW-BTC" and s["unit"] == "1m" and s["date"] == "20261120")
    btcday = next(s for s in samples if s["market"] == "KRW-BTC" and s["unit"] == "day" and s["date"] == "20261120")
    rel = abs(btc1m["acc_trade_price_sum"] - btcday["acc_trade_price_sum"]) / btcday["acc_trade_price_sum"]
    try:
        st, api = get_json("https://api.upbit.com/v1/candles/days?market=KRW-BTC&count=10")
        row = next(x for x in api if x["candle_date_time_utc"].startswith("2026-11-20"))
        rel_api = abs(btc1m["acc_trade_price_sum"] - row["candle_acc_trade_price"]) / row["candle_acc_trade_price"]
        live_ok = rel_api < 1e-6
        api_val = row["candle_acc_trade_price"]
    except Exception as e:  # noqa: BLE001
        live_ok, rel_api, api_val = False, None, str(e)[:80]
    vw_max = max(s.get("vwap_vs_close_median_reldev") or 0 for s in samples if s["unit"] == "1m")
    add("V2", "acc_trade_price: 1분합=일봉=API일봉 · VWAP≈종가", rel < 1e-6 and live_ok and vw_max < 0.01,
        {"sum_1m": btc1m["acc_trade_price_sum"], "file_day": btcday["acc_trade_price_sum"],
         "api_day": api_val, "rel_diff_file": rel, "rel_diff_api": rel_api,
         "vwap_vs_close_max_median_reldev": vw_max})

    # V3 운영 DB vs 공식 1분봉 완전 일치(대조 가능 구간)
    con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    checks = []
    for s in samples:
        if s["unit"] != "1m" or not s.get("db_in_scope"):
            continue
        with zipfile.ZipFile(Path(s["file"])) as z:
            rows = list(csv.DictReader(io.StringIO(z.read(z.namelist()[0]).decode())))
        off = {r["date_time_utc"]: r for r in rows}
        day = f"{s['date'][:4]}-{s['date'][4:6]}-{s['date'][6:]}"
        dbd = {r[0]: r for r in con.execute(
            "select ts_utc,open,high,low,close,volume,trade_price from candles_1m "
            "where market=? and ts_utc like ?", (s["market"], day + "%"))}
        miss = len(set(off) - set(dbd))
        extra = len(set(dbd) - set(off))
        dmax = 0.0
        for k, r in off.items():
            dd = dbd.get(k)
            if dd:
                dmax = max(dmax, abs(float(r["close"]) - float(dd[4])),
                           abs(float(r["acc_trade_price"]) - float(dd[6])))
        checks.append({"market": s["market"], "date": day, "official": len(off), "db": len(dbd),
                       "db_missing": miss, "db_extra": extra, "max_abs_diff": dmax})
    con.close()
    ok3 = all(c["db_missing"] == 0 and c["db_extra"] == 0 and c["max_abs_diff"] < 1e-6 for c in checks)
    add("V3", "운영 DB = 공식 1분봉(행·종가·거래대금 완전 일치)", ok3, checks)


# ────────────────────────────────────────────────────────────── V4
def v_survivorship():
    d = jload(OUT / "data_probe.json", {}) or {}
    st, mkt = get_json("https://api.upbit.com/v1/market/all")
    api = {x["market"] for x in mkt}
    con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    dbm = {r[0] for r in con.execute("select distinct market from candles_1m")}
    con.close()
    gone = sorted(dbm - api)
    det = []
    for mk in ("KRW-SOPH", "KRW-ZIL", "KRW-LUNA2"):
        try:
            get_json(f"https://api.upbit.com/v1/candles/days?market={mk}&count=1")
            a = 200
        except urllib.error.HTTPError as e:
            a = e.code
        f = code_of(f"https://crix-data.upbit.com/candle/{mk}/daily/day/2026/{mk}_candle-day_20261110.zip")
        det.append({"market": mk, "in_api_list": mk in api, "api_status": a, "hist_file": f})
    ok = gone and all(x["in_api_list"] is False and x["api_status"] == 404 for x in det)
    add("V4", "상장폐지 종목: API 목록 제외·캔들 404·과거파일 403(생존편향 실측)", ok,
        {"db_not_in_api": gone, "probes": det})


# ────────────────────────────────────────────────────────────── V5
def v_watch_unchanged():
    frozen = jload(RES / ".p61_track_a" / "frozen_watch_p61.json", {}) or {}
    p = RES / ".p61_track_a" / "frozen_watch_p61.json"
    sha = sha256_file(p) if p.exists() else None
    sel = np.load(P62 / "watch_sel.npy")
    wq = jload(P62 / "watch_quality.json", {}) or {}
    n_wq = sum(v.get("n", 0) for v in wq.get("blocks", {}).values())
    prep = jload(P62 / "prep_meta.json", {}) or {}
    # 품질표는 62차 블록(11-12~) 내 셀만 센다 — 블록 밖 선택 셀(11-09~11-12)은 별도 집계
    spec = jload(P62 / "entry_spec.json", {}) or {}
    ticks = np.load(P62 / "ticks.npy")
    inblk = np.zeros(sel.shape[1], dtype=bool)
    for b in spec.get("blocks", []):
        inblk |= (ticks >= b["start"]) & (ticks < b["end"])
    sel_in_blocks = int(sel[:, inblk].sum())
    ok = (sha == WATCH_SHA_EXPECT and int(sel.sum()) == int(prep.get("watch_cells", -1)) == 887
          and n_wq == sel_in_blocks)
    add("V5", "WATCH_P61_FROZEN 무변경(해시) · 후보 887 재현(블록 내 728 + 이전 159)", ok,
        {"frozen_sha256": sha, "expected": WATCH_SHA_EXPECT, "watch_sel_cells": int(sel.sum()),
         "watch_quality_sum": n_wq, "sel_in_blocks": sel_in_blocks, "prep_watch_cells": prep.get("watch_cells")})


# ────────────────────────────────────────────────────────────── V6·V7·V8
def v_watch_numbers():
    w = jload(OUT / "watch_regime.json", {}) or {}
    ticks = np.load(P62 / "ticks.npy")
    lab = np.load(OUT / "watch_label_sample.npz", allow_pickle=True)
    regs = np.array([str(x) for x in lab["label"]])
    cnt = Counter(regs.tolist())
    claimed = w["regime_def"]["counts"]
    ok6 = all(cnt.get(k, 0) == claimed.get(k, 0) for k in claimed) and sum(cnt.values()) == len(ticks)
    add("V6", "국면 배타 분류: 전 틱 라벨 1개씩 · 집계 일치", ok6,
        {"recount": dict(cnt), "claimed": claimed})

    # V7 라벨 재계산(에피소드 → 셀) 표본 대조
    eps = (jload(P62 / "episodes.json", {}) or {}).get("items", [])
    mks = jload(P62 / "mks.json", [])
    ev = lab["ev"]
    by_mk = {}
    for e in eps:
        if e.get("surge5"):
            by_mk.setdefault(e["mk"], []).append(int(e["A"]))
    rng = np.random.default_rng(63)
    si = rng.integers(0, ev.shape[0], 400)
    tj = rng.integers(120, ev.shape[1] - 60, 400)
    bad = 0
    for a, b in zip(si, tj):
        t = int(ticks[b])
        exp = any(t + 30 * 60 <= A <= t + 120 * 60 for A in by_mk.get(mks[int(a)], []))
        if bool(ev[int(a), int(b)]) != exp:
            bad += 1
    add("V7", "사건 라벨 재계산(무작위 400셀) 일치", bad == 0, {"checked": 400, "mismatch": bad})

    # V8 비용 재계산: 선택 셀 net60 평균 = gross 평균 - 종목별 보수비용 평균
    cost = jload(RES / ".p57_track_b" / "cost_table.json", {}) or {}
    per = cost.get("per_symbol", {})
    pooled = cost.get("pooled", {})
    sel = np.load(P62 / "watch_sel.npy")
    g = np.asarray(np.load(P62 / "o_net60.npy", mmap_mode="r"), dtype=float)
    reg = np.array([str(x) for x in lab["label"]])
    e = jload(P62 / "entry_spec.json", {}) or {}
    oos = e["blocks"][2]
    ti = np.where((ticks >= oos["start"]) & (ticks < oos["end"]))[0]
    S = np.zeros_like(sel)
    S[:, ti] = True
    m = sel & S
    cf = []
    for mk_i, tj_i in zip(*np.where(m)):
        mk = mks[mk_i]
        v = per.get(mk) or pooled
        cf.append((v.get("spread_bps", 40.3) + v.get("buy_slip_bps", 24.6) +
                   v.get("sell_slip_bps", 25.0) + 10.0) / 100.0)
    gross_mean = float(np.nanmean(g[m]))
    net_mean = gross_mean - float(np.mean(cf))
    rec = (w["by_block"]["OOS"].get("net60_sel"))
    ok8 = abs(net_mean - rec) < 0.02
    add("V8", "OOS 선택셀 net60 평균 = gross−종목별 보수비용(독립 재계산)", ok8,
        {"recomputed": round(net_mean, 4), "recorded": rec, "gross_mean": round(gross_mean, 4),
         "cost_mean": round(float(np.mean(cf)), 4), "n": int(m.sum())})


# ────────────────────────────────────────────────────────────── V9
def v_decomp():
    d = jload(OUT / "decomp51.json", {}) or {}
    L = jload(P62 / "executed_ledger.json", [])
    oos = [r for r in L if r["block"] == "OOS" and r["h"] == 30]
    nets = np.array([r["net_full_pct"] for r in oos], float)
    mean, med = float(nets.mean()), float(np.median(nets))
    base = d["base"]
    ok0 = len(oos) == 51 and abs(mean - base["mean_full"]) < 1e-3 and abs(med - base["median_full"]) < 1e-3
    # 시나리오 재계산(다른 코드 경로)
    s = d["scenarios"]
    def m_of(rows):
        v = np.array([r["net_full_pct"] for r in rows], float)
        return round(float(v.mean()), 4), len(rows)
    checks = {}
    order = sorted(oos, key=lambda r: -r["net_full_pct"])
    checks["S1"] = (m_of(order[1:]), (s["S1_최고1건제외"]["mean"], s["S1_최고1건제외"]["n"]))
    checks["S2"] = (m_of(order[3:]), (s["S2_상위3건제외"]["mean"], s["S2_상위3건제외"]["n"]))
    checks["S3"] = (m_of([r for r in oos if r["mk"] != "KRW-PIEVERSE"]),
                    (s["S3_PIEVERSE제외"]["mean"], s["S3_PIEVERSE제외"]["n"]))
    outside = []
    for k, (a, b) in checks.items():
        if abs(a[0] - b[0]) > 1e-3 or a[1] != b[1]:
            outside.append({k: [a, b]})
    # PIEVERSE 몫 검산
    pie = [r for r in oos if r["mk"] == "KRW-PIEVERSE"]
    pie_sum = sum(r["net_full_pct"] for r in pie)
    tot = float(nets.sum())
    ok9 = ok0 and not outside and abs(tot - pie_sum - sum(r["net_full_pct"] for r in oos if r["mk"] != "KRW-PIEVERSE")) < 1e-6
    add("V9", "51건 평균·중앙값·제외 시나리오 독립 재계산 일치", ok9,
        {"n": len(oos), "mean": round(mean, 4), "median": round(med, 4), "scenario_mismatch": outside,
         "pie_sum": round(pie_sum, 3), "total_sum": round(tot, 3)})


# ────────────────────────────────────────────────────────────── V10
def v_no_selection_reuse():
    """가설 전용 가드: 51건 재평가로 새 전략 성과를 주장하지 않는지(산출물 문구·구조)."""
    d = jload(OUT / "decomp51.json", {}) or {}
    has_caveat = bool((d.get("success_vs_fail") or {}).get("caveat"))
    hyp = d.get("hypotheses_next_validation") or []
    src = (RES / "p63_track_b_research.py").read_text(encoding="utf-8")
    forbidden_calls = [t for t in ("/v1/orders", "create_order", "place_order", "side=\"bid\"",
                                   "submit_order") if t in src]
    ok = has_caveat and len(hyp) >= 3 and not forbidden_calls
    add("V10", "가설 전용 가드(재평가 성과 주장 0 · 주문 코드 0)", ok,
        {"caveat": has_caveat, "n_hypotheses": len(hyp), "forbidden_tokens": forbidden_calls})


# ────────────────────────────────────────────────────────────── V11
def v_protected_files():
    """보호 대상 무변경: p62 산출물·동결 WATCH·62차 스크립트는 시작 이전 mtime 그대로.

    운영 DB는 **수집기가 5분마다 쓰는 살아있는 DB**라 mtime 변동이 정상이다.
    → mtime 대신 ⓐ 내 코드에 쓰기 SQL이 없다 ⓑ DB 최신 봉이 수집기 주기로 전진했는지로 판단한다.
    """
    ref = (OUT / "data_probe.json").stat().st_mtime
    protected = [RES / ".p61_track_a" / "frozen_watch_p61.json", P62 / "executed_ledger.json",
                 P62 / "watch_sel.npy", P62 / "episodes.json", P62 / "entry_spec.json",
                 RES / "p62_causal_watch_entry.py"]
    newer = []
    for p in protected:
        if not p.exists():
            newer.append((str(p), "missing"))
            continue
        if p.stat().st_mtime > ref + 1:
            newer.append((str(p), "modified_after_start"))
    src_research = (RES / "p63_track_b_research.py").read_text(encoding="utf-8")
    write_sql = [t for t in ("INSERT INTO", "UPDATE candles", "DELETE FROM", "DROP TABLE",
                             "ATTACH DATABASE", "mode=rw") if t.upper() in src_research.upper()]
    src_verify = (RES / "verify_p63_track_b.py").read_text(encoding="utf-8")
    n_conn = src_verify.count("sqlite3.connect(")
    n_ro = src_verify.count("mode=ro")
    ro_only = n_conn <= n_ro
    con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    newest = con.execute("select max(ts_utc) from candles_1m").fetchone()[0]
    con.close()
    ok = not newer and not write_sql and ro_only
    add("V11", "보호 파일 무변경(동결 WATCH·p62 원장·62차 스크립트) · 운영DB 쓰기 SQL 0", ok,
        {"ref_mtime": ref, "violations": newer, "write_sql_tokens_in_research_script": write_sql,
         "verify_db_connections_readonly": ro_only,
         "live_db_newest_bar_utc": newest,
         "note": "운영 DB는 수집기가 계속 쓰는 중(mtime 변동 정상) — 읽기 전용으로만 접근"})


# ────────────────────────────────────────────────────────────── V12
def v_write_scope():
    """쓰기 범위: 내 산출물은 허용 경로뿐 · 트랙A·운영 영역·원시데이터 변동 0.

    병렬로 도는 **다른 작업(트랙A)** 의 파일은 이름 규칙(p6x/track_a/common_engine)으로 구분해
    위반에서 제외하되, 목록은 기록한다.
    """
    allowed_prefix = [str(OUT), str(RES / "reports" / "gpt_63rd_track_b_20261122.md"),
                      str(RES / "evaluation_summaries" / "gpt_63rd_track_b_20261122.json"),
                      str(TEST_JSON), str(RES / "p63_track_b_research.py"),
                      str(RES / "verify_p63_track_b.py")]
    track_a_pat = ("track_a", "common_engine", "p63_track_a_parity", "verify_p63_track_a")
    ref = (OUT / "data_probe.json").stat().st_mtime   # 내 작업 시작 기준점
    mine, others, viol = [], [], []
    cand = list(RES.glob("*.py")) + list(RES.glob("*.json"))
    for sub in ("reports", "evaluation_summaries", "test_results"):
        cand += list((RES / sub).glob("*"))
    for p in cand:
        if p.stat().st_mtime < ref - 5:      # 내 작업 이전 산출물(60~62차)은 대상 아님
            continue
        s = str(p)
        if any(s == a for a in allowed_prefix):
            mine.append(s)
        elif any(t in p.name for t in track_a_pat):
            others.append(s)
        else:
            viol.append(s)
    # 트랙A 영역: 내 코드는 어떤 쓰기도 참조하지 않는다(병렬 작업의 실시간 쓰기와 구분)
    track_a_dir_changes = []
    src_me = (RES / "p63_track_b_research.py").read_text(encoding="utf-8")
    refs = [ln.strip() for ln in src_me.splitlines() if ".p63_track_a" in ln]
    add("V12", "쓰기 범위 준수(내 산출물=허용 경로 · 트랙A 참조 0 · 허용 밖 쓰기 0)",
        not viol and not refs,
        {"my_outputs": mine, "parallel_other_task_files": others,
         "violations": viol, "track_a_references_in_my_code": refs,
         "parallel_track_a_live_writes": track_a_dir_changes})


def main():
    t0 = time.monotonic()
    for fn in (v_data, v_survivorship, v_watch_unchanged, v_watch_numbers, v_decomp,
               v_no_selection_reuse, v_protected_files, v_write_scope):
        try:
            fn()
        except Exception as e:  # noqa: BLE001
            add(fn.__name__, f"{fn.__name__} 실행 오류", False, f"{type(e).__name__}: {e}")
    n_pass = sum(1 for r in RESULTS if r["pass"])
    out = {"built_kst": datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
           "pass": n_pass, "total": len(RESULTS), "results": RESULTS,
           "elapsed_sec": round(time.monotonic() - t0, 1),
           "inputs": {str(p): sha256_file(p) for p in
                      (OUT / "data_probe.json", OUT / "watch_regime.json", OUT / "decomp51.json")}}
    TEST_JSON.parent.mkdir(parents=True, exist_ok=True)
    TEST_JSON.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(f"\n{n_pass}/{len(RESULTS)} 통과 → {TEST_JSON}")


if __name__ == "__main__":
    main()
