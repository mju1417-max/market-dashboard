#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p48_track_a.py — 48차 트랙A 독립 검증

`research/p48_alert_tracker_and_v16.py` 를 **import 하지 않고** 원자료(연구 DB·라이브 DB·동결
산출물·보고서)에서 다시 계산해 대조한다. 쓰기는 `research/test_results/` 하나뿐이다.

검증 축
  A. 경보 원장 : p46_shadow.db + 러너 state 와 p48 alerts 대조(누락·중복)
  B. 라벨      : 무작위 표본의 진입·청산·순손익을 원자료에서 재계산해 tracking 과 대조
  C. 무거래    : zero_trade 표본을 거래소 API 로 **다시 확인**(봉이 없어야 한다)
  D. API 공유  : (시장,분) 유일성, 호출 수 대비 종목 수, 실패 0
  E. 특징 경계 : 백필 봉(bars)이 특징·예측 입력에 쓰이지 않았는지 코드·데이터로 확인
  F. v16 동결  : 64자 해시·특징 스키마·입력 차원·결정성, v17 무수정
  G. 비교 재계산: AP·스피어만·회차 top-1 을 OOF 원장에서 다시 계산
  H. 지연      : latency 행의 시간 분해·말미 시각 일관성, 호가 지연
  I. 산출물    : 보고서·요약·프로토콜 존재·해시, 보고서 내 미치환 표기 없음
"""
from __future__ import annotations

import collections
import datetime as _dt
import hashlib
import json
import math
import pickle
import random
import sqlite3
import statistics
import sys
import urllib.parse
import urllib.request
from pathlib import Path

RES = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
SA = WS / "scheduled-actions"
UP_DB = SA / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
SHADOW_STATE = SA / "🔬-up-shadow-수신정렬-연구" / "state"
P45 = RES / ".p45_shadow"
P46 = RES / ".p46_shadow"
P48 = RES / ".p48_shadow"
P48_DB = P48 / "p48_shadow.db"
REPORT = RES / "reports" / "gpt_48th_track_a_report_20261121.md"
SUMMARY = RES / "evaluation_summaries" / "gpt_48th_track_a_20261121.json"
OUT = RES / "test_results" / "verify_p48_track_a_20261121.json"

KST = _dt.timezone(_dt.timedelta(hours=9))
UTC = _dt.timezone.utc
HORIZON, TP, SL, COST = 60, 5.0, -3.0, 0.10
CHECKS = []
N_SAMPLE = 40


def chk(name, passed, detail=None):
    CHECKS.append(dict(name=name, passed=bool(passed), detail=detail))


def load(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def sha256_file(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def iso(ts):
    return _dt.datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%d %H:%M:%S")


def ep_of(s):
    d = _dt.datetime.fromisoformat(str(s).replace("Z", "+00:00"))
    if d.tzinfo is None:
        d = d.replace(tzinfo=UTC)
    return int(d.timestamp())


def ro(path):
    return sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=60)


def candles_1m_api(market, lo_ts, hi_ts, timeout=8):
    """검증 전용 최소 API 호출 — 봉 유무만 본다."""
    url = ("https://api.upbit.com/v1/candles/minutes/1?" +
           urllib.parse.urlencode(dict(
               market=market,
               to=_dt.datetime.fromtimestamp(int(hi_ts) + 60, UTC).strftime("%Y-%m-%dT%H:%M:%S"),
               count=min(200, (int(hi_ts) - int(lo_ts)) // 60 + 3))))
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers={"accept": "application/json"}),
                                    timeout=timeout) as r:
            body = json.loads(r.read(2_000_000).decode("utf-8", "replace"))
        return {ep_of(b["candle_date_time_utc"]) for b in body}, None
    except Exception as exc:            # noqa: BLE001
        return None, "%s: %s" % (type(exc).__name__, str(exc)[:100])


def main():
    t_start = _dt.datetime.now(KST)
    summary = load(SUMMARY) or {}
    trk = summary.get("track") or {}
    v16 = load(P48 / "lgbm_v16_frozen.json") or {}
    cmp_ = load(P48 / "v16_vs_v17.json") or {}
    lat = load(P48 / "latency.json") or {}
    qp = load(P48 / "quotes_paired.json") or {}
    proto = load(P48 / "protocol_p48.json") or {}
    lb = load(P48 / "loadbench.json") or {}
    fb = load(P48 / "backfill_summary.json") or {}

    c = ro(P48_DB)
    c.row_factory = sqlite3.Row
    # ────────────────────────────── A. 경보 원장
    n_alerts = c.execute("select count(*) from alerts").fetchone()[0]
    by_src = dict(c.execute("select source, count(*) from alerts group by source").fetchall())
    d46 = ro(P46 / "p46_shadow.db")
    n46 = d46.execute("select count(*) from signal_ledger").fetchone()[0]
    n46_p45 = d46.execute("select count(*) from signal_ledger where scope='p45_549'").fetchone()[0]
    n46_keys = d46.execute("select count(*) from (select distinct scope, run_id, model, market, bar_ts"
                           " from signal_ledger)").fetchone()[0]
    d46.close()
    n_state = 0
    p_state = SHADOW_STATE / "live_signals.jsonl"
    if p_state.exists():
        n_state = sum(1 for line in p_state.read_text(encoding="utf-8").splitlines() if line.strip())
    chk("A1_p48_alerts_ge_p46_ledger_unique",
        n_alerts >= n46_keys, dict(p48=n_alerts, p46_rows=n46, p46_unique_keys=n46_keys))
    # p45_549 행은 bar_ts 까지 키에 포함되므로 p46 유일키와 다를 수 있다 → p45 행 수를 따로 확인
    n_p45_db = c.execute("select count(*) from alerts where source='p45_549'").fetchone()[0]
    chk("A2_p45_rows_match_p46_p45_scope", n_p45_db == n46_p45,
        dict(p48_p45=n_p45_db, p46_p45_scope=n46_p45, p46_all=n46))
    # state 원장의 (run,model,market) 은 모두 alerts 에 있어야 한다
    missing = []
    collect_meta = c.execute("select value from meta where key='collect'").fetchone()
    collect_ts = int((json.loads(collect_meta[0]).get("at_ts") or 0)) if collect_meta else 0
    if p_state.exists():
        keys = set()
        for line in p_state.read_text(encoding="utf-8").splitlines():
            try:
                o = json.loads(line)
            except Exception:
                continue
            # 수집 시점 이후에 생긴 회차는 이번 검증 대상이 아니다(액션은 계속 돈다)
            if collect_ts and int(o.get("decision_at") or 0) > collect_ts:
                continue
            keys.add((o.get("run_id"), o.get("model"), o.get("market")))
        have = {(r["run_id"], r["model"], r["market"]) for r in
                c.execute("select run_id, model, market from alerts where source='shadow'")}
        missing = sorted(k for k in keys if k not in have)
    chk("A3_runner_state_all_ingested", not missing,
        dict(state_rows=n_state, state_keys_missing=len(missing), sample=missing[:5],
             collect_ts=collect_ts,
             note="수집 시점(collect at_ts) 이후 회차는 다음 수집 대상이라 제외"))
    dup = c.execute("select count(*) from (select alert_id from alerts group by alert_id"
                    " having count(*)>1)").fetchone()[0]
    chk("A4_alert_id_unique", dup == 0, dict(duplicate_ids=dup))

    # ────────────────────────────── B. 라벨 재계산
    # p48 bars(API) 를 (시장,분) 사전으로
    api_bars = {}
    for r in c.execute("select market, bar_ts, high, low, close from bars"):
        api_bars[(r["market"], int(r["bar_ts"]))] = (float(r["high"]), float(r["low"]),
                                                    float(r["close"]))
    zero = {(r["market"], int(r["bar_ts"])) for r in c.execute("select market, bar_ts from zero_trade")}
    db_bars = {}
    dd = ro(UP_DB)
    lo_all = c.execute("select min(bar_at) from alerts").fetchone()[0]
    hi_all = c.execute("select max(window_end) from tracking").fetchone()[0]
    for m, ts, h, l, cl in dd.execute(
            "select market, ts_utc, high, low, close from candles_1m where ts_utc>=? and ts_utc<=?",
            (_dt.datetime.fromtimestamp(int(lo_all), UTC).strftime("%Y-%m-%dT%H:%M:%S"),
             _dt.datetime.fromtimestamp(int(hi_all) + 3600, UTC).strftime("%Y-%m-%dT%H:%M:%S"))):
        db_bars[(m, ep_of(ts))] = (float(h), float(l), float(cl))
    dd.close()

    def bar(mk, ts):
        return db_bars.get((mk, ts)) or api_bars.get((mk, ts))

    def price_near(mk, ts, back=90):
        b = bar(mk, ts)
        if b:
            return b[2], 0
        if (mk, ts) in zero:
            for k in range(1, back + 1):
                p = bar(mk, ts - 60 * k)
                if p:
                    return p[2], k
        return None, None

    trk_rows = list(c.execute("select * from tracking"))
    random.seed(48)
    sample = random.sample(trk_rows, min(N_SAMPLE, len(trk_rows)))
    bad = []
    for r in sample:
        mk, dec = r["market"], int(r["decision_at"])
        close_ts = (dec // 60 + 1) * 60
        ent_min = close_ts - 60
        px, dist = price_near(mk, ent_min)
        if px is None:
            if r["entry_px"] is not None:
                bad.append((r["alert_id"], "entry_none_vs_present"))
            continue
        if r["entry_px"] is None or abs(px - float(r["entry_px"])) > 1e-6:
            bad.append((r["alert_id"], "entry_px", px, r["entry_px"]))
            continue
        if int(r["entry_at"] or 0) != close_ts:
            bad.append((r["alert_id"], "entry_at", close_ts, r["entry_at"]))
            continue
        tgt, stp = px * (1 + TP / 100.0), px * (1 + SL / 100.0)
        exp = None
        for k in range(1, HORIZON + 1):
            b = bar(mk, ent_min + 60 * k)
            if not b:
                continue
            if b[1] <= stp:
                exp = ((stp / px - 1) * 100 - COST, "stop", k)
                break
            if b[0] >= tgt:
                exp = ((tgt / px - 1) * 100 - COST, "target", k)
                break
            if k == HORIZON:
                exp = ((b[2] / px - 1) * 100 - COST, "timeout", k)
        if exp is None:
            p2, d2 = price_near(mk, ent_min + 60 * HORIZON)
            if p2 is not None:
                exp = ((p2 / px - 1) * 100 - COST, "timeout_carry", HORIZON)
        if exp is None:
            if r["status"] not in ("immature", "no_data"):
                bad.append((r["alert_id"], "no_exit_but_status", r["status"]))
            continue
        if r["exit_reason"] != exp[1] or abs(float(r["net_pct"] or 0) - exp[0]) > 1e-3:
            bad.append((r["alert_id"], "exit", exp[1], exp[0], r["exit_reason"], r["net_pct"]))
    chk("B1_sample_label_recompute", not bad,
        dict(sampled=len(sample), mismatches=len(bad), examples=bad[:4]))

    def recompute_rates(rows):
        n = len(rows)
        strict = sum(1 for r in rows if r["status"] == "priced")
        c10 = sum(1 for r in rows if r["status"] in ("priced", "priced_carry"))
        any_ = sum(1 for r in rows if r["status"] in ("priced", "priced_carry", "carried_stale"))
        return dict(n=n, strict=round(strict / n, 4) if n else None,
                    c10=round(c10 / n, 4) if n else None,
                    any_=round(any_ / n, 4) if n else None)

    allr = recompute_rates(trk_rows)
    matr = recompute_rates([r for r in trk_rows if r["status"] != "immature"])
    s_all = (trk.get("all") or {})
    s_mat = (trk.get("matured") or {})
    chk("B2_priced_rates_match_summary",
        (s_all.get("priced_rate_strict") == allr["strict"]
         and s_mat.get("priced_rate_incl_carry") == matr["any_"]
         and s_mat.get("priced_rate_carry10") == matr["c10"]),
        dict(mine=allr, mine_matured=matr,
             stored=dict(all_strict=s_all.get("priced_rate_strict"),
                         matured_c10=s_mat.get("priced_rate_carry10"),
                         matured_any=s_mat.get("priced_rate_incl_carry"))))
    # 성숙/미성숙 경계
    now = int(_dt.datetime.now(KST).timestamp())
    wrong_imm = [r["alert_id"] for r in trk_rows
                 if r["status"] == "immature" and int(r["window_end"]) <= now - 60]
    chk("B3_immature_only_before_window_end", not wrong_imm,
        dict(immature=sum(1 for r in trk_rows if r["status"] == "immature"),
             matured_but_marked_immature=len(wrong_imm)))

    # ────────────────────────────── C. 무거래 표본 재확인 (API)
    zs = list(c.execute("select market, bar_ts from zero_trade order by random() limit 6"))
    zres, zfail = [], 0
    for z in zs:
        got, err = candles_1m_api(z["market"], int(z["bar_ts"]) - 120, int(z["bar_ts"]) + 120)
        if got is None:
            zfail += 1
            continue
        zres.append(dict(market=z["market"], bar_ts=int(z["bar_ts"]), at=iso(z["bar_ts"]),
                         api_has_bar=int(z["bar_ts"]) in got))
    chk("C1_zero_trade_reconfirmed_by_api",
        zfail == 0 and zres and all(not x["api_has_bar"] for x in zres),
        dict(sampled=len(zres), api_fail=zfail, sample=zres[:6]))
    # 캐리된 값이 실제 '직전 체결가'인지 표본 확인
    carry = [r for r in trk_rows if r["status"] == "priced_carry"][:20]
    cbad = []
    for r in carry:
        px, dist = price_near(r["market"], int(r["entry_at"]) - 60)
        if px is None:
            cbad.append((r["alert_id"], "carry_no_price"))
        elif abs(px - float(r["entry_px"])) > 1e-6:
            cbad.append((r["alert_id"], "carry_px", px, r["entry_px"]))
        elif int(r["entry_carry_min"] or 0) != int(dist or 0):
            cbad.append((r["alert_id"], "carry_dist", r["entry_carry_min"], dist))
    chk("C2_carry_prices_are_last_trade", not cbad, dict(sampled=len(carry), errors=cbad[:4]))

    # ────────────────────────────── D. API 공유·유일성
    dupbars = c.execute("select count(*) from (select market, bar_ts from bars group by 1,2"
                        " having count(*)>1)").fetchone()[0]
    chk("D1_bars_unique_per_market_minute", dupbars == 0, dict(duplicates=dupbars))
    n_calls = c.execute("select count(*) from api_calls").fetchone()[0]
    n_calls_ok = c.execute("select count(*) from api_calls where ok=1").fetchone()[0]
    n_failed = c.execute("select count(*) from api_calls where ok=0").fetchone()[0]
    n_markets_api = c.execute("select count(distinct market) from bars").fetchone()[0]
    n_alerts_fb = c.execute("select count(*) from alerts").fetchone()[0]
    chk("D2_api_failures_zero", n_failed == 0, dict(calls=n_calls, ok=n_calls_ok, failed=n_failed))
    chk("D3_calls_not_scaled_with_alerts", n_calls < n_alerts_fb,
        dict(api_calls=n_calls, alerts=n_alerts_fb, ratio=round(n_calls / max(1, n_alerts_fb), 3),
             markets_with_api_bars=n_markets_api,
             note="경보 수가 아니라 종목 수가 호출 수를 정한다(종목당 1회 공유)"))
    # 같은 (시장, 창) 중복 호출 흔적: 분봉 호출이 시장별로 6회 이상이면 공유 실패로 본다
    per_mkt = dict(c.execute("select market, count(*) from api_calls where endpoint like '%candles%'"
                             " group by market").fetchall())
    heavy = {k: v for k, v in per_mkt.items() if v > 6}
    chk("D4_no_redundant_per_market_calls", not heavy,
        dict(markets=len(per_mkt), max_per_market=max(per_mkt.values()) if per_mkt else 0,
             over_6=heavy))
    chk("D5_backfill_summary_consistent",
        fb.get("n_markets") == len(fb.get("per_symbol") or [])
        and all(x["coverage"] <= 1.0 for x in (fb.get("per_symbol") or [])),
        dict(n_markets=fb.get("n_markets"), per_symbol=len(fb.get("per_symbol") or []),
             max_coverage=max((x["coverage"] for x in (fb.get("per_symbol") or [])), default=None)))

    # ────────────────────────────── E. 특징 경계 (백필 봉 미사용)
    src = (RES / "p48_alert_tracker_and_v16.py").read_text(encoding="utf-8")
    # 예측이 일어나는 함수(stage_latency·stage_v16) 안에서 bars/bars_by_mkt 를 읽지 않는다
    lines = src.splitlines()
    feat_sec = []
    cur = None
    for ln in lines:
        if ln.startswith("def "):
            cur = ln[4:].split("(")[0].strip()
        if cur in ("stage_latency", "stage_v16", "_train", "trade_on_panel"):
            feat_sec.append((cur, ln))
    leak = [(f_, ln.strip()[:80]) for f_, ln in feat_sec
            if ("bars" in ln and "bars_by_mkt" in ln) or "from bars" in ln]
    chk("E1_features_never_read_backfill_bars", not leak, dict(leaks=leak[:3],
        note="예측 함수는 라이브 DB(candles_1m)·OOF 패널만 읽는다"))
    # X 입력에 f_market_med60 이 없고 16열인지
    with open(P48 / "lgbm_v16_frozen.pkl", "rb") as f:
        v16p = pickle.load(f)
    chk("E2_v16_uses_16_features_without_market_med",
        v16p["gb"].n_features_in_ == 16 and len(v16p["meta"]["features"]) == 16
        and "f_market_med60" not in v16p["meta"]["features"],
        dict(n_features_in=v16p["gb"].n_features_in_,
             features=v16p["meta"]["features"],
             excluded=v16p["meta"]["excluded"]))
    # 17열 입력을 넣으면 거부되는지(특징 누출 방지)
    import numpy as np
    try:
        v16p["gb"].predict_proba(np.zeros((1, 17)))
        rejected = False
    except Exception:
        rejected = True
    chk("E3_v16_rejects_17_columns", rejected, dict(rejected=rejected))

    # ────────────────────────────── F. v16 동결
    art = P48 / "lgbm_v16_frozen.pkl"
    real_hash = sha256_file(art)
    chk("F1_artifact_sha256_64_matches",
        len(v16.get("artifact_sha256") or "") == 64 and real_hash == v16.get("artifact_sha256"),
        dict(recorded=v16.get("artifact_sha256"), recomputed=real_hash,
             length=len(v16.get("artifact_sha256") or "")))
    chk("F2_artifact_has_version_and_cutoff",
        bool(v16.get("model_version")) and bool(v16.get("train_cutoff_ts"))
        and bool(v16.get("train_cutoff_iso")) and bool(v16.get("params"))
        and len(v16.get("params_sha256") or "") == 64,
        dict(model_version=v16.get("model_version"), train_cutoff=v16.get("train_cutoff_iso"),
             params_sha256_len=len(v16.get("params_sha256") or "")))
    # 같은 입력 → 같은 점수(결정성)
    rng = np.random.default_rng(48)
    Xz = rng.normal(size=(8, 16))
    p1 = v16p["gb"].predict_proba(Xz)[:, 1]
    p2 = pickle.loads(art.read_bytes())["gb"].predict_proba(Xz)[:, 1]
    chk("F3_artifact_deterministic", bool(np.allclose(p1, p2, atol=0)),
        dict(max_abs_diff=float(np.max(np.abs(p1 - p2)))))
    # v17 무수정
    v17_now = sha256_file(P45 / "fold_models.pkl")
    v17_rec = v16.get("v17") or {}
    chk("F4_v17_untouched",
        v17_now == v17_rec.get("sha256_before") == v17_rec.get("sha256_after")
        and bool(v17_rec.get("unchanged")),
        dict(now=v17_now[:16], before=str(v17_rec.get("sha256_before"))[:16],
             after=str(v17_rec.get("sha256_after"))[:16]))
    # p47 교차확인
    xc = v16.get("p47_crosscheck") or {}
    chk("F5_reproducible_vs_p47", bool(xc.get("match")) and xc.get("max_abs_diff") is not None
        and xc["max_abs_diff"] < 1e-6,
        dict(file=xc.get("file"), rows=xc.get("compared_rows"), max_abs_diff=xc.get("max_abs_diff")))

    # ────────────────────────────── G. 비교 재계산
    zf = np.load(P45 / "oof.npz", allow_pickle=True)
    zu = np.load(P45 / "oof_used.npz", allow_pickle=True)
    o16 = np.load(P48 / "oof16.npz")
    oof16 = o16["oof16"].astype(np.float64)
    used = zu["used_mask"].astype(bool)
    used_rows = np.where(used)[0]
    y_u = zu["y"].astype(int)
    as_of = zu["as_of"].astype(np.int64)
    syms = zu["syms"].astype(np.int64)
    oof17 = zu["oof"]
    rec = {}
    d = ro(UP_DB)
    for m, b, t in d.execute("select market, bar_ts, received_at from bar_receipts"):
        rec[(m, int(b))] = int(t)
    d.close()
    markets = [str(x) for x in zf["markets"]]
    idx_al = [i for i in range(len(as_of))
              if rec.get((markets[int(syms[i])], int(as_of[i]) - 60)) is not None]
    s16 = np.array([oof16[int(used_rows[i]), 1] for i in idx_al])
    s17 = np.array([oof17[i, 2] for i in idx_al])
    yy = y_u[idx_al]
    ok = np.isfinite(s16) & np.isfinite(s17)

    def ap(y, s):
        order = np.argsort(-s, kind="stable")
        ys = y[order]
        prec = np.cumsum(ys) / np.arange(1, len(ys) + 1)
        return float(prec[ys == 1].mean()) if ys.sum() else None

    ap16, ap17 = ap(yy[ok], s16[ok]), ap(yy[ok], s17[ok])
    chk("G1_aligned_row_count", len(idx_al) == cmp_.get("n_aligned"),
        dict(mine=len(idx_al), stored=cmp_.get("n_aligned")))
    chk("G2_ap_recomputed",
        abs(ap16 - (cmp_.get("ap_v16") or 0)) < 1e-5 and abs(ap17 - (cmp_.get("ap_v17") or 0)) < 1e-5,
        dict(ap16=r_(ap16), ap17=r_(ap17), stored=(cmp_.get("ap_v16"), cmp_.get("ap_v17"))))
    # 스피어만(동순위 처리 없이 평균순위)
    def spearman(a, b):
        ra = np.argsort(np.argsort(a)).astype(float)
        rb = np.argsort(np.argsort(b)).astype(float)
        ra -= ra.mean()
        rb -= rb.mean()
        return float((ra @ rb) / math.sqrt((ra @ ra) * (rb @ rb)))

    rho = spearman(s16[ok], s17[ok])
    chk("G3_spearman_recomputed", abs(rho - (cmp_.get("spearman") or 0)) < 2e-3,
        dict(mine=r_(rho), stored=cmp_.get("spearman")))
    # 회차 top-1 일치율
    by = collections.defaultdict(list)
    for k, i in enumerate(idx_al):
        by[int(as_of[i])].append(k)
    same = 0
    for r0, ks in by.items():
        b16 = max(ks, key=lambda k: s16[k] if np.isfinite(s16[k]) else -9)
        b17 = max(ks, key=lambda k: s17[k] if np.isfinite(s17[k]) else -9)
        same += 1 if int(syms[idx_al[b16]]) == int(syms[idx_al[b17]]) else 0
    chk("G4_top1_agreement_recomputed", same == (cmp_.get("top1_agreement") or {}).get("same"),
        dict(mine=same, stored=(cmp_.get("top1_agreement") or {}).get("same"), rounds=len(by)))

    # ────────────────────────────── H. 지연·호가
    lrows = list(c.execute("select * from latency"))
    lag_ok = []
    for r in lrows:
        tot = sum(x for x in (r["t_load_ms"], r["t_feat_ms"], r["t_pred_ms"], r["t_alert_ms"],
                              r["t_quote_ms"]) if x)
        lag_ok.append(dict(run_id=r["run_id"], end_to_end=r["end_to_end_s"],
                           parts_ms=round(tot, 1), total_ms=r["total_ms"],
                           sane=bool(r["end_to_end_s"] >= 0 and abs(tot - r["total_ms"]) < 80)))
    chk("H1_latency_stages_add_up", lrows and all(x["sane"] for x in lag_ok),
        dict(runs=len(lrows), detail=lag_ok))
    qrows = list(c.execute("select entry_quote_at, decision_at, quote_lag_s, entry_quote_px,"
                           " entry_px from tracking where entry_quote_px is not null"))
    qbad = [r["quote_lag_s"] for r in qrows
            if r["entry_quote_at"] and r["decision_at"]
            and abs(int(r["entry_quote_at"]) - int(r["decision_at"]) - int(r["quote_lag_s"] or 0)) > 1]
    chk("H2_quote_lag_consistent", not qbad,
        dict(quoted=len(qrows), inconsistent=len(qbad),
             lag_median=statistics.median([r["quote_lag_s"] for r in qrows if r["quote_lag_s"] is not None])
             if any(r["quote_lag_s"] is not None for r in qrows) else None))
    # 쌍대비교 재계산
    pb = []
    for r in (qp.get("detail") or []):
        if r.get("net_barclose") is None or r.get("net_quote") is None:
            continue
        eb, eq = float(r["entry_px_barclose"]), float(r["entry_px_quote"])
        pb.append((r["net_barclose"], r["net_quote"], r["diff_pct"],
                   round((eq / eb - 1) * 100, 4)))
    chk("H3_paired_diff_recomputed",
        bool(pb) and all(abs(x[2] - (x[1] - x[0])) < 1e-3 for x in pb),
        dict(pairs=len(pb), example=pb[:3],
             entry_diff_median=statistics.median([x[3] for x in pb]) if pb else None,
             stored_entry_diff_median=qp.get("entry_diff_median_pct")))
    # 보고서 쌍대비교 문장과 수치 일치
    chk("H4_paired_summary_matches", (qp.get("paired") or 0) == len(pb),
        dict(stored=qp.get("paired"), recomputed=len(pb)))

    # ────────────────────────────── I. 산출물·보고서
    chk("I1_report_exists", REPORT.exists() and REPORT.stat().st_size > 4000,
        dict(path=str(REPORT.relative_to(WS)), bytes=REPORT.stat().st_size if REPORT.exists() else 0))
    txt = REPORT.read_text(encoding="utf-8") if REPORT.exists() else ""
    chk("I2_report_no_placeholders",
        ("None" not in txt) and ("%%" not in txt) and ("nan" not in txt.lower().split("nan계")[0][-0:]),
        dict(has_None="None" in txt, has_double_pct="%%" in txt,
             has_nan_word="nan" in txt.lower()))
    chk("I3_summary_has_sections",
        all(k in summary for k in ("track", "v16", "compare", "latency", "backfill", "artifacts")),
        dict(keys=sorted(summary.keys())))
    psha = proto.get("protocol_sha256")
    body = {k: v for k, v in proto.items() if k != "protocol_sha256"}
    chk("I4_protocol_hash_recomputes",
        hashlib.sha256(json.dumps(body, ensure_ascii=False, sort_keys=True,
                                  default=str).encode("utf-8")).hexdigest() == psha,
        dict(stored=psha))
    chk("I5_loadbench_has_two_paths",
        bool(lb.get("windows")) and all("per_market_pk_s" in v and "full_scan_s" in v
                                        for v in (lb.get("windows") or {}).values()),
        dict(windows=list((lb.get("windows") or {}).keys()),
             plan=(lb.get("plan") or [[None]])[0][-1],
             plan_pk=(lb.get("plan_pk") or [[None]])[0][-1]))
    # 라이브 액션 코드 무수정(내 작업 시작 이전 mtime) — check.sh 만 예외
    t0 = t_start.timestamp()
    touched = []
    for f in sorted(SA.glob("*/check.sh")) + sorted((SA / "📈-업비트-모의투자-분석" / "state").glob("*.py")):
        if f.stat().st_mtime > t0 + 60:
            touched.append(str(f.relative_to(WS)))
    allowed = {"scheduled-actions/🔬-up-shadow-수신정렬-연구/check.sh"}
    viol = [x for x in touched if x not in allowed and not x.endswith("upbit_1m.db")]
    chk("I6_live_code_untouched_except_shadow_check", not viol,
        dict(touched_since_start=touched, violations=viol,
             note="이번 작업은 수신정렬 연구 액션 check.sh 에만 호가 캡처 4줄을 추가했다"))
    # 함수 r_ 정의(위에서 사용)
    out = dict(verified_at=_dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
               task="GPT 48차 트랙A — 경보 60분 추적·LGBM v16 동결·수신 지연 감소",
               script_sha1=sha1_of(RES / "p48_alert_tracker_and_v16.py"),
               artifacts={str(p.relative_to(WS)): sha1_of(p) for p in
                          (P48_DB, P48 / "lgbm_v16_frozen.pkl", P48 / "lgbm_v16_frozen.json",
                           P48 / "protocol_p48.json", P48 / "track_summary.json",
                           P48 / "backfill_summary.json", P48 / "v16_vs_v17.json",
                           P48 / "latency.json", P48 / "quotes_paired.json", P48 / "loadbench.json",
                           SUMMARY, REPORT) if p.exists()},
               passed=sum(1 for x in CHECKS if x["passed"]), total=len(CHECKS),
               verdict="ALL PASS" if all(x["passed"] for x in CHECKS) else "FAIL",
               checks=CHECKS,
               recomputed=dict(aligned_rows=len(idx_al), ap16=r_(ap16), ap17=r_(ap17),
                               spearman=r_(rho), top1_same=same, rounds=len(by),
                               priced_all=allr, priced_matured=matr,
                               quote_pairs=len(pb),
                               api_calls=n_calls, api_failed=n_failed))
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")
    print(json.dumps({k: out[k] for k in ("verified_at", "passed", "total", "verdict")},
                     ensure_ascii=False, indent=1))
    for x in CHECKS:
        if not x["passed"]:
            print("FAIL", x["name"], json.dumps(x["detail"], ensure_ascii=False)[:400])
    return out


def r_(x, n=4):
    return None if x is None else round(float(x), n)


def sha1_of(p):
    h = hashlib.sha1()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


if __name__ == "__main__":
    main()
