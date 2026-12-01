#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p70_track_b_live_fast.py — 제70차 트랙B 5항: 5분 실시간 예측 **증분** 처리기.

p69 LIVE의 병목(회차마다 3시장 전체 1분봉 재적재 + 46만 행 특징 재계산 → 57.8s/127.4s)을 없앤다.

구조
  1) 상태 캐시(`research/.p70_track_b/state/{mk}/`): 원시 5분 격자(종목×봉)만 보관.
     최초 1회 bootstrap(전체 적재) 후, 회차마다 최근 backfill_bins(기본 24봉=2h)만 재조회해 덮어쓴다.
  2) 특징은 **예측 대상 행만** 계산한다(종목별 최신 완결봉). 시장 집계는 원시 격자 벡터화 1패스.
  3) 모델·특징 버전 고정: 학습 없음. `p69-mm-*-purged-v1` 모델을 읽기 전용으로 적재(모델 SHA 기록).
  4) 종목별 5개 1분봉 완결·수신 검증: 봉 존재/무거래 증거/미수집을 분리 기록하고, 미수집이 있으면
     그 종목은 예측하지 않는다(마지막 1분봉만으로 나머지 봉 존재를 가정하지 않는다).
  5) 회차 중복 방지: 배타 파일 락 + (market,symbol,판단봉,모델버전,특징해시) 결정적 pred_id +
     INSERT OR IGNORE. 생성시각은 pred_id 에 넣지 않는다.
  6) 처리시간: 시장별 단계(적재/갱신/특징/예측/기록)와 총 소요를 ticks 원장에 기록. p50/p95 산출.

CLI
  python3 research/p70_track_b_live_fast.py --ticks 1 [--gap 300] [--load normal|high] [--backfill 24]
  python3 research/p70_track_b_live_fast.py --internals 1      # 부트스트랩+동등성(+부하원)
  python3 research/p70_track_b_live_fast.py --parity          # 증분 특징 vs 전격자 재계산
  python3 research/p70_track_b_live_fast.py --stats           # ticks p50/p95 요약
"""
from __future__ import annotations

import argparse
import os
import subprocess
import sys
import time
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import p70_track_b_common as C        # noqa: E402
import p70_track_b_state as S         # noqa: E402
import p68_track_b_multimarket as M68  # noqa: E402

TICK = C.TICK
HZCOLS = C.HZCOLS


# ─────────────────────────────────────────────────────────────── 후보·영수증
def _last_bins(st, now):
    """종목별 '봉마감+lag ≤ now' 인 최신 완결봉 bin 인덱스."""
    has = np.isfinite(st["c"])
    S_, B = has.shape
    out = np.full(S_, -1, np.int64)
    lag_ = None
    for si in range(S_):
        ii = np.flatnonzero(has[si])
        if ii.size == 0:
            continue
        out[si] = int(ii[-1])
    return out, has


def candidates(st, mk, now, max_age_s=3600, verbose=False):
    """종목별 최신 완결·지연경과 봉 → 후보/차단 사유."""
    meta = st["meta"]
    b0 = meta["b0"]
    lag = float(C.MARKETS[mk]["lag_s"])
    has = np.isfinite(st["c"])
    S_, B = has.shape
    syms = meta["symbols"]
    cand = []
    blocked = {"no_bar": 0, "lag_pending": 0, "session_closed": 0, "stale": 0}
    for si in range(S_):
        ii = np.flatnonzero(has[si])
        if ii.size == 0:
            blocked["no_bar"] += 1
            continue
        # 뒤에서부터 lag 경과한 첫 봉
        pick = -1
        for k in range(ii.size - 1, max(-1, ii.size - 4), -1):
            i = int(ii[k])
            bar_close = (b0 + i) * TICK + TICK
            if bar_close + lag <= now:
                pick = i
                break
        if pick < 0:
            blocked["lag_pending"] += 1
            continue
        bar_close = (b0 + pick) * TICK + TICK
        if not C.in_session(mk, bar_close - 1):
            blocked["session_closed"] += 1
            continue
        if now - bar_close > max_age_s:
            blocked["stale"] += 1
            continue
        cand.append((si, pick, bar_close))
    return cand, blocked


def minute_verdicts2(mk, rows, verbose=False):
    """rows = [(sym, bin_idx, bar_start)] → 5개 1분봉 완결·수신 판정 리스트.

    판정 규칙(사전 고정)
      · 각 1분봉 존재를 **개별 확인**한다(마지막 봉만으로 나머지를 가정하지 않는다).
      · 봉이 없으면 ① 수집기가 그 분이 끝난 뒤(봉마감+60초)에 조회했고 ② 그 조회가
        200분 창(수집기 1회 요청 상한) 안이면 `NO_TRADE`(거래소 체결 없음), 아니면 `NOT_COLLECTED`.
      · 마지막 1분봉 실측 수신시각이 없으면 5분봉 완결 증명 불가 → 차단.
    """
    if not rows:
        return []
    b0 = None
    names = [r[0] for r in rows]
    lo = min(r[2] for r in rows) - 300
    hi = max(r[2] for r in rows) + 360
    bars = C.candles_1m(mk, names, lo, hi)
    rc = C.receipts(mk, names, lo, hi)
    fl = C.fetch_log(mk, names)
    # 종목별 '수집 증명 시각' = max(fetch_log 기록, 창 내 영수증 최대 수신시각).
    # 수집기 fetch_log.last_fetched_at 은 회차 시작시각이라 실제 수신보다 이르다 → 영수증으로 보강한다.
    proved = {}
    for (s_, t_), ra in rc.items():
        proved[s_] = max(proved.get(s_, 0), int(ra))
    for s_, (fts, _st) in fl.items():
        if fts:
            proved[s_] = max(proved.get(s_, 0), int(fts))
    out = []
    for sym, bi, bar_start in rows:
        d = bars.get(sym)
        present = set()
        if d is not None and d["ts"].size:
            present = set(int(t) for t in d["ts"] if bar_start <= int(t) < bar_start + 300)
        fts, fst = fl.get(sym, (None, None))
        pa = proved.get(sym)
        minutes = []
        n_no = n_nc = 0
        for m in range(5):
            t = bar_start + 60 * m
            if t in present:
                ra = rc.get((sym, t))
                minutes.append({"t": t, "present": 1, "received_at": ra, "verdict": "PRESENT"})
            else:
                covered = (pa is not None and pa >= t + 60 and t >= pa - C.COVER_HORIZON_S
                           and (fst is None or fst == "ok"))
                v = "NO_TRADE" if covered else "NOT_COLLECTED"
                if v == "NO_TRADE":
                    n_no += 1
                else:
                    n_nc += 1
                minutes.append({"t": t, "present": 0, "received_at": rc.get((sym, t)),
                                "verdict": v})
        last1m = rc.get((sym, bar_start + 240))
        # 5분봉 완결 증명: 5개 중 미수집 0 + 마지막 1분봉 실측 수신 존재
        complete = (n_nc == 0) and (last1m is not None)
        reason = None
        if n_nc > 0:
            reason = "MINUTES_NOT_COLLECTED"
        elif last1m is None:
            reason = "LAST1M_RECEIPT_MISSING"
        recv = [int(mm["received_at"]) for mm in minutes if mm["present"] and mm["received_at"]]
        out.append({"sym": sym, "bin": int(bi), "bar_start": int(bar_start),
                    "bar_close": int(bar_start) + 300,
                    "minutes": minutes,
                    "n_present": 5 - n_no - n_nc, "n_no_trade": n_no, "n_not_collected": n_nc,
                    "last1m_received": last1m, "fetch_last": fts, "fetch_status": fst,
                    "proved_at": pa,
                    "complete": bool(complete), "reason": reason,
                    "max_received": max(recv) if recv else None})
    return out


# ─────────────────────────────────────────────────────────────── 회차
def _predict_payload(mk, sym, bi, bar_start, dec, created, rank, n_rows, burst,
                     feat_json, mm_meta, tick_id, load_condition, pr, j, price_last, lag):
    flt = lambda x: float(x) if (x is not None and np.isfinite(x)) else None   # noqa: E731
    per_h = []
    for hz in C.HORIZON_KEYS:
        per_h += [flt(pr[f"p5_{hz}"][j]), flt(pr[f"p10_{hz}"][j]), flt(pr[f"p20_{hz}"][j]),
                  flt(pr[f"mfe_{hz}"][j]), flt(pr[f"mae_{hz}"][j]), flt(pr[f"t5_{hz}"][j]),
                  flt(pr[f"ptp_{hz}"][j]), flt(pr[f"psl_{hz}"][j]), flt(pr[f"pne_{hz}"][j]),
                  flt(pr[f"expnet_{hz}"][j])]
    return per_h


def _model(mk):
    """모델 1회 적재 후 프로세스 내 재사용(학습 없음)."""
    cache = _model.cache
    if mk not in cache:
        cache[mk] = (C.load_model(mk), C.model_meta(mk))
    return cache[mk]


_model.cache = {}


def tick(load_condition="normal", backfill_bins=24, verbose=True, markets=None):
    now0 = C.utcnow()
    # tick_id 는 회차 기록용(결정적 pred_id 와 무관). 같은 초에 두 프로세스가 와도 행이 겹치지 않게
    # pid 접미사를 붙인다(락으로 직렬화되지만 기록 충돌은 막는다).
    tick_id = f"live70-{now0}-{os.getpid()}"
    res = {"tick_id": tick_id, "at": C.now_kst(), "load_condition": load_condition,
           "backfill_bins": backfill_bins, "by_market": {}, "total_pred": 0, "dup": 0,
           "cold_start": False, "elapsed_s": None}
    t_all = time.monotonic()
    t_in = t_all
    with C.file_lock():
        t_in = time.monotonic()
        con = C.db_open()
        now = C.utcnow()
        for mk in (markets or list(C.MARKETS)):
            mt = {}
            t0 = time.monotonic()
            st = S.load_state(mk)
            cold = st is None
            res["cold_start"] = res["cold_start"] or cold
            if cold:
                st = S.bootstrap(mk, verbose=verbose)
                mt["bootstrap_s"] = st["meta"].get("bootstrap_s")
            t_load = time.monotonic() - t0
            t1 = time.monotonic()
            up = S.update(mk, st, backfill_bins=backfill_bins, verbose=False)
            t_update = time.monotonic() - t1
            t2 = time.monotonic()
            ser = S.market_series(st, mk)
            b0 = st["meta"]["b0"]
            syms = st["meta"]["symbols"]
            lag = float(C.MARKETS[mk]["lag_s"])
            cand, blocked = candidates(st, mk, now)
            t_feat0 = time.monotonic()
            # 1) 5개 1분봉 검증
            rows_v = [(syms[si], bi, (b0 + bi) * TICK) for si, bi, _bc in cand]
            verd = minute_verdicts2(mk, rows_v)
            # 2) 결정시각 확정·입장 자격
            keep = []
            n_blocked_minutes = n_blocked_receipt = 0
            for (si, bi, bar_close), v in zip(cand, verd):
                if not v["complete"]:
                    if v["n_not_collected"] > 0:
                        n_blocked_minutes += 1
                        v["blocked_reason"] = v["reason"]
                    else:
                        n_blocked_receipt += 1
                        v["blocked_reason"] = v["reason"]
                    continue
                # 수신정렬: 봉마감+lag 와 5개 1분봉 최종 수신 중 늦은 시각
                dec = max(int(bar_close + lag), int(v["max_received"] or 0))
                if dec > now:
                    n_blocked_receipt += 1
                    v["blocked_reason"] = "RECEIVE_AFTER_TICK"
                    continue
                v["blocked_reason"] = None
                v["decision_ts"] = dec
                keep.append((si, bi, bar_close, dec, v))
            # 3) 특징·유효성(특징 유효 행만 예측 대상)
            rows_f = [(si, bi) for si, bi, _bc, _d, _v in keep]
            X, diag = S.features_rows(st, mk, rows_f, ser) if rows_f else (np.zeros((0, C.NF), np.float32), [])
            nfin = np.isfinite(X).sum(axis=1) if len(rows_f) else np.zeros(0, int)
            keep2, rowsel = [], []
            for k, (si, bi, bar_close, dec, v) in enumerate(keep):
                if k < len(diag) and diag[k]["ok"] and nfin[k] > 20:
                    keep2.append((si, bi, bar_close, dec, v))
                    rowsel.append(k)
                else:
                    v["blocked_reason"] = "FEATURE_ROW_INVALID"
            t_feat = time.monotonic() - t2
            # 4) 예측(사전학습 모델 고정)
            t3 = time.monotonic()
            n_pred = n_dup = 0
            mm = C.model_meta(mk)
            if keep2:
                mod, mm = _model(mk)
                M = X[rowsel]
                pr = M68._predict_rows(M, mod, mk)
                p24 = pr["p5_24h"]
                order = np.argsort(-np.nan_to_num(p24, nan=-1))
                rank = np.empty(len(keep2), np.int32)
                rank[order] = np.arange(1, len(keep2) + 1)
                p72 = pr["p5_72h"]
                burst = int(np.nansum(p72 >= C.CUT_C1)) if p72.size else 0
                created = C.utcnow()
                pay, stat, hist, srec = [], [], [], []
                for j, (si, bi, bar_close, dec, v) in enumerate(keep2):
                    sym = syms[si]
                    pid = C.pred_id(mk, sym, v["bar_start"], mm.get("model_version"),
                                    mm.get("feature_sha256"))
                    fj = C.json.dumps([None if not np.isfinite(x) else round(float(x), 6)
                                       for x in M[j]], separators=(",", ":"))
                    per_h = _predict_payload(mk, sym, bi, v["bar_start"], dec, created,
                                             int(rank[j]), len(keep2), burst, fj, mm, tick_id,
                                             load_condition, pr, j,
                                             (None if not np.isfinite(st["c"][si, bi])
                                              else float(st["c"][si, bi])), lag)
                    row = [pid, "LIVE_PROSPECTIVE_SHADOW", "p70_live_fast", None, mk, sym,
                           int(dec), int(v["bar_start"]), int(v["bar_close"]), int(created),
                           round(float(lag), 3), int(v["n_present"]), int(v["n_no_trade"]),
                           int(v["n_not_collected"]), v["last1m_received"], 1,
                           C.FEATURE_VERSION, mm.get("feature_sha256"), int(C.NF),
                           mm.get("model_version"), mm.get("model_sha256"),
                           mm.get("trained_at_ts"), mm.get("label_cutoff_ts"),
                           C.MARKETS[mk]["tz_note"], tick_id, load_condition,
                           (None if not np.isfinite(st["c"][si, bi]) else float(st["c"][si, bi])),
                           int(rank[j]), len(keep2), burst] + per_h + \
                          [fj, "p70_live_fast_incremental", C.P69_LEDGER.name]
                    pay.append(tuple(row))
                    for hz in C.HORIZON_KEYS:
                        stat.append((pid, hz, mk, sym, "NOT_MATURED", "WINDOW_OPEN",
                                     "새 예측(결과창 열림)", None, None, None, created, tick_id))
                        hist.append((pid, hz, "NOT_MATURED", "WINDOW_OPEN", "새 예측(결과창 열림)",
                                     created, tick_id))
                    srec.append((tick_id, mk, sym, int(v["bar_start"]), int(v["n_present"]),
                                 int(v["n_no_trade"]), int(v["n_not_collected"]),
                                 v["last1m_received"], 1, round(now - v["bar_close"], 1),
                                 "USED", None))
                # 차단 종목 기록
                used = {syms[si] for si, *_ in keep2}
                for v in verd:
                    if v["sym"] not in used:
                        srec.append((tick_id, mk, v["sym"], int(v["bar_start"]), int(v["n_present"]),
                                     int(v["n_no_trade"]), int(v["n_not_collected"]),
                                     v["last1m_received"], 1,
                                     round(now - v["bar_close"], 1), "BLOCKED", v.get("blocked_reason")))
                sql = f"INSERT OR IGNORE INTO predictions VALUES ({','.join(['?'] * len(pay[0]))})"
                before = con.total_changes
                con.executemany(sql, pay)
                n_pred = con.total_changes - before
                n_dup = len(pay) - n_pred
                con.executemany("INSERT OR IGNORE INTO prediction_status VALUES "
                                "(?,?,?,?,?,?,?,?,?,?,?,?)", stat)
                con.executemany("INSERT INTO status_history VALUES (?,?,?,?,?,?,?)", hist)
                con.executemany("INSERT OR REPLACE INTO symbol_receipts VALUES "
                                "(?,?,?,?,?,?,?,?,?,?,?,?)", srec)
                con.commit()
            t_pred = time.monotonic() - t3
            t4 = time.monotonic()
            total_ms = round((time.monotonic() - t0) * 1000, 1)
            n_univ = len(syms)
            n_withbar = int((np.isfinite(st["c"]).any(axis=1)).sum())
            n_elig = len(keep2)
            if n_pred:
                status = "ok"
            elif n_dup:
                status = "idempotent"          # 같은 라운드 재실행 — 중복 0, 새 예측 0(정상)
            elif blocked.get("stale") or blocked.get("session_closed"):
                status = "stale"
            else:
                status = "blocked"
            note = (f"cand={len(cand)} blocked_minutes={n_blocked_minutes} "
                    f"blocked_receipt={n_blocked_receipt} blocked={blocked} cold={cold}")
            con.execute("INSERT OR REPLACE INTO ticks VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (f"{tick_id}-{mk}", mk, status, now0, C.utcnow(),
                         n_univ, n_withbar, n_elig, n_pred, n_dup,
                         n_blocked_minutes, n_blocked_receipt, int(blocked.get("stale", 0) + blocked.get("session_closed", 0)),
                         round(t_load * 1000, 1), round(t_update * 1000, 1), round(t_feat * 1000, 1),
                         round(t_pred * 1000, 1), round((time.monotonic() - t4) * 1000, 1),
                         total_ms, C.rss_mb(), load_condition, note,
                         C.json.dumps({"blocked": blocked, "eligible": n_elig,
                                       "total_candidates": len(cand),
                                       "n_pred": n_pred,
                                       "completion_ratio_of_eligible":
                                           round(n_pred / n_elig, 4) if n_elig else None,
                                       "completion_ratio_of_candidates":
                                           round(n_pred / len(cand), 4) if cand else None,
                                       "completion_ratio_of_universe":
                                           round(n_pred / max(n_univ, 1), 4),
                                       "cold": cold, "backfill": up}, ensure_ascii=False)))
            con.commit()
            mt.update({"status": status, "n_universe": n_univ, "n_symbols_bar": n_withbar,
                       "n_candidates": len(cand), "n_pred": n_pred, "n_dup": n_dup,
                       "n_eligible": n_elig,
                       "completion_ratio_eligible": (round(n_pred / n_elig, 4) if n_elig else None),
                       "completion_ratio_candidates": (round(n_pred / len(cand), 4) if cand else None),
                       "blocked": blocked,
                       "blocked_minutes": n_blocked_minutes, "blocked_receipt": n_blocked_receipt,
                       "n_blocked_feature": sum(1 for v in verd if v.get("blocked_reason") == "FEATURE_ROW_INVALID"),
                       "t_load_ms": round(t_load * 1000, 1), "t_update_ms": round(t_update * 1000, 1),
                       "t_feat_ms": round(t_feat * 1000, 1), "t_pred_ms": round(t_pred * 1000, 1),
                       "total_ms": total_ms, "cold": cold})
            res["by_market"][mk] = mt
            res["total_pred"] += n_pred
            res["dup"] += n_dup
            if verbose:
                print(f"[{mk}] cand={len(cand)} pred={n_pred} dup={n_dup} "
                      f"blocked_min={n_blocked_minutes} blocked_rcpt={n_blocked_receipt} "
                      f"load={mt['t_load_ms']} upd={mt['t_update_ms']} feat={mt['t_feat_ms']} "
                      f"pred={mt['t_pred_ms']} total={total_ms}ms", flush=True)
        con.close()
    t_end = time.monotonic()
    res["lock_wait_s"] = round(t_in - t_all, 3)
    res["work_s"] = round(t_end - t_in, 2)
    res["elapsed_s"] = round(t_end - t_all, 2)
    C.jsave(C.OUT70 / "live_last.json", res)
    hist_path = C.OUT70 / "ticks.jsonl"
    with open(hist_path, "a", encoding="utf-8") as f:
        f.write(C.json.dumps(res, ensure_ascii=False) + "\n")
    C.log_stage(f"tick {res['tick_id']} cond={load_condition} pred={res['total_pred']} "
                f"elapsed={res['elapsed_s']}s markets=" +
                ",".join(f"{mk}:{v.get('total_ms')}ms/{v.get('n_pred')}"
                         for mk, v in res["by_market"].items()))
    if verbose:
        print(f"tick {res['tick_id']} total_pred={res['total_pred']} elapsed={res['elapsed_s']}s",
              flush=True)
    return res


def stats():
    con = C.db_open()
    rows = con.execute("select load_condition, market, total_ms, t_load_ms, t_update_ms, "
                       "t_feat_ms, t_pred_ms, n_pred, status from ticks").fetchall()
    con.close()
    out = {}
    for cond in ("normal", "high"):
        xs = np.array([r[2] for r in rows if r[0] == cond and r[8] in ("ok", "idempotent", "stale", "blocked")])
        if xs.size == 0:
            continue
        out[cond] = {"n_ticks": int(xs.size), "total_p50_ms": C.r_(float(np.percentile(xs, 50)), 1),
                     "total_p95_ms": C.r_(float(np.percentile(xs, 95)), 1),
                     "total_max_ms": C.r_(float(xs.max()), 1),
                     "total_mean_ms": C.r_(float(xs.mean()), 1)}
        for k, nm in ((3, "t_load"), (4, "t_update"), (5, "t_feat"), (6, "t_pred")):
            v = np.array([r[k] for r in rows if r[0] == cond and r[8] in ("ok", "idempotent", "stale", "blocked")])
            out[cond][f"{nm}_p50_ms"] = C.r_(float(np.percentile(v, 50)), 1)
            out[cond][f"{nm}_p95_ms"] = C.r_(float(np.percentile(v, 95)), 1)
        out[cond]["markets"] = {}
        for mk in C.MARKETS:
            v = np.array([r[2] for r in rows if r[0] == cond and r[1] == mk and r[8] in ("ok", "idempotent", "stale", "blocked")])
            if v.size:
                out[cond]["markets"][mk] = {"n": int(v.size),
                                            "p50_ms": C.r_(float(np.percentile(v, 50)), 1),
                                            "p95_ms": C.r_(float(np.percentile(v, 95)), 1),
                                            "max_ms": C.r_(float(v.max()), 1)}
    C.jsave(C.OUT70 / "timing_stats.json", {"generated_at": C.now_kst(), "by_condition": out})
    return out


def parity(sample=240, seed=70):
    """증분 특징 vs 전격자 재계산 동등성(같은 (종목,봉) 행)."""
    out = {"generated_at": C.now_kst(), "by_market": {}}
    for mk in C.MARKETS:
        st = S.load_state(mk)
        if st is None:
            out["by_market"][mk] = {"ok": False, "reason": "no state"}
            continue
        # 표본을 먼저 뽑고 그 행들의 전격자 재계산 특징만 계산한다(종목·시각 분산 확보).
        nrow = 0
        tmp = S.full_reference(mk, t_to=st["meta"]["b0"] * TICK + st["c"].shape[1] * TICK,
                               feat_limit=0)
        nrow = len(tmp["rows"])
        del tmp
        rng = np.random.default_rng(seed)
        idx = np.sort(rng.choice(nrow, min(sample, nrow), replace=False)) if nrow else np.array([], int)
        ref = S.full_reference(mk, t_to=st["meta"]["b0"] * TICK + st["c"].shape[1] * TICK,
                               feat_indices=idx)
        rows = [ref["rows"][k] for k in idx]
        ser = S.market_series(st, mk)
        X, diag = S.features_rows(st, mk, rows, ser)
        ok = np.isfinite(ref["X"][idx])
        d = np.abs(X - ref["X"][idx])
        d[~ok] = 0.0
        rs_i = C.FEATS.index("rs_pct60")
        dv = d[:, [i for i in range(C.NF) if i != rs_i]]
        out["by_market"][mk] = {"ok": True, "n_rows": len(rows),
                                "max_abs_diff_excl_rs": C.r_(float(np.nanmax(dv)) if dv.size else None, 8),
                                "p99_abs_diff_excl_rs": C.r_(float(np.nanpercentile(dv, 99)) if dv.size else None, 8),
                                "max_abs_diff_rs": C.r_(float(np.nanmax(d[:, rs_i])) if d.size else None, 6),
                                "n_symbols": len({ref["syms"][si] for si, _b in rows}),
                                "sample_rows": [{"symbol": ref["syms"][si], "bin": int(bi),
                                                 "bin_kst": C.kst((ref["b0"] + bi) * TICK + TICK)}
                                                for si, bi in rows[:5]]}
    C.jsave(C.OUT70 / "feature_parity.json", out)
    C.log_stage("parity " + C.json.dumps({mk: {k: v[k] for k in ("n_rows", "max_abs_diff_excl_rs")}
                                         for mk, v in out["by_market"].items() if v.get("ok")},
                                        ensure_ascii=False))
    return out


def high_load_job(mk="UP", reps=1):
    """부하원: 전격자 재계산(같은 원본 DB·CPU). ticks 와 동시에 실행해 고부하 조건을 만든다."""
    t0 = time.monotonic()
    for _ in range(reps):
        S.full_reference(mk, verbose=False)
    return {"market": mk, "reps": reps, "elapsed_s": round(time.monotonic() - t0, 2)}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--ticks", type=int, default=0)
    ap.add_argument("--gap", type=float, default=0.0)
    ap.add_argument("--load", default="normal", choices=["normal", "high"])
    ap.add_argument("--backfill", type=int, default=24)
    ap.add_argument("--markets", default=None)
    ap.add_argument("--parity", action="store_true")
    ap.add_argument("--stats", action="store_true")
    ap.add_argument("--loadjob", default=None, help="부하원 실행(예: UP:1)")
    a = ap.parse_args()
    mk_list = a.markets.split(",") if a.markets else None
    if a.loadjob:
        mk, _, reps = a.loadjob.partition(":")
        print(high_load_job(mk, int(reps or 1)))
        return
    if a.parity:
        print(C.json.dumps(parity(), ensure_ascii=False)[:2000])
        return
    if a.stats:
        print(C.json.dumps(stats(), ensure_ascii=False, indent=1))
        return
    procs = []
    if a.load == "high":
        # 부하원: 같은 원본 DB·CPU 로 전격자 재계산(쓰기 없음)을 백그라운드에서 돌린다.
        for _ in range(int(os.environ.get("P70_LOAD_PROCS", "1"))):
            procs.append(subprocess.Popen(
                [sys.executable, os.path.abspath(__file__), "--loadjob",
                 os.environ.get("P70_LOAD_JOB", "UP:2")],
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
        time.sleep(1.5)
    try:
        for i in range(a.ticks):
            if i and a.gap:
                time.sleep(a.gap)
            row = tick(load_condition=a.load, backfill_bins=a.backfill, markets=mk_list)
            n = row["total_pred"]
            print(f"[tick {i+1}/{a.ticks}] pred={n} elapsed={row['elapsed_s']}s", flush=True)
    finally:
        for pr in procs:
            try:
                pr.terminate()
            except Exception:
                pass
        for pr in procs:
            try:
                pr.wait(timeout=20)
            except Exception:
                pass


if __name__ == "__main__":
    main()
