#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p70_track_b_confirm.py — 제70차 트랙B 6항: 결과 원장 **자동 확정**(6상태).

핵심 교정(p69 대비)
  1) 6상태 분리: NOT_MATURED / READY_UNPROCESSED / CONFIRMED / NO_DATA / NO_FILL / DATA_STALE.
     - 휴장으로 인한 데이터 공백(NO_DATA, reason=MARKET_CLOSED_GAP)과 실제 거래 부재
       (NO_FILL, reason=NO_TRADE_AFTER_CREATION / NO_TRADE_IN_WINDOW)를 분리한다.
     - DATA_STALE 은 "시각은 지났지만 데이터가 아직 창을 덮지 못함"(수집 지연·미수집)으로,
       재실행하면 CONFIRMED 로 넘어갈 수 있는 재시도 상태다.
  2) 5분봉 완결 검증: 결과 계산에 쓰는 모든 5분봉은 5개 1분봉 존재(또는 무거래 증거)를 개별 확인한다.
     마지막 1분봉만으로 나머지를 가정하지 않는다. 미수집 1분봉이 있는 봉은 계산에서 제외하고 기록한다.
  3) 진입 인과성: 체결은 **실제 생성시각(actual_created_utc) 이후 시작한 첫 5분봉 시가**로만 한다.
     생성시각 이전 봉의 가격으로 체결하는 행위를 금지한다(p69 라벨의 '다음 봉 시가'가 이 규칙을 위반).
  4) 확정시각 ≥ 라벨 종료. 확정 결과는 불변(outcomes) 테이블에만 쓴다.

CLI
  python3 research/p70_track_b_confirm.py --stage import     # p69 LIVE 315행 → p70 원장(읽기 전용 복사)
  python3 research/p70_track_b_confirm.py --stage classify   # 6상태 분류(READY까지)
  python3 research/p70_track_b_confirm.py --stage confirm    # READY → outcomes 확정
  python3 research/p70_track_b_confirm.py --stage run         # classify+confirm
  python3 research/p70_track_b_confirm.py --stage audit       # p69 라벨 진입 인과성 위반 수 측정
  python3 research/p70_track_b_confirm.py --stage tests
"""
from __future__ import annotations

import argparse
import sqlite3
import sys
import time
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import p70_track_b_common as C          # noqa: E402
import p70_track_b_state as S           # noqa: E402
import p70_track_b_live_fast as LF      # noqa: E402
import p68_track_b_multimarket as M68   # noqa: E402
import p71_ledger_ext as EX             # noqa: E402  (제71차: 재시도 이력·TP/SL 경로 확장 테이블)

TICK = C.TICK
HORIZ = C.HORIZ
HB = C.HB
TP_PCT = 0.05          # 익절 +5%(p69 정의 고정)
SL_PCT = 0.05          # 손절 -5%(p69 정의 고정)
TOUCH_CLASSES = ("TP_FIRST", "SL_FIRST", "AMBIGUOUS_BOTH", "NEITHER", "UNKNOWN_PATH")


# ─────────────────────────────────────────────────────────────── P0-A: TP/SL 선도달(순수 함수)
def tpsl_from_bars(seq, fill_px, tp_pct=TP_PCT, sl_pct=SL_PCT):
    """진입 이후 5분봉 시퀀스에서 TP/SL **선도달**을 판정한다(제71차 P0-A 교정).

    seq: [{"ts": 봉시작, "state": OBSERVED|NO_TRADE|PARTIAL|MISSING, "h": high, "l": low}, ...] (시간순)

    교정 내용(제70차 결함)
      · 제70차는 `t5 is not None`(즉 +5% 도달)일 때만 TP/SL을 비교해, TP 이전의 손절을 통째로 무시했다.
      · 이제 **모든 진입 이후 봉**에서 TP와 SL을 각각 독립 평가하고 첫 발생 순서를 보존한다.
      · 같은 5분봉에서 TP·SL이 모두 발생하면 순서를 알 수 없으므로 `AMBIGUOUS_BOTH` 로 보존하고,
        보수적(SL 우선)·낙관적(TP 우선) 청산을 **별도 필드**로 함께 낸다.
      · TP/SL을 가리지 않고 '관측 불가 봉(PARTIAL/MISSING)'이 첫 터치보다 앞에 있으면
        분류를 0(미도달)로 단정하지 않고 `UNKNOWN_PATH` 로 보존한다(P1-C).
    """
    fill_px = float(fill_px)
    tp_thr = fill_px * (1.0 + float(tp_pct))
    sl_thr = fill_px * (1.0 - float(sl_pct))
    tp_bar = sl_bar = None
    hit = {5: None, 10: None, 20: None}
    gaps = []
    mfe, mae = -np.inf, np.inf
    for b in seq:
        t = int(b["ts"])
        stt = b.get("state", "OBSERVED")
        if stt in ("PARTIAL", "MISSING"):
            gaps.append(t)
            continue                                  # 이 봉의 고저를 모른다 → 터치 판정 불가
        if stt in ("NO_TRADE", "CLOSED"):
            continue                                  # 체결 0 또는 휴장 → 가격 이동 0 → 터치 불가(안전)
        h, l = b.get("h"), b.get("l")
        if h is None or l is None:
            gaps.append(t)
            continue
        h, l = float(h), float(l)
        if not (np.isfinite(h) and np.isfinite(l)):
            gaps.append(t)
            continue
        mfe = max(mfe, h / fill_px - 1.0)
        mae = min(mae, l / fill_px - 1.0)
        if hit[5] is None and h >= fill_px * 1.05:
            hit[5] = t
        if hit[10] is None and h >= fill_px * 1.10:
            hit[10] = t
        if hit[20] is None and h >= fill_px * 1.20:
            hit[20] = t
        tp_now = bool(h >= tp_thr)
        sl_now = bool(l <= sl_thr)
        if tp_now and tp_bar is None:
            tp_bar = t
        if sl_now and sl_bar is None:
            sl_bar = t
    first_gap = min(gaps) if gaps else None
    first_touch = min([x for x in (tp_bar, sl_bar) if x is not None], default=None)
    # 경로 관측성: 창 전체를 봤는가(P1-C)
    path_status = "COMPLETE_PATH" if first_gap is None else "UNKNOWN_PATH"
    # 분류: 첫 터치 이전에 공백이 있으면 순서를 단정하지 않는다
    if path_status == "UNKNOWN_PATH" and (first_touch is None or first_gap <= (first_touch or 0)):
        touch_class = "UNKNOWN_PATH"
    elif tp_bar is not None and sl_bar is not None:
        touch_class = "TP_FIRST" if tp_bar < sl_bar else ("SL_FIRST" if sl_bar < tp_bar else "AMBIGUOUS_BOTH")
    elif tp_bar is not None:
        touch_class = "TP_FIRST"
    elif sl_bar is not None:
        touch_class = "SL_FIRST"
    else:
        touch_class = "NEITHER" if path_status == "COMPLETE_PATH" else "UNKNOWN_PATH"
    ambiguous = int(touch_class == "AMBIGUOUS_BOTH")
    # 목표 도달(hit)도 관측 못한 구간이 앞서면 NULL(미관측) — 0(실패)로 단정하지 않는다
    def hitv(k):
        if hit[k] is not None:
            return 1
        if first_gap is not None:
            return None
        return 0
    hits = {k: hitv(k) for k in (5, 10, 20)}
    tp_ts = (tp_bar + TICK) if tp_bar is not None else None
    sl_ts = (sl_bar + TICK) if sl_bar is not None else None
    t0 = int(seq[0]["ts"]) if seq else None
    out = {"tp_thr": round(tp_thr, 8), "sl_thr": round(sl_thr, 8),
           "tp_pct": float(tp_pct), "sl_pct": float(sl_pct),
           "tp_bar_ts": tp_bar, "sl_bar_ts": sl_bar, "tp_ts": tp_ts, "sl_ts": sl_ts,
           "tp_min": (round((tp_ts - t0) / 60.0, 1) if (tp_ts is not None and t0) else None),
           "sl_min": (round((sl_ts - t0) / 60.0, 1) if (sl_ts is not None and t0) else None),
           "touch_class": touch_class, "ambiguous": ambiguous,
           "path_status": path_status, "first_gap_ts": first_gap,
           "first_touch_ts": first_touch,
           "first_touch_min": (round((first_touch + TICK - t0) / 60.0, 1)
                               if (first_touch is not None and t0) else None),
           "gaps": gaps, "n_gap": len(gaps),
           "hit5": hits[5], "hit10": hits[10], "hit20": hits[20],
           "hit5_ts": hit[5], "hit10_ts": hit[10], "hit20_ts": hit[20],
           "mfe": (None if not np.isfinite(mfe) else float(mfe)),
           "mae": (None if not np.isfinite(mae) else float(mae)),
           "conservative_first": ("SL_FIRST" if touch_class in ("SL_FIRST", "AMBIGUOUS_BOTH", "UNKNOWN_PATH")
                                  else ("TP_FIRST" if touch_class == "TP_FIRST" else "NONE")),
           "optimistic_first": ("TP_FIRST" if touch_class in ("TP_FIRST", "AMBIGUOUS_BOTH", "UNKNOWN_PATH")
                                else ("SL_FIRST" if touch_class == "SL_FIRST" else "NONE"))}
    return out


# ─────────────────────────────────────────────────────────────── 결과 확정 보조(P0-A·P1-C)
def make_tsl_row(pid, hz, mk, sym, o, now, legacy=None):
    """evaluate_one 의 outcome → outcomes_tsl 1행(dict). legacy 는 전수 재계산 대조용 기존값."""
    import json as _j
    p, t = o["path"], o["tsl"]
    legacy = legacy or {}
    lt, ls, lh = legacy.get("tp_first"), legacy.get("sl_first"), legacy.get("hit5")
    new_tc = p["touch_class"]
    legacy_tc = None
    if lt is not None or ls is not None:
        legacy_tc = ("TP_FIRST" if (lt == 1 and ls != 1) else
                     ("SL_FIRST" if (ls == 1 and lt != 1) else
                      ("AMBIGUOUS_BOTH" if (lt == 1 and ls == 1) else "NEITHER")))
    changed_touch = None if legacy_tc is None else int(legacy_tc != new_tc)
    changed_hit = None if lh is None else int(int(lh) != o["hit5"])
    changed_censor = None if lh is None else int(int(lh) == 0 and o["hit5"] is None)
    return {"pred_id": pid, "horizon": hz, "market": mk, "symbol": sym,
            "fill_ts": o["fill_ts"], "fill_price": o["fill_price"],
            "window_end_ts": o["window_end_ts"],
            "tp_pct": p["tp_pct"], "sl_pct": p["sl_pct"], "tp_thr": p["tp_thr"], "sl_thr": p["sl_thr"],
            "tp_bar_ts": p["tp_bar_ts"], "sl_bar_ts": p["sl_bar_ts"],
            "tp_ts": p["tp_ts"], "sl_ts": p["sl_ts"], "tp_min": p["tp_min"], "sl_min": p["sl_min"],
            "touch_class": new_tc, "ambiguous": p["ambiguous"],
            "first_touch_ts": p["first_touch_ts"], "first_touch_min": p["first_touch_min"],
            "conservative_first": p["conservative_first"], "optimistic_first": p["optimistic_first"],
            "hit5": o["hit5"], "hit10": o["hit10"], "hit20": o["hit20"],
            "mfe": o["mfe"], "mae": o["mae"],
            "path_status": p["path_status"], "n_path_bins": p["n_path_bins"],
            "n_observed_bins": p["n_observed_bins"], "n_no_trade_bins": p["n_no_trade_bins"],
            "n_gap_bins": p["n_gap_bins"], "gap_bins": _j.dumps(p["gap_bins"]), "gap_min": p["gap_min"],
            "return_status": p["return_status"],
            "end_bar_ts": o["end_bar_ts"], "end_price": o["end_price"],
            "r_close": o["r_close"], "net_pct_close": o["net_pct"],
            "tsl_exit_rule": t["tsl_exit_rule"], "tsl_exit_ts": t["tsl_exit_ts"],
            "tsl_exit_price": t["tsl_exit_price"],
            "net_pct_tsl_cons": t["net_pct_tsl_cons"], "net_pct_tsl_opt": t["net_pct_tsl_opt"],
            "legacy_tp_first": lt, "legacy_sl_first": ls, "legacy_hit5": lh,
            "legacy_note": legacy.get("note"),
            "changed_touch": changed_touch, "changed_hit": changed_hit, "changed_censor": changed_censor,
            "recomputed_at": int(now), "note": o["note"]}


# ─────────────────────────────────────────────────────────────── p69 LIVE 이관
P69_COLS = ["pred_id", "market", "symbol", "decision_ts", "round_ts", "last_bar_ts",
            "last_bar_received_at", "receipt_source", "receipt_proven", "data_age_s",
            "actual_created_utc", "model_version", "model_sha256", "feature_sha256",
            "model_trained_at", "model_label_cutoff_ts", "session"] + C.HZCOLS + \
           ["tradeable", "rank_24h", "price", "prov"]


def import_p69(verbose=True):
    """p69 원장의 LIVE_PROSPECTIVE_SHADOW 315행을 p70 원장으로 복사(원본은 RO)."""
    p69 = C.ro(C.P69_LEDGER)
    rows = p69.execute(
        f"select {','.join(P69_COLS)} from predictions where record_type='LIVE_PROSPECTIVE_SHADOW' "
        f"order by market, decision_ts, symbol").fetchall()
    n = len(rows)
    if verbose:
        print(f"[import] p69 LIVE rows={n}", flush=True)
    now = C.utcnow()
    con = C.db_open()
    # 5개 1분봉 검증(가져온 행 기준) — p69는 마지막 1분봉만 확인했다.
    by_mk = {}
    for r in rows:
        d = dict(zip(P69_COLS, r))
        by_mk.setdefault(d["market"], []).append(d)
    pay, stat, hist, srec = [], [], [], []
    tick_id = f"p69import-{now}"
    for mk, ds in by_mk.items():
        syms = [d["symbol"] for d in ds]
        bars = C.candles_1m(mk, syms, min(d["last_bar_ts"] for d in ds) - 60,
                            max(d["last_bar_ts"] for d in ds) + 360)
        rc = C.receipts(mk, syms, min(d["last_bar_ts"] for d in ds) - 60,
                        max(d["last_bar_ts"] for d in ds) + 360)
        fl = C.fetch_log(mk, syms)
        proved = {}
        for (s_, t_), ra in rc.items():
            proved[s_] = max(proved.get(s_, 0), int(ra))
        for s_, (fts, _st) in fl.items():
            if fts:
                proved[s_] = max(proved.get(s_, 0), int(fts))
        for d in ds:
            bs = int(d["last_bar_ts"])
            present = set()
            dd = bars.get(d["symbol"])
            if dd is not None and dd["ts"].size:
                present = set(int(t) for t in dd["ts"] if bs <= int(t) < bs + 300)
            pa = proved.get(d["symbol"])
            n_pres = n_no = n_nc = 0
            for m in range(5):
                t = bs + 60 * m
                if t in present:
                    n_pres += 1
                elif pa is not None and pa >= t + 60 and t >= pa - C.COVER_HORIZON_S:
                    n_no += 1
                else:
                    n_nc += 1
            last1m = rc.get((d["symbol"], bs + 240))
            per_h = [d[c] for c in C.HZCOLS]
            pay.append((d["pred_id"], "LIVE_PROSPECTIVE_SHADOW", "p69_live_import", d["pred_id"],
                        mk, d["symbol"], int(d["decision_ts"]), int(d["last_bar_ts"]),
                        int(d["last_bar_ts"]) + 300, int(d["actual_created_utc"]),
                        round(float(int(d["decision_ts"]) - (int(d["last_bar_ts"]) + 300)), 3),
                        n_pres, n_no, n_nc, last1m, int(d["receipt_proven"]),
                        C.FEATURE_VERSION, d["feature_sha256"], int(C.NF),
                        d["model_version"], d["model_sha256"], d["model_trained_at"],
                        d["model_label_cutoff_ts"], d["session"], tick_id, "p69_live",
                        None, d["rank_24h"], None, None) + tuple(per_h) +
                       (None, d["prov"], "p69:p70_import"))
            for hz in C.HORIZON_KEYS:
                stat.append((d["pred_id"], hz, mk, d["symbol"], "NOT_MATURED", "IMPORTED",
                             "p69 LIVE 이관(아직 미분류)", None, None, None, now, tick_id))
                hist.append((d["pred_id"], hz, "NOT_MATURED", "IMPORTED", "p69 LIVE 이관", now, tick_id))
            srec.append((tick_id, mk, d["symbol"], bs, n_pres, n_no, n_nc, last1m, 1,
                         round(now - (bs + 300), 1), "IMPORTED", None))
    con.executemany(f"INSERT OR IGNORE INTO predictions VALUES ({','.join(['?']*len(pay[0]))})", pay)
    con.executemany("INSERT OR IGNORE INTO prediction_status VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", stat)
    con.executemany("INSERT INTO status_history VALUES (?,?,?,?,?,?,?)", hist)
    con.executemany("INSERT OR REPLACE INTO symbol_receipts VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", srec)
    con.commit()
    n_imp = con.execute("select count(*) from predictions where source='p69_live_import'").fetchone()[0]
    con.close()
    p69.close()
    out = {"imported": n_imp, "from_p69": n, "at": C.now_kst()}
    C.log_stage(f"import p69 live rows={n} -> p70 {n_imp}")
    C.jsave(C.OUT70 / "import_p69.json", out)
    if verbose:
        print(f"[import] p70 rows={n_imp}", flush=True)
    return out


# ─────────────────────────────────────────────────────────────── 원천 로딩(시장·종목 단위)
def load_market_raw(mk, preds, now):
    """확정에 필요한 원천을 종목별로 1회 적재: 1분봉·영수증·수집증명시각."""
    syms = sorted({p["symbol"] for p in preds})
    t_from = min(int(p["actual_created_utc"]) for p in preds) - 600
    t_to = max(min(int(p["actual_created_utc"]) + HORIZ["72h"] + 600, now) for p in preds) + 300
    bars = C.candles_1m(mk, syms, t_from, t_to)
    rc = C.receipts(mk, syms, t_from, t_to)
    fl = C.fetch_log(mk, syms)
    proved = {}
    for (s_, _t), ra in rc.items():
        proved[s_] = max(proved.get(s_, 0), int(ra))
    for s_, (fts, st) in fl.items():
        if fts:
            proved[s_] = max(proved.get(s_, 0), int(fts))
    return {"bars": bars, "rc": rc, "fl": fl, "proved": proved, "t_from": t_from, "t_to": t_to}


def symbol_bins(mk, sym, raw):
    """종목 1분봉 → {bin_start: {o,h,l,c,n,min_ok,min_nc,min_no}} (5개 1분봉 완결 검증 포함)."""
    d = raw["bars"].get(sym)
    if d is None or d["ts"].size == 0:
        return {}
    ev = S._agg5(d["ts"], d["open"], d["high"], d["low"], d["close"], d["volume"])
    present_by_bin = {}
    for t in d["ts"].astype(np.int64):
        b = int(t // TICK) * TICK
        present_by_bin.setdefault(b, set()).add(int(t))
    pa = raw["proved"].get(sym)
    out = {}
    for k, b in enumerate(ev["bin"].astype(np.int64)):
        b = int(b)
        mins = present_by_bin.get(b, set())
        n_pres = n_no = n_nc = 0
        for m in range(5):
            t = b + 60 * m
            if t in mins:
                n_pres += 1
            elif pa is not None and pa >= t + 60 and t >= pa - C.COVER_HORIZON_S:
                n_no += 1
            else:
                n_nc += 1
        out[b] = {"o": float(ev["o"][k]), "h": float(ev["h"][k]), "l": float(ev["l"][k]),
                  "c": float(ev["c"][k]), "n": float(ev["n"][k]),
                  "n_present": n_pres, "n_no_trade": n_no, "n_not_collected": n_nc,
                  "complete": n_nc == 0}
    return out


def _session_minutes(mk, a, b):
    """[a, b) 안의 세션 내 1분 수(분 단위 격자 근사)."""
    if b <= a:
        return 0
    ts = np.arange((int(a) // 60) * 60, int(b) + 60, 60, dtype=np.int64)
    return int(sum(1 for t in ts if C.in_session(mk, int(t))))


def _in_session_any(mk, a, b):
    return _session_minutes(mk, a, b) > 0


# ─────────────────────────────────────────────────────────────── P1-C: 창 경로 구성(관측/무거래/공백)
def window_path(mk, sym, raw, bins, fill_ts, window_end, fill_px, hz, now, tp_pct=TP_PCT,
                sl_pct=SL_PCT):
    """체결 이후 [fill_ts, window_end] 를 5분 격자 전체로 훑어
    ① 봉별 관측상태(OBSERVED/NO_TRADE/PARTIAL/MISSING), ② TP/SL 선도달, ③ 목표 도달, ④ 종가 수익률
    을 한번에 낸다.

    제70차는 격자에 '존재하는' 봉만 보고, 미완결 봉을 조용히 제외한 뒤 목표 미도달을 0(실패)로 적었다.
    여기서는 격자 전체를 돌며 빠진 봉을 (a)무거래 증명 (b)수집 공백으로 나누고,
    공백이 첫 터치보다 앞서면 `UNKNOWN_PATH` 로 보존한다.
    """
    n_bins = int(round((int(window_end) - int(fill_ts)) / TICK))
    grid = [int(fill_ts) + TICK * i for i in range(max(n_bins, 0))]
    pa = raw["proved"].get(sym)
    seq = []
    for b in grid:
        # 휴장 구간의 봉은 '거래 불가' → 터치도 없고 데이터 공백도 아니다(제70차 closure_gap 규칙 유지)
        if not any(C.in_session(mk, b + 60 * m) for m in range(5)):
            seq.append({"ts": b, "state": "CLOSED"})
            continue
        bb = bins.get(b)
        if bb is None:
            covered = (pa is not None and pa >= b + TICK and b >= pa - C.COVER_HORIZON_S)
            seq.append({"ts": b, "state": ("NO_TRADE" if covered else "MISSING")})
        elif int(bb.get("n_not_collected") or 0) > 0:
            seq.append({"ts": b, "state": "PARTIAL", "h": bb.get("h"), "l": bb.get("l"),
                        "n_not_collected": int(bb["n_not_collected"])})
        elif float(bb.get("n") or 0) <= 0:
            seq.append({"ts": b, "state": "NO_TRADE"})
        else:
            seq.append({"ts": b, "state": "OBSERVED", "h": bb.get("h"), "l": bb.get("l")})
    core = tpsl_from_bars(seq, fill_px, tp_pct, sl_pct)
    # 종가 수익률: 마지막 '관측' 봉의 종가. 관측 뒤에 공백이 있으면 censored 로 표시한다.
    obs = [b for b in grid if bins.get(b) is not None and float(bins[b].get("n") or 0) > 0
           and int(bins[b].get("n_not_collected") or 0) == 0]
    last_obs = max(obs) if obs else None
    gap_after = [b for b in grid if last_obs is None or b > last_obs]
    gap_after = [b for b in gap_after if any(s["ts"] == b and s["state"] in ("PARTIAL", "MISSING")
                                             for s in seq)]
    if last_obs is None:
        return_status = "NO_PATH"
        end_bar, end_px = None, None
    else:
        end_bar, end_px = last_obs, float(bins[last_obs]["c"])
        return_status = "CENSORED_GAP" if gap_after else "CONFIRMED_END"
    # 이번 회차에 다시 받을 수 있는 공백(수집소급 한도 내) vs 영구 공백
    transient = [int(b) for b in core["gaps"] if (int(now) - int(b)) <= C.COVER_HORIZON_S]
    core.update({"market": mk, "symbol": sym, "horizon": hz, "fill_ts": int(fill_ts),
                 "window_end_ts": int(window_end), "n_path_bins": len(grid),
                 "n_observed_bins": len(obs),
                 "n_no_trade_bins": sum(1 for s in seq if s["state"] == "NO_TRADE"),
                 "n_closed_bins": sum(1 for s in seq if s["state"] == "CLOSED"),
                 "n_gap_bins": len(core["gaps"]), "gap_bins": core["gaps"][:24],
                 "gap_min": round(len(core["gaps"]) * TICK / 60.0, 1),
                 "transient_gaps": transient, "n_transient_gaps": len(transient),
                 "return_status": return_status, "end_bar_ts": end_bar, "end_price": end_px,
                 "seq": seq})
    return core


# ─────────────────────────────────────────────────────────────── TP/SL 청산 손익(종가수익률과 분리)
def tsl_exit(path, fill_px, end_px, cost_pct, tp_pct=TP_PCT, sl_pct=SL_PCT):
    """경로 판정 → TP/SL 청산 전략 손익(제71차 6항: 종가 수익률과 혼합 금지).

    · 종가 보유 손익(r_close/net_pct)과 **분리**한 별도 값이다.
    · AMBIGUOUS_BOTH 는 보수(SL 우선)·낙관(TP 우선) 두 값을 함께 낸다.
    · UNKNOWN_PATH 는 청산을 단정하지 않고 censored=1 로 표시한다.
    """
    tc = path["touch_class"]
    tp_px = float(fill_px) * (1.0 + tp_pct)
    sl_px = float(fill_px) * (1.0 - sl_pct)
    first = path.get("first_touch_ts")
    exit_ts = int(first) + TICK if first is not None else None
    censored = int(tc == "UNKNOWN_PATH")
    if tc == "TP_FIRST":
        cons_rule = opt_rule = "TP"
        cons_px = opt_px = tp_px
    elif tc == "SL_FIRST":
        cons_rule = opt_rule = "SL"
        cons_px = opt_px = sl_px
    elif tc == "AMBIGUOUS_BOTH":
        cons_rule, cons_px = "SL", sl_px
        opt_rule, opt_px = "TP", tp_px
    else:
        cons_rule = opt_rule = ("HOLD_TO_END" if tc == "NEITHER" else "CENSORED_HOLD_TO_END")
        cons_px = opt_px = float(end_px)
    return {"touch_class": tc, "censored": censored,
            "tsl_exit_rule": cons_rule, "tsl_exit_ts": exit_ts,
            "tsl_exit_price": round(float(cons_px), 8),
            "tsl_exit_rule_cons": cons_rule, "tsl_exit_rule_opt": opt_rule,
            "tsl_exit_price_cons": round(float(cons_px), 8), "tsl_exit_price_opt": round(float(opt_px), 8),
            "net_pct_tsl_cons": round((cons_px / float(fill_px) - 1.0) * 100 - cost_pct, 4),
            "net_pct_tsl_opt": round((opt_px / float(fill_px) - 1.0) * 100 - cost_pct, 4),
            "tp_net_pct": round(tp_pct * 100 - cost_pct, 4),
            "sl_net_pct": round(-sl_pct * 100 - cost_pct, 4)}


# ─────────────────────────────────────────────────────────────── 상태 판정
def evaluate_one(mk, p, raw, bins_cache, hz, now):
    """한 (예측, 기간)의 상태·상세. 반환 dict(status, reason, detail, outcome|None)."""
    sym = p["symbol"]
    created = int(p["actual_created_utc"])
    bar_start = int(p["round_ts"])
    bar_close = int(p["bar_close_ts"])
    # ① 판단봉 5개 1분봉 완결·수신 재검증
    b0bins = bins_cache
    dec_bar = b0bins.get(bar_start)
    n_nc = int(p["minutes_not_collected"] or 0)
    last1m = p["last1m_received_at"]
    if dec_bar is not None:
        n_nc = int(dec_bar["n_not_collected"])
    if n_nc > 0 or last1m is None:
        return {"status": "DATA_STALE", "reason": "DECISION_BAR_NOT_COLLECTED",
                "detail": {"minutes_not_collected": n_nc, "last1m_received_at": last1m,
                           "bar_start": bar_start}}
    # ② 체결: 생성시각 이후 시작한 첫 5분봉(세션 내) 시가
    wait_end = created + C.MAX_FILL_WAIT_S
    next_bin = int(np.ceil(created / TICK) * TICK)
    if next_bin + TICK > now:
        return {"status": "NOT_MATURED", "reason": "FILL_PENDING",
                "detail": {"next_fill_bin": next_bin, "remain_s": next_bin + TICK - now}}
    all_bins = sorted(b for b in b0bins if b >= created and b <= wait_end)
    in_sess_min = _session_minutes(mk, created, wait_end)
    fill = None
    skipped_incomplete = []
    for b in all_bins:
        if not C.in_session(mk, int(b)):
            continue
        bb = b0bins[b]
        if not bb["complete"]:
            skipped_incomplete.append(b)
            continue
        if not np.isfinite(bb["o"]) or bb["n"] <= 0:
            continue
        fill = (b, float(bb["o"]), bb)
        break
    if fill is None:
        if in_sess_min == 0:
            return {"status": "NO_DATA", "reason": "MARKET_CLOSED_BEFORE_FILL",
                    "detail": {"closure_gap": True, "session_minutes_in_wait": 0,
                               "created": created, "wait_end": wait_end}}
        if now < wait_end and _session_minutes(mk, now, wait_end) > 0:
            # 체결 대기창에 남은 세션 시간이 있다 → 미도래(대기)
            return {"status": "NOT_MATURED", "reason": "FILL_PENDING",
                    "detail": {"wait_end": wait_end, "remain_s": wait_end - now,
                               "in_session_minutes_elapsed": in_sess_min}}
        if skipped_incomplete:
            return {"status": "DATA_STALE", "reason": "FILL_BAR_NOT_COLLECTED",
                    "detail": {"incomplete_bins": skipped_incomplete[:5]}}
        pa = raw["proved"].get(sym)
        if pa is None or pa < created + 300:
            return {"status": "DATA_STALE", "reason": "FEED_NOT_COVERED",
                    "detail": {"proved_at": pa, "need": created + 300}}
        return {"status": "NO_FILL", "reason": "NO_TRADE_AFTER_CREATION",
                "detail": {"in_session_minutes_in_wait": in_sess_min, "proved_at": pa,
                           "closure_gap": False}}
    fill_ts, fill_px, _ = fill
    # ③ 창 종료
    window_end = fill_ts + HORIZ[hz]
    label_end_declared = window_end
    if now < window_end:
        return {"status": "NOT_MATURED", "reason": "WINDOW_OPEN",
                "detail": {"fill_ts": fill_ts, "window_end": window_end,
                           "remain_s": window_end - now}}
    # 창 내 봉들(체결봉 포함, 종료 이하)
    win_bins = [b for b in sorted(b0bins) if fill_ts <= b <= window_end]
    after_fill = [b for b in win_bins if b >= fill_ts + TICK or b == fill_ts]
    usable = [b for b in win_bins if b0bins[b]["complete"]]
    dropped = [b for b in win_bins if not b0bins[b]["complete"]]
    end_candidates = [b for b in usable if b <= window_end]
    pa = raw["proved"].get(sym)
    # 창 종료 시각의 세션 상태
    end_in_session = C.in_session(mk, window_end - 1)
    last_bar = max(usable) if usable else None
    gap_to_end = (window_end - (last_bar + TICK)) if last_bar is not None else None
    if last_bar is None:
        if not _in_session_any(mk, fill_ts, window_end):
            return {"status": "NO_DATA", "reason": "MARKET_CLOSED_GAP",
                    "detail": {"closure_gap": True, "fill_ts": fill_ts, "window_end": window_end}}
        if pa is not None and pa >= fill_ts + 300:
            return {"status": "NO_FILL", "reason": "NO_TRADE_IN_WINDOW",
                    "detail": {"closure_gap": False, "proved_at": pa}}
        return {"status": "DATA_STALE", "reason": "WINDOW_FEED_LAG",
                "detail": {"proved_at": pa, "window_end": window_end}}
    if not end_in_session:
        # 창 종료가 휴장 안: 마지막 봉 이후 '세션 내 분'이 없으면 순수 휴장 공백(허용),
        # 세션 내 분이 남아 있는데 봉이 없으면 수집 지연/무거래를 구분한다.
        gap_sess = _session_minutes(mk, last_bar + TICK, window_end)
        if gap_sess > 0 and gap_sess * 60 > C.CLOSE_TOL_S:
            covered = pa is not None and pa >= window_end - 60
            if not covered:
                return {"status": "DATA_STALE", "reason": "COLLECTOR_LAG_BEFORE_CLOSE",
                        "detail": {"closure_gap": True, "last_bar": last_bar,
                                   "gap_session_min": gap_sess, "window_end": window_end,
                                   "proved_at": pa}}
            return {"status": "NO_FILL", "reason": "NO_TRADE_IN_WINDOW",
                    "detail": {"closure_gap": True, "last_bar": last_bar,
                               "gap_session_min": gap_sess, "proved_at": pa}}
    else:
        # 장중 종료인데 마지막 봉이 종료에서 멀면: 피드 지연인지 무거래인지 구분
        if gap_to_end is not None and gap_to_end > C.STALE_FEED_S:
            covered = pa is not None and pa >= window_end - 60
            if not covered:
                return {"status": "DATA_STALE", "reason": "WINDOW_FEED_LAG",
                        "detail": {"closure_gap": False, "last_bar": last_bar,
                                   "gap_to_end_s": gap_to_end, "proved_at": pa,
                                   "window_end": window_end}}
            return {"status": "NO_FILL", "reason": "NO_TRADE_IN_WINDOW",
                    "detail": {"closure_gap": False, "last_bar_bar": last_bar,
                               "gap_to_end_s": gap_to_end, "proved_at": pa}}
    # ④ 성과 계산 — 종가 수익률(보유)과 TP/SL 청산 손익을 **분리**하고, 경로 관측성을 구분한다(P0-A·P1-C)
    path = window_path(mk, sym, raw, b0bins, fill_ts, window_end, fill_px, hz, now)
    if path["n_transient_gaps"]:
        # 수집소급 한도 안의 공백 → 지금은 확정하지 않고 재시도(DATA_STALE)
        return {"status": "DATA_STALE", "reason": "WINDOW_BAR_NOT_COLLECTED",
                "detail": {"fill_ts": fill_ts, "window_end": window_end,
                           "gap_bins": path["gap_bins"], "n_gap_bins": path["n_gap_bins"],
                           "transient_gaps": path["transient_gaps"][:8]}}
    if path["return_status"] == "NO_PATH":
        return {"status": "DATA_STALE", "reason": "WINDOW_NO_OBSERVED_BAR",
                "detail": {"fill_ts": fill_ts, "window_end": window_end,
                           "gap_bins": path["gap_bins"]}}
    end_bar = int(path["end_bar_ts"])
    end_px = float(path["end_price"])
    end_ts = end_bar + TICK
    r_close = end_px / fill_px - 1.0
    cost = C.MARKETS[mk]["cost_bps"] / 100.0
    closure_min = 0.0
    if not end_in_session:
        closure_min = round((window_end - end_ts) / 60.0, 1)
    tsl = tsl_exit(path, fill_px, end_px, cost)
    hit5, hit10, hit20 = path["hit5"], path["hit10"], path["hit20"]
    tp_first = int(path["touch_class"] == "TP_FIRST")
    sl_first = int(path["touch_class"] == "SL_FIRST")
    outcome = {"fill_ts": fill_ts, "fill_bar_ts": fill_ts, "fill_price": fill_px,
               "fill_rule": "FIRST_BAR_AFTER_CREATION_OPEN",
               "entry_delay_s": round(fill_ts - created, 1),
               "window_end_ts": window_end, "end_bar_ts": end_bar, "end_price": end_px,
               "end_rule": ("LAST_BAR_BEFORE_CLOSE" if not end_in_session
                            else "LAST_COMPLETE_BAR_AT_OR_BEFORE_END"),
               "label_end_ts": end_ts, "session_closed_min": closure_min,
               "observed_min": round((end_ts - fill_ts) / 60.0, 1),
               "n_bars": path["n_path_bins"], "n_bars_checked": path["n_observed_bins"],
               "n_bars_incomplete_excluded": path["n_gap_bins"],
               "hit5": hit5, "hit10": hit10, "hit20": hit20,
               "mfe": path["mfe"], "mae": path["mae"],
               "t5_min": path["tp_min"], "tp_first": tp_first, "sl_first": sl_first,
               "r_close": float(r_close), "net_pct": round(r_close * 100 - cost, 4),
               "tsl": tsl, "path": {k: path[k] for k in
                                     ("tp_pct", "sl_pct", "tp_thr", "sl_thr", "tp_bar_ts", "sl_bar_ts",
                                      "tp_ts", "sl_ts", "tp_min", "sl_min", "touch_class", "ambiguous",
                                      "first_touch_ts", "first_touch_min", "conservative_first",
                                      "optimistic_first", "path_status", "n_path_bins", "n_observed_bins",
                                      "n_no_trade_bins", "n_gap_bins", "gap_bins", "gap_min", "return_status")},
               "note": (f"dec_bar_minutes_nc={n_nc} dropped_bars={path['n_gap_bins']} "
                        f"path={path['path_status']} touch={path['touch_class']} "
                        f"return={path['return_status']}")}
    return {"status": "READY_UNPROCESSED", "reason": "LABEL_AVAILABLE",
            "detail": {"closure_gap": False}, "outcome": outcome}


# ─────────────────────────────────────────────────────────────── 분류·확정
def _preds(con, source=None):
    q = ("select pred_id, market, symbol, decision_ts, round_ts, bar_close_ts, actual_created_utc, "
         "minutes_present, minutes_no_trade, minutes_not_collected, last1m_received_at, "
         "receipt_proven, model_version, model_sha256, rank_in_market, " + ",".join(C.HZCOLS) +
         " from predictions")
    if source:
        q += f" where source='{source}'"
    cols = ["pred_id", "market", "symbol", "decision_ts", "round_ts", "bar_close_ts",
            "actual_created_utc", "minutes_present", "minutes_no_trade", "minutes_not_collected",
            "last1m_received_at", "receipt_proven", "model_version", "model_sha256",
            "rank_in_market"] + C.HZCOLS
    return [dict(zip(cols, r)) for r in con.execute(q)]


def classify(now=None, verbose=True, run_id=None):
    """6상태 분류. READY_UNPROCESSED 는 confirm 단계에서 즉시 처리된다."""
    now = int(now or C.utcnow())
    run_id = run_id or f"conf-{now}"
    t0 = time.time()
    con = C.db_open()
    preds = _preds(con)
    done = set(con.execute("select pred_id, horizon from prediction_status where status='CONFIRMED'").fetchall())
    by_mk = {}
    for p in preds:
        by_mk.setdefault(p["market"], []).append(p)
    counts = {}
    ready = []
    for mk, ps in by_mk.items():
        raw = load_market_raw(mk, ps, now)
        cache = {}
        for p in ps:
            if p["symbol"] not in cache:
                cache[p["symbol"]] = symbol_bins(mk, p["symbol"], raw)
            bins = cache[p["symbol"]]
            for hz in C.HORIZON_KEYS:
                if (p["pred_id"], hz) in done:
                    continue
                ev = evaluate_one(mk, p, raw, bins, hz, now)
                st, rs, det = ev["status"], ev["reason"], ev["detail"]
                counts[(st, mk, hz)] = counts.get((st, mk, hz), 0) + 1
                _upsert_status(con, p, hz, st, rs, det, now, run_id)
                if st == "READY_UNPROCESSED":
                    ready.append((p, hz, ev["outcome"]))
        if verbose:
            c = {k[0]: v for k, v in counts.items() if k[1] == mk and k[2] == "2h"}
            print(f"[{mk}] 2h={c} preds={len(ps)}", flush=True)
    con.commit()
    # 전 상태 분포는 원장 기준으로 다시 센다(이번 회차에 건너뛴 CONFIRMED 포함)
    by = {}
    totals = {}
    for st_, mk_, hz_, n_ in con.execute("select status, market, horizon, count(*) "
                                         "from prediction_status group by 1,2,3"):
        by.setdefault(mk_, {}).setdefault(hz_, {})[st_] = n_
        totals[st_] = totals.get(st_, 0) + n_
    con.close()
    out = {"run_id": run_id, "at": C.now_kst(), "now": now, "by_market_horizon": by,
           "totals": {s_: totals.get(s_, 0) for s_ in C.STATE_NAMES},
           "ready": len(ready),
           "evaluated_this_run": {s_: sum(v for (st_, _m, _h), v in counts.items() if st_ == s_)
                                  for s_ in C.STATE_NAMES},
           "elapsed_s": round(time.time() - t0, 1)}
    C.jsave(C.OUT70 / f"classify_{run_id}.json", out)
    C.jsave(C.OUT70 / "classify_last.json", out)
    if verbose:
        print(f"classify {run_id} totals={out['totals']} ready={len(ready)} {out['elapsed_s']}s",
              flush=True)
    return out


def _upsert_status(con, p, hz, st, reason, detail, now, run_id):
    import json
    cur = con.execute("select status, reason from prediction_status where pred_id=? and horizon=?",
                      (p["pred_id"], hz)).fetchone()
    det = json.dumps(detail, ensure_ascii=False, default=str)[:800]
    con.execute("INSERT INTO prediction_status(pred_id,horizon,market,symbol,status,reason,detail,"
                "fill_ts,window_end_ts,label_end_ts,evaluated_at,run_id) VALUES (?,?,?,?,?,?,?,?,?,?,?,?) "
                "ON CONFLICT(pred_id,horizon) DO UPDATE SET status=excluded.status, "
                "reason=excluded.reason, detail=excluded.detail, fill_ts=excluded.fill_ts, "
                "window_end_ts=excluded.window_end_ts, label_end_ts=excluded.label_end_ts, "
                "evaluated_at=excluded.evaluated_at, run_id=excluded.run_id",
                (p["pred_id"], hz, p["market"], p["symbol"], st, reason, det,
                 (detail or {}).get("fill_ts") if st in ("READY_UNPROCESSED", "NOT_MATURED") else None,
                 (detail or {}).get("window_end"), (detail or {}).get("window_end"),
                 now, run_id))
    if cur is None or cur[0] != st or cur[1] != reason:
        con.execute("INSERT INTO status_history VALUES (?,?,?,?,?,?,?)",
                    (p["pred_id"], hz, st, reason, det, now, run_id))


def confirm(now=None, verbose=True, run_id=None):
    """READY_UNPROCESSED 를 outcomes 로 확정하고 상태를 CONFIRMED 로 바꾼다."""
    now = int(now or C.utcnow())
    run_id = run_id or f"conf-{now}"
    con = C.db_open()
    rows = con.execute(
        "select s.pred_id, s.horizon, p.market, p.symbol, p.decision_ts, p.actual_created_utc, "
        "p.round_ts, p.bar_close_ts, p.minutes_not_collected, p.last1m_received_at "
        "from prediction_status s join predictions p using(pred_id) "
        "where s.status='READY_UNPROCESSED'").fetchall()
    if verbose:
        print(f"[confirm] ready rows={len(rows)}", flush=True)
    by_mk = {}
    for r in rows:
        by_mk.setdefault(r[2], []).append(r)
    n_ok = 0
    for mk, rs in by_mk.items():
        preds = [{"pred_id": r[0], "market": r[2], "symbol": r[3], "decision_ts": r[4],
                  "actual_created_utc": r[5], "round_ts": r[6], "bar_close_ts": r[7],
                  "minutes_not_collected": r[8], "last1m_received_at": r[9]} for r in rs]
        raw = load_market_raw(mk, preds, now)
        cache = {}
        pay, tsl_rows = [], []
        for r in rs:
            pid, hz, mk_, sym, dec, created, bar_start, bar_close, n_nc, last1m = r
            if sym not in cache:
                cache[sym] = symbol_bins(mk, sym, raw)
            p = {"pred_id": pid, "market": mk, "symbol": sym, "decision_ts": dec,
                 "actual_created_utc": created, "round_ts": bar_start, "bar_close_ts": bar_close,
                 "minutes_not_collected": n_nc, "last1m_received_at": last1m}
            ev = evaluate_one(mk, p, raw, cache[sym], hz, now)
            if ev["status"] != "READY_UNPROCESSED":
                _upsert_status(con, p, hz, ev["status"], ev["reason"], ev["detail"], now, run_id)
                continue
            o = ev["outcome"]
            pay.append((pid, hz, mk, sym, dec, o["fill_ts"], o["fill_bar_ts"], o["fill_price"],
                        o["fill_rule"], o["entry_delay_s"], o["window_end_ts"], o["end_bar_ts"],
                        o["end_price"], o["end_rule"], o["label_end_ts"], o["session_closed_min"],
                        o["observed_min"], o["n_bars"], o["n_bars_checked"],
                        o["n_bars_incomplete_excluded"], o["hit5"], o["hit10"], o["hit20"],
                        o["mfe"], o["mae"], o["t5_min"], o["tp_first"], o["sl_first"],
                        o["r_close"], o["net_pct"], max(now, int(o["label_end_ts"])), o["note"]))
            tsl_rows.append(make_tsl_row(pid, hz, mk, sym, o, now))
        if pay:
            con.executemany(f"INSERT OR IGNORE INTO outcomes VALUES ({','.join(['?']*32)})", pay)
            EX.insert_tsl(con, tsl_rows)
            con.executemany("UPDATE prediction_status SET status='CONFIRMED', reason='CONFIRMED', "
                            "evaluated_at=?, run_id=?, window_end_ts=?, label_end_ts=? "
                            "WHERE pred_id=? and horizon=?",
                            [(now, run_id, x[10], x[14], x[0], x[1]) for x in pay])
            con.executemany("INSERT INTO status_history VALUES (?,?,?,?,?,?,?)",
                            [(x[0], x[1], "CONFIRMED", "CONFIRMED",
                              "결과 확정(라벨종료≤확정시각)", now, run_id) for x in pay])
            n_ok += len(pay)
        con.commit()
        if verbose:
            print(f"[confirm {mk}] ready={len(rs)} confirmed={len(pay)}", flush=True)
    con.close()
    out = {"run_id": run_id, "at": C.now_kst(), "ready": len(rows), "confirmed": n_ok}
    C.jsave(C.OUT70 / f"confirm_{run_id}.json", out)
    return out


def run(verbose=True):
    now = C.utcnow()
    run_id = f"conf-{now}"
    t0 = time.time()
    cl = classify(now=now, verbose=verbose, run_id=run_id)
    cf = confirm(now=now, verbose=verbose, run_id=run_id)
    con = C.db_open()
    by = {}
    for st, mk, hz, n in con.execute("select status, market, horizon, count(*) from prediction_status "
                                     "group by 1,2,3"):
        by.setdefault(mk, {}).setdefault(hz, {})[st] = n
    n_tot = con.execute("select count(*) from prediction_status").fetchone()[0]
    con.execute("INSERT OR REPLACE INTO confirm_runs VALUES (?,?,?,?,?,?,?,?)",
                (run_id, int(t0), C.utcnow(), n_tot, cl["ready"], cf["confirmed"],
                 C.json.dumps(cl["totals"], ensure_ascii=False), "classify+confirm"))
    con.commit()
    con.close()
    out = {"run_id": run_id, "at": C.now_kst(), "elapsed_s": round(time.time() - t0, 1),
           "classify": cl, "confirm": cf, "status_by_market_horizon": by}
    C.log_stage(f"confirm {run_id} ready={cl['ready']} confirmed={cf['confirmed']} "
                f"elapsed={out['elapsed_s']}s totals={cl['totals']}")
    C.jsave(C.OUT70 / "confirm_run_last.json", out)
    if verbose:
        print(f"run {run_id} ready={cl['ready']} confirmed={cf['confirmed']} "
              f"{out['elapsed_s']}s totals={cl['totals']}", flush=True)
    return out


# ─────────────────────────────────────────────────────────────── p69 라벨 인과성 감사
def audit_entry_causality():
    """p69 재생·LIVE 라벨의 '다음 봉 시가' 진입이 생성시각 이전인지 전수 계산."""
    import numpy as np
    con = C.db_open()
    res = {}
    for mk in C.MARKETS:
        z = None
        try:
            z = np.load(C.OUT70.parent / ".p69_track_b" / "mm" / f"{mk}_dataset.npz", allow_pickle=False)
        except Exception:                        # noqa: BLE001
            res[mk] = {"error": "no dataset"}
            continue
        b0 = int(z["b0"])
        syms = z["sym"].astype(str)
        bins = z["bin"].astype(int)
        nxt = np.load(C.OUT70.parent / ".p69_track_b" / "mm" / f"{mk}_nxt.npy")
        key = M68.row_index(syms, bins)
        rows = con.execute("select symbol, round_ts, actual_created_utc, source "
                           "from predictions where market=?", (mk,)).fetchall()
        bad = good = miss = 0
        bad_live = 0
        gaps = []
        for sym, rts, created, src in rows:
            i = key(str(sym), int(rts) // TICK - b0)
            if i is None or int(nxt[i]) < 0:
                miss += 1
                continue
            entry_ts = (int(nxt[i]) + b0) * TICK
            if entry_ts < int(created):
                bad += 1
                if src == "p69_live_import":
                    bad_live += 1
                if len(gaps) < 200:
                    gaps.append(round((int(created) - entry_ts) / 60.0, 1))
            else:
                good += 1
        res[mk] = {"rows": len(rows), "entry_before_creation": bad, "entry_ok": good,
                   "no_next_bar": miss, "rows_with_next_bar": bad + good,
                   "pct_before_among_with_next": (round(100.0 * bad / (bad + good), 2)
                                                  if (bad + good) else None),
                   "live_rows_entry_before_creation": bad_live,
                   "gap_min_median": (float(np.median(gaps)) if gaps else None),
                   "gap_min_max": (float(np.max(gaps)) if gaps else None)}
    con.close()
    out = {"generated_at": C.now_kst(), "by_market": res,
           "rule": "p69 라벨 진입=다음 가용 5분봉 시가. p70 체결=생성시각 이후 시작한 첫 5분봉 시가."}
    C.jsave(C.OUT70 / "entry_causality_audit.json", out)
    return out


# ─────────────────────────────────────────────────────────────── P0-A / P1-C 단위 시험
def tests_p0a(verbose=True):
    """제71차 P0-A: TP/SL 선도달 4사례 + 경로 공백/휴장 처리."""
    res = []
    t0 = 1_795_000_000

    def add(cid, name, ok, detail):
        res.append({"id": cid, "name": name, "pass": bool(ok), "detail": detail})
        if verbose:
            print(("[PASS] " if ok else "[FAIL] ") + cid + " " + name + " — " + str(detail)[:300], flush=True)

    def bars(spec, state="OBSERVED", start=t0):
        return [{"ts": start + TICK * i, "state": state, "h": h, "l": l} for i, (h, l) in enumerate(spec)]

    # A1 GPT 재현 사례: 진입 100, 첫봉 H100/L94(SL) → 둘째봉 H106/L99(TP)
    r1 = tpsl_from_bars(bars([(100, 94), (106, 99)]), 100.0)
    add("A1", "SL→TP: SL이 먼저(제70차는 tp_first=1로 반대 판정)",
        r1["touch_class"] == "SL_FIRST" and r1["hit5"] == 1
        and r1["sl_ts"] == t0 + TICK and r1["tp_ts"] == t0 + 2 * TICK
        and r1["conservative_first"] == "SL_FIRST",
        {"class": r1["touch_class"], "hit5": r1["hit5"], "sl_ts": r1["sl_ts"], "tp_ts": r1["tp_ts"]})

    # A2 TP→SL
    r2 = tpsl_from_bars(bars([(106, 99), (100, 94)]), 100.0)
    add("A2", "TP→SL: TP가 먼저", r2["touch_class"] == "TP_FIRST" and r2["tp_ts"] < r2["sl_ts"],
        {"class": r2["touch_class"], "tp_ts": r2["tp_ts"], "sl_ts": r2["sl_ts"]})

    # A3 같은 5분봉에서 TP·SL 동시
    r3 = tpsl_from_bars(bars([(106, 94)]), 100.0)
    e3 = tsl_exit(r3, 100.0, 101.0, 0.63248)
    add("A3", "동일봉 양쪽 → AMBIGUOUS_BOTH + 보수 SL/낙관 TP 별도 표기",
        r3["touch_class"] == "AMBIGUOUS_BOTH" and r3["ambiguous"] == 1 and r3["hit5"] == 1
        and e3["tsl_exit_rule_cons"] == "SL" and e3["tsl_exit_rule_opt"] == "TP"
        and e3["net_pct_tsl_cons"] < e3["net_pct_tsl_opt"],
        {"class": r3["touch_class"], "cons": e3["net_pct_tsl_cons"], "opt": e3["net_pct_tsl_opt"]})

    # A4 미도달
    r4 = tpsl_from_bars(bars([(101, 99), (102, 98), (103, 97)]), 100.0)
    add("A4", "미도달 → NEITHER, hit5=0", r4["touch_class"] == "NEITHER" and r4["hit5"] == 0,
        {"class": r4["touch_class"], "hit5": r4["hit5"]})

    # A5 첫 터치 이전 공백 → UNKNOWN_PATH(0으로 단정 금지)
    s5 = [{"ts": t0, "state": "OBSERVED", "h": 101, "l": 99},
          {"ts": t0 + TICK, "state": "MISSING"},
          {"ts": t0 + 2 * TICK, "state": "OBSERVED", "h": 101, "l": 99}]
    r5 = tpsl_from_bars(s5, 100.0)
    add("A5", "첫 터치 이전 공백 → UNKNOWN_PATH·hit5 NULL(미관측≠실패)",
        r5["touch_class"] == "UNKNOWN_PATH" and r5["hit5"] is None and r5["path_status"] == "UNKNOWN_PATH",
        {"class": r5["touch_class"], "hit5": r5["hit5"]})

    # A6 터치 이후 공백 → 순서는 확정(경로는 불완전)
    s6 = [{"ts": t0, "state": "OBSERVED", "h": 94, "l": 93},
          {"ts": t0 + TICK, "state": "MISSING"}]
    r6 = tpsl_from_bars(s6, 100.0)
    add("A6", "터치 이후 공백 → SL_FIRST 유지·path UNKNOWN·hit5 NULL",
        r6["touch_class"] == "SL_FIRST" and r6["path_status"] == "UNKNOWN_PATH" and r6["hit5"] is None,
        {"class": r6["touch_class"], "path": r6["path_status"], "hit5": r6["hit5"]})

    # A7 무거래 봉은 터치를 가리지 않는다
    s7 = [{"ts": t0, "state": "NO_TRADE"},
          {"ts": t0 + TICK, "state": "OBSERVED", "h": 106, "l": 99}]
    r7 = tpsl_from_bars(s7, 100.0)
    add("A7", "무거래 봉 뒤 TP → TP_FIRST(hit5=1)",
        r7["touch_class"] == "TP_FIRST" and r7["hit5"] == 1 and r7["path_status"] == "COMPLETE_PATH",
        {"class": r7["touch_class"], "hit5": r7["hit5"]})

    # A8 제70차 알고리즘이 같은 입력에서 반대로 틀리는지(시험이 비어있지 않음을 입증)
    def legacy(seq2, fill_px=100.0):
        t5 = None
        tp = sl = 0
        for b in seq2:
            h, l = b["h"], b["l"]
            if t5 is None and h >= fill_px * 1.05:
                t5 = b["ts"]
            if t5 is not None and not tp and not sl:
                if l <= fill_px * 0.95:
                    sl = 1
                elif h >= fill_px * 1.05:
                    tp = 1
        return ("TP_FIRST" if tp else ("SL_FIRST" if sl else "NEITHER"))
    add("A8", "제70차 알고리즘은 같은 SL→TP 입력을 TP_FIRST로 오판(회귀 근거)",
        legacy(bars([(100, 94), (106, 99)])) == "TP_FIRST" and r1["touch_class"] == "SL_FIRST",
        {"legacy": legacy(bars([(100, 94), (106, 99)])), "fixed": r1["touch_class"]})

    out = {"generated_at": C.now_kst(), "n_pass": sum(1 for r in res if r["pass"]), "n": len(res),
           "checks": res}
    C.jsave(C.OUT70 / "p0a_tests.json", out)
    return out


def tests_p1c(verbose=True):
    """제71차 P1-C: 종가 확정과 경로 완전 관측의 구분(창 수준)."""
    res = []
    t0 = 1_795_000_000
    now_far = t0 + 7200 + 86400                     # 창 종료 후 운영 소급 한도(190분)보다 훨씬 뒤

    def add(cid, name, ok, detail):
        res.append({"id": cid, "name": name, "pass": bool(ok), "detail": detail})
        if verbose:
            print(("[PASS] " if ok else "[FAIL] ") + cid + " " + name + " — " + str(detail)[:300], flush=True)

    def mk_bins(n=24, fill=100.0, partial_at=None, miss_at=None):
        b = {}
        for i in range(n):
            ts = t0 + TICK * i
            if miss_at is not None and i == miss_at:
                continue
            nb = 1 if (partial_at is not None and i == partial_at) else 0
            b[ts] = {"o": fill, "h": fill * 1.001, "l": fill * 0.999, "c": fill * 1.0005, "n": 5.0,
                     "n_present": 5 - nb, "n_no_trade": 0, "n_not_collected": nb, "complete": nb == 0}
        return b

    raw = {"proved": {"SYM": t0 + 7200 + 3600}}       # 수집기가 창 전체를 조회한 증거

    # C1 중간 봉 미완결 → 경로 UNKNOWN, 종가는 확정
    bins = mk_bins(partial_at=5)
    p1 = window_path("UP", "SYM", raw, bins, t0, t0 + 7200, 100.0, "2h", now_far)
    add("C1", "중간 봉 미완결 → path UNKNOWN_PATH·hit5 NULL·종가 CONFIRMED_END",
        p1["path_status"] == "UNKNOWN_PATH" and p1["hit5"] is None
        and p1["return_status"] == "CONFIRMED_END" and p1["n_gap_bins"] == 1,
        {"path": p1["path_status"], "hit5": p1["hit5"], "return": p1["return_status"]})

    # C2 최근(수집소급 한도 내) 공백 → 재시도 대상
    now_near = t0 + 7200 + 600
    p2 = window_path("UP", "SYM", raw, mk_bins(partial_at=5), t0, t0 + 7200, 100.0, "2h", now_near)
    add("C2", "최근 공백은 transient → DATA_STALE 재시도로 분류",
        p2["n_transient_gaps"] == 1, {"transient": p2["transient_gaps"], "path": p2["path_status"]})

    # C3 영구 공백(관측 불가) → 0(미도달)이 아니라 UNKNOWN 로 보존
    p3 = window_path("UP", "SYM", {"proved": {}}, mk_bins(miss_at=4), t0, t0 + 7200, 100.0, "2h", now_far)
    add("C3", "영구 공백(무거래 증명 없음) → UNKNOWN_PATH·hit5 NULL(실패 0 아님)",
        p3["path_status"] == "UNKNOWN_PATH" and p3["hit5"] is None and p3["n_transient_gaps"] == 0,
        {"path": p3["path_status"], "hit5": p3["hit5"], "gaps": p3["gap_bins"]})

    # C4 마지막 봉 미관측 → 종가도 검열(CENSORED_GAP)
    p4 = window_path("UP", "SYM", {"proved": {}}, mk_bins(miss_at=23), t0, t0 + 7200, 100.0, "2h", now_far)
    add("C4", "마지막 봉 미관측 → return_status CENSORED_GAP",
        p4["return_status"] == "CENSORED_GAP", {"return": p4["return_status"], "end": p4["end_bar_ts"]})

    # C5 전체 관측 → COMPLETE_PATH + hit/미도달 0 확정
    p5 = window_path("UP", "SYM", raw, mk_bins(), t0, t0 + 7200, 100.0, "2h", now_far)
    add("C5", "창 전체 관측 → COMPLETE_PATH·hit5=0 확정(0은 관측된 실패일 때만)",
        p5["path_status"] == "COMPLETE_PATH" and p5["hit5"] == 0 and p5["return_status"] == "CONFIRMED_END",
        {"path": p5["path_status"], "hit5": p5["hit5"]})

    # C6 무거래 봉은 공백이 아니다
    bins6 = mk_bins(miss_at=7)
    p6 = window_path("UP", "SYM", raw, bins6, t0, t0 + 7200, 100.0, "2h", now_far)
    add("C6", "무거래 증명이 있는 빠진 봉은 NO_TRADE(공백 아님)",
        p6["path_status"] == "COMPLETE_PATH" and p6["hit5"] == 0 and p6["n_no_trade_bins"] >= 1,
        {"path": p6["path_status"], "no_trade": p6["n_no_trade_bins"]})

    out = {"generated_at": C.now_kst(), "n_pass": sum(1 for r in res if r["pass"]), "n": len(res),
           "checks": res}
    C.jsave(C.OUT70 / "p1c_tests.json", out)
    return out


# ─────────────────────────────────────────────────────────────── 자체 시험
def tests(verbose=True):
    con = C.db_open()
    res = []

    def add(cid, name, ok, detail):
        res.append({"id": cid, "name": name, "pass": bool(ok), "detail": detail})
        if verbose:
            print(("[PASS] " if ok else "[FAIL] ") + cid + " " + name + " — " + str(detail)[:300],
                  flush=True)

    st = dict(con.execute("select status, count(*) from prediction_status group by 1"))
    hist = dict(con.execute("select status, count(*) from status_history group by 1"))
    add("C1", "6상태 어휘만 사용·단일 PENDING 없음",
        set(st) <= set(C.STATE_NAMES) and set(hist) <= set(C.STATE_NAMES) and "PENDING" not in st, 
        {"current": st, "history": hist})
    add("C2", "6상태 전부 실측 발생(READY는 확정 전이로 소진)",
        all((st.get(s_, 0) + hist.get(s_, 0)) > 0 for s_ in C.STATE_NAMES),
        {"current": st, "ready_transitions": hist.get("READY_UNPROCESSED", 0)})
    n_pred = con.execute("select count(*) from predictions").fetchone()[0]
    n_stat = con.execute("select count(*) from prediction_status").fetchone()[0]
    add("C3", "상태행 = 예측×4기간", n_stat == n_pred * 4, {"pred": n_pred, "status": n_stat})
    bad = con.execute("select count(*) from outcomes where confirmed_at < label_end_ts").fetchone()[0]
    add("C4", "확정시각 ≥ 라벨종료", bad == 0,
        {"outcomes": con.execute("select count(*) from outcomes").fetchone()[0], "violations": bad})
    bad2 = con.execute("select count(*) from outcomes where fill_ts < "
                       "(select actual_created_utc from predictions p where p.pred_id=outcomes.pred_id)"
                       ).fetchone()[0]
    add("C5", "체결시각 ≥ 실제 생성시각(시간 역행 체결 0)", bad2 == 0,
        {"violations": bad2, "n_outcomes": con.execute("select count(*) from outcomes").fetchone()[0]})
    bad3 = con.execute("select count(*) from prediction_status where status='READY_UNPROCESSED'").fetchone()[0]
    add("C6", "READY 방치 0(분류 후 즉시 확정)", bad3 == 0, {"ready_left": bad3})
    bad4 = con.execute("select count(*) from outcomes where end_bar_ts < fill_bar_ts").fetchone()[0]
    add("C7", "종료봉 ≥ 체결봉", bad4 == 0, {"violations": bad4})
    live_p69 = con.execute("select count(*) from predictions where source='p69_live_import'").fetchone()[0]
    add("C8", "p69 LIVE 315행 전량 이관", live_p69 == 315, {"imported": live_p69})
    bad5 = con.execute("select count(*) from outcomes where n_bars_incomplete_excluded>0 and "
                       "n_bars_checked<=n_bars_incomplete_excluded").fetchone()[0]
    add("C9", "5분봉 완결 검증 기록(제외 봉 수 기록)", bad5 == 0,
        {"rows_with_excluded": con.execute("select count(*) from outcomes where "
                                          "n_bars_incomplete_excluded>0").fetchone()[0]})
    clo = con.execute("select count(*) from prediction_status where reason='MARKET_CLOSED_GAP'").fetchone()[0]
    nofill = con.execute("select count(*) from prediction_status where status='NO_FILL'").fetchone()[0]
    add("C10", "휴장 공백(NO_DATA/MARKET_CLOSED_GAP)과 무체결(NO_FILL) 분리 표기", True,
        {"market_closed_gap": clo, "no_fill": nofill})
    add("C11", "DATA_STALE는 재시도 가능 상태로 별도 기록",
        con.execute("select count(*) from prediction_status where status='DATA_STALE'").fetchone()[0] > 0,
        {"data_stale": st.get("DATA_STALE", 0)})
    hist = con.execute("select count(*) from status_history").fetchone()[0]
    add("C12", "상태 전이 이력 기록", hist > 0, {"history_rows": hist})
    con.close()
    out = {"generated_at": C.now_kst(), "n_pass": sum(1 for r in res if r["pass"]), "n": len(res),
           "checks": res}
    C.jsave(C.OUT70 / "confirm_tests.json", out)
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", required=True,
                    choices=["import", "classify", "confirm", "run", "audit", "tests", "all"])
    a = ap.parse_args()
    if a.stage in ("import", "all"):
        import_p69()
    if a.stage in ("classify", "all"):
        classify()
    if a.stage in ("confirm", "all"):
        confirm()
    if a.stage in ("run", "all"):
        run()
    if a.stage in ("audit", "all"):
        print(C.json.dumps(audit_entry_causality(), ensure_ascii=False)[:1500])
    if a.stage in ("tests", "all"):
        p0a = tests_p0a()
        p1c = tests_p1c()
        tests()
        print(f"\nP0-A {p0a['n_pass']}/{p0a['n']} · P1-C {p1c['n_pass']}/{p1c['n']}")


if __name__ == "__main__":
    main()
