#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""101차 과업2 개선안 Shadow — UP `P101C_UP_ACCEL_PRE_R1` (비거래·관측 전용).

겨냥한 병목: "급등 전 데이터가 이미 손에 있었는데도 후보가 생기지 않는다".
  (192개 +5%/5분 사건 중 데이터가 제때 있던 84건에서 사전·진행 포착 0건)

고정 규칙(2026-11-28 동결, 바꾸지 않는다):
  신호봉 i(1분, 마감 확정) —
    ret5      = c[i]/c[i-5]-1      ∈ [0.016, 0.050)      # 5분 +1.6% 이상, 급등 기준(+5%창) 전
    vol_ratio = 5분 거래대금 / 직전 1시간 5분창 거래대금 중앙값 ≥ 5.0
    range_pos = (c[i]-min(low[i-59..i]))/(max(high[i-59..i])-min(low[i-59..i])) ≥ 0.75
  예산 하루 20건 FIFO · 종목 30분 쿨다운(같은 정의를 기존 GEN3와 맞춘다).
  진입 = 신호봉 다음 1분봉 시가(봉이 실제로 있을 때만), 유효 900초.
  청산 = 진입 60분 뒤 종가(기존 GEN3 규약과 동일) · 왕복 비용 0.1999%.
  목표 +3% / 손절 −2% 도달 여부는 **기록만** 한다(체결 규약은 60분 종가).

판정 지표(사전 고정): 사전포착률 · 선행시간 · 진입 가능률 · +3% 도달률 · 비용 차감 손익.
승격 조건: 성숙 200건 · 일 블록 10 · 비용 차감 95% CI 하한 > 0 · 기존 GEN3 손익 대비 개선.
하나라도 못 채우면 `전진검증 중 · 비거래`, `live_enabled=false` 유지(승격 없음).
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import sqlite3
import sys
import time

import numpy as np

WS = "<WORKSPACE>"
UP_DB = os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state", "upbit_1m.db")
KST = dt.timezone(dt.timedelta(hours=9))
RULE_ID = "P101C_UP_ACCEL_PRE_R1"
VERSION = "p101c/1.0.0"

RET5_LO, RET5_HI = 0.016, 0.050
VOL_RATIO_MIN = 5.0
RANGE_POS_MIN = 0.75
FEE, SLIP = 0.0005, 0.0005
COST_PCT = (FEE + SLIP) * 2 * 100.0        # 0.1999%
BUDGET_PER_DAY = 20
COOLDOWN_SEC = 1800
HOLD_SEC = 3600
VALID_SEC = 900
TARGET_PCT = 3.0
STOP_PCT = -2.0
JUMP_PCT = 5.0                              # 급등 사건 기준(수집기와 동일)
EVENT_MERGE_SEC = 1800
LOOKBACK_BARS = 61
VERIFY_PLAN = dict(min_labelled=200, min_days=10, ci_lower_gt=0.0,
                   vs_baseline="기존 GEN3 원장(같은 창) 비용 차감 손익 대비 개선",
                   note="101차 사전등록 — 비거래 관측 전용. live_enabled=false 유지, 승격 없음.")
TIER = "전진검증 중 · 비거래"
# 판단 시점 예상 상승폭: 예측식이 없다(미측정). 참조값만 병기한다.
EXPECTED_RISE = dict(per_signal_model="미측정",
                     reference_max_rise_pct=1.46,
                     reference_version="P101C_EXPUP_REF1",
                     reference_basis="101차 과거재생(11-25~28) — 신호 후 진입~60분 실현 최고가 상승폭 중앙값 1.46%",
                     note="신호별 예측식 없음 — 판단 시점 값은 미측정으로 남기고 참조·실현만 비교한다.")


def now_s():
    return int(time.time())


def iso(ts):
    return dt.datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%dT%H:%M:%S")


def load_json(p, default):
    try:
        with open(p, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def save_json(p, obj):
    tmp = p + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)
    os.replace(tmp, p)


def state_dir(arg):
    d = arg or os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "state")
    os.makedirs(d, exist_ok=True)
    return d


def feats(ts, o, h, l, c, tv):
    """online_evaluator.compute_feats 와 같은 정의의 3개 특징만 (검증: research/.p101c/verify_feats.py)."""
    ret5 = c / np.maximum(np.roll(c, 5), 1e-12) - 1.0
    pv = np.concatenate([[0.0], np.cumsum(tv)])
    # 5분창 거래대금 tv5[i] = sum(tv[i-4..i])
    pv5 = np.concatenate([[0.0], np.cumsum(tv[4:])]) if len(tv) > 4 else np.zeros(1)
    n = len(tv)
    tv5 = np.full(n, np.nan)
    for i in range(4, n):
        tv5[i] = pv[i + 1] - pv[i - 4]
    vol_ratio = np.full(n, np.nan)
    for i in range(4 + 5 * 11, n):
        base = np.array([tv5[i - 5 * k] for k in range(1, 12)])
        med = np.nanmedian(base)
        if med and med > 0:
            vol_ratio[i] = tv5[i] / med
    rng_hi = np.full(n, np.nan)
    rng_lo = np.full(n, np.nan)
    for i in range(59, n):
        rng_hi[i] = h[i - 59:i + 1].max()
        rng_lo[i] = l[i - 59:i + 1].min()
    range_pos = (c - rng_lo) / np.maximum(rng_hi - rng_lo, 1e-9)
    return ret5, vol_ratio, range_pos, tv5


def read_receipts(con, lo_ts, hi_ts):
    out = {}
    for sym, bts, rat in con.execute(
            "SELECT market, bar_ts, received_at FROM bar_receipts WHERE bar_ts>=? AND bar_ts<=?",
            (int(lo_ts), int(hi_ts))):
        out[(sym, int(bts))] = int(rat)
    return out


def read_bars(con, lo_ep, hi_ep):
    lo = dt.datetime.fromtimestamp(int(lo_ep), dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    hi = dt.datetime.fromtimestamp(int(hi_ep), dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    out = {}
    for mk, ts_kst, o, h, l, c, v in con.execute(
            "SELECT market, ts_kst, open, high, low, close, volume FROM candles_1m"
            " WHERE ts_utc>=? AND ts_utc<=? ORDER BY market, ts_utc", (lo, hi)):
        t = int(dt.datetime.fromisoformat(ts_kst).replace(tzinfo=KST).timestamp())
        out.setdefault(mk, []).append((t, float(o), float(h), float(l), float(c), float(v)))
    return out


def kst_day(ts):
    return dt.datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%d")


def tick(st: dict, con, now: int) -> dict:
    cursor = int(st.get("cursor_ts") or 0)
    if not cursor:
        cursor = now - 1800                      # 첫 회차는 최근 30분만(과거 소급 금지)
    # 최신 확정 봉까지
    closed_max = now - 60
    if closed_max <= cursor:
        st["last_tick_at"] = iso(now)
        st["last_tick_note"] = "no_new_bar"
        return st
    bars = read_bars(con, cursor - (LOOKBACK_BARS + 90) * 60, closed_max + 60)
    receipts = read_receipts(con, cursor - 7200, closed_max + 7200)
    sigs, events = st.setdefault("signals", []), st.setdefault("events", [])
    new_signals, new_events = [], []
    for sym, arr in bars.items():
        arr.sort()
        if len(arr) < LOOKBACK_BARS + 6:
            continue
        ts = np.array([x[0] for x in arr], dtype=np.int64)
        o = np.array([x[1] for x in arr])
        h = np.array([x[2] for x in arr])
        l = np.array([x[3] for x in arr])
        c = np.array([x[4] for x in arr])
        v = np.array([x[5] for x in arr])
        tv = c * v
        ret5, vol_ratio, range_pos, tv5 = feats(ts, o, h, l, c, tv)
        for i in range(LOOKBACK_BARS, len(arr)):
            t = int(ts[i])
            if t <= cursor or ts[i] - ts[i - 1] > 120:
                continue
            r5 = float(ret5[i])
            # ── 급등 사건(+5%/5분) 기록 — 포착률 분모
            if r5 * 100.0 >= JUMP_PCT:
                prev_ok = (i - 6 >= 0 and ts[i - 1] - ts[i - 2] <= 120
                           and c[i - 1] / max(c[i - 6], 1e-12) - 1.0 >= JUMP_PCT / 100.0)
                if not prev_ok:
                    new_events.append(dict(symbol=sym, start_ts=t, ret5_pct=round(r5 * 100, 3),
                                           receipt=receipts.get((sym, t)), at=iso(now)))
            # ── 개선안 후보
            vr = float(vol_ratio[i]) if not np.isnan(vol_ratio[i]) else None
            rp = float(range_pos[i]) if not np.isnan(range_pos[i]) else None
            if not (RET5_LO <= r5 < RET5_HI and vr is not None and vr >= VOL_RATIO_MIN
                    and rp is not None and rp >= RANGE_POS_MIN):
                continue
            if i + 1 >= len(arr):
                continue                          # 다음 봉이 아직 없다 → 다음 회차에 판단
            rcv = receipts.get((sym, t))
            new_signals.append(dict(
                rule=RULE_ID, symbol=sym, bar_ts=t, bar_close=iso(t + 60),
                receipt_ts=rcv, detect_ts=iso(now), decide_ts=int(t) + 60,
                ret5_pct=round(r5 * 100, 3), vol_ratio=round(vr, 3), range_pos=round(rp, 4),
                px=float(c[i]), entry_target_ts=int(ts[i + 1]),
                valid_until=int(rcv or now) + VALID_SEC,
                exp_rise_pct=None, exp_rise_state="unmeasured",
                ref_max_rise_pct=EXPECTED_RISE["reference_max_rise_pct"],
                target_pct=TARGET_PCT, stop_pct=STOP_PCT, cost_pct=COST_PCT,
                tier=TIER, provenance="prospective_shadow", state="PENDING_FILL"))
    # 예산·쿨다운 적용(신호봉 순)
    new_signals.sort(key=lambda s: (s["bar_ts"], s["symbol"]))
    per_day, last_sym, skipped = {}, {}, 0
    for s in list(st.get("signals") or []):
        per_day[kst_day(s["bar_ts"])] = per_day.get(kst_day(s["bar_ts"]), 0) + 1
        last_sym[s["symbol"]] = max(last_sym.get(s["symbol"], 0), s["bar_ts"])
    for s in new_signals:
        d = kst_day(s["bar_ts"])
        if per_day.get(d, 0) >= BUDGET_PER_DAY:
            skipped += 1
            continue
        if s["symbol"] in last_sym and s["bar_ts"] - last_sym[s["symbol"]] < COOLDOWN_SEC:
            skipped += 1
            continue
        per_day[d] = per_day.get(d, 0) + 1
        last_sym[s["symbol"]] = s["bar_ts"]
        sigs.append(s)
    # 사건 병합(같은 종목 30분)
    for e in new_events:
        dup = [x for x in events if x["symbol"] == e["symbol"]
               and abs(x["start_ts"] - e["start_ts"]) <= EVENT_MERGE_SEC]
        if not dup:
            events.append(e)

    # ── 체결·청산 갱신 (진입은 **수신 시각 이후** 첫 봉 시가 — 수신 지연을 손익에 반영)
    fills = exits = unfilled = 0
    for s in sigs:
        arr = bars.get(s["symbol"]) or []
        if s["state"] == "PENDING_FILL":
            ready = max(int(s["bar_ts"]) + 60, int(s.get("receipt_ts") or 0) or 0)
            nxt = [x for x in arr if x[0] >= ready]
            if not nxt:
                if now > int(s["valid_until"]) + 120:
                    s["state"], s["no_fill_reason"] = "EXPIRED_NO_FILL", "유효시간(900초)+2분 경과 — 다음 봉 없음"
                    unfilled += 1
                continue
            b = nxt[0]
            if b[0] - int(s["bar_ts"]) > VALID_SEC:
                s["state"], s["no_fill_reason"] = "EXPIRED_NO_FILL", "유효시간(900초) 경과 — 다음 봉 없음"
                unfilled += 1
                continue
            s.update(state="FILLED", entry_ts=int(b[0]), entry_px=float(b[1]),
                     entry_delay_sec=int(b[0]) - int(s["bar_ts"]),
                     entry_lag_from_receipt_sec=int(b[0]) - int(s.get("receipt_ts") or ready))
            fills += 1
        if s["state"] == "FILLED":
            arr = [x for x in arr if x[0] >= s["entry_ts"]]
            if not arr:
                continue
            end_ts = s["entry_ts"] + HOLD_SEC
            seen = [x for x in arr if x[0] <= end_ts]
            if not seen or seen[-1][0] < end_ts - 120:
                continue                          # 아직 60분이 안 찼다
            hi = max(x[2] for x in seen)
            lo = min(x[3] for x in seen)
            s.update(state="CLOSED", exit_ts=int(seen[-1][0]), exit_px=float(seen[-1][4]),
                     mfe_pct=round((hi / s["entry_px"] - 1) * 100, 4),
                     mae_pct=round((lo / s["entry_px"] - 1) * 100, 4),
                     hit_target=bool((hi / s["entry_px"] - 1) * 100 >= TARGET_PCT),
                     hit_stop=bool((lo / s["entry_px"] - 1) * 100 <= STOP_PCT),
                     pnl_pct=round((seen[-1][4] / s["entry_px"] - 1) * 100 - COST_PCT, 4),
                     realized_max_rise_pct=round((hi / s["entry_px"] - 1) * 100, 4))
            exits += 1
    # ── 사건 포착 분류(신호 수신 시각 기준)
    for e in events:
        if e.get("capture"):
            continue
        pre = [s for s in sigs if s["symbol"] == e["symbol"]
               and e["start_ts"] - 3600 <= s["bar_ts"] < e["start_ts"]
               and (s.get("receipt_ts") or 0) and s["receipt_ts"] <= e["start_ts"]]
        dur = [s for s in sigs if s["symbol"] == e["symbol"]
               and e["start_ts"] <= s["bar_ts"] <= e["start_ts"] + 900]
        if pre:
            e["capture"] = "PRE"
            e["lead_sec"] = e["start_ts"] - max(s["receipt_ts"] for s in pre)
        elif dur:
            e["capture"] = "DURING"
        else:
            e["capture"] = "NONE"
    st.update(cursor_ts=int(closed_max), last_tick_at=iso(now),
              new_signals=len(new_signals), kept_signals=len(new_signals) - skipped,
              budget_skipped=skipped, fills=fills, exits=exits, unfilled=unfilled,
              n_new_events=len(new_events), last_tick_note="ok")
    return st


def summary(st: dict) -> dict:
    sigs = st.get("signals") or []
    ev = st.get("events") or []
    closed = [s for s in sigs if s.get("state") == "CLOSED" and s.get("pnl_pct") is not None]
    filled = [s for s in sigs if s.get("state") in ("FILLED", "CLOSED")]
    p = [s["pnl_pct"] for s in closed]
    out = dict(at=st.get("last_tick_at"), rule=RULE_ID, version=VERSION, tier=TIER,
               n_signals=len(sigs), n_filled=len(filled),
               n_unfilled=sum(1 for s in sigs if s.get("state") == "EXPIRED_NO_FILL"),
               n_closed=len(closed), fills_in_900=sum(1 for s in filled
                                                     if (s.get("entry_delay_sec") or 0) <= VALID_SEC))
    out["fillable_rate"] = round(len(filled) / len(sigs), 4) if sigs else None
    out["hit_target_rate"] = (round(sum(1 for s in closed if s.get("hit_target")) / len(closed), 4)
                              if closed else None)
    out["mfe_p50_pct"] = round(float(np.median([s["mfe_pct"] for s in closed])), 4) if closed else None
    out["cost_pct"] = COST_PCT
    if p:
        out["pnl_per_trade_pct"] = round(float(np.mean(p)), 4)
        sd = float(np.std(p, ddof=1)) if len(p) > 1 else 0.0
        ci = 1.96 * sd / np.sqrt(len(p)) if len(p) > 1 else None
        out["ci_low"] = round(float(np.mean(p)) - ci, 4) if ci else None
        out["ci_high"] = round(float(np.mean(p)) + ci, 4) if ci else None
        out["win_rate"] = round(float(np.mean([x > 0 for x in p])), 4)
        days = sorted({kst_day(s["entry_ts"]) for s in closed if s.get("entry_ts")})
        out["n_days"] = len(days)
        out["day_blocks"] = [dict(day=d,
                                  n=sum(1 for s in closed if kst_day(s["entry_ts"]) == d),
                                  mean=round(float(np.mean([s["pnl_pct"] for s in closed
                                                            if kst_day(s["entry_ts"]) == d])), 4))
                             for d in days]
    else:
        out.update(pnl_per_trade_pct=None, win_rate=None, n_days=0, day_blocks=[])
    cap = {"PRE": 0, "DURING": 0, "NONE": 0}
    leads = []
    for e in ev:
        cap[e.get("capture") or "NONE"] = cap.get(e.get("capture") or "NONE", 0) + 1
        if e.get("capture") == "PRE" and e.get("lead_sec"):
            leads.append(e["lead_sec"])
    out["events"] = dict(n=len(ev), **cap)
    out["pre_capture_rate"] = round(cap["PRE"] / len(ev), 4) if ev else None
    out["lead_p50_min"] = round(float(np.median(leads)) / 60.0, 1) if leads else None
    # 판정(사전 고정)
    ok = (out.get("n_closed", 0) >= VERIFY_PLAN["min_labelled"] and out.get("n_days", 0) >= VERIFY_PLAN["min_days"]
          and (out.get("ci_low") is not None and out["ci_low"] > 0))
    out["verdict"] = "관측상 유효(승격 후보)" if ok else "전진검증 중 · 비거래"
    out["verdict_need"] = dict(
        labelled=f"{out.get('n_closed',0)}/{VERIFY_PLAN['min_labelled']}",
        days=f"{out.get('n_days',0)}/{VERIFY_PLAN['min_days']}",
        ci_low=out.get("ci_low"))
    out["verify_plan"] = VERIFY_PLAN
    out["expected_rise"] = EXPECTED_RISE
    return out


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["tick", "status"])
    ap.add_argument("--state", default=None)
    ap.add_argument("--db", default=UP_DB)
    args = ap.parse_args(argv)
    sd = state_dir(args.state)
    sp = os.path.join(sd, "shadow.json")
    st = load_json(sp, {})
    if args.cmd == "status":
        print(json.dumps(summary(st), ensure_ascii=False, indent=1))
        return 0
    now = now_s()
    if not os.path.exists(args.db):
        print(json.dumps({"status": "error", "error": "upbit_1m.db 없음"}, ensure_ascii=False))
        return 1
    try:
        con = sqlite3.connect("file:%s?mode=ro" % args.db, uri=True, timeout=10)
        con.execute("PRAGMA query_only=ON")
    except Exception as exc:
        print(json.dumps({"status": "error", "error": "db_open:%s" % type(exc).__name__}, ensure_ascii=False))
        return 1
    try:
        st = tick(st, con, now)
    finally:
        con.close()
    st["summary"] = summary(st)
    st["version"] = VERSION
    save_json(sp, st)
    with open(os.path.join(sd, "tick.log"), "a", encoding="utf-8") as f:
        f.write("%s %s cursor=%s new_sig=%s kept=%s skip=%s fill=%s close=%s events=%s\n" % (
            iso(now), st.get("last_tick_note"), st.get("cursor_ts"), st.get("new_signals"),
            st.get("kept_signals"), st.get("budget_skipped"), st.get("fills"), st.get("exits"),
            st.get("n_new_events")))
    print(json.dumps({"status": "ok", "cursor_ts": st.get("cursor_ts"),
                      "new_signals": st.get("new_signals"), "kept": st.get("kept_signals"),
                      "closed": st["summary"].get("n_closed"),
                      "verdict": st["summary"].get("verdict")}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
