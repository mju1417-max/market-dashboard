#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""제90차 #19156 2항 — GEN3 vs EARLY_CAPTURE_R1 **동일 조건 정밀 비교** + 누락 급등 4분해.

같은 기간(2026-11-20~26) · 같은 후보 평가 범위(사건 1,020건 중 창 안 832건) · 하루 20건 예산 ·
종목 30분 쿨다운 · 왕복 0.1999% 비용 · 120분 보유.

신호마다 3개 시각을 붙인다(인과):
  received_at       그 신호봉이 수집기에 실제 도착한 시각 (bar_receipts)
  decision_ts       판단에 필요한 창(61봉)이 전부 도착한 시각 = 신호봉 종가 + 창 최대 도착지연
                    (GEN3 는 장부의 decision_epoch — 트래커가 실제로 판단한 시각)
  first_fillable_ts 그 뒤 처음 열린 1분봉 시각(= 그 봉 시가에 진입 가능), first_fillable_price = 그 봉 시가

놓친 급등 4분해(사건마다 **그 팔이** 왜 못 잡았나, 배타적 우선순위):
  ① 탐지 실패 — 규칙/후보 조건 미충족(신호 자체가 없음)
  ② 수신 지연 — 신호는 있었지만 판단 시각 기준 봉이 늦게 도착해 진입이 급등 후(on+5분 초과)
  ③ 발송 지연 — 신호는 제때였지만 하루 예산·종목 쿨다운에서 밀림
  ④ 체결 불가 — 신호는 있었지만 진입 가능한 봉/유동성이 없음(봉 부재·거래량 0)

읽기 전용: upbit_1m.db(mode=ro)·p90 산출물. 쓰기는 research/.p90_early/ 에만.
"""
from __future__ import annotations

import bisect
import json
import os
import sqlite3
import sys
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd

WS = "<WORKSPACE>"
OUT = os.path.join(WS, "research", ".p90_early")
P89 = os.path.join(WS, "research", ".p89_p1")
UP_DB = os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state", "upbit_1m.db")
GEN3_LEDGER = os.path.join(WS, "scheduled-actions", "📊-업비트-전진검증-채점", "state",
                           "forward_trades_gen3.json")
KST = timezone(timedelta(hours=9))
W0, W1 = "2026-11-20", "2026-11-27"
LATE_SEC = 300                      # 급등 onset +5분까지 진입해야 '포착'
sys.path.insert(0, OUT)
sys.path.insert(0, os.path.join(WS, "research", ".p92_detail"))
from p90_sim import BUDGET, COOLDOWN, take_daily, stats, capture  # noqa: E402
import recheck  # noqa: E402


def log(*a):
    print(*a, flush=True)


def iso(ts):
    return datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%dT%H:%M:%S") if ts not in (None, -1) else None


def iso_day(day):
    return datetime.fromisoformat(day + "T00:00:00").replace(tzinfo=KST).timestamp()


def r(x, k=4):
    if x is None:
        return None
    try:
        v = float(x)
    except Exception:
        return None
    return None if (np.isnan(v) or np.isinf(v)) else round(v, k)


# ─────────────────────────────────────────── 신호봉 수신시각·최초 체결 가능 봉
class Bars:
    def __init__(self):
        self.con = sqlite3.connect("file:%s?mode=ro" % UP_DB, uri=True, timeout=120)
        self.con.execute("pragma busy_timeout=120000")
        self._rc = {}

    def receipts(self, sym, ep):
        if sym not in self._rc:
            rows = self.con.execute("select bar_ts, received_at from bar_receipts where market=? "
                                    "and bar_ts>=? and bar_ts<?", (sym, int(iso_day(W0)) - 86400,
                                                                  int(iso_day(W1)) + 86400)).fetchall()
            self._rc[sym] = {int(t): int(x) for t, x in rows}
        return self._rc[sym].get(int(ep))

    def close_at(self, sym, target):
        row = self.con.execute("select close from candles_1m where market=? and ts_utc<=? "
                               "order by ts_utc desc limit 1",
                               (sym, datetime.fromtimestamp(int(target), timezone.utc)
                                .strftime("%Y-%m-%dT%H:%M:%S"))).fetchone()
        return float(row[0]) if row else None

    def first_bar_after(self, sym, target):
        row = self.con.execute("select ts_utc, open, volume from candles_1m where market=? and "
                               "ts_utc>=? order by ts_utc limit 1",
                               (sym, datetime.fromtimestamp(int(target), timezone.utc)
                                .strftime("%Y-%m-%dT%H:%M:%S"))).fetchone()
        if not row:
            return None, None, None
        ep = int(datetime.strptime(row[0], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc).timestamp())
        return ep, float(row[1]), float(row[2])


def main():
    pool = pd.read_pickle(os.path.join(OUT, "pool.pkl")).reset_index(drop=True)
    ev = pd.read_pickle(os.path.join(P89, "events.pkl"))
    td = pd.read_pickle(os.path.join(P89, "trades.pkl"))
    g3 = td[td.book == "GEN3"].copy()
    ev["day"] = pd.to_datetime(ev.onset_ep + 9 * 3600, unit="s").dt.strftime("%Y-%m-%d")
    evw = ev[(ev.day >= W0) & (ev.day < W1)].reset_index(drop=True)
    log("events", len(ev), "in window", len(evw))

    bars = Bars()
    pool["cap_ep"] = pool["entry_ep"].where(pool["entry_ep"] >= 0, pool["ep"])

    # ── 팔 A: GEN3 장부(20건/일·30분 쿨다운)
    g3w = g3[g3.day_kst.notna()].copy()
    # 예산의 '하루'는 **진입한 날(KST)** 이다. `day_kst` 는 정산일(settled_at)이라
    #   밤에 진입해 다음날 정산된 거래가 다음날 예산을 잡아먹는다(213/1,318행) — 90차에서 바로잡았다.
    g3w["day_settle"] = g3w["day_kst"]
    g3w["day"] = pd.to_datetime(g3w["entry_ts_epoch"] + 9 * 3600, unit="s").dt.strftime("%Y-%m-%d")
    g3w["cap_ep"] = g3w["entry_ts_epoch"].astype("int64")
    g3a = take_daily(g3w.rename(columns={"pnl_pct": "pnl"}), rank_col="decision_epoch", ascending=True)
    # ── 팔 F: EARLY_CAPTURE_R1 (사전등록 규칙 그대로 — rs15≤-0.5 · turn_ratio≥0.8 · tv60≥3억, FIFO)
    elig_mask = (pool.rs15 <= -0.5) & (pool.turn_ratio >= 0.8) & (pool.tv60 >= 3e8)
    elig = pool[elig_mask].copy()
    elig["day_entry"] = pd.to_datetime(elig["entry_ep"] + 9 * 3600, unit="s").dt.strftime("%Y-%m-%d")
    elig["day_signal"] = elig["day"]
    elig_b = elig.copy()
    elig_b["day"] = elig_b["day_entry"]          # 정본: 하루 예산은 **진입일** 기준
    r1 = take_daily(elig_b, "ep", ascending=True)
    # 선택 사유 계측(예산/쿨다운) — take_daily 와 같은 순서·같은 시계(cap_ep)
    sel_reason = {}
    for day, g in elig_b.groupby("day"):
        last, filled = {}, 0
        gg = g.sort_values(["ep", "ep"])
        for i, row in gg.iterrows():
            if filled >= BUDGET:
                sel_reason[i] = "예산 소진"
                continue
            sym = row["symbol"]
            t = int(row["cap_ep"]) if row["cap_ep"] >= 0 else int(row["ep"])
            if sym in last and t - last[sym] < COOLDOWN * 60:
                sel_reason[i] = "종목 30분 쿨다운"
                continue
            last[sym] = t
            filled += 1
            sel_reason[i] = "선택"
    log("GEN3 arm", len(g3a), "R1 arm", len(r1), "R1 in window", int((r1.day >= W0).sum()))

    # ── 포착 집합
    def cap_map(entries, key="cap_ep"):
        out = {}
        for s, t in zip(entries.symbol, entries[key]):
            out.setdefault(s, []).append(int(t))
        for v in out.values():
            v.sort()
        return out

    cg, cr = cap_map(g3a), cap_map(r1)
    for e in (evw,):
        e["cap_gen3"] = [any(o - 3600 <= t <= o + LATE_SEC for t in cg.get(s, []))
                         for s, o in zip(e.symbol, e.onset_ep)]
        e["cap_r1"] = [any(o - 3600 <= t <= o + LATE_SEC for t in cr.get(s, []))
                       for s, o in zip(e.symbol, e.onset_ep)]
    log("captured GEN3", int(evw.cap_gen3.sum()), "R1", int(evw.cap_r1.sum()))

    # ── 신호 표: 3개 시각 연결
    def gen3_signal_rows():
        rows = []
        for x in g3w.itertuples(index=False):
            if x.day < W0 or x.day >= W1:
                continue
            sb = int(x.signal_bar_epoch) if pd.notna(x.signal_bar_epoch) else None
            recv = bars.receipts(x.symbol, sb) if sb else None
            dec = int(x.decision_epoch) if pd.notna(x.decision_epoch) else None
            ff_ts, ff_px, ff_vol = bars.first_bar_after(x.symbol, dec) if dec else (None, None, None)
            rows.append(dict(arm="GEN3", symbol=x.symbol, day=x.day,
                             signal_ts=iso(sb) if sb else None, signal_epoch=sb,
                             received_at=iso(recv) if recv else None,
                             received_epoch=recv,
                             recv_lag_sec=(None if (recv is None or sb is None) else int(recv - (sb + 60))),
                             decision_ts=iso(dec), decision_epoch=dec,
                             first_fillable_ts=iso(ff_ts), first_fillable_epoch=ff_ts,
                             first_fillable_price=ff_px, first_fillable_volume=ff_vol,
                             ledger_entry_ts=iso(x.entry_ts_epoch), ledger_entry_px=float(x.entry_price),
                             entry_gap_pct=r(x.entry_gap_pct), pnl_pct=r(x.pnl_pct),
                             in_budget=bool(((g3a.symbol == x.symbol) & (g3a.entry_ts_epoch == x.entry_ts_epoch)).any())))
        return rows

    def r1_signal_rows():
        rows = []
        sel_idx = set(r1.index)
        for i, x in elig.iterrows():
            sb = int(x.ep)
            recv = bars.receipts(x.symbol, sb)
            dec = int(sb + 60 + (0 if pd.isna(x.arr_max60) else float(x.arr_max60)))
            rows.append(dict(arm="EARLY_CAPTURE_R1", symbol=x.symbol, day=x.day,
                             signal_ts=iso(sb), signal_epoch=sb,
                             received_at=iso(recv) if recv else None, received_epoch=recv,
                             recv_lag_sec=(None if recv is None else int(recv - (sb + 60))),
                             window_max_delay_sec=(None if pd.isna(x.arr_max60) else float(x.arr_max60)),
                             decision_ts=iso(dec), decision_epoch=dec,
                             first_fillable_ts=iso(x.entry_ep), first_fillable_epoch=int(x.entry_ep),
                             first_fillable_price=r(x.entry_px, 6),
                             first_fillable_volume=None,
                             entry_delay_min=r(x.delay_min, 2), pnl_pct=r(x.pnl),
                             rs15=r(x.rs15), turn_ratio=r(x.turn_ratio, 3), tv60=r(x.tv60, 0),
                             in_budget=bool(i in sel_idx)))
        return rows

    sig = gen3_signal_rows() + r1_signal_rows()
    # 신호 → 사건 선행시간
    on_by_sym = {}
    for s, o in zip(evw.symbol, evw.onset_ep):
        on_by_sym.setdefault(s, []).append(int(o))
    for v in on_by_sym.values():
        v.sort()
    for row in sig:
        t = row.get("first_fillable_epoch")
        row["lead_to_surge_min"] = None
        row["surge_hit"] = False
        if not t:
            continue
        for o in on_by_sym.get(row["symbol"], []):
            if o - 3600 <= t <= o + LATE_SEC:
                row["surge_hit"] = True
                if t <= o:
                    row["lead_to_surge_min"] = r((o - t) / 60.0, 1)
                break
    log("signals", len(sig), "GEN3", sum(1 for s in sig if s["arm"] == "GEN3"),
        "R1", sum(1 for s in sig if s["arm"] != "GEN3"))

    # ── 진입 가정 통일: GEN3도 '정보 도착 뒤 첫 봉 시가'로 진입했다면(장부 진입가 대신)
    FEE, SLIP = 0.0005, 0.0005
    eb = []
    for x in [y for y in sig if y["arm"] == "GEN3" and y.get("in_budget") and y.get("first_fillable_epoch")]:
        ex = bars.close_at(x["symbol"], int(x["first_fillable_epoch"]) + 7200)
        px = x.get("first_fillable_price")
        if not ex or not px:
            continue
        eb.append((ex * (1 - FEE) * (1 - SLIP)) / (px * (1 + FEE) * (1 + SLIP)) * 100 - 100)
    entry_basis = {}
    if eb:
        a = np.array(eb)
        entry_basis = {"note": "GEN3를 R1과 같은 체결 가정(판단 뒤 첫 봉 시가)으로 계산한 대조",
                       "n": int(len(a)), "mean_pct": r(a.mean()), "median_pct": r(np.median(a)),
                       "win_rate": r(100 * (a > 0).mean(), 1), "sum_pct": r(a.sum(), 3),
                       "pf": r(a[a > 0].sum() / -a[a <= 0].sum(), 3) if (a <= 0).any() else None,
                       "excl_top3": r(np.sort(a)[::-1][3:].mean()) if len(a) > 3 else None}

    # ── 사건마다 후보 목록
    idx = {}
    for s, t, i in zip(pool.symbol, pool.ep, pool.index):
        idx.setdefault(s, []).append((int(t), i))
    for v in idx.values():
        v.sort()
    elig_set = set(elig.index)

    def cands(sym, onset):
        v = idx.get(sym, [])
        ts = [x[0] for x in v]
        j = bisect.bisect_right(ts, onset) - 1
        out = []
        while j >= 0 and ts[j] >= onset - 3600:
            out.append(v[j][1])
            j -= 1
        return out

    sel_r1 = set(r1.index)
    sel_g3 = set(zip(g3a.symbol, g3a.entry_ts_epoch.astype("int64")))

    # GEN3 장부 신호(선택 여부 무관) 색인 — 종목별 (decision_epoch, entry_epoch, selected)
    g3sig = {}
    for x in g3w.itertuples(index=False):
        if x.day < W0 or x.day >= W1:
            continue
        g3sig.setdefault(x.symbol, []).append(
            (int(x.decision_epoch) if pd.notna(x.decision_epoch) else int(x.signal_bar_epoch),
             int(x.entry_ts_epoch), bool((x.symbol, int(x.entry_ts_epoch)) in sel_g3)))
    for v in g3sig.values():
        v.sort()

    # ── 4분해
    def decompose(arm):
        rows = []
        for e in evw.itertuples(index=False):
            if (arm == "GEN3" and e.cap_gen3) or (arm == "R1" and e.cap_r1):
                continue
            rec = dict(symbol=e.symbol, onset_ts=iso(e.onset_ep), onset_epoch=int(e.onset_ep),
                       day=e.day, arm=arm)
            if arm == "GEN3":
                sigs = [s for s in g3sig.get(e.symbol, [])
                        if e.onset_ep - 3600 <= s[0] <= e.onset_ep + 600]
                timely = [s for s in sigs if s[1] <= e.onset_ep + LATE_SEC]
                late = [s for s in sigs if s[1] > e.onset_ep + LATE_SEC]
                chosen = [s for s in sigs if s[2]]
                if not sigs:
                    cs = cands(e.symbol, e.onset_ep)
                    rec.update(cls="① 탐지 실패",
                               sub=("눌림 후보 자체 없음(상승 지속형)" if not cs
                                    else "완화 후보는 있었으나 GEN3 규칙 미발동"))
                elif chosen:
                    rec.update(cls="② 수신 지연", sub="예산 안에서 선택됐으나 진입이 급등 후")
                elif timely:
                    rec.update(cls="③ 발송 지연", sub="적시 신호였으나 예산·쿨다운에서 제외")
                elif late:
                    rec.update(cls="② 수신 지연", sub="신호·진입이 급등 후(예산 밖)")
                else:
                    rec.update(cls="① 탐지 실패", sub="신호 시각 범위 밖")
            else:
                cs = cands(e.symbol, e.onset_ep)
                el = [i for i in cs if i in elig_set]
                rec["n_cand"] = len(cs)
                rec["n_elig"] = len(el)
                if el:
                    chosen = [i for i in el if i in sel_r1]
                    if chosen:
                        late = [i for i in chosen
                                if int(pool.at[i, "entry_ep"]) > e.onset_ep + LATE_SEC]
                        if late and len(late) == len(chosen):
                            rec.update(cls="② 수신 지연", sub="선택됐으나 판단·진입이 급등 후")
                        else:
                            rec.update(cls="③ 발송 지연", sub="적시 후보·미포착(검증 불일치)")
                    else:
                        rr = sorted({sel_reason.get(i, "미선택") for i in el})
                        rec.update(cls="③ 발송 지연", sub="·".join(rr))
                elif cs:
                    # onset 에 가장 가까운 후보 1건의 미충족 조건을 적는다(여러 건 합치지 않음)
                    x0 = pool.loc[cs[0]]
                    tags = []
                    if not (x0.rs15 <= -0.5):
                        tags.append("rs15>-0.5")
                    if not (x0.turn_ratio >= 0.8):
                        tags.append("turn_ratio<0.8")
                    if not (x0.tv60 >= 3e8):
                        tags.append("tv60<3억")
                    rec.update(cls="① 탐지 실패", sub="자격 미충족", fail_tags=tags or ["기타"])
                else:
                    rec.update(cls="① 탐지 실패", sub="후보 조건 미충족")
            rows.append(rec)
        return rows

    dec_g3, dec_r1 = decompose("GEN3"), decompose("R1")

    # ── pool 미포함 사건의 재계산(p90_build 조건 그대로) — ①과 ④를 가른다
    need = [(x["symbol"], x["day"]) for x in dec_r1 if x["sub"] == "후보 조건 미충족"]
    need = sorted(set(need))
    log("recheck pairs", len(need))
    rc = recheck.candidates_for(bars.con, need) if need else pd.DataFrame()
    rc_idx = {}
    if len(rc):
        for s, t in zip(rc.symbol, rc.ep):
            rc_idx.setdefault(s, []).append(int(t))
        for v in rc_idx.values():
            v.sort()
    fix = {"①": 0, "②": 0, "④": 0, "pool_drop": 0}
    for x in dec_r1:
        if x["sub"] != "후보 조건 미충족":
            continue
        v = rc_idx.get(x["symbol"], [])
        j = bisect.bisect_right(v, x["onset_epoch"]) - 1
        cs = []
        while j >= 0 and v[j] >= x["onset_epoch"] - 3600:
            cs.append(v[j])
            j -= 1
        x["recheck_cand"] = len(cs)
        if not cs:
            continue
        sub = rc[(rc.symbol == x["symbol"]) & (rc.ep.isin(cs))]
        ent = [int(t) for t in sub.entry_ep if t >= 0]
        nofill = [1 for t, px in zip(sub.entry_ep, sub.entry_px) if t < 0 or px is None or
                  (isinstance(px, float) and np.isnan(px))]
        if not ent:
            x.update(cls="④ 체결 불가", sub="조건 충족했으나 진입 가능 봉 없음"); fix["④"] += 1
        else:
            early = [t for t in ent if t <= x["onset_epoch"] + LATE_SEC]
            if early:
                x.update(cls="③ 발송 지연", sub="풀 탈락(청산 봉 공백) — 진입은 가능했다"); fix["pool_drop"] += 1
            else:
                x.update(cls="② 수신 지연", sub="조건 충족·진입이 급등 후(도착 지연)"); fix["②"] += 1
    log("recheck fixes", fix)

    # ── 집계
    def tally(rows):
        out = {}
        for x in rows:
            out.setdefault(x["cls"], {"n": 0, "sub": {}, "tags": {}})
            out[x["cls"]]["n"] += 1
            out[x["cls"]]["sub"][x.get("sub")] = out[x["cls"]]["sub"].get(x.get("sub"), 0) + 1
            for tg in (x.get("fail_tags") or []):
                out[x["cls"]]["tags"][tg] = out[x["cls"]]["tags"].get(tg, 0) + 1
        return out

    res = {
        "meta": {
            "generated_at": iso(datetime.now(KST).timestamp()),
            "window": {"start": W0, "end_exclusive": W1, "events_in_window": int(len(evw)),
                       "events_all_period": int(len(ev))},
            "same_conditions": {"budget_per_day": BUDGET, "cooldown_min": COOLDOWN, "hold_min": 120,
                                "cost_roundtrip_pct": 0.1999,
                                "entry": "first_fillable(정보 도착 뒤 첫 봉 시가)",
                                "ranking": "FIFO(신호 시각 순)",
                                "capture_rule": "같은 종목 진입이 급등 onset-60분 ~ +5분"},
            "r1_rule": {"pool": "pos≤0.40 · ret60≤-0.5% · tv60≥1천만원 · 가격≥10원 · 첫 60분 제외 · 30분 쿨다운",
                        "eligibility": "rs15≤-0.5 · turn_ratio≥0.8 · tv60≥3억",
                        "source": "research/.p88_track_b/shadow_prereg_UP_EARLY_CAPTURE_R1.json"},
            "timestamp_definition": {
                "received_at": "신호봉이 수집기에 도착한 시각(bar_receipts) — GEN3 는 장부 기록",
                "decision_ts": "판단 시점(61봉 창 최대 도착 뒤 / GEN3 decision_epoch)",
                "first_fillable": "판단 뒤 처음 열린 1분봉 시각·시가"},
            "late_threshold_sec": LATE_SEC,
        },
        "arms": {
            "GEN3": {"n": int(len(g3a[g3a.day >= W0])), "stats": stats(g3a[g3a.day >= W0]["pnl"]),
                     "capture": capture(g3a[g3a.day >= W0], evw, key="cap_ep"),
                     "entries_per_day": {d: int(v) for d, v in g3a[g3a.day >= W0].day.value_counts().sort_index().items()}},
            "EARLY_CAPTURE_R1": {"n": int(len(r1[r1.day >= W0])), "stats": stats(r1[r1.day >= W0]["pnl"]),
                                 "capture": capture(r1[r1.day >= W0], evw, key="cap_ep"),
                                 "entries_per_day": {d: int(v) for d, v in r1[r1.day >= W0].day.value_counts().sort_index().items()}},
        },
        "missed": {"GEN3": {"n": int((~evw.cap_gen3).sum()), "ladder": tally(dec_g3)},
                   "EARLY_CAPTURE_R1": {"n": int((~evw.cap_r1).sum()), "ladder": tally(dec_r1)}},
        "ladder_rows": dec_g3 + dec_r1,
        "signals": sig,
    }
    # ── '하루' 기준 민감도 — 진입일(정본) vs 결산일(p89 원본) vs 신호일
    day_sens = {}
    for basis, col in (("진입일(정본)", "day"), ("결산일(p89 원본)", "day_settle")):
        x = g3w[g3w[col].notna()].copy()
        x["day"] = x[col]
        a = take_daily(x.rename(columns={"pnl_pct": "pnl"}), rank_col="decision_epoch", ascending=True)
        aw = a[a.day >= W0]
        st = stats(aw["pnl"]); cp = capture(aw, evw, key="cap_ep")
        day_sens.setdefault("GEN3", {})[basis] = {"n": int(len(aw)), "mean_pct": st.get("mean_pct"),
                                                  "pf": st.get("pf"), "ci95": st.get("ci95"),
                                                  "captured": cp["captured"],
                                                  "capture_per_100_entries": cp["capture_per_100_entries"],
                                                  "lead_median_min": cp["lead_median_min"]}
    for basis, col in (("진입일(정본)", "day_entry"), ("신호일(사전등록 계산)", "day_signal")):
        x = elig.copy(); x["day"] = x[col]
        x['cap_ep'] = x['entry_ep']
        a = take_daily(x, "ep", ascending=True)
        aw = a[a.day >= W0]
        st = stats(aw["pnl"]); cp = capture(aw, evw, key="cap_ep")
        day_sens.setdefault("EARLY_CAPTURE_R1", {})[basis] = {"n": int(len(aw)), "mean_pct": st.get("mean_pct"),
                                                             "pf": st.get("pf"), "ci95": st.get("ci95"),
                                                             "captured": cp["captured"],
                                                             "capture_per_100_entries": cp["capture_per_100_entries"],
                                                             "lead_median_min": cp["lead_median_min"]}
    res_day = day_sens

    # ── 예산 민감도: 예산이 몇 건을 자르는가(20 → 40 → 무제한). 쿨다운·비용·보유는 동일.
    sens = {}
    for b in (20, 40, 10 ** 9):
        lab = ("%d건/일" % b) if b < 10 ** 9 else "무제한(쿨다운만)"
        t3 = take_daily(g3w.rename(columns={"pnl_pct": "pnl"}), rank_col="decision_epoch",
                        ascending=True, budget=b)
        r3 = take_daily(elig_b, "ep", ascending=True, budget=b)
        for nm, tt in (("GEN3", t3), ("EARLY_CAPTURE_R1", r3)):
            tw = tt[tt.day >= W0]
            st = stats(tw["pnl"])
            cp = capture(tw, evw, key="cap_ep")
            sens.setdefault(nm, {})[lab] = {
                "n": int(len(tw)), "mean_pct": st.get("mean_pct"), "pf": st.get("pf"),
                "sum_pct": st.get("sum_pct"),
                "captured": cp["captured"], "capture_per_100_entries": cp["capture_per_100_entries"],
                "lead_median_min": cp["lead_median_min"], "lead_n": cp["lead_n"]}
    res["budget_sensitivity"] = sens
    res["day_basis_sensitivity"] = res_day
    res["entry_basis_sensitivity"] = entry_basis

    # 팔별 같은 사건 대조(교차표)
    xt = pd.crosstab(evw.cap_gen3.map({True: "GEN3 포착", False: "GEN3 미포착"}),
                     evw.cap_r1.map({True: "R1 포착", False: "R1 미포착"}))
    res["cross_table"] = {str(k): {str(k2): int(v) for k2, v in row.items()} for k, row in xt.to_dict("index").items()}

    # 포착/비포착 진입의 손익 분해(예산으로 실제 진입한 표본 · 창 안)
    cvt = {}
    for nm, tt in (("GEN3", g3a[g3a.day >= W0]), ("EARLY_CAPTURE_R1", r1[r1.day >= W0])):
        hit_syms = set()
        for s_, o_ in zip(evw.symbol, evw.onset_ep):
            hit_syms.add((s_, int(o_)))
        rows_ = []
        for x in tt.itertuples(index=False):
            t = int(x.cap_ep)
            hit = any(o_ - 3600 <= t <= o_ + LATE_SEC for s_, o_ in hit_syms if s_ == x.symbol)
            rows_.append((hit, float(x.pnl)))
        for flag in (True, False):
            xs = [p for h, p in rows_ if h == flag]
            cvt.setdefault(nm, {})["포착" if flag else "비포착"] = {
                "n": len(xs), "mean_pct": r(sum(xs) / len(xs)) if xs else None,
                "sum_pct": r(sum(xs), 3) if xs else None,
                "win_rate": r(100.0 * sum(1 for p in xs if p > 0) / len(xs), 1) if xs else None}
    res["captured_vs_not"] = cvt
    json.dump(res, open(os.path.join(OUT, "detail.json"), "w"), ensure_ascii=False, indent=1, default=str)
    pd.DataFrame(sig).to_csv(os.path.join(OUT, "detail_signals.csv"), index=False, encoding="utf-8-sig")
    pd.DataFrame(dec_g3 + dec_r1).to_csv(os.path.join(OUT, "detail_missed.csv"), index=False, encoding="utf-8-sig")
    print(json.dumps({"arms": res["arms"], "missed": res["missed"], "cross": res["cross_table"]},
                     ensure_ascii=False, indent=1, default=str)[:4000])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
