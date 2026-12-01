#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""④ 실제 GEN3 원장 전수에 '깊은 할인' 필터 적용 + R2 교차 (읽기 전용).

- 분모: GEN3 원장에서 청산된 실제 신호 전부(중복 id 제거).
- 필터: 신호 시점 직전 1,440분 고점 대비 현재가 할인폭(그 시점 이하 봉만 사용, 미래정보 0).
- R2: p100 장세게이트 R2 shadow 의 retro 관측(판단 시점 BTC 60분 수익률 ≥ 0 → 차단) 플래그.
"""
from __future__ import annotations

import json
import os
import sqlite3
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import audit_common as A  # noqa: E402

WS = "<WORKSPACE>"
DB = os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state", "upbit_1m.db")
GEN3 = os.path.join(WS, "scheduled-actions", "📊-업비트-전진검증-채점", "state", "forward_trades_gen3.json")
ARCH = os.path.join(WS, "scheduled-actions", "📊-업비트-전진검증-채점", "state", "forward_trades_closed_archive.jsonl")
R2 = os.path.join(WS, "scheduled-actions", "🔬-p100-장세게이트-r2-shadow", "state", "retro_seed.json")
R2F = os.path.join(WS, "scheduled-actions", "🔬-p100-장세게이트-r2-shadow", "state", "p100_reg_gate_r2_shadow.json")

con = sqlite3.connect("file:" + DB + "?mode=ro", uri=True)


def utc_str(epoch):
    import datetime as dt
    return dt.datetime.utcfromtimestamp(epoch).strftime("%Y-%m-%dT%H:%M:%S")


def window_feats(market, ref_epoch, minutes=1440):
    lo = utc_str(ref_epoch - (minutes - 1) * 60)
    hi = utc_str(ref_epoch)
    rows = con.execute(
        "select ts_utc,high,low,close from candles_1m where market=? and ts_utc>=? and ts_utc<=? order by ts_utc",
        (market, lo, hi)).fetchall()
    if not rows:
        return None
    hi_px = max(r[1] for r in rows)
    lo_px = min(r[2] for r in rows)
    last_close = rows[-1][3]
    return dict(bars=len(rows), hi24=hi_px, lo24=lo_px, last_close=last_close,
                span_min=(len(rows)), market=market)


def forward_window(market, entry_epoch, entry_price, minutes=1440):
    """진입 이후 minutes 분봉 종가로 24h 보유 반사실 수익·MFE/MAE(원장 신호에 P101 청산규칙 적용)."""
    if not entry_epoch or not entry_price:
        return {}
    lo = utc_str(entry_epoch)
    hi = utc_str(entry_epoch + minutes * 60)
    rows = con.execute(
        "select ts_utc,high,low,close from candles_1m where market=? and ts_utc>=? and ts_utc<=? order by ts_utc",
        (market, lo, hi)).fetchall()
    if len(rows) < 300:
        return dict(ret1440=None, bars_fwd=len(rows))
    hi_px = max(r[1] for r in rows)
    lo_px = min(r[2] for r in rows)
    ex = rows[-1][3]
    span = None
    try:
        import datetime as dt
        span = (dt.datetime.strptime(rows[-1][0], "%Y-%m-%dT%H:%M:%S")
                - dt.datetime.strptime(rows[0][0], "%Y-%m-%dT%H:%M:%S")).total_seconds() / 60.0
    except Exception:
        span = None
    ok = span is not None and span >= 1380
    return dict(ret1440=((ex / entry_price - 1.0) * 100.0 - 0.1999) if ok else None,
                mfe=((hi_px / entry_price - 1.0) * 100.0 - 0.1999) if ok else None,
                mae=((lo_px / entry_price - 1.0) * 100.0 - 0.1999) if ok else None,
                bars_fwd=len(rows), span_fwd_min=span)


# ── 원장 전수
led = json.load(open(GEN3))
rows = {}
for t in led["closed"]:
    if t.get("pnl_pct") is None:
        continue
    rows[t["id"]] = dict(id=t["id"], symbol=t["symbol"], pnl=float(t["pnl_pct"]),
                         exit_reason=t.get("exit_reason"), status=t.get("status"),
                         signal_epoch=t.get("signal_bar_epoch"), decision_epoch=t.get("decision_epoch"),
                         entry_epoch=t.get("entry_ts_epoch"), entry_price=t.get("entry_price"),
                         signal_close=t.get("signal_bar_close"), recv_lag=t.get("recv_lag_sec"),
                         source="closed_json")
for ln in open(ARCH):
    ln = ln.strip()
    if not ln:
        continue
    a = json.loads(ln)
    if a.get("pnl_pct") is None or a["id"] in rows:
        continue
    rows[a["id"]] = dict(id=a["id"], symbol=a["symbol"], pnl=float(a["pnl_pct"]),
                         exit_reason=a.get("exit_reason"), status=a.get("status"),
                         signal_epoch=None, decision_epoch=a.get("signal_confirmed_epoch"),
                         entry_epoch=a.get("entry_ts_epoch"), entry_price=a.get("entry_price"),
                         signal_close=None, recv_lag=None, source="archive")

r2 = {o["id"]: o for o in json.load(open(R2))["obs"]}
r2f = {o["id"]: o for o in json.load(open(R2F))["obs"]}
r2.update(r2f)   # 전진 관측(있으면) 우선
try:
    r2.update({o["id"]: o for o in json.load(open(R2F))["obs"]})
except Exception:
    pass
print("GEN3 청산 고유 건:", len(rows), "| R2 retro 관측:", len(r2))

recs = []
skip_nodb = 0
missing = []
for k, v in rows.items():
    ref = v["signal_epoch"] or v["decision_epoch"] or (v["entry_epoch"] - 300 if v["entry_epoch"] else None)
    if ref is None:
        skip_nodb += 1
        missing.append(v)
        continue
    w = window_feats(v["symbol"], int(ref))
    if w is None or w["bars"] < 600:
        skip_nodb += 1
        v["cov"] = None if w is None else w["bars"]
        missing.append(v)
        continue
    px = v["signal_close"] or w["last_close"]
    v["dist24"] = (px / w["hi24"] - 1.0) * 100.0
    v["dist_entry"] = (v["entry_price"] / w["hi24"] - 1.0) * 100.0 if v["entry_price"] else None
    v["bars24"] = w["bars"]
    v["hi24"] = w["hi24"]
    v["r2_block"] = r2.get(k, {}).get("regime_block_r2_at_decision",
                                      r2.get(k, {}).get("regime_block_r2"))
    # 24h 보유 반사실(원장 정책과 무관하게, P101 청산 정책을 실제 신호에 적용)
    fr = forward_window(v["symbol"], int(v["entry_epoch"]), v["entry_price"])
    v.update(fr)
    recs.append(v)

print("24h 고점 계산 가능:", len(recs), "| 데이터 부족·미커버:", skip_nodb)
mn = np.array([m["pnl"] for m in missing], float)
if len(mn):
    print("  제외군 통계: n=%d 평균 %.2f%% 승률 %.1f%% 큰손실(≤-3) %d건 합 %.1f%% 큰수익(≥+5) %d건 +%.1f%%" % (
        len(mn), mn.mean(), (mn > 0).mean() * 100, int((mn <= -3).sum()), mn[mn <= -3].sum(),
        int((mn >= 5).sum()), mn[mn >= 5].sum()))
pn = np.array([r["pnl"] for r in recs], float)
dist = np.array([r["dist24"] for r in recs], float)
print("전수 평균 %.3f%%  승률 %.1f%%  합 %.1f%%" % (pn.mean(), (pn > 0).mean() * 100, pn.sum()))
print("dist24 분포 p10/50/90: %.1f / %.1f / %.1f" % tuple(np.percentile(dist, [10, 50, 90])))


def stats(mask, label, arr=None):
    x = (pn if arr is None else arr)[mask]
    x = x[np.isfinite(x)]
    if len(x) == 0:
        return dict(label=label, n=0)
    return dict(label=label, n=int(len(x)), mean=float(x.mean()), median=float(np.median(x)),
                win=float((x > 0).mean()), sum=float(x.sum()),
                big_loss_n=int((x <= -3).sum()), big_loss_sum=float(x[x <= -3].sum()),
                loss_n=int((x < 0).sum()), loss_sum=float(x[x < 0].sum()),
                big_win_n=int((x >= 5).sum()), big_win_sum=float(x[x >= 5].sum()),
                win_sum=float(x[x > 0].sum()),
                pf=float(x[x > 0].sum() / max(-x[x < 0].sum(), 1e-9)),
                worst=float(x.min()), best=float(x.max()))


R = {"generated_kst": "2026-11-28", "part": "4_gen3_filter", "n_ledger": len(rows), "n_eval": len(recs),
     "n_no_data": int(skip_nodb), "filters": {}, "r2": {}}
print("\n" + "=" * 90)
print("실제 GEN3 원장 전수 — 깊은 할인 필터 전/후")
for thr in (None, -5, -10, -15, -20):
    mask = np.ones(len(recs), bool) if thr is None else (dist <= thr)
    s = stats(mask, f"dist<={'전체' if thr is None else thr}")
    R["filters"][str(thr)] = s
    print(f"  {s['label']:>12} n={s['n']:5d} 평균 {s['mean']:6.2f}% 승률 {s['win']*100:5.1f}% 합 {s['sum']:8.1f}% | "
          f"큰손실(≤-3) {s['big_loss_n']:4d}건 {s['big_loss_sum']:8.1f}% | 큰수익(≥+5) {s['big_win_n']:4d}건 +{s['big_win_sum']:7.1f}% | PF {s['pf']:.2f}")

# 필터로 잘린 쪽(차집합)
for thr in (-5, -10):
    cut = dist > thr
    s = stats(cut, f"제외(dist>{thr})")
    R["filters"][f"excluded_{thr}"] = s
    print(f"  {s['label']:>12} n={s['n']:5d} 평균 {s['mean']:6.2f}% | 큰손실 {s['big_loss_n']}건 {s['big_loss_sum']:.1f}% | "
          f"큰수익 {s['big_win_n']}건 +{s['big_win_sum']:.1f}%")

# 24h 보유 반사실(P101 청산 정책을 실제 GEN3 신호에 적용)
r1440 = np.array([r.get("ret1440") if r.get("ret1440") is not None else np.nan for r in recs], float)
has1440 = np.isfinite(r1440)
print("\n" + "=" * 90)
print(f"실제 GEN3 신호 · 24h 보유 반사실 (n={int(has1440.sum())}) — P101 청산정책 적용")
for thr in (None, -5, -10, -15, -20):
    mask = has1440 if thr is None else (has1440 & (dist <= thr))
    s = stats(mask, f"dist<={'전체' if thr is None else thr}", r1440)
    R["filters"][f"h1440_{thr}"] = s
    print(f"  {s['label']:>12} n={s['n']:5d} 평균 {s['mean']:6.2f}% 승률 {s['win']*100:5.1f}% 합 {s['sum']:8.1f}% | "
          f"큰손실(≤-3) {s['big_loss_n']:4d}건 {s['big_loss_sum']:8.1f}% | 큰수익(≥+5) {s['big_win_n']:4d}건 +{s['big_win_sum']:7.1f}% | PF {s['pf']:.2f}")
for thr in (-5, -10):
    s = stats(has1440 & (dist > thr), f"제외(dist>{thr})", r1440)
    R["filters"][f"h1440_excluded_{thr}"] = s
    print(f"  {s['label']:>12} n={s['n']:5d} 평균 {s['mean']:6.2f}% | 큰손실 {s['big_loss_n']}건 {s['big_loss_sum']:.1f}% | 큰수익 {s['big_win_n']}건 +{s['big_win_sum']:.1f}%")

print("\n" + "=" * 90)
print("R2 차단 교차")
r2v = np.array([r["r2_block"] if r["r2_block"] is not None else np.nan for r in recs], dtype=float)
have = np.isfinite(r2v)
print("R2 플래그 보유", int(have.sum()), "차단", int(np.nansum(r2v == 1)))
for name, m in (("R2 차단", (r2v == 1)), ("R2 통과", (r2v == 0))):
    s = stats(m, name)
    R["r2"][name] = s
    print(f"  {name:8s} n={s['n']:5d} 평균 {s['mean']:6.2f}% 합 {s['sum']:8.1f}% 큰수익 {s['big_win_n']}건 +{s['big_win_sum']:.1f}%")
# R2 차단 ∧ 깊은할인 통과
for thr in (-10,):
    s2 = stats((r2v == 1) & (dist <= thr), f"R2차단&dist<={thr}")
    R["r2"][f"blocked_and_deep_{thr}"] = s2
    print(f"  {s2['label']} n={s2['n']} 평균 {s2['mean']:.2f}% 합 {s2['sum']:.1f}%")

# 큰 수익 상위 10건 상세
print("\n" + "=" * 90)
print("상위 수익 10건")
order = np.argsort(-pn)[:10]
top = []
for i in order:
    r = recs[i]
    top.append(dict(id=r["id"], symbol=r["symbol"], pnl=round(r["pnl"], 2), dist24=round(r["dist24"], 2),
                    r2_block=r["r2_block"], exit=r["exit_reason"], bars=r["bars24"]))
    print(f"  {r['id']} {r['symbol']:14s} {r['pnl']:8.2f}%  dist24 {r['dist24']:7.2f}%  R2차단 {str(r['r2_block']):5s}  {r['exit_reason']}")
R["top10"] = top

# 평가/제외 표본의 날짜 분포(커버리지 편향 점검)
import datetime as _dt

def dstr(ep):
    return (_dt.datetime.utcfromtimestamp(ep) + _dt.timedelta(hours=9)).strftime("%m-%d") if ep else "?"
R["coverage_by_day"] = {}
cov = {}
for r in recs:
    cov.setdefault(dstr(r["entry_epoch"]), [0, 0])[0] += 1
for m in missing:
    cov.setdefault(dstr(m["entry_epoch"]), [0, 0])[1] += 1
for k in sorted(cov):
    R["coverage_by_day"][k] = dict(evaluated=cov[k][0], excluded=cov[k][1])
print("\n평가/제외 날짜 분포(평가,제외):", {k: tuple(v.values()) for k, v in R["coverage_by_day"].items()})

# 01713 상세
t = led["closed"]
t713 = next(x for x in t if x["id"] == "UPBIT_GEN3-01713")
o713 = r2.get("UPBIT_GEN3-01713", {})
row713 = next((r for r in recs if r["id"] == "UPBIT_GEN3-01713"), None)
bars = con.execute("select ts_kst,open,high,low,close,volume from candles_1m where market='KRW-USDS' and ts_kst>='2026-11-28T10:30:00' and ts_kst<='2026-11-28T11:55:00' order by ts_kst").fetchall()
rec_receipts = con.execute("select bar_ts,received_at from bar_receipts where market='KRW-USDS' and bar_ts between 1795829700 and 1795830400 order by bar_ts").fetchall()
tp = t713["tp_price"]
first_touch = next((b for b in bars if b[2] >= tp), None)
pre_sig = [b for b in bars if b[0] < "2026-11-28T10:38:00"]
entry_bar = next((b for b in bars if b[0] == "2026-11-28T10:44:00"), None)
R["trade_01713"] = dict(
    ledger=t713, r2_obs=o713, dist24=row713["dist24"] if row713 else None,
    hi24=row713.get("hi24") if row713 else None, bars24=row713.get("bars24") if row713 else None,
    dist_entry=row713.get("dist_entry") if row713 else None,
    tp_price=tp, first_touch_ts=first_touch[0] if first_touch else None,
    first_touch_bar=first_touch, entry_bar=entry_bar,
    receipts=rec_receipts,
    bars_around=[list(b) for b in bars],
)
print("\n" + "=" * 90)
print("UPBIT_GEN3-01713 상세")
print("  신호봉", t713["signal_bar_ts"], "종가", t713["signal_bar_close"], "| api_recv", t713["api_recv_ts"],
      "| recv_lag", t713["recv_lag_sec"], "초")
print("  진입", t713["entry_ts"], t713["entry_price"], "| entry_after_decision", t713["entry_after_decision_sec"], "초")
print("  TP", tp, "| 청산", t713["exit_ts"], t713["exit_price"], t713["exit_reason"], "| pnl", t713["pnl_pct"])
print("  MFE", t713["mfe_pct"], "MAE", t713["mae_pct"], "| hold", t713["hold_sec"], "초")
print("  dist24(신호봉 종가/24h고점-1)", round(row713["dist24"], 2) if row713 else None,
      "| 24h 고점", row713.get("hi24") if row713 else None, "| 창 봉수", row713.get("bars24") if row713 else None)
print("  TP 첫 터치 봉:", first_touch[0] if first_touch else None, first_touch[2] if first_touch else None)
print("  R2 at decision:", o713.get("regime_block_r2_at_decision"), "btc_ret_60m",
      o713.get("regime_at_decision", {}).get("btc_ret_60m"))
print("  신호봉 수신 지연 영수증:", rec_receipts[:6])

json.dump(R, open(os.path.join(A.HERE, "out_part4.json"), "w"), ensure_ascii=False, indent=1, default=str)
print("\nwrote out_part4.json")
