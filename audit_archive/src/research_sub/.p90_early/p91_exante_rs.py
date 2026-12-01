#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""#19114 1항 — '대장주>시장'의 사후 분류를 버리고, **판단 시점 전에 실제 수신된 분봉**만으로 상대강도를 재정의.

정의(고정, 인과)
  판단 시점 T = 신호봉 종가(= signal_bar_epoch + 60). GEN3 는 이 순간 결정하고 다음 봉 시가에 진입한다.
  정보 시각 u = T − 180초(= 신호봉 2분 전). u 시점 값은 'u+180초까지 수신된 봉'만으로 계산하므로
  어떤 봉도 T 이후 정보를 쓰지 않는다(가장 늦은 봉 u 는 u+60 에 마감, u+180 수신 → T = u+180).
    · ret60(sym,u) = close(u)/close(u−60)−1  (두 봉 모두 수신 확인된 경우만)
    · 시장     = 같은 규칙을 통과한 전 종목 ret60 의 동일가중 평균
    · 대장주   = u 시점 60분 거래대금 1위 종목(수신 확인분만), 그 종목의 ret60 − 시장
    · rs_sym   = 그 종목 ret60 − 시장
  보유기간(미래) 수익률은 **어디에도 쓰지 않는다**.

비교(같은 후보·같은 비용·같은 예산 20건/일·30분 쿨다운, GEN3 원장 1,318건 모집단)
  G0 갭≤0.2 단독 · G1 갭≤0.2 & rs_sym≥0 · G2 갭≤0.2 & rs_sym<0 · G3 갭≤0.2 & 대장주>시장
  G4 갭≤0.2 & 대장주≤시장 · G5 갭≤0.2 & rs_sym≥+0.5
산출: research/.p90_early/exante_rs.json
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
KST = timezone(timedelta(hours=9))
LOOKBACK = 600          # 정보 시각 u = T − 600초(10분 전) — 수신이 10분 늦어도 T 이전에 알 수 있다
MAX_STALE = 900         # u 이전 확인된 봉을 최대 15분까지 거슬러 쓴다(그 이상은 결측)
WIN = 60                # 60분 수익률
DEV_END = "2026-11-24"

sys.path.insert(0, OUT)
import p90_sim as S  # noqa: E402


def log(*a):
    print(*a, flush=True)


def main():
    td = pd.read_pickle(os.path.join(P89, "trades.pkl"))
    g3 = td[td.book == "GEN3"].copy()
    g3 = g3[g3["day_kst"].notna()].reset_index(drop=True)
    log("GEN3 rows", len(g3))

    con = sqlite3.connect("file:%s?mode=ro" % UP_DB, uri=True, timeout=120)
    con.execute("pragma busy_timeout=120000")
    t0 = int(datetime(2026, 11, 18, tzinfo=KST).timestamp())
    bars = pd.read_sql_query(
        "select market, ts_utc, close, volume from candles_1m where ts_utc >= ?", con,
        params=[datetime.fromtimestamp(t0 - 7200, KST).astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")])
    rec = pd.read_sql_query("select market, bar_ts, received_at from bar_receipts where bar_ts >= ?",
                            con, params=[t0 - 7200])
    con.close()
    bars["ep"] = (pd.to_datetime(bars["ts_utc"], utc=True).dt.tz_localize(None)
                  .astype("datetime64[s]").astype("int64"))
    bars = bars.sort_values(["market", "ep"])
    log("bars", len(bars), "receipts", len(rec))

    # 종목별 (ep, close, volume, recv)
    recv = {(m, int(t)): int(r) for m, t, r in zip(rec["market"], rec["bar_ts"], rec["received_at"])}
    series = {}
    for m, g in bars.groupby("market", sort=False):
        ep = g["ep"].to_numpy()
        cl = g["close"].to_numpy(dtype="float64")
        vo = g["volume"].to_numpy(dtype="float64")
        rv = np.array([recv.get((m, int(t)), -1) for t in ep], dtype="int64")
        series[m] = (ep, cl, vo, rv)
    syms = sorted(series)

    def val_at(m, u, T):
        """u 이하에서 'T 이전에 수신된' 가장 최근 봉(최대 MAX_STALE 분까지 거슬러) — 없으면 None."""
        ep, cl, vo, rv = series[m]
        i = int(np.searchsorted(ep, u, side="right")) - 1
        while i >= 0 and ep[i] >= u - MAX_STALE:
            if rv[i] >= 0 and rv[i] <= T:
                return float(cl[i]), i
            i -= 1
        return None

    def ret60_and_tv(m, u, T):
        a = val_at(m, u, T)
        b = val_at(m, u - WIN * 60, T)
        if not a or not b or b[0] <= 0:
            return None, None
        ep, cl, vo, rv = series[m]
        i, j = a[1], b[1]
        seg_v = vo[j + 1:i + 1]
        seg_r = rv[j + 1:i + 1]
        seg_ep = ep[j + 1:i + 1]
        ok = (seg_r >= 0) & (seg_r <= T)
        tv = float(np.nansum(np.where(ok, cl[j + 1:i + 1] * seg_v, np.nan)))
        return (a[0] / b[0] - 1.0) * 100.0, tv

    feats = []
    for row in g3.itertuples(index=False):
        t = int(row.signal_bar_epoch)
        T = t + 60
        u = T - LOOKBACK
        u = (u // 60) * 60
        rets, tvs = {}, {}
        for m in syms:
            r, tv = ret60_and_tv(m, u, T)
            if r is not None:
                rets[m] = r
                tvs[m] = tv
        if len(rets) < 5:
            feats.append({"id": row.id, "n_syms": len(rets)})
            continue
        mkt = float(np.mean(list(rets.values())))
        lead_m = max(tvs, key=lambda k: tvs[k] if tvs[k] is not None else -1) if tvs else None
        rs = (rets[row.symbol] - mkt) if row.symbol in rets else None
        rs_lead = (rets[lead_m] - mkt) if (lead_m in rets) else None
        feats.append({"id": row.id, "u": u, "T": T, "n_syms": len(rets),
                      "mkt_ret60": mkt, "sym_ret60": rets.get(row.symbol),
                      "rs_sym": rs, "leader": lead_m, "rs_leader": rs_lead,
                      "leader_is_self": (lead_m == row.symbol)})
    F = pd.DataFrame(feats)
    log("features", len(F), "rs coverage", F.rs_sym.notna().sum(), "leader coverage", F.rs_leader.notna().sum())

    d = g3.merge(F, on="id", how="left")
    d["gap"] = pd.to_numeric(d["entry_gap_pct"], errors="coerce")
    d["pnl"] = pd.to_numeric(d["pnl_pct"], errors="coerce")
    d["cap_ep"] = d["entry_ts_epoch"].astype("int64")
    d["day"] = d["day_kst"]
    d = d.dropna(subset=["pnl"])
    d = d.sort_values(["day", "decision_epoch"]).reset_index(drop=True)

    arms = {
        "G0_gap_le_0.2": (d.gap <= 0.2),
        "G1_gap_le_0.2_&_rs_sym>=0": (d.gap <= 0.2) & (d.rs_sym >= 0),
        "G2_gap_le_0.2_&_rs_sym<0": (d.gap <= 0.2) & (d.rs_sym < 0),
        "G3_gap_le_0.2_&_leader>mkt": (d.gap <= 0.2) & (d.rs_leader > 0),
        "G4_gap_le_0.2_&_leader<=mkt": (d.gap <= 0.2) & (d.rs_leader <= 0),
        "G5_gap_le_0.2_&_rs_sym>=+0.5": (d.gap <= 0.2) & (d.rs_sym >= 0.5),
        "G6_rs_sym>=0_only(no gap)": (d.rs_sym >= 0),
    }
    out = {"meta": {"window": "2026-11-18~26", "dev": "11-18~23", "test": "11-24~26",
                    "budget": 20, "cooldown_min": 30, "cost_pct": 0.1999,
                    "info_time": "u = 신호봉 종가 − 600초(10분)", "lookback_sec": LOOKBACK, "max_stale_sec": MAX_STALE,
                    "definition": "rs_sym = 종목 60분 수익률(u) − 전종목 동일가중 60분 수익률(u); 대장주 = u 시점 60분 거래대금 1위",
                    "receipt_rule": "u 이하에서 판단 시점 T=신호봉종가+60 이전에 수신된 봉만 사용(최대 15분 거슬러 올라감) — 미래 정보 0",
                    "rows": int(len(d)), "rs_covered": int(d.rs_sym.notna().sum()),
                    "syms_per_min_median": int(F.n_syms.median()) if len(F) else None,
                    "leader_is_self_pct": (round(100 * float(F.leader_is_self.mean()), 1) if len(F) else None)},
           "arms": {}}
    for name, msk in arms.items():
        sub = d[msk.fillna(False)]
        if not len(sub):
            out["arms"][name] = {"n": 0}
            continue
        t = S.take_daily(sub, "decision_epoch", ascending=True)
        rec = {"pool": int(len(sub)), "per_day": round(len(sub) / 9, 1)}
        for w in ("all", "dev", "test", "day_1126"):
            s = {"all": t,
                 "dev": t[t.day_kst < DEV_END],
                 "test": t[t.day_kst >= DEV_END],
                 "day_1126": t[t.day_kst == "2026-11-26"]}[w]
            st = S.stats(s["pnl"])
            st["days"] = int(s.day_kst.nunique())
            rec[w] = st
        out["arms"][name] = rec

    # 갭 분해: 갭 구간 × ex-ante RS 구간 (사후 분류 없음)
    d2 = d.dropna(subset=["rs_sym"])
    d2 = d2.copy()
    d2["gap_bin"] = np.where(d2.gap <= 0.2, "갭≤0.2", "갭>0.2")
    d2["rs_bin"] = np.where(d2.rs_sym >= 0, "RS≥0(시장보다 강함)", "RS<0(시장보다 약함)")
    grid = []
    for gb in ("갭≤0.2", "갭>0.2"):
        for rb in ("RS≥0(시장보다 강함)", "RS<0(시장보다 약함)"):
            s = d2[(d2.gap_bin == gb) & (d2.rs_bin == rb)]
            st = S.stats(s["pnl"])
            grid.append({"gap": gb, "rs": rb, **{k: st[k] for k in ("n", "mean_pct", "win_rate", "pf", "sum_pct")}})
    out["gap_x_exante_rs"] = grid
    # '대장주>시장'도 같은 방식(사후 아님)
    grid2 = []
    for gb in ("갭≤0.2", "갭>0.2"):
        for rb in ("대장주>시장", "대장주≤시장"):
            m = (d2.gap_bin == gb) & ((d2.rs_leader > 0) if rb == "대장주>시장" else (d2.rs_leader <= 0))
            s = d2[m]
            st = S.stats(s["pnl"])
            grid2.append({"gap": gb, "leader": rb, **{k: st[k] for k in ("n", "mean_pct", "win_rate", "pf", "sum_pct")}})
    out["gap_x_exante_leader"] = grid2
    d.to_pickle(os.path.join(OUT, "exante_trades.pkl"))
    json.dump(out, open(os.path.join(OUT, "exante_rs.json"), "w"), ensure_ascii=False, indent=1, default=str)

    print(json.dumps(out["meta"], ensure_ascii=False, indent=1))
    for k, v in out["arms"].items():
        if v.get("n") == 0 and "pool" not in v:
            print(k, v); continue
        print("%-32s pool=%4d | ALL n=%3d pnl=%+.4f | DEV n=%3d pnl=%+.4f | TEST n=%3d pnl=%+.4f | 11-26 n=%2d pnl=%+.4f" % (
            k, v["pool"], v["all"].get("n", 0), v["all"].get("mean_pct") or 0,
            v["dev"].get("n", 0), v["dev"].get("mean_pct") or 0,
            v["test"].get("n", 0), v["test"].get("mean_pct") or 0,
            v["day_1126"].get("n", 0), v["day_1126"].get("mean_pct") or 0))
    print("--- gap x ex-ante rs")
    for r in grid:
        print(r)
    print("--- gap x ex-ante leader")
    for r in grid2:
        print(r)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
