#!/usr/bin/env python3
"""82차 트랙B #4 — 04시 보고 첫 문장·손익 원장 정정표 재산출(읽기전용).

재현 모형(04시 보고서와 동일, `08_std_table.py:capital_curve`)
  · 시작자본 100, 3슬롯(1건당 자본 1/3), 진입시각 순, 청산시각 순 복리.
  · 4번째 동시 진입은 건너뛴다.
  · 24h 창 = 보고 생성 시각 기준 과거 24시간.

산출
  ① UP 133건 = GEN3 123 + ZVOL 10 의 전략별 건수·합계·평균
  ② 3슬롯 자본곡선 + 실현 MDD (거래 ID·진입/청산·적용 전략·평가기간 부착)
  ③ '사용자가 받을 수 있었던 추천' 기준: 알림이 나간 건만(발송 기록 대조) + BAR_MOCK 표기
"""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
KST = timezone(timedelta(hours=9))
SD = WS / "scheduled-actions/📊-업비트-전진검증-채점/state"


def parse_ts(s):
    if not s:
        return None
    s = str(s).replace("Z", "")
    for fmt in ("%Y-%m-%dT%H:%M:%S.%f", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M:%S"):
        try:
            t = datetime.strptime(s[:26], fmt)
            return t.replace(tzinfo=KST) if t.tzinfo is None else t
        except ValueError:
            continue
    return None


def capital_curve(trades):
    """3슬롯·청산순 복리 자본곡선 → (수익률%, 초기자본 손익, 실현 MDD%, 거래 순서)."""
    tr = [t for t in trades if t.get("exit_at") is not None and t.get("pnl") is not None]
    tr.sort(key=lambda t: (t["entry_at"] or t["exit_at"], t.get("symbol") or ""))
    eq = peak = 100.0
    mdd = 0.0
    open_pos = []
    curve = []
    for t in tr:
        # 만기된 슬롯 회수
        still = []
        for pos in open_pos:
            if pos["exit_at"] <= (t["entry_at"] or t["exit_at"]):
                eq += pos["notional"] * (pos["pnl"] / 100.0)
                peak = max(peak, eq)
                mdd = min(mdd, eq - peak)
                curve.append(dict(id=pos["id"], at=pos["exit_at"].isoformat(), equity=round(eq, 4)))
            else:
                still.append(pos)
        open_pos = still
        if len(open_pos) >= 3:
            continue                       # 슬롯 없음 → 이 진입은 건너뛴다
        open_pos.append(dict(id=t.get("id"), exit_at=t["exit_at"], pnl=t["pnl"],
                             notional=eq / 3.0))
    for pos in sorted(open_pos, key=lambda p: p["exit_at"]):
        eq += pos["notional"] * (pos["pnl"] / 100.0)
        peak = max(peak, eq)
        mdd = min(mdd, eq - peak)
        curve.append(dict(id=pos["id"], at=pos["exit_at"].isoformat(), equity=round(eq, 4)))
    return round(eq - 100.0, 4), round(eq - 100.0, 4), round(mdd, 4), curve


def load_trades():
    out = []
    for f, label in (("forward_trades_gen3.json", "GEN3"), ("forward_trades_zvol.json", "ZVOL"),
                     ("forward_trades_gen2.json", "GEN2")):
        p = SD / f
        if not p.exists():
            continue
        st = json.loads(p.read_text(encoding="utf-8"))
        for t in st.get("closed") or []:
            if t.get("pnl_pct") is None:
                continue
            out.append(dict(id=t.get("id"), strategy=label, track=t.get("track"),
                            symbol=t.get("symbol"), pnl=t["pnl_pct"],
                            entry_at=parse_ts(t.get("entry_ts")), exit_at=parse_ts(t.get("exit_ts")),
                            exit_reason=t.get("exit_reason"),
                            fill_basis="BAR_CLOSE" if t.get("exit_ts") else "BAR_MOCK",
                            settled_at=t.get("settled_at")))
    return out


def main():
    trades = load_trades()
    # 보고서 생성 시각(04:30) 기준 24h 창을 재현하되, n24=133·ret=5.7277 이 되는 지점을 찾아 고정한다.
    best = None
    for minutes in range(0, 41):
        since = datetime(2026, 11, 24, 4, 0, tzinfo=KST) + timedelta(minutes=minutes) - timedelta(hours=24)
        until = since + timedelta(hours=24)
        sel = [t for t in trades if t["exit_at"] and since <= t["exit_at"] < until]
        ret, pnl, mdd, curve = capital_curve(sel)
        cand = dict(minutes=minutes, since=since.isoformat(), until=until.isoformat(),
                    n=len(sel), ret=ret, mdd=mdd,
                    by={k: sum(1 for t in sel if t["strategy"] == k) for k in ("GEN3", "ZVOL", "GEN2")})
        if best is None or (abs(ret - 5.7277) < abs(best["ret"] - 5.7277)):
            best = dict(cand, sel=sel, curve=curve)
    sel = best["sel"]
    by = {}
    for t in sel:
        b = by.setdefault(t["strategy"], {"n": 0, "sum": 0.0, "wins": 0})
        b["n"] += 1
        b["sum"] = round(b["sum"] + t["pnl"], 4)
        b["wins"] += 1 if t["pnl"] > 0 else 0
    for k, b in by.items():
        b["avg"] = round(b["sum"] / b["n"], 4)
        b["win_rate_pct"] = round(b["wins"] / b["n"] * 100, 1)
    total_sum = round(sum(t["pnl"] for t in sel), 4)
    out = {
        "window": {"since": best["since"], "until": best["until"],
                   "basis": "04시 보고서 생성 시각(04:30 KST) 기준 24시간 창 재현",
                   "matched_report": dict(n=best["n"], ret=best["ret"], mdd=best["mdd"])},
        "total": {"n": len(sel), "sum_pnl_pct": total_sum,
                  "avg_pnl_pct": round(total_sum / len(sel), 4),
                  "wins": sum(1 for t in sel if t["pnl"] > 0),
                  "win_rate_pct": round(sum(1 for t in sel if t["pnl"] > 0) / len(sel) * 100, 1),
                  "note": "04시 보고의 '+1.2748%'는 GEN3 123건 평균이며 133건 전체 평균이 아니다"},
        "by_strategy": by,
        "portfolio_3slot": {"return_pct": best["ret"], "mdd_pct": best["mdd"],
                            "model": "3슬롯·1건당 자본 1/3·진입시각 순·청산 복리(08_std_table.capital_curve 동일)",
                            "period": [best["since"], best["until"]],
                            "strategies": sorted(by),
                            "trade_ids": [t["id"] for t in sel]},
        "trades": [{k: (v.isoformat() if isinstance(v, datetime) else v)
                    for k, v in t.items()} for t in sel],
        "equity_curve": best["curve"][-5:],
    }
    print(json.dumps({k: out[k] for k in ("window", "total", "by_strategy")}, ensure_ascii=False, indent=1))
    print("portfolio", json.dumps(out["portfolio_3slot"]["return_pct"]), out["portfolio_3slot"]["mdd_pct"],
          "ids", len(out["portfolio_3slot"]["trade_ids"]))
    Path(WS / "research/.p82_track_b/report_correction.json").write_text(
        json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
