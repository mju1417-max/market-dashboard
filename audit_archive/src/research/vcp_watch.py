#!/usr/bin/env python3
"""vcp_watch.py — VCP(Minervini 변동성 축소 패턴) 당일 신호 목록

history_daily_lab.py 의 VCP 신호(추세 템플릿 + 변동성/거래량 수축 + 20일 고점 돌파)를
가장 최근 거래일 종가 기준으로 계산해 후보를 출력한다. 진입은 다음 거래일 시가,
손절·트레일은 2.5×ATR14 기준(연구 결과 그대로).

사용: python3 research/vcp_watch.py [--market US|KR|all] [--json out.json]
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "research"))
import history_daily_lab as hl  # noqa: E402

KST = timezone(timedelta(hours=9))


def scan(mkt):
    syms = hl.load_market(mkt)
    rows = []
    for sym, s in syms.items():
        s["sym"] = sym
        hl.features(s)
        sig = hl.signals(s)
        F = s["F"]
        i = len(s["c"]) - 1
        # 마지막 봉이 오래된 종목 제외(최근 7일 이내)
        try:
            last = datetime.strptime(s["d"][i], "%Y-%m-%d")
        except Exception:
            continue
        if (datetime(2026, 11, 18) - last).days > 7:
            continue
        c = s["c"][i]
        vcp = bool(sig["VCP"][i])
        if not vcp:
            continue
        atr = F["atr14"][i]
        rows.append(dict(symbol=sym, name=s["name"], date=s["d"][i], close=round(float(c), 2),
                         high20=round(float(F["hi20"][i]), 2), atr14=round(float(atr), 3),
                         atrp=round(float(F["atrp"][i]), 2),
                         vol_ratio=round(float(F["vratio"][i]), 2),
                         contract=round(float(F["contract"][i]), 2),
                         dry=round(float(F["dry"][i]), 2),
                         dist_hi252=round(float(F["dist_hi252"][i]), 1),
                         stop_2_5atr=round(float(c - 2.5 * atr), 2)))
    return rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--market", default="all")
    ap.add_argument("--json", default=str(ROOT / "research" / "vcp_watch.json"))
    a = ap.parse_args()
    out = {}
    for mkt in (["US", "KR"] if a.market == "all" else [a.market]):
        rows = scan(mkt)
        out[mkt] = rows
        print(f"\n[{mkt}] VCP 신호 {len(rows)}건 (최근 거래일 기준)")
        for r in sorted(rows, key=lambda x: -x["vol_ratio"])[:25]:
            print(f"  {r['symbol']:12s} {str(r['name'])[:14]:14s} {r['date']} 종가 {r['close']:>10,.0f} "
                  f"20일고점 {r['high20']:>10,.0f} 거래량 {r['vol_ratio']:.1f}배 수축 {r['contract']:.2f} "
                  f"ATR {r['atrp']:.1f}% 손절 {r['stop_2_5atr']:>10,.0f}")
    Path(a.json).write_text(json.dumps(dict(generated_at=datetime.now(KST).isoformat(timespec="seconds"),
                                            signals=out), ensure_ascii=False, indent=1))
    print("\n저장:", a.json)


if __name__ == "__main__":
    main()
