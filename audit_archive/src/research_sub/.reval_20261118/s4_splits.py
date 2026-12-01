#!/usr/bin/env python3
"""쟁점4 — 분할 보정의 진위 대조 (읽기 전용)

lab/verify가 보정한 점프(미국 140종목 242건, 한국 24~25종목 30~31건)를
yfinance splits와 날짜(±15일)·비율(±3%)로 대조해 '실제 분할'과 '추정 오보정'을 나눈다.
"""
import json
from datetime import date
from pathlib import Path

OUT = Path("<WORKSPACE>/research/.reval_20261118")
flags = json.loads((OUT / "split_flags.json").read_text())
yf = json.loads((OUT / "yf_splits.json").read_text())


def d(s):
    y, m, dd = map(int, s.split("-"))
    return date(y, m, dd)


def match(flag_date, ratio, splits, tol_days=15, tol_ratio=0.03):
    fd = d(flag_date)
    for sd, v in splits:
        if abs((d(sd) - fd).days) <= tol_days and abs(v / ratio - 1) <= tol_ratio:
            return sd, v
        # 역방향 표기(yf가 역분할을 1/factor로 주는 경우)도 허용
        if abs((d(sd) - fd).days) <= tol_days and abs((1 / v) / ratio - 1) <= tol_ratio:
            return sd, v
    return None


out = {}
for mkt in ("US", "KR"):
    rows = []
    for sym, name, dt, pct, ratio in flags[mkt]:
        sp = [tuple(x) for x in yf.get(sym, []) if isinstance(x, list)]
        m = match(dt, ratio, sp)
        rows.append(dict(symbol=sym, name=name, date=dt, jump_pct=pct, implied_ratio=ratio,
                         yf_match=m[0] if m else None, yf_ratio=m[1] if m else None,
                         verdict="실제분할" if m else "미확인(오보정 의심)",
                         yf_all=sp))
    out[mkt] = rows
    ok = sum(1 for r in rows if r["yf_match"])
    print(f"{mkt}: 총 {len(rows)}건 / 종목 {len({r['symbol'] for r in rows})} / yfinance 확인 {ok}건 ({ok/len(rows)*100:.0f}%)")
    bad = [r for r in rows if not r["yf_match"]]
    print("  오보정 의심 상위(점프 큰 순):", [(r["symbol"], r["date"], r["jump_pct"]) for r in sorted(bad, key=lambda x: -abs(x["jump_pct"]))[:10]])
(OUT / "split_verdict.json").write_text(json.dumps(out, ensure_ascii=False, indent=1))
