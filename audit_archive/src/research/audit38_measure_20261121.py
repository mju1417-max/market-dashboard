#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""38차 실태감사 — 3시장 원본 1분봉에서 '독립 급등 사건'을 직접 세는 읽기 전용 측정기.

정의(명시)
  · 후보 시각 t: t의 종가 대비 **향후 60분 이내 고가**가 +5%/+10%/+20% 이상.
  · 연속성: t와 t+60봉의 ts 차이가 정확히 3600초인 경우만 인정(세션 사이 야간 갭으로
    다른 날 봉을 끌어오지 않는다).
  · 독립 사건: 후보 시각들이 60분 이내로 이어지면 한 사건으로 묶고, 사건 시작 = 첫 후보.
    (같은 급등의 중복 계상 방지 — GPT 38차 Ⅵ-1 요구)
  · 특징량 추출 가능 사건: 사건 시작 봉 앞에 같은 세션의 연속 60봉이 있어 f0..f17 계산이
    가능한 경우. 이 값을 '급등 이전 특징량 추출 완료 가능 사건'의 상한으로 쓴다.

운영 DB는 mode=ro 로만 열고 쓰지 않는다. 출력은 research/evaluation_summaries/ 아래 JSON.
"""
from __future__ import annotations

import json
import sqlite3
import time
from pathlib import Path

import numpy as np

WS = Path("<WORKSPACE>")
SA = WS / "scheduled-actions"
OUT = WS / "research" / "evaluation_summaries" / "audit38_full_event_measure_20261121.json"

DBS = {
    "UP": SA / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.replica.db",
    "KR": SA / "🇰🇷-한국주식-패턴-분석" / "state" / "kr_1m.db",
    "US": SA / "🇺🇸-미국주식-패턴-분석" / "state" / "us_1m.db",
}
SYMCOL = {"UP": "market", "KR": "symbol", "US": "symbol"}
THRESH = (5.0, 10.0, 20.0)


def connect(p):
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=20)
    c.execute("PRAGMA busy_timeout=20000")
    return c


def events_for_symbol(ts, high, close):
    """(threshold -> list of event dicts) — 60분 전방 고가 기준, 겹침 병합."""
    n = len(ts)
    out = {t: [] for t in THRESH}
    if n < 62:
        return out
    # t+60 이 정확히 1시간 뒤인 봉만 유효
    step_ok = (ts[60:] - ts[:-60]) == 3600
    if not step_ok.any():
        return out
    # 전방 60봉 최고가: 구간 인덱스 t+1..t+60
    # 연속 60봉이 보장되는 구간만 sliding window 사용
    # (연속성이 깨지는 곳은 별도 계산이 필요하므로, 여기선 전체를 window로 보고 step_ok로 마스킹)
    sw = np.lib.stride_tricks.sliding_window_view(high, 61)  # sw[i] = high[i..i+60]
    fwd_max = sw[1:, 1:].max(axis=1)  # t=0..n-61 의 t+1..t+60 최고
    t_idx = np.arange(len(fwd_max))
    # t+60 인덱스가 n-1 이하만
    valid_t = t_idx <= n - 61
    gap_ok = np.zeros(len(fwd_max), dtype=bool)
    gap_ok[: len(step_ok)] = step_ok[: len(fwd_max)]
    base = close[: len(fwd_max)]
    ok = valid_t & gap_ok
    for thr in THRESH:
        hit = ok & (fwd_max >= base * (1.0 + thr / 100.0))
        idx = np.flatnonzero(hit)
        if len(idx) == 0:
            continue
        start = idx[0]
        prev = idx[0]
        for i in idx[1:]:
            if ts[i] - ts[prev] <= 3600:
                prev = i
                continue
            out[thr].append((int(ts[start]), int(ts[prev])))
            start = i
            prev = i
        out[thr].append((int(ts[start]), int(ts[prev])))
    return out


def measure(mk):
    p = DBS[mk]
    col = SYMCOL[mk]
    c = connect(p)
    t0 = time.time()
    total = c.execute("select count(*) from candles_1m").fetchone()[0]
    symbols = c.execute(f"select count(distinct {col}) from candles_1m").fetchone()[0]
    lo, hi = c.execute("select min(ts_kst), max(ts_kst) from candles_1m").fetchone()
    days = []  # 대용량 GROUP BY 는 임시공간(SQLITE_FULL) 제한에 걸려 스트림에서 직접 센다
    res = {
        "db": p.name,
        "bars": total,
        "symbols": symbols,
        "from_kst": lo,
        "to_kst": hi,
        "n_days": len(days),
        "days": days,
        "elapsed_load_s": None,
    }
    ev = {f"ge{int(t)}": {"events": 0, "events_with_features": 0, "symbols": set(), "days": set(),
                          "rows_hit": 0, "events_per_day": {}} for t in THRESH}
    sym_rows = []
    cur_sym = None
    day_counts = {}

    def flush(sym, ts, high, close):
        if sym is None or len(ts) < 62:
            return
        e = events_for_symbol(ts, high, close)
        for thr in THRESH:
            key = f"ge{int(thr)}"
            lst = e[thr]
            if not lst:
                continue
            ev[key]["events"] += len(lst)
            ev[key]["symbols"].add(sym)
            for start, _end in lst:
                day = time.strftime("%Y-%m-%d", time.gmtime(start + 9 * 3600))
                ev[key]["days"].add(day)
                ev[key]["events_per_day"][day] = ev[key]["events_per_day"].get(day, 0) + 1
                # 앞 60봉 연속성 확인
                i = int(np.searchsorted(ts, start))
                if i >= 60 and ts[i] - ts[i - 60] == 3600:
                    ev[key]["events_with_features"] += 1
        sym_rows.append((sym, len(ts)))

    tsexpr = "CAST(strftime('%s', ts_utc) AS INTEGER)" if mk == "UP" else "ts_utc"
    q = c.execute(f"select {col}, {tsexpr} AS ts, high, close from candles_1m order by {col}, {tsexpr}")
    ts_l, hi_l, cl_l = [], [], []
    for sym, ts, high, close in q:
        if sym != cur_sym:
            flush(cur_sym, np.array(ts_l, dtype=np.int64), np.array(hi_l, dtype=np.float64),
                  np.array(cl_l, dtype=np.float64))
            cur_sym = sym
            ts_l, hi_l, cl_l = [], [], []
        ts_l.append(ts); hi_l.append(high); cl_l.append(close)
        d = time.strftime("%Y-%m-%d", time.gmtime(ts + 9 * 3600))
        day_counts[d] = day_counts.get(d, 0) + 1
    flush(cur_sym, np.array(ts_l, dtype=np.int64), np.array(hi_l, dtype=np.float64),
          np.array(cl_l, dtype=np.float64))
    c.close()
    res["elapsed_load_s"] = round(time.time() - t0, 1)
    res["days"] = [{"day": d, "bars": n} for d, n in sorted(day_counts.items())]
    res["n_days"] = len(day_counts)
    for thr in THRESH:
        key = f"ge{int(thr)}"
        e = ev[key]
        res[key] = {
            "events": e["events"],
            "events_with_60bar_history": e["events_with_features"],
            "symbols": len(e["symbols"]),
            "days_with_event": len(e["days"]),
            "events_per_day": dict(sorted(e["events_per_day"].items())),
            "events_per_day_mean": round(e["events"] / max(1, len(e["days"])), 2) if e["days"] else 0,
        }
    bars = [n for _, n in sym_rows]
    res["symbol_bar_median"] = int(np.median(bars)) if bars else 0
    res["symbol_bar_min"] = int(min(bars)) if bars else 0
    res["symbol_bar_max"] = int(max(bars)) if bars else 0
    return res


if __name__ == "__main__":
    out = {"generated_at": time.strftime("%Y-%m-%dT%H:%M:%S+09:00"),
           "definition": "t 종가 대비 향후 60분 내 고가 +5/10/20% (1분 연속 60봉, 갭 제외), 60분 내 후보 병합=1사건",
           "markets": {}}
    for mk in ("UP", "KR", "US"):
        print("measuring", mk, flush=True)
        out["markets"][mk] = measure(mk)
        r = out["markets"][mk]
        print(mk, r["bars"], r["symbols"], r["from_kst"], r["to_kst"],
              {k: r[k]["events"] for k in ("ge5", "ge10", "ge20")},
              "feat", {k: r[k]["events_with_60bar_history"] for k in ("ge5", "ge10", "ge20")},
              f"{r['elapsed_load_s']}s", flush=True)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print("saved", OUT)
