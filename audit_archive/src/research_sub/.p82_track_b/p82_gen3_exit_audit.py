#!/usr/bin/env python3
"""82차 트랙B #1c — GEN3 원장 청산가 '정체' 실측·재산출.

문제(82차 지시서 §4)
  GEN3은 120분 고정 시간청산인데, 정산 시점에 만기 구간 봉이 아직 DB에 없으면
  `bars[-1]`(가장 최근에 있던 봉)의 종가를 청산가로 쓴다. 그래서 청산가가 만기보다
  이른 봉의 가격으로 굳는다("청산가 정체"). 04시 보고 기준 570건 중 457건, 그중
  5분 초과 189건.

이 스크립트가 구분하는 것(추정 금지, 전부 실측)
  · AVAIL_THEN  — 정산 시각(settled_at)에 실제로 존재할 수 있었던 마지막 봉의 종가
                  (봉 ts + 60초 ≤ settled_at 인 봉만)
  · RESTORED   — 지금 DB에 있는, 만기(window_end) 이하 마지막 봉의 종가(사후 복원가)
  · UNKNOWN    — 만기까지 봉이 하나도 없어 가격을 확인할 수 없는 건
  · 체결 가능성 — 만기 부근 결손 분(minute)에 봉이 '아예 없었는지(무거래)'와
                  '나중에 채워졌는지(백필)'를 구분하고, 무거래 분의 직전 가격은
                  평가용으로만 쓴다는 것을 명시한다.

사용: python3 p82_gen3_exit_audit.py [--out json]
"""
from __future__ import annotations

import argparse
import json
import sqlite3
from pathlib import Path

WS = Path(__file__).resolve().parents[2]
FT_STATE = WS / "scheduled-actions/📊-업비트-전진검증-채점/state"
ARCHIVE = FT_STATE / "forward_trades_closed_archive.jsonl"
DB = WS / "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
CFG = {"fee_entry": 0.0005, "fee_exit": 0.0005, "slip": 0.0005, "tax_exit": 0.0, "hold_sec": 7200}


def iso_to_epoch(ts):
    """KST ISO 문자열 → epoch(원장의 settled_at/exit_ts 는 KST 표기다)."""
    import datetime as dt
    s = str(ts)
    d = dt.datetime.fromisoformat(s)
    if d.tzinfo is None:
        d = d.replace(tzinfo=dt.timezone(dt.timedelta(hours=9)))
    return int(d.timestamp())


def load_trades():
    st = json.loads((FT_STATE / "forward_trades_gen3.json").read_text(encoding="utf-8"))
    trades = list(st.get("closed") or [])
    if ARCHIVE.exists():
        for line in ARCHIVE.read_text(encoding="utf-8").splitlines():
            try:
                r = json.loads(line)
            except Exception:
                continue
            if r.get("track") == "UPBIT_GEN3" and r.get("pnl_pct") is not None:
                trades.append(r)
    seen, out = set(), []
    for t in trades:
        if t.get("id") in seen or t.get("pnl_pct") is None:
            continue
        seen.add(t.get("id"))
        out.append(t)
    return out


def pnl_with(tr, exit_price):
    net_entry = tr["net_entry_price"]
    exit_net = exit_price * (1 - CFG["fee_exit"]) * (1 - CFG["slip"]) * (1 - CFG["tax_exit"])
    return round((exit_net / net_entry - 1.0) * 100.0, 3)


def max_drawdown(pnls):
    """실현 손익(청산 순서) 누적 곡선의 최대 낙폭(%p)."""
    eq = 0.0
    peak = 0.0
    mdd = 0.0
    for p in pnls:
        eq += p
        peak = max(peak, eq)
        mdd = min(mdd, eq - peak)
    return round(mdd, 4)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out")
    ap.add_argument("--max-gap-min", type=float, default=5.0)
    a = ap.parse_args()
    trades = load_trades()
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True)
    rows = []
    for tr in trades:
        entry_ep = int(tr["entry_ts_epoch"])
        end = entry_ep + CFG["hold_sec"]
        settled_ep = iso_to_epoch(tr["settled_at"]) if tr.get("settled_at") else None
        sym = tr["symbol"]
        bars = con.execute(
            "select ts_utc, close, volume from candles_1m where market=? and ts_utc>? and ts_utc<=?"
            " order by ts_utc", (sym, _iso(entry_ep), _iso(end))).fetchall()
        avail = [b for b in bars if settled_ep is not None and _ep(b[0]) + 60 <= settled_ep]
        restored = bars[-1] if bars else None
        avail_last = avail[-1] if avail else None
        exit_ep = int(tr["exit_ts_epoch"])
        gap_min = round((end - exit_ep) / 60.0, 1)
        rec_px = tr["exit_price"]
        state = "UNKNOWN"
        restored_px = None
        if restored is not None:
            restored_px = float(restored[1])
            state = "RESTORED"
        miss = [m for m in range(int((exit_ep - entry_ep) // 60) + 1, int((end - entry_ep) // 60) + 1)
                if (_iso(entry_ep + m * 60)) not in {b[0] for b in bars}]
        rows.append({
            "id": tr.get("id"), "symbol": sym,
            "exit_reason": tr.get("exit_reason"),
            "entry_ts": tr.get("entry_ts"), "exit_ts": tr.get("exit_ts"),
            "maturity_ts": _iso(end), "gap_min_to_maturity": gap_min,
            "settled_at": tr.get("settled_at"),
            "entry_price": tr.get("entry_price"),
            "net_entry_price": tr.get("net_entry_price"),
            "exit_price_recorded": rec_px,
            "avail_then_price": (float(avail_last[1]) if avail_last else None),
            "avail_then_ts": (avail_last[0] if avail_last else None),
            "restored_price": restored_px,
            "restored_ts": (restored[0] if restored else None),
            "restored_volume": (float(restored[2]) if restored else None),
            "pnl_recorded": tr.get("pnl_pct"),
            "pnl_restored": (pnl_with(tr, restored_px) if restored_px else None),
            "unknown_price": restored_px is None,
            "missing_minutes_to_maturity": len(miss),
            "restored_is_maturity_minute": bool(restored and _ep(restored[0]) >= end - 60),
            "fill_basis": ("BAR_MOCK" if (restored_px is None or not restored
                                          or (restored[2] or 0) <= 0) else "BAR_CLOSE"),
        })
    con.close()

    def bucket(gap):
        if gap <= 0.0:
            return "AT_OR_AFTER_MATURITY"
        if gap <= a.max_gap_min:
            return "EARLY_<=5min"
        return "EARLY_>5min"

    summary = {"n_settled": len(rows)}
    for b in ("AT_OR_AFTER_MATURITY", "EARLY_<=5min", "EARLY_>5min"):
        sel = [r for r in rows if bucket(r["gap_min_to_maturity"]) == b]
        summary[b] = {
            "n": len(sel),
            "avg_pnl_recorded": round(sum(r["pnl_recorded"] for r in sel) / len(sel), 3) if sel else None,
            "sum_pnl_recorded": round(sum(r["pnl_recorded"] for r in sel), 3) if sel else None,
            "unknown_price": sum(1 for r in sel if r["unknown_price"]),
        }
    price_states = {
        "restored_price_available": sum(1 for r in rows if r["restored_price"] is not None),
        "price_unknown": sum(1 for r in rows if r["restored_price"] is None),
        "recorded_differs_from_restored": sum(
            1 for r in rows if r["restored_price"] is not None
            and abs(float(r["restored_price"]) - float(r["exit_price_recorded"])) > 1e-9),
    }
    # 손익 재산출: 기록값 vs 사후 복원가(가격 미확인 건은 기록값 유지하고 별도 표기)
    pnl_rec = [r["pnl_recorded"] for r in rows]
    pnl_res = [(r["pnl_restored"] if r["pnl_restored"] is not None else r["pnl_recorded"]) for r in rows]
    recompute = {
        "sum_recorded": round(sum(pnl_rec), 3), "avg_recorded": round(sum(pnl_rec) / len(pnl_rec), 3),
        "sum_restored": round(sum(pnl_res), 3), "avg_restored": round(sum(pnl_res) / len(pnl_res), 3),
        "delta_sum_pct": round(sum(pnl_res) - sum(pnl_rec), 3),
        "mdd_recorded_pct": max_drawdown(pnl_rec), "mdd_restored_pct": max_drawdown(pnl_res),
        "wins_recorded": sum(1 for p in pnl_rec if p > 0),
        "wins_restored": sum(1 for p in pnl_res if p > 0),
        "note": "MDD = 청산 순서대로 누적한 실현 손익 곡선의 최대 낙폭(%p). 가격 미확인 건은 기록값 유지.",
    }
    # 무거래 분 직전 가격의 체결 가능성: 만기 부근 결손 분이 '아예 없는 봉'인지 확인
    gap_hist = {}
    for r in rows:
        k = min(30, int(r["missing_minutes_to_maturity"]))
        gap_hist[k] = gap_hist.get(k, 0) + 1

    diffs = [r for r in rows if r["restored_price"] is not None
             and abs(float(r["restored_price"]) - float(r["exit_price_recorded"])) > 1e-9]
    changed = [r for r in diffs if abs(r["pnl_restored"] - r["pnl_recorded"]) > 1e-9]
    fillability = {
        "restored_bar_volume_positive": sum(1 for r in diffs if (r["restored_volume"] or 0) > 0),
        "restored_bar_volume_zero_quote_only": sum(1 for r in diffs if (r["restored_volume"] or 0) <= 0),
        "restored_bar_at_maturity_minute": sum(1 for r in diffs if r["restored_is_maturity_minute"]),
        "restored_bar_earlier_than_maturity": sum(1 for r in diffs if not r["restored_is_maturity_minute"]),
        "pnl_delta_positive": sum(1 for r in changed if r["pnl_restored"] > r["pnl_recorded"]),
        "pnl_delta_negative": sum(1 for r in changed if r["pnl_restored"] < r["pnl_recorded"]),
        "n_price_changed": len(diffs),
        "n_pnl_changed": len(changed),
        "note": ("복원 봉의 volume=0 은 '체결 없는 분의 직전 호가'라 평가용으로만 쓸 수 있다"
                 "(그 건은 BAR_MOCK). volume>0 이어도 사후 도달한 봉이므로 그 시각"
                 "실제 체결 가능성은 별도 검증이 필요하다."),
    }
    # ① 만기 '당시' 가용가(정산 시각에 존재할 수 있었던 봉) 검증 — 기록값과 같은가
    avail_checked = [r for r in rows if r["avail_then_price"] is not None]
    avail_agree = sum(1 for r in avail_checked
                      if abs(r["avail_then_price"] - float(r["exit_price_recorded"])) < 1e-9)
    avail_pnl = [(pnl_with({"net_entry_price": _net_entry(r)},
                           r["avail_then_price"]) if r["avail_then_price"] else r["pnl_recorded"])
                 for r in rows]
    avail_block = {
        "n_checked": len(avail_checked),
        "n_agree_with_recorded": avail_agree,
        "sum_pnl_available_at_settle": round(sum(avail_pnl), 3),
        "avg_pnl_available_at_settle": round(sum(avail_pnl) / len(avail_pnl), 3),
    }
    out = {"generated_at": __import__("time").strftime("%Y-%m-%dT%H:%M:%S"),
           "sources": {"state": str(FT_STATE / "forward_trades_gen3.json"),
                       "archive": str(ARCHIVE), "db": str(DB)},
           "strategy": {"name": "UPBIT_GEN3 / UP_MR120",
                        "exit_policy": "120분 고정 시간청산 전용 — TP/SL 50%/50%%(사실상 미사용)",
                        "tp_pct": 50.0, "sl_pct": 50.0, "hold_sec": CFG["hold_sec"],
                        "roundtrip_cost_pct": 0.2,
                        "compare": "P78 Shadow는 TP 2%·SL 1.5%·60분(별도 원장)"},
           "summary": summary, "price_states": price_states, "recompute": recompute,
           "available_at_settle": avail_block,
           "fillability": fillability,
           "gap_minutes_histogram": dict(sorted(gap_hist.items())),
           "trades": rows}
    print(json.dumps({k: out[k] for k in ("summary", "price_states", "recompute",
                                          "available_at_settle", "fillability",
                                          "gap_minutes_histogram")}, ensure_ascii=False, indent=1))
    if a.out:
        Path(a.out).write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    return 0


def _net_entry(r):
    """순진입가 — 원장에 있으면 쓰고, 없으면 진입가에서 비용을 적용해 만든다."""
    if r.get("net_entry_price"):
        return float(r["net_entry_price"])
    return float(r["entry_price"]) * (1 + CFG["fee_entry"]) * (1 + CFG["slip"])


def _iso(ep):
    import datetime as dt
    return dt.datetime.fromtimestamp(int(ep), dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")


def _ep(s):
    """DB(UTC) 시각 문자열 → epoch. 원장의 KST 표기(iso_to_epoch)와 따로 쓴다."""
    import datetime as dt
    return int(dt.datetime.fromisoformat(str(s)).replace(tzinfo=dt.timezone.utc).timestamp())


if __name__ == "__main__":
    raise SystemExit(main())
