#!/usr/bin/env python3
"""92차 #19791 2항 — 25% MDD 게이트 Shadow 비교(운영 동결 전략 무변경).

조건(지시 고정): **3슬롯 자본% · 고정 전체 구간(아카이브 병합) · 25% 임계**.
같은 초기 자본(100) · 같은 체결 순서(진입시각) · 같은 비용(pnl_pct에 이미 왕복 비용 반영).

두 가지 자본곡선 기준을 **분리**해 계산한다.
  A) realized  : 청산 손익만 반영한 자본곡선(실현 손익 기준). DD는 청산 이벤트에서만 갱신.
  B) mtm       : 보유 중 포지션을 분봉 종가로 평가한 자본곡선(미실현 손익 포함 기준).
                 평가가는 `(mark * (1-편도비용)) / net_entry_price - 1` — 청산 비용까지 반영한 보수적 평가.

게이트 규칙(Shadow, 운영 미적용):
  · state     : 진입 시점의 현재 DD(peak 대비) >= 25% 이면 그 진입만 막고, DD가 25% 미만으로
                회복되면 다시 허용한다(위험 한도형).
  · permanent : DD가 한 번 25%를 넘으면 이후 모든 진입을 막는다(전략 정지형).
  두 변형을 모두 낸다(지시는 "25% 조건"만 정했으므로 해석 차이를 숨기지 않는다).

출력: JSON 1개(stdout 또는 --out). 원천은 읽기 전용.
"""
import argparse
import json
import sqlite3
import sys
from pathlib import Path

WS = Path("<WORKSPACE>")
SA = WS / "scheduled-actions"
GEN3 = SA / "📊-업비트-전진검증-채점" / "state" / "forward_trades_gen3.json"
ARCH = SA / "📊-업비트-전진검증-채점" / "state" / "forward_trades_closed_archive.jsonl"
CAND_DB = SA / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
CAND_DB_REPLICA = SA / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.replica.db"

SLOTS = 3
INITIAL = 100.0
THRESH = 25.0
EXIT_COST = 0.001  # 편도 0.1% — net_entry_price 쪽에 이미 진입 비용이 들어 있다


def load_trades():
    """아카이브 + 보존 창 병합(고유 ID). 고정 전체 구간 표본."""
    merged = {}
    order = []
    try:
        for line in ARCH.read_text(encoding="utf-8", errors="replace").splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                r = json.loads(line)
            except Exception:
                continue
            if isinstance(r, dict) and r.get("id"):
                merged[r["id"]] = r
                order.append(r["id"])
    except OSError:
        pass
    try:
        d = json.loads(GEN3.read_text(encoding="utf-8"))
    except Exception:
        d = {}
    for r in d.get("closed") or []:
        if isinstance(r, dict) and r.get("id"):
            if r["id"] not in merged:
                order.append(r["id"])
            merged[r["id"]] = r  # 창 행이 더 완전하므로 우선
    rows, bad = [], []
    for i in order:
        r = merged[i]
        e, x, p = r.get("entry_ts_epoch"), r.get("exit_ts_epoch"), r.get("pnl_pct")
        if r.get("status") != "closed" or not isinstance(p, (int, float)) or not e or not x or x <= e:
            bad.append({"id": i, "reason": "not_closed_or_missing_ts"})
            continue
        rows.append({
            "id": i, "symbol": r.get("symbol"), "entry_ep": int(e), "exit_ep": int(x),
            "pnl": float(p), "net_entry": r.get("net_entry_price") or r.get("entry_price"),
            "entry_price": r.get("entry_price"), "exit_price": r.get("exit_price"),
            "matured_src": "window" if r.get("exit_reason") else "archive",
        })
    rows.sort(key=lambda t: (t["entry_ep"], t.get("symbol") or ""))
    return rows, bad, {"archive_rows": len(order), "merged_rows": len(merged)}


# ---------------------------------------------------------------- realized
def realized_run(trades, slots=SLOTS, gate=None, thresh=THRESH, initial=INITIAL):
    eq = peak = float(initial)
    mdd = 0.0
    peak_at = None
    mdd_peak_at = None
    mdd_trough_at = None
    open_pos = []          # (exit_ep, notional, pnl, id)
    taken, blocked = [], []
    skipped_slots = 0
    gate_active = False
    permanent_hit = None
    gate_episodes = []
    max_dd_at_entry = []
    for t in trades:
        ent = t["entry_ep"]
        still = []
        for (x_exit, notional, pnl, tid) in sorted(open_pos, key=lambda z: z[0]):
            if x_exit <= ent:
                eq += notional * pnl / 100.0
                if eq > peak:
                    peak = eq
                    peak_at = x_exit
                dd = (peak - eq) / peak * 100.0
                if dd > mdd:
                    mdd, mdd_peak_at, mdd_trough_at = dd, peak_at, x_exit
            else:
                still.append((x_exit, notional, pnl, tid))
        open_pos = still
        dd_now = (peak - eq) / peak * 100.0
        max_dd_at_entry.append(dd_now)
        # 게이트 판정
        if gate == "permanent" and permanent_hit is not None:
            blocked.append(dict(t, reason="permanent_stop", dd_at_entry=dd_now))
            continue
        if gate in ("state", "permanent") and dd_now >= thresh:
            if gate == "permanent" and permanent_hit is None:
                permanent_hit = {"at": t["id"], "entry_ep": ent, "dd_pct": round(dd_now, 4)}
            if not gate_active:
                gate_active = True
                gate_episodes.append({"start": t["id"], "start_ep": ent, "dd_pct": round(dd_now, 4)})
            blocked.append(dict(t, reason="gate_%s" % gate, dd_at_entry=dd_now))
            continue
        if gate_active:
            gate_active = False
            if gate_episodes:
                gate_episodes[-1]["end"] = t["id"]
                gate_episodes[-1]["end_ep"] = ent
        if len(open_pos) >= slots:
            skipped_slots += 1
            continue
        notional = eq / float(slots)
        open_pos.append((t["exit_ep"], notional, t["pnl"], t["id"]))
        taken.append(dict(t, dd_at_entry=dd_now))
    for (x_exit, notional, pnl, tid) in sorted(open_pos, key=lambda z: z[0]):
        eq += notional * pnl / 100.0
        if eq > peak:
            peak = eq
            peak_at = x_exit
        dd = (peak - eq) / peak * 100.0
        if dd > mdd:
            mdd, mdd_peak_at, mdd_trough_at = dd, peak_at, x_exit
    return {
        "basis": "realized", "mdd_peak_ep": mdd_peak_at, "mdd_trough_ep": mdd_trough_at,
        "slots": slots, "gate": gate or "none", "thresh_pct": thresh, "initial": initial,
        "n_trades": len(trades), "n_taken": len(taken), "n_blocked": len(blocked),
        "n_skipped_slots": skipped_slots,
        "final_equity": round(eq, 4), "return_pct": round(eq - initial, 4),
        "mdd_pct": round(mdd, 4),
        "taken_sum_pnl_pct": round(sum(x["pnl"] for x in taken), 4),
        "taken_mean_pnl_pct": round(sum(x["pnl"] for x in taken) / len(taken), 4) if taken else None,
        "blocked": blocked,
        "gate_episodes": gate_episodes,
        "permanent_hit": permanent_hit,
    }


# ---------------------------------------------------------------- sequential(1슬롯 전체 체결)
def sequential_run(trades, gate=None, thresh=THRESH, initial=INITIAL):
    """모든 거래를 순서대로 전 자본 복리(04시 보고의 `capital_mdd_pct`와 같은 모형).

    3슬롯 모형과 달리 **체결을 건너뛰지 않는다** — 1슬롯(전액) 기준의 위험 한도 효과를 보는
    민감도 열이다(지시 고정 조건은 3슬롯).
    """
    eq = peak = float(initial)
    mdd = 0.0
    taken, blocked = [], []
    gate_active = False
    episodes = []
    permanent_hit = None
    for t in trades:
        dd_now = (peak - eq) / peak * 100.0
        if gate == "permanent" and permanent_hit is not None:
            blocked.append(dict(t, reason="permanent_stop", dd_at_entry=dd_now))
            continue
        if gate in ("state", "permanent") and dd_now >= thresh:
            if gate == "permanent" and permanent_hit is None:
                permanent_hit = {"at": t["id"], "entry_ep": t["entry_ep"], "dd_pct": round(dd_now, 4)}
            if not gate_active:
                gate_active = True
                episodes.append({"start": t["id"], "start_ep": t["entry_ep"], "dd_pct": round(dd_now, 4)})
            blocked.append(dict(t, reason="gate_%s" % gate, dd_at_entry=dd_now))
            continue
        if gate_active:
            gate_active = False
            if episodes:
                episodes[-1]["end"] = t["id"]
                episodes[-1]["end_ep"] = t["entry_ep"]
        taken.append(dict(t, dd_at_entry=dd_now))
        eq *= (1.0 + t["pnl"] / 100.0)
        peak = max(peak, eq)
        mdd = max(mdd, (peak - eq) / peak * 100.0)
    return {"basis": "sequential_1slot", "gate": gate or "none", "thresh_pct": thresh,
            "initial": initial, "n_trades": len(trades), "n_taken": len(taken),
            "n_blocked": len(blocked), "final_equity": round(eq, 4),
            "return_pct": round((eq / initial - 1.0) * 100.0, 4), "mdd_pct": round(mdd, 4),
            "taken_sum_pnl_pct": round(sum(x["pnl"] for x in taken), 4), "blocked": blocked,
            "gate_episodes": episodes, "permanent_hit": permanent_hit}


# ---------------------------------------------------------------- MTM
def load_candles(symbols_eps):
    """{symbol: [(ts_epoch, close)]} — 거래 구간만 읽는다(원본 DB immutable 읽기 우선).

    91차 실측: 5분 액션이 쓰는 `upbit_1m.db`는 WAL·writer와 함께 있어도 `immutable=1` 읽기전용
    으로 열면 잠그지 않고 읽을 수 있다. 복제본은 이 시점에 29마켓만 있어 표본이 부족하다.
    """
    import datetime as _dt
    out = {}
    last_err = None
    for url in ("file:%s?mode=ro&immutable=1" % CAND_DB,
                "file:%s?mode=ro" % CAND_DB,
                "file:%s?mode=ro" % CAND_DB_REPLICA):
        try:
            con = sqlite3.connect(url, uri=True, timeout=20)
            cur = con.cursor()
            cur.execute("select 1 from candles_1m limit 1")
            out = {}
            for sym, lo, hi in symbols_eps:
                lo_s = _dt.datetime.fromtimestamp(lo - 60, _dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
                hi_s = _dt.datetime.fromtimestamp(hi + 60, _dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
                rows = cur.execute(
                    "select ts_utc, close from candles_1m where market=? and ts_utc>=? and ts_utc<=? order by ts_utc",
                    (sym, lo_s, hi_s)).fetchall()
                arr = []
                for ts, close in rows:
                    try:
                        ep = int(_dt.datetime.strptime(str(ts)[:19], "%Y-%m-%dT%H:%M:%S")
                                 .replace(tzinfo=_dt.timezone.utc).timestamp())
                    except Exception:
                        continue
                    arr.append((ep, float(close)))
                out[sym] = arr
            con.close()
            return out, url
        except Exception as exc:  # DatabaseError 포함 — 다음 URL로 폴백
            last_err = exc
            try:
                con.close()
            except Exception:
                pass
            continue
    raise RuntimeError("candle DB open failed: %s" % last_err)


def mtm_run(trades, candles, slots=SLOTS, gate=None, thresh=THRESH, initial=INITIAL):
    """분 단위 평가 자본곡선. 게이트는 그 분의 MTM DD로 판정한다."""
    by_entry = {}
    for t in trades:
        by_entry.setdefault(t["entry_ep"], []).append(t)
    # 평가 창: 첫 진입 ~ 마지막 청산
    t0 = min(t["entry_ep"] for t in trades)
    t1 = max(t["exit_ep"] for t in trades)
    cash = float(initial)
    peak = float(initial)
    mdd = 0.0
    mdd_peak_at = None
    mdd_trough_at = None
    peak_at = None
    open_pos = []  # dict(exit, notional, net_entry, sym, id)
    taken, blocked = [], []
    skipped_slots = 0
    gate_active = False
    permanent_hit = None
    gate_episodes = []
    gap_marks = 0
    marks_used = 0
    missing_candles = 0
    stale_marks = 0
    stale_over_300 = 0
    equity_min = initial
    last_close = {}

    def mark_of(pos, now_ep):
        arr = candles.get(pos["sym"]) or []
        if not arr:
            return None, None
        # 이분 탐색: now_ep 이하 마지막 종가
        lo, hi = 0, len(arr) - 1
        best = None
        while lo <= hi:
            mid = (lo + hi) // 2
            if arr[mid][0] <= now_ep:
                best = arr[mid]
                lo = mid + 1
            else:
                hi = mid - 1
        if best is None:
            return None, None
        return best[1], now_ep - best[0]

    minute = t0
    while minute <= t1 + 60:
        # 1) 청산
        still = []
        for p in open_pos:
            if p["exit"] <= minute:
                cash += p["notional"] * (1.0 + p["pnl"] / 100.0)
            else:
                still.append(p)
        open_pos = still
        # 2) 평가 자본
        eqval = cash
        for p in open_pos:
            m, age = mark_of(p, minute)
            if m is None or not m:
                gap_marks += 1
                eqval += p["notional"]
            else:
                marks_used += 1
                if age is not None and age > 120:
                    stale_marks += 1
                if age is not None and age > 300:
                    stale_over_300 += 1
                eqval += p["notional"] * ((m * (1 - EXIT_COST)) / p["net_entry"])
        eqval = max(eqval, 1e-9)
        if eqval > peak:
            peak = eqval
            peak_at = minute
        ddcur = (peak - eqval) / peak * 100.0
        if ddcur > mdd:
            mdd, mdd_peak_at, mdd_trough_at = ddcur, peak_at, minute
        equity_min = min(equity_min, eqval)
        dd_now = (peak - eqval) / peak * 100.0
        # 3) 진입 판정(그 분에 진입한 거래들)
        for t in sorted(by_entry.get(minute, []), key=lambda z: (z["entry_ep"], z.get("symbol") or "")):
            if gate == "permanent" and permanent_hit is not None:
                blocked.append(dict(t, reason="permanent_stop", dd_at_entry=dd_now))
                continue
            if gate in ("state", "permanent") and dd_now >= thresh:
                if gate == "permanent" and permanent_hit is None:
                    permanent_hit = {"at": t["id"], "entry_ep": minute, "dd_pct": round(dd_now, 4)}
                if not gate_active:
                    gate_active = True
                    gate_episodes.append({"start": t["id"], "start_ep": minute, "dd_pct": round(dd_now, 4)})
                blocked.append(dict(t, reason="gate_%s" % gate, dd_at_entry=dd_now))
                continue
            if gate_active:
                gate_active = False
                if gate_episodes:
                    gate_episodes[-1]["end"] = t["id"]
                    gate_episodes[-1]["end_ep"] = minute
            if len(open_pos) >= slots:
                skipped_slots += 1
                continue
            if not t.get("net_entry"):
                missing_candles += 1
                skipped_slots += 1
                continue
            notional = eqval / float(slots)
            cash -= notional
            open_pos.append({"exit": t["exit_ep"], "notional": notional,
                             "pnl": t["pnl"], "sym": t["symbol"],
                             "net_entry": float(t["net_entry"]), "id": t["id"]})
            taken.append(dict(t, dd_at_entry=dd_now))
        minute += 60
    # 마지막 청산 처리
    for p in open_pos:
        cash += p["notional"] * (1.0 + p["pnl"] / 100.0)
    return {
        "basis": "mtm", "mdd_peak_ep": mdd_peak_at, "mdd_trough_ep": mdd_trough_at,
        "slots": slots, "gate": gate or "none", "thresh_pct": thresh, "initial": initial,
        "n_trades": len(trades), "n_taken": len(taken), "n_blocked": len(blocked),
        "n_skipped_slots": skipped_slots,
        "final_cash": round(cash, 4), "return_pct": round(cash - initial, 4),
        "mdd_pct": round(mdd, 4), "equity_min": round(equity_min, 4),
        "taken_sum_pnl_pct": round(sum(x["pnl"] for x in taken), 4),
        "blocked": blocked, "gate_episodes": gate_episodes,
        "permanent_hit": permanent_hit,
        "mark_uses": marks_used, "mark_gaps": gap_marks,
        "mark_stale_over_120s": stale_marks, "mark_stale_over_300s": stale_over_300,
        "missing_net_entry": missing_candles,
    }


def summarize_blocked(blocked):
    losers = [b for b in blocked if b["pnl"] < 0]
    winners = [b for b in blocked if b["pnl"] > 0]
    flat = [b for b in blocked if b["pnl"] == 0]
    return {
        "n": len(blocked),
        "blocked_losers_n": len(losers),
        "blocked_losers_sum_pnl_pct": round(sum(b["pnl"] for b in losers), 4),
        "blocked_losers_avoided_pct": round(-sum(b["pnl"] for b in losers), 4),
        "blocked_winners_n": len(winners),
        "blocked_winners_sum_pnl_pct": round(sum(b["pnl"] for b in winners), 4),
        "blocked_flat_n": len(flat),
        "blocked_sum_pnl_pct": round(sum(b["pnl"] for b in blocked), 4),
        "ids": [{"id": b["id"], "pnl_pct": b["pnl"], "dd_at_entry": round(b.get("dd_at_entry") or 0, 4),
                 "reason": b.get("reason")} for b in blocked],
    }


def variant(res):
    out = {k: v for k, v in res.items() if k not in ("blocked",)}
    out["blocked_stats"] = summarize_blocked(res.get("blocked") or [])
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=None)
    ap.add_argument("--slots", type=int, default=SLOTS)
    ap.add_argument("--thresh", type=float, default=THRESH)
    ap.add_argument("--no-mtm", action="store_true")
    ap.add_argument("--limit", type=int, default=0)
    a = ap.parse_args()

    trades, bad, meta = load_trades()
    if a.limit:
        trades = trades[:a.limit]
    print("trades=%d bad=%d merged=%s" % (len(trades), len(bad), meta), file=sys.stderr)

    out = {"generated_at_kst": __import__("datetime").datetime.now(
               __import__("datetime").timezone(__import__("datetime").timedelta(hours=9))
           ).isoformat(timespec="seconds"),
           "config": {"slots": a.slots, "threshold_pct": a.thresh, "initial": INITIAL,
                      "exit_cost_one_way_pct": EXIT_COST * 100,
                      "source": {"gen3_window": str(GEN3), "archive": str(ARCH)}},
           "sample": {"n": len(trades), "meta": meta, "bad": bad,
                      "first_entry": trades[0]["entry_ep"] if trades else None,
                      "last_exit": max(t["exit_ep"] for t in trades) if trades else None},
           "variants": {}}

    base_r = realized_run(trades, a.slots, None, a.thresh)
    gate_r = realized_run(trades, a.slots, "state", a.thresh)
    perm_r = realized_run(trades, a.slots, "permanent", a.thresh)
    out["variants"]["realized_baseline"] = variant(base_r)
    out["variants"]["realized_gate25_state"] = variant(gate_r)
    out["variants"]["realized_gate25_permanent"] = variant(perm_r)

    candles = {}
    if not a.no_mtm:
        syms = {}
        for t in trades:
            if not t.get("symbol") or not t.get("net_entry"):
                continue
            lo, hi = syms.get(t["symbol"], (t["entry_ep"], t["exit_ep"]))
            syms[t["symbol"]] = (min(lo, t["entry_ep"]), max(hi, t["exit_ep"]))
        print("candle symbols=%d" % len(syms), file=sys.stderr)
        candles, dburl = load_candles([(s, lo, hi) for s, (lo, hi) in syms.items()])
        out["candle_coverage"] = {
            "symbols": len(syms),
            "symbols_with_rows": sum(1 for v in candles.values() if v),
            "rows": sum(len(v) for v in candles.values()),
            "db": dburl,
        }
        base_m = mtm_run(trades, candles, a.slots, None, a.thresh)
        gate_m = mtm_run(trades, candles, a.slots, "state", a.thresh)
        perm_m = mtm_run(trades, candles, a.slots, "permanent", a.thresh)
        out["variants"]["mtm_baseline"] = variant(base_m)
        out["variants"]["mtm_gate25_state"] = variant(gate_m)
        out["variants"]["mtm_gate25_permanent"] = variant(perm_m)

    # 1슬롯(전액·전 거래) 민감도 — 지시 고정 조건은 3슬롯, 이 값은 참고 열이다.
    seq_b = sequential_run(trades, None, a.thresh)
    seq_g = sequential_run(trades, "state", a.thresh)
    seq_p = sequential_run(trades, "permanent", a.thresh)
    out["variants"]["sequential1_baseline"] = variant(seq_b)
    out["variants"]["sequential1_gate25_state"] = variant(seq_g)
    out["variants"]["sequential1_gate25_permanent"] = variant(seq_p)

    # 임계 민감도 — 25%가 3슬롯에서 묶이는지/어디서부터 묶이는지.
    sweep = []
    for th in (2.0, 5.0, 7.5, 10.0, 12.5, 15.0, 20.0, 25.0):
        r = realized_run(trades, a.slots, "state", th)
        row = {"thresh_pct": th, "basis": "realized", "n_blocked": r["n_blocked"],
               "return_pct": r["return_pct"], "mdd_pct": r["mdd_pct"],
               "blocked": summarize_blocked(r["blocked"])}
        if not a.no_mtm and candles:
            m = mtm_run(trades, candles, a.slots, "state", th)
            row["mtm"] = {"n_blocked": m["n_blocked"], "return_pct": m["return_pct"],
                          "mdd_pct": m["mdd_pct"],
                          "blocked": summarize_blocked(m["blocked"])}
        sweep.append(row)
    out["threshold_sweep_3slot"] = sweep

    out["headline"] = {
        "realized_mdd_baseline_pct": base_r["mdd_pct"],
        "realized_gate_binds": gate_r["n_blocked"] > 0,
        "mtm_mdd_baseline_pct": out["variants"].get("mtm_baseline", {}).get("mdd_pct"),
        "mtm_gate_binds": (out["variants"].get("mtm_gate25_state", {}).get("blocked_stats", {})
                           .get("n", 0) > 0) if "mtm_gate25_state" in out["variants"] else None,
        "same_result_realized": (abs(base_r["return_pct"] - gate_r["return_pct"]) < 1e-9
                                 and gate_r["n_blocked"] == 0),
        "same_result_mtm": (("mtm_baseline" in out["variants"] and
                             abs(out["variants"]["mtm_baseline"]["return_pct"]
                                 - out["variants"]["mtm_gate25_state"]["return_pct"]) < 1e-9
                             and out["variants"]["mtm_gate25_state"]["blocked_stats"]["n"] == 0)),
    }
    s = json.dumps(out, ensure_ascii=False, indent=1)
    if a.out:
        Path(a.out).write_text(s, encoding="utf-8")
        print("wrote", a.out, file=sys.stderr)
    else:
        print(s)


if __name__ == "__main__":
    main()
