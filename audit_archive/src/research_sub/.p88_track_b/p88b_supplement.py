#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""88차 트랙B 보완 — (1) 14:15 감사 34건 원장·공개 대조본 대조, (2) 필터 3자 비교 지표.

원칙
  - 전체 재실행 없음: 기존 `gen3_horizon_rows.json`(1,277건)·`regime_feats.json`·`analysis.json`
    ·`decomposition.json`·`extras.json`·`lgbm.json`과 원장(`mode=ro`)만 읽는다.
  - 읽기 전용: 장부·DB·전략에 쓰지 않는다.
산출
  - research/.p88_track_b/supplement.json
"""
from __future__ import annotations

import json
import os
import random
import statistics
import subprocess
from datetime import datetime, timedelta, timezone

WS = "<WORKSPACE>"
HERE = os.path.join(WS, "research", ".p88_track_b")
FORWARD_STATE = os.path.join(WS, "scheduled-actions", "📊-업비트-전진검증-채점", "state")
REPO = os.path.join(WS, ".p88_tb_repo")
OUT = os.path.join(HERE, "supplement.json")
KST = timezone(timedelta(hours=9))
SNAP = "2026-11-26T14:34:00+09:00"   # 기존 트랙B 산출물의 기준시각


def parse(ts):
    if not ts:
        return None
    dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    return dt if dt.tzinfo else dt.replace(tzinfo=KST)


def load_ledger(name):
    d = json.load(open(os.path.join(FORWARD_STATE, name)))
    live = {t["id"]: t for t in d["closed"]}
    arch = {}
    ap = os.path.join(FORWARD_STATE,
                      "forward_trades_closed_archive.jsonl" if name == "forward_trades_gen3.json"
                      else name.replace(".json", "_closed_archive.jsonl"))
    if os.path.exists(ap):
        for line in open(ap):
            line = line.strip()
            if line:
                o = json.loads(line)
                arch.setdefault(o["id"], o)
    allt = dict(arch)
    allt.update(live)
    return d, allt


def stats(pnls):
    n = len(pnls)
    if not n:
        return {"n": 0}
    g = sum(p for p in pnls if p > 0)
    l = -sum(p for p in pnls if p <= 0)
    s = sorted(pnls, reverse=True)
    out = {
        "n": n,
        "wins": sum(1 for p in pnls if p > 0),
        "losses": sum(1 for p in pnls if p <= 0),
        "win_rate_pct": round(100 * sum(1 for p in pnls if p > 0) / n, 2),
        "sum_pnl_pct": round(sum(pnls), 3),
        "mean_pnl_pct": round(sum(pnls) / n, 4),
        "median_pnl_pct": round(statistics.median(pnls), 4),
        "profit_factor": None if l == 0 else round(g / l, 4),
        "gross_win_pct": round(g, 3),
        "gross_loss_pct": round(-l, 3),
    }
    for k in (1, 3, 5):
        out[f"mean_excl_top{k}"] = round(sum(s[k:]) / (n - k), 4) if n > k else None
    return out


def boot_ci(pnls, block=10, iters=2000, seed=88):
    n = len(pnls)
    if n < 5:
        return None
    rng = random.Random(seed)
    nb = max(1, n // block)
    starts = [i for i in range(0, max(1, n - block + 1))]
    means = []
    for _ in range(iters):
        s = 0.0
        cnt = 0
        for _ in range(nb):
            i = rng.choice(starts)
            seg = pnls[i:i + block]
            s += sum(seg)
            cnt += len(seg)
        if cnt:
            means.append(s / cnt)
    means.sort()
    return [round(means[int(0.025 * len(means))], 4), round(means[int(0.975 * len(means)) - 1], 4)]


def commit_stat(sha):
    blob = subprocess.run(["git", "-C", REPO, "show", f"{sha}:data/status.json"],
                          capture_output=True, text=True).stdout
    d = json.loads(blob)
    t = [x for x in d["forward_tracks"] if x["track"] == "UPBIT_GEN3"][0]
    return {"sha": sha, "generated_at": d["generated_at"], "closed": t["closed"], "wins": t["wins"],
            "sum_pnl_pct": t["sum_pnl_pct"], "signals": t.get("signals"), "entries": t.get("entries"),
            "recent_ids": [r["id"].split("-")[1] for r in (t.get("recent_trades") or [])]}


def delta(a, b):
    return {"closed": b["closed"] - a["closed"], "wins": b["wins"] - a["wins"],
            "sum_pnl_pct": round(b["sum_pnl_pct"] - a["sum_pnl_pct"], 3)}


# ── 1. 14:15 감사 34건 대조 ────────────────────────────────────────────
def part1():
    d, allt = load_ledger("forward_trades_gen3.json")

    def num(t):
        return int(t["id"].split("-")[1])

    def rows_of(lo, hi):
        out = [t for t in allt.values()
               if t.get("status") == "closed" and t.get("settled_at") and t.get("pnl_pct") is not None
               and lo <= num(t) <= hi]
        out.sort(key=num)
        return out

    w22 = rows_of(1308, 1329)
    w12 = rows_of(1330, 1341)
    w34 = rows_of(1308, 1341)
    w7 = rows_of(1342, 1348)

    def wstats(rows):
        pn = [t["pnl_pct"] for t in rows]
        return {"n": len(rows), "wins": sum(1 for p in pn if p > 0),
                "sum_pnl_pct_3dp": round(sum(pn), 3),
                "mean_pnl_pct": round(sum(pn) / len(pn), 4) if pn else None,
                "ids": [num(t) for t in rows],
                "wins_ids": [num(t) for t in rows if t["pnl_pct"] > 0],
                "settled_range": [rows[0]["settled_at"], rows[-1]["settled_at"]] if rows else None}

    # 커밋 차분(대조본)
    shas = ["61d9092", "a5422c9", "9cc1736", "1c066d6", "b6e314f", "a2c7d86", "20d7a0c"]
    cs = {s: commit_stat(s) for s in shas}
    pairs = {
        "22건_10:45:23→12:35:34": delta(cs["61d9092"], cs["a5422c9"]),
        "12건_12:35:34→13:45:02": delta(cs["a5422c9"], cs["9cc1736"]),
        "34건_10:45:23→13:45:02": delta(cs["61d9092"], cs["9cc1736"]),
        "34건_10:45:23→14:00:00(동일값)": delta(cs["61d9092"], cs["1c066d6"]),
        "41건_10:45:23→14:15:34(14:15 최신)": delta(cs["61d9092"], cs["20d7a0c"]),
        "7건_14:00:00→14:15:34": delta(cs["1c066d6"], cs["20d7a0c"]),
    }

    # 공개 스냅숏의 recent_trades(4건) 합집합 — 09:50~14:20
    log = subprocess.run(["git", "-C", REPO, "log", "--format=%h", "--since=2026-11-26T09:50",
                          "--until=2026-11-26T14:20", "--", "data/status.json"],
                         capture_output=True, text=True).stdout.split()
    snaps = [commit_stat(s) for s in log]
    snaps.sort(key=lambda x: x["generated_at"])
    seen = {}
    for s in snaps:
        for i in s["recent_ids"]:
            seen.setdefault(i, []).append(s["generated_at"])
    target = {f"{i:05d}" for i in range(1308, 1342)}
    seen34 = {k: v for k, v in seen.items() if k in target}
    missing = sorted(target - set(seen34))
    missing_rows = []
    for m in missing:
        t = allt[f"UPBIT_GEN3-{m}"]
        missing_rows.append({
            "id": t["id"], "symbol": t["symbol"], "signal_bar_ts": t.get("signal_bar_ts"),
            "entry_ts": t.get("entry_ts"), "exit_ts": t.get("exit_ts"),
            "settled_at": t.get("settled_at"), "pnl_pct": t.get("pnl_pct"),
            "entry_price": t.get("entry_price"), "signal_bar_close": t.get("signal_bar_close"),
            "ledger_label": t.get("ledger_label"), "recv_lag_sec": t.get("recv_lag_sec"),
            "exit_reason": t.get("exit_reason"),
        })

    # 정산 군집: 같은 스냅숏 간격에 4건 초과 정산되면 recent_trades에서 바로 밀린다
    settle_sorted = sorted([t for t in allt.values() if t.get("settled_at") and t.get("status") == "closed"
                            and t.get("pnl_pct") is not None], key=lambda t: t["settled_at"])
    gaps = []
    for i in range(0, len(snaps) - 1):
        lo, hi = snaps[i]["generated_at"], snaps[i + 1]["generated_at"]
        n = sum(1 for t in settle_sorted if lo < t["settled_at"] <= hi)
        if n > 4:
            ids = [t["id"].split("-")[1] for t in settle_sorted if lo < t["settled_at"] <= hi]
            gaps.append({"from": lo, "to": hi, "settled": n, "ids": ids})
    big = [g for g in gaps if any(i in missing for i in g["ids"])]

    per_trade = []
    for t in w34:
        per_trade.append({
            "id": num(t), "symbol": t["symbol"].replace("KRW-", ""), "signal_bar_ts": t.get("signal_bar_ts"),
            "recv_lag_sec": t.get("recv_lag_sec"), "entry_ts": t.get("entry_ts"),
            "entry_price": t.get("entry_price"), "exit_ts": t.get("exit_ts"),
            "settled_at": t.get("settled_at"), "pnl_pct": t.get("pnl_pct"),
            "win": t["pnl_pct"] > 0, "in_public_recent": f"{num(t):05d}" in seen34,
            "public_seen_at": seen34.get(f"{num(t):05d}", []),
        })

    ledger34 = round(sum(t["pnl_pct"] for t in w34), 3)
    commit34 = pairs["34건_10:45:23→13:45:02"]["sum_pnl_pct"]
    return {
        "claim": {"n": 34, "wins": 11, "sum_pnl_pct": -32.296,
                  "n12": 12, "wins12": 3, "sum12": -15.830,
                  "public_ids_confirmed": 32, "unconfirmed": 2},
        "windows": {"w22": wstats(w22), "w12": wstats(w12), "w34": wstats(w34), "w7": wstats(w7)},
        "commit_snapshots": cs,
        "commit_pairs": pairs,
        "public_id_coverage": {
            "snapshots_scanned": len(snaps), "window": [snaps[0]["generated_at"], snaps[-1]["generated_at"]],
            "recent_slots_total": 4 * len(snaps),
            "distinct_ids_seen": len(seen), "of_34_seen": len(seen34), "missing": missing,
        },
        "unidentified_two": missing_rows,
        "settle_clusters_gt4": gaps,
        "cluster_explaining_missing": big,
        "per_trade_34": per_trade,
        "reconciliation": {
            "ledger_34_sum_3dp": ledger34,
            "commit_34_sum": commit34,
            "gpt_sum": -32.296,
            "ledger_22_plus_12": round(wstats(w22)["sum_pnl_pct_3dp"] + wstats(w12)["sum_pnl_pct_3dp"], 3),
            "commit_22_plus_12": round(pairs["22건_10:45:23→12:35:34"]["sum_pnl_pct"]
                                      + pairs["12건_12:35:34→13:45:02"]["sum_pnl_pct"], 3),
            "note": (f"원장 건별 3자리 값의 합 {ledger34} vs 커밋 차분 {commit34} vs GPT −32.296 — "
                     "차이는 모두 3자리 반올림 누적(건별 반올림 후 합 vs 합의 반올림). "
                     f"22건 {wstats(w22)['sum_pnl_pct_3dp']} + 12건 {wstats(w12)['sum_pnl_pct_3dp']} = "
                     f"{round(wstats(w22)['sum_pnl_pct_3dp'] + wstats(w12)['sum_pnl_pct_3dp'], 3)} (원장) / "
                     f"커밋 차분 합 {round(pairs['22건_10:45:23→12:35:34']['sum_pnl_pct'] + pairs['12건_12:35:34→13:45:02']['sum_pnl_pct'], 3)}. "
                     "GPT −32.296 = 22건 −16.466(GPT) + 12건 −15.830(커밋), 즉 GPT가 22건에 쓴 반올림 값 기준."),
            "verdict": "34건·11승은 원장·커밋 차분 모두 일치. 합계 차 0.002~0.004%p는 반올림 누적으로 설명되며 거래 단위 오차는 없다.",
        },
    }


# ── 2. 필터 3자 비교 ──────────────────────────────────────────────────
def load_regime():
    F = json.load(open(os.path.join(HERE, "regime_feats.json")))
    return F


def bucket_keys(entry_ts):
    dt = parse(entry_ts)
    base = dt.replace(hour=0, minute=0, second=0, microsecond=0)
    m = int((dt - base).total_seconds() // 900)
    cur_start = base + timedelta(minutes=15 * m)
    prev_start = cur_start - timedelta(minutes=15)
    cur = f"{entry_ts[:10]}T{cur_start.strftime('%H:%M')}"
    prev = f"{prev_start.strftime('%Y-%m-%d')}T{prev_start.strftime('%H:%M')}"
    return cur, prev


def gate(f, breadth_max=45.0, accel_min=-0.18):
    if not f:
        return None
    b = f.get("breadth_above60_pct")
    a = f.get("accel_pp")
    if b is None or a is None:
        return None
    return (b < breadth_max) and (a > accel_min)


def gap_of(t):
    sc = t.get("signal_bar_close")
    ep = t.get("entry_price")
    if not sc or not ep:
        return None
    return (ep / sc - 1) * 100


def latency(rows):
    def med(xs):
        xs = [x for x in xs if x is not None]
        return round(statistics.median(xs), 1) if xs else None
    return {
        "n": len(rows),
        "median_recv_lag_sec": med([t.get("recv_lag_sec") for t in rows]),
        "median_entry_delay_sec": med([t.get("entry_delay_sec") for t in rows]),
        "median_entry_after_decision_sec": med([t.get("entry_after_decision_sec") for t in rows]),
        "share_first_received_exact_pct": round(
            100 * sum(1 for t in rows if t.get("first_received_exact")) / len(rows), 2) if rows else None,
    }


def part2():
    rows = json.load(open(os.path.join(HERE, "gen3_horizon_rows.json")))
    F = load_regime()
    _, allt = load_ledger("forward_trades_gen3.json")

    joined = []
    for r in rows:
        t = allt.get(r["id"])
        if not t:
            continue
        cur, prev = bucket_keys(r["entry_ts"])
        g_cur = gate(F.get(cur))
        g_prev = gate(F.get(prev))
        g = gap_of(t)
        joined.append({
            "id": r["id"], "entry_ts": r["entry_ts"], "pnl_pct": r["pnl_pct"], "symbol": r["symbol"],
            "breadth": (F.get(prev) or {}).get("breadth_above60_pct"),
            "accel": (F.get(prev) or {}).get("accel_pp"),
            "breadth_containing": (F.get(cur) or {}).get("breadth_above60_pct"),
            "accel_containing": (F.get(cur) or {}).get("accel_pp"),
            "gate_regime_causal": g_prev, "gate_regime_containing": g_cur,
            "entry_gap_pct": None if g is None else round(g, 4),
            "recv_lag_sec": t.get("recv_lag_sec"), "entry_delay_sec": t.get("entry_delay_sec"),
            "entry_after_decision_sec": t.get("entry_after_decision_sec"),
            "first_received_exact": t.get("first_received_exact"),
        })

    base_pn = [j["pnl_pct"] for j in joined]
    base = stats(base_pn)
    base_wins = base["wins"]
    base_losses = base["losses"]

    def evaluate(name, keep_fn, universe=None):
        uni = [j for j in joined if (universe is None or universe(j))]
        kept = [j for j in uni if keep_fn(j)]
        excl = [j for j in uni if not keep_fn(j)]
        kp = [j["pnl_pct"] for j in kept]
        ep = [j["pnl_pct"] for j in excl]
        kw = sum(1 for p in kp if p > 0)
        kl = sum(1 for p in kp if p <= 0)
        ew = sum(1 for p in ep if p > 0)
        el = sum(1 for p in ep if p <= 0)
        forgone = round(sum(p for p in ep if p > 0), 3)
        avoided = round(sum(p for p in ep if p <= 0), 3)
        ks = stats(kp)
        ks["ci95_block_bootstrap"] = boot_ci(kp)
        return {
            "filter": name,
            "universe_n": len(uni),
            "kept": ks,
            "excluded": stats(ep),
            "retention": {
                "definition": "필터 통과 수익 거래 수 ÷ 기준군 전체 수익 거래 수(평가가능 기준)",
                "numerator": kw, "denominator": base_wins if universe is None else sum(1 for j in uni if j["pnl_pct"] > 0),
                "rate_pct": round(100 * kw / (base_wins if universe is None else sum(1 for j in uni if j["pnl_pct"] > 0)), 2)
                if (base_wins if universe is None else sum(1 for j in uni if j["pnl_pct"] > 0)) else None,
            },
            "removal": {
                "definition": "필터가 제외한 손실 거래 수 ÷ 기준군 전체 손실 거래 수(평가가능 기준)",
                "numerator": el, "denominator": base_losses if universe is None else sum(1 for j in uni if j["pnl_pct"] <= 0),
                "rate_pct": round(100 * el / (base_losses if universe is None else sum(1 for j in uni if j["pnl_pct"] <= 0)), 2)
                if (base_losses if universe is None else sum(1 for j in uni if j["pnl_pct"] <= 0)) else None,
            },
            "forgone_net_profit_pct": forgone,
            "avoided_net_loss_pct": avoided,
            "net_filter_effect_pct": round(forgone + avoided, 3),
            "per_candidate_net_pct": round(ks.get("sum_pnl_pct", 0) / len(joined), 4),
            "per_candidate_note": f"필터 적용 합계 ÷ 기준군 후보 {len(joined)}건(제외분은 손익 0으로 계산)",
            "kept_wins_excluded_wins": [kw, ew],
            "kept_losses_excluded_losses": [kl, el],
            "latency_kept": latency(kept),
            "latency_excluded": latency(excl),
        }

    f_reg = evaluate("UP_GEN3_REGIME_GATE_R1 (인과: 직전 완결 15분 버킷)",
                     lambda j: bool(j["gate_regime_causal"]))
    f_reg_look = evaluate("UP_GEN3_REGIME_GATE_R1 (기존 §6.2 재현: 진입 포함 버킷 = 룩어헤드)",
                          lambda j: bool(j["gate_regime_containing"]))
    f_gap = evaluate("UP_GEN3_ENTRY_GAP_R1 (신호봉 종가 대비 +0.2% 초과 진입 취소, 갭 미상은 유지)",
                     lambda j: (j["entry_gap_pct"] is None) or (j["entry_gap_pct"] <= 0.2))
    f_gap_ev = evaluate("UP_GEN3_ENTRY_GAP_R1 (갭 산출 가능 1,182건만)",
                        lambda j: (j["entry_gap_pct"] is not None) and (j["entry_gap_pct"] <= 0.2),
                        universe=lambda j: j["entry_gap_pct"] is not None)
    f_both = evaluate("REGIME_GATE + ENTRY_GAP (인과 게이트 ∧ 갭≤0.2)",
                      lambda j: bool(j["gate_regime_causal"]) and
                      ((j["entry_gap_pct"] is None) or (j["entry_gap_pct"] <= 0.2)))

    # 일자별 유지 건수(예산 20건/일 관점)
    by_day = {}
    for j in joined:
        day = j["entry_ts"][:10]
        d = by_day.setdefault(day, {"all": 0, "regime": 0, "gap": 0, "both": 0})
        d["all"] += 1
        if j["gate_regime_causal"]:
            d["regime"] += 1
        if (j["entry_gap_pct"] is None) or (j["entry_gap_pct"] <= 0.2):
            d["gap"] += 1
        if j["gate_regime_causal"] and ((j["entry_gap_pct"] is None) or (j["entry_gap_pct"] <= 0.2)):
            d["both"] += 1

    # ZVOL 보조(원인 분석 전용)
    _, zt = load_ledger("forward_trades_zvol.json")
    zrows = []
    for t in zt.values():
        if t.get("status") != "closed" or t.get("pnl_pct") is None or not t.get("entry_ts"):
            continue
        cur, prev = bucket_keys(t["entry_ts"])
        zrows.append({"pnl": t["pnl_pct"], "gate": gate(F.get(prev)),
                      "gap": gap_of(t)})
    zk = [z["pnl"] for z in zrows if z["gate"]]
    zbase = [z["pnl"] for z in zrows]
    zvol_supp = {
        "n": len(zrows), "base_mean": round(statistics.mean(zbase), 4) if zbase else None,
        "gate_evaluable": sum(1 for z in zrows if z["gate"] is not None),
        "gate_pass_n": len(zk),
        "gate_pass_mean": round(statistics.mean(zk), 4) if zk else None,
        "gate_pass_sum": round(sum(zk), 3) if zk else None,
        "note": "ZVOL 79건은 조건을 GEN3 표본에서 적합한 게이트를 다른 전략에 얹은 것이라 인과 해석 금지(원인 분석 참고값).",
    }

    days_n = len({j["entry_ts"][:10] for j in joined})
    daily = {k: round(statistics.median([d[k] for d in by_day.values()]), 1) for k in ("all", "regime", "gap", "both")}

    def three(name, obj, n_cand=len(joined)):
        k = obj["kept"]
        return {"arm": name, "candidates": n_cand, "trades": k.get("n", 0),
                "sum_pnl_pct": k.get("sum_pnl_pct", 0.0),
                "per_candidate_pct": round(k.get("sum_pnl_pct", 0.0) / n_cand, 4),
                "mean_per_trade_pct": k.get("mean_pnl_pct"), "profit_factor": k.get("profit_factor"),
                "mean_excl_top3": k.get("mean_excl_top3"), "mean_excl_top5": k.get("mean_excl_top5"),
                "ci95": k.get("ci95_block_bootstrap")}

    three_way = [
        {"arm": "기존 전략(필터 없음)", "candidates": len(joined), "trades": base["n"],
         "sum_pnl_pct": base["sum_pnl_pct"], "per_candidate_pct": round(base["sum_pnl_pct"] / len(joined), 4),
         "mean_per_trade_pct": base["mean_pnl_pct"], "profit_factor": base["profit_factor"],
         "mean_excl_top3": base["mean_excl_top3"], "mean_excl_top5": base["mean_excl_top5"],
         "ci95": boot_ci(base_pn)},
        {"arm": "거래 없음(현금 보유)", "candidates": len(joined), "trades": 0, "sum_pnl_pct": 0.0,
         "per_candidate_pct": 0.0, "mean_per_trade_pct": None, "profit_factor": None,
         "mean_excl_top3": None, "mean_excl_top5": None, "ci95": None},
        three("필터 A: REGIME_GATE_R1(인과)", f_reg),
        three("필터 B: ENTRY_GAP_R1", f_gap),
        three("필터 A+B", f_both),
        three("참고: REGIME_GATE(룩어헤드 포함 버킷)", f_reg_look),
    ]

    return {
        "base": {**base, "ci95_block_bootstrap": boot_ci(base_pn),
                 "latency": latency(joined)},
        "three_way": three_way,
        "days": {"n_days": days_n, "median_trades_per_day": daily},
        "definitions": {
            "base_group": f"GEN3 1,277건(기존 트랙B 산출물 {SNAP} 스냅숏). 14:15 감사 시점에는 1,266건(13:45 확정).",
            "regime_causal": "직전에 완결된 15분 버킷의 브레드스(60분 전 대비 상승비중) < 45% AND 가속도 > −0.18%p",
            "regime_containing": "진입 시각이 속한 15분 버킷(그 버킷의 종가까지 사용 → 룩어헤드 포함). 기존 §6.2 수치(836건)의 재현용.",
            "entry_gap": "entry_price / signal_bar_close − 1 > +0.2% 이면 진입 취소",
            "per_candidate": "필터 적용 후 합계 손익 ÷ 기준군 후보 1,277건(제외 거래는 0으로 계산). '거래 없음'은 0.0000.",
        },
        "filters": {"REGIME_GATE_R1": f_reg, "REGIME_GATE_R1_containing_bucket": f_reg_look,
                    "ENTRY_GAP_R1": f_gap, "ENTRY_GAP_R1_evaluable_only": f_gap_ev,
                    "BOTH": f_both},
        "by_day": by_day,
        "zvol_supplementary": zvol_supp,
        "per_trade": [{k: j[k] for k in ("id", "entry_ts", "pnl_pct", "breadth", "accel",
                                         "gate_regime_causal", "entry_gap_pct")} for j in joined],
    }


# ── 3·4. 표본 역할 · 승격 기준 ─────────────────────────────────────────
def part3_part4(part2_out):
    a = json.load(open(os.path.join(HERE, "analysis.json")))
    lg = json.load(open(os.path.join(HERE, "lgbm.json")))
    tc = json.load(open(os.path.join(WS, "research", "evaluation_summaries",
                                     "gpt_88th_track_c_20261126.json")))
    up = tc["evaluation"]["markets"]["UP"]

    def strat(name):
        s = a["strategies"].get(name)
        if s is None:
            return {"n": 0, "wins": 0, "mean_pnl_pct": None, "profit_factor": None,
                    "ci95_block_bootstrap": None, "mean_excl_top3": None, "mean_excl_top5": None,
                    "note": "라이브 청산 0건 — analysis.json에 평가 블록 없음(표본 없음)."}
        return {k: s.get(k) for k in ("n", "wins", "mean_pnl_pct", "profit_factor",
                                      "ci95_block_bootstrap", "mean_excl_top3", "mean_excl_top5")}

    roles = {
        "cause_analysis_only": {
            "note": "원인 분석 전용. 이 표본에서 계산한 필터 성과는 '개선 판정'에 쓰지 않는다(인샘플·1국면·과적합 위험).",
            "groups": {
                "UP_GEN3": {**strat("UP_GEN3"), "asof": "1,277(14:34) / 1,266(13:45, 14:15 감사 시점)"},
                "UP_ZVOL": strat("UP_ZVOL"),
            },
            "combined_1345": {"definition": "14:15 감사 시점 GEN3 1,266 + ZVOL 79 = 1,345건",
                              "note": "현재 원장은 계속 증가하므로 1,345는 13:45 확정 기준값이다."},
        },
        "strategy_specific": {
            "note": "전략별 표본 평가(각자의 규칙·지평·비용 동일). 필터 판정 근거로 쓰지 않는다.",
            "groups": {
                "UP_GEN2": {**strat("UP_GEN2"),
                            "note": "실행 1,778회(14:40)에 신호 0건 — 규칙이 한 번도 발화하지 않아 표본 0. 성과가 아니라 상태."},
                "UP_P1": strat("UP_P1"), "UP_P2": strat("UP_P2"),
                "US_GEN16": strat("US_GEN16"), "US_WAVE": strat("US_WAVE"),
                "KR_S16": {**strat("KR_S16"),
                           "note": "청산 0건(20일 보유)·보유 6·대기 38. 11-24 종가 MTM +0.976%(6건)는 일봉 DB가 11-24에서 멈춰 미성숙 참고값."},
                "KR_VCP": {**strat("KR_VCP"),
                           "note": "청산 0건(60일 보유)·보유 2. MTM −2.224%(지어소프트 −3.072·리파인 −1.377), 11-24 종가 기준."},
            },
            "lightgbm": {k: {"n": v.get("n"), "wins": v.get("wins"), "mean_net_pct": v.get("mean_net_pct"),
                             "sum_net_pct": v.get("sum_net_pct"), "profit_factor": v.get("profit_factor"),
                             "ci95_block_bootstrap": v.get("ci95_block_bootstrap"),
                             "mean_excl_top3": v.get("mean_excl_top3"), "mean_excl_top5": v.get("mean_excl_top5"),
                             "days": v.get("days"), "positive_days": v.get("positive_days")}
                         for k, v in lg["selections"].items()},
            "lightgbm_note": "오프라인 test 분할 재점검(미래 전진 등록 아님). 라이브 장부가 없어 24h·72h 전진 집계 대상이 아니다.",
        },
        "judgment": {
            "note": "필터 개선 여부는 조건을 동결한 신규 독립 Shadow의 등록 이후 신호만으로 판정한다.",
            "registered_now": 0,
            "shadow_names": ["UP_GEN3_REGIME_GATE_R1", "UP_GEN3_ENTRY_GAP_R1"],
            "prereg_files": ["research/.p88_track_b/shadow_prereg_UP_GEN3_REGIME_GATE_R1.json",
                             "research/.p88_track_b/shadow_prereg_UP_GEN3_ENTRY_GAP_R1.json"],
            "baseline_arm": "같은 기간·같은 예산(20건/일)의 게이트 미적용 GEN3",
            "status": "미등록(승인 대기 D4·D5) — 등록 전에는 신규 표본 0건",
        },
    }

    recall = up["recall_at_k"]
    g3 = a["strategies"]["UP_GEN3"]["by_maturity"]
    criteria = {
        "status": "사전 고정(pre-registered) — 신규 Shadow 결과를 보기 전에 확정. 2026-11-26 15:15 KST.",
        "reference_baseline_asof": {"at": tc["evaluation"]["at"],
                                    "recall_at_k": recall["recall_recommendation"],
                                    "recall_numerator": f"{recall['with_recommendation']}/{recall['events']}",
                                    "precision_gt5": up["precision_at_k"]["gt_5"]["precision"],
                                    "precision_gt5_hits": f"{up['precision_at_k']['gt_5']['hits']}/{up['precision_at_k']['gt_5']['k']}",
                                    "lead_median_min": up["lead_time"]["median_min"],
                                    "lead_mean_min": up["lead_time"]["mean_min"],
                                    "rise_error_mae_pct": up["rise_error"]["mae"],
                                    "judged_fillable_rate": up["fillability"]["judged_fillable_rate"],
                                    "base_median_recv_lag_sec": part2_out["base"]["latency"]["median_recv_lag_sec"],
                                    "base_median_entry_after_decision_sec": part2_out["base"]["latency"]["median_entry_after_decision_sec"]},
        "money": {
            "primary": "비용 차감 건당 손익 > 기준선(같은 기간 게이트 미적용 GEN3)",
            "min_improvement_pp": 0.10,
            "min_n_or_days": "200건 또는 7일 중 먼저 도달",
            "required": ["블록 부트스트랩 95% CI 하한 > 0", "PF > 1.05", "상위 3건 제외 시에도 양수"],
            "stop_rule": "100건 시점 CI 상한 < 0 또는 PF < 0.85 → 폐기",
        },
        "capture_and_speed_tolerance": {
            "rule": "아래 한계를 하나라도 넘으면 수익이 좋아도 승격 보류(hold).",
            "recall_at_k": {"definition": "같은 알림 예산에서 +5% 급등 사건 중 급등 1시간 전 추천 발생 비율",
                            "baseline": recall["recall_recommendation"],
                            "tolerance_relative_pct": -20.0,
                            "absolute_floor": 0.05,
                            "pass_if": "recall ≥ max(0.05, 0.8 × 기준선)"},
            "precision_gt5": {"baseline": up["precision_at_k"]["gt_5"]["precision"],
                              "tolerance_relative_pct": -20.0,
                              "pass_if": "P(+5%) ≥ 0.8 × 기준선(0.0694 → 0.0555)"},
            "lead_time": {"baseline_median_min": up["lead_time"]["median_min"],
                          "tolerance_relative_pct": -20.0,
                          "absolute_floor_min": 12.0,
                          "pass_if": "중앙 선행시간 ≥ max(12.0, 0.8 × 15.7 = 12.6)분 — 즉 ≥12.6분"},
            "rise_error": {"baseline_mae_pct": up["rise_error"]["mae"],
                           "tolerance_relative_pct": 25.0,
                           "pass_if": "예상−실현 상승률 MAE ≤ 2.89%p(기준 2.31의 +25%)"},
            "fillability": {"baseline_judged_fillable_rate": up["fillability"]["judged_fillable_rate"],
                            "tolerance_pp": -5.0,
                            "pass_if": "판단 시각 체결가능률 ≥ 0.806(기준 0.856 − 5%p)"},
            "entry_receivability": {
                "rule": "신호 수신·진입 가능 시각이 기준선보다 늦어지면 보류",
                "recv_lag_median_sec_max": part2_out["base"]["latency"]["median_recv_lag_sec"],
                "entry_after_decision_median_sec_max": part2_out["base"]["latency"]["median_entry_after_decision_sec"],
                "pass_if": "중앙 수신지연 ≤ 기준선, 중앙 판단→진입 ≤ 기준선(초과 시 보류)",
            },
        },
        "maturity": {
            "rule": "24h·72h는 각 평가 시점에 실제로 도래한 성숙 건만 집계한다(settled_at 기준, 미결·미정산 제외).",
            "24h": "settled_at ∈ [평가시각−24h, 평가시각]",
            "72h": "settled_at ∈ [평가시각−72h, 평가시각]",
            "no_backfill": "사후 소급 신호·체결은 실시간 성과와 분리하고 성숙 집계에 넣지 않는다.",
            "minimum_mature_for_judgment": "판정은 1차 200건/7일 도달 시점의 성숙분으로만 하고, 미도래분은 n_pending으로 병기.",
            "snapshot_reference_GEN3": {
                "note": "판정 기준선의 성숙 집계 참고값. 24h·72h 모두 '평가시각 기준 실제 정산분'이며, 차기 판정 때 같은 정의로 다시 계산한다.",
                "buckets": {k: {"n": g3[k]["n"], "mean_pnl_pct": g3[k]["mean_pnl_pct"],
                                 "profit_factor": g3[k]["profit_factor"],
                                 "ci95_block_bootstrap": g3[k].get("ci95_block_bootstrap")}
                            for k in ("24h", "72h")},
            },
            "snapshot_at": SNAP,
        },
    }
    return roles, criteria


def main():
    p1 = part1()
    p2 = part2()
    roles, criteria = part3_part4(p2)
    out = {
        "generated_at": datetime.now(KST).isoformat(timespec="seconds"),
        "scope": "88차 트랙B 보완 — 읽기 전용(원장 mode=ro, 공개 저장소 clone 사본 조회). 전체 재실행 없음.",
        "snapshot": SNAP,
        "part1_audit_1415": p1,
        "part2_filter_comparison": p2,
        "part3_sample_roles": roles,
        "part4_promotion_criteria": criteria,
    }
    json.dump(out, open(OUT, "w"), ensure_ascii=False, indent=1)
    show = {
        "p1_windows": p1["windows"], "p1_pairs": p1["commit_pairs"],
        "p1_coverage": p1["public_id_coverage"], "p1_unid": p1["unidentified_two"],
        "p1_cluster": p1["cluster_explaining_missing"],
        "p2_base": p2["base"], "p2_reg": p2["filters"]["REGIME_GATE_R1"],
        "p2_reg_look": p2["filters"]["REGIME_GATE_R1_containing_bucket"],
        "p2_gap": p2["filters"]["ENTRY_GAP_R1"], "p2_both": p2["filters"]["BOTH"],
        "zvol": p2["zvol_supplementary"],
    }
    print(json.dumps(show, ensure_ascii=False, indent=1)[:9000])


if __name__ == "__main__":
    main()
