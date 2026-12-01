#!/usr/bin/env python3
"""94차 ② 특징 비교 + 후보 조건 1차 OOS (읽기 전용)."""
import json
import math
import random
from collections import defaultdict
from statistics import median

random.seed(20261127)

FEATS = ["r15", "r30", "r60", "r120", "day_pos", "dist_high_pct", "day_ret_pct",
         "turnover60_krw", "vol_accel", "btc_r30", "btc_r60", "kst_hour", "minute_of_day",
         "recv_lag_sec", "entry_delay_sec", "log10_price"]


def vals(rows, f):
    out = []
    for r in rows:
        v = r.get(f)
        if isinstance(v, (int, float)):
            out.append(v)
    return out


def q(xs, p):
    if not xs:
        return None
    xs = sorted(xs)
    k = (len(xs) - 1) * p
    f, c = math.floor(k), math.ceil(k)
    return xs[f] if f == c else xs[f] * (c - k) + xs[c] * (k - f)


def desc(rows, f):
    xs = vals(rows, f)
    if not xs:
        return {"n": 0}
    return {"n": len(xs), "mean": round(sum(xs) / len(xs), 4), "p10": round(q(xs, 0.1), 4),
            "p25": round(q(xs, 0.25), 4), "median": round(median(xs), 4),
            "p75": round(q(xs, 0.75), 4), "p90": round(q(xs, 0.9), 4)}


def boot_diff(a, b, iters=8000):
    """mean(a) - mean(b) 부트스트랩 95% CI (독립 이표본)."""
    if len(a) < 3 or len(b) < 3:
        return None
    def m(x):
        return sum(x) / len(x)
    diffs = []
    for _ in range(iters):
        sa = [a[random.randrange(len(a))] for _ in range(len(a))]
        sb = [b[random.randrange(len(b))] for _ in range(len(b))]
        diffs.append(m(sa) - m(sb))
    diffs.sort()
    return [round(diffs[int(iters * 0.025)], 4), round(diffs[int(iters * 0.975)], 4)]


def pnl(rows):
    return [r["pnl_pct"] for r in rows if r.get("feature_status") == "ok"]


def main():
    d = json.load(open("p94_features.json", encoding="utf-8"))
    base = [r for r in d["base"] if r.get("feature_status") == "ok"]
    new = [r for r in d["new"] if r.get("feature_status") == "ok"]
    after = [r for r in d["after"] if r.get("feature_status") == "ok"]
    today_pre = [r for r in base if (r.get("settled_at") or "") >= "2026-11-27T00:00:00"]
    prev_days = [r for r in base if (r.get("settled_at") or "") < "2026-11-27T00:00:00"]

    res = {"n": {"base": len(base), "new": len(new), "after": len(after),
                 "today_pre": len(today_pre), "prev_days": len(prev_days)}, "features": {}}
    for f in FEATS:
        row = {"new": desc(new, f), "base": desc(base, f),
               "today_pre": desc(today_pre, f), "prev_days": desc(prev_days, f)}
        row["diff_new_minus_base"] = (round(row["new"]["mean"] - row["base"]["mean"], 4)
                                      if row["new"].get("n") and row["base"].get("n") else None)
        row["ci_new_minus_base"] = boot_diff(vals(new, f), vals(base, f))
        row["ci_new_minus_today_pre"] = boot_diff(vals(new, f), vals(today_pre, f))
        res["features"][f] = row

    # ---- 후보 조건 (진입 전 판단 가능한 단순 임계값) — 기존 1,473 에서 OOS 평가
    def eval_rule(rows, fn):
        sel = [r for r in rows if fn(r)]
        if not sel:
            return {"n": 0}
        p = pnl(sel)
        w = [x for x in p if x > 0]
        return {"n": len(sel), "wins": len(w), "win_rate": round(100 * len(w) / len(sel), 1),
                "sum": round(sum(p), 3), "avg": round(sum(p) / len(sel), 4),
                "ex_top3_avg": round(sum(sorted(p, reverse=True)[3:]) / max(1, len(p) - 3), 4)}

    rules = {
        "btc_r60>0 (시장 방향 상승)": lambda r: (r.get("btc_r60") or -99) > 0,
        "btc_r60>0.2": lambda r: (r.get("btc_r60") or -99) > 0.2,
        "day_pos>0.5 (당일 상단 절반)": lambda r: (r.get("day_pos") if r.get("day_pos") is not None else -1) > 0.5,
        "day_pos>0.7": lambda r: (r.get("day_pos") if r.get("day_pos") is not None else -1) > 0.7,
        "r60>0 (이미 상승 중)": lambda r: (r.get("r60") or -99) > 0,
        "r60<-1 (눌림)": lambda r: (r.get("r60") or 99) < -1,
        "r15>0.3 (단기 가속)": lambda r: (r.get("r15") or -99) > 0.3,
        "vol_accel>1.5": lambda r: (r.get("vol_accel") or 0) > 1.5,
        "turnover60>3억": lambda r: (r.get("turnover60_krw") or 0) > 3e8,
        "recv_lag<=120 (지연 작음)": lambda r: (r.get("recv_lag_sec") if r.get("recv_lag_sec") is not None else 9e9) <= 120,
        "9~12시": lambda r: 9 <= (r.get("kst_hour") or -1) < 12,
        "btc_r60>0 & day_pos>0.5": lambda r: (r.get("btc_r60") or -99) > 0 and (r.get("day_pos") if r.get("day_pos") is not None else -1) > 0.5,
    }
    res["rules"] = {}
    for name, fn in rules.items():
        res["rules"][name] = {"new40": eval_rule(new, fn), "base1473": eval_rule(base, fn),
                              "prev_days": eval_rule(prev_days, fn), "today_pre": eval_rule(today_pre, fn),
                              "after12": eval_rule(after, fn)}
        # 대조군(조건 미충족) 도 함께
        res["rules"][name]["base_nomatch"] = eval_rule(base, lambda r, f=fn: not f(r))

    # ---- 일자 블록별 성과 (기존 1,473 을 날짜로 쪼갬)
    byday = defaultdict(list)
    for r in base:
        byday[(r.get("settled_at") or "")[:10]].append(r["pnl_pct"])
    res["base_by_day"] = {k: {"n": len(v), "sum": round(sum(v), 2), "avg": round(sum(v) / len(v), 4),
                              "win_rate": round(100 * sum(1 for x in v if x > 0) / len(v), 1)}
                          for k, v in sorted(byday.items())}

    # ---- 시간대(4시간 블록)별
    def blk(rows):
        g = defaultdict(list)
        for r in rows:
            h = r.get("kst_hour")
            g[(h // 4) * 4 if h is not None else -1].append(r["pnl_pct"])
        return {f"{k:02d}-{k+3:02d}h": {"n": len(v), "avg": round(sum(v) / len(v), 4),
                                         "win_rate": round(100 * sum(1 for x in v if x > 0) / len(v), 1)}
                for k, v in sorted(g.items())}
    res["hour_blocks"] = {"new40": blk(new), "base1473": blk(base)}

    print(json.dumps(res, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
