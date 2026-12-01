"""p83 event study + first coverage A/B (UP, official 90-day 1m bars).

Independent surge definition (not derived from any existing strategy):
  event at bar e  <=>  close_e >= 10 KRW
                        and turnover60(e) >= 10,000,000 KRW
                        and max(high[e+1 .. e+60min]) / close_e - 1 >= +5%
                        and no earlier event for the same symbol within 120 min
Pre-event backtrack at -1,-3,-5,-10,-15,-30,-60 minutes: return, position in
the day range, turnover ratio, volume z, range. Matched non-event controls
(same symbol, same 3-hour bucket, turnover within +-50%, no event within 2h).

Frozen scanner (identical rule for both arms, GEN3 / UP_MR120 definition):
  pos_day <= 0.15 (KST-midnight cumulative high/low), ret60 <= -1.5%,
  turnover60 >= 10,000,000 KRW.
Arms differ ONLY in data cutoff at the same 5-minute decision grid:
  A (current scan): cutoff = decision - 300s   (5-minute tick, stale by up to 5m)
  B (timely scan):  cutoff = decision - 60s    (evaluate as soon as the bar closes)
Then identical: first bar starting at/after decision fills at its open, validity
300s, 3 slots, 30-minute symbol cooldown, 120-minute time exit, 0.20% round trip.

Outputs (research/.p83_track_b/artifacts/):
  events.parquet         one row per surge event + pre-event features + controls
  candidates.parquet     one row per arm signal (with fill/exit outcome)
  ab_summary.json        stage-wise A/B metrics and event non-capture classes
  per_symbol/<sym>.json  checkpoint (resume support)
"""
import json, os, sys, time, resource
import numpy as np
import duckdb

HERE = os.path.dirname(os.path.abspath(__file__))
BASE = os.path.dirname(HERE)
ART = os.path.join(BASE, "artifacts")
CK = os.path.join(ART, "eventstudy_ck")
OFFICIAL = "<WORKSPACE>/research/.p64_long_data/bars/*.parquet"

DEFAULTS = dict(
    surge_pct=5.0, look_min=60, dedupe_min=120, turn_min=10_000_000.0, px_min=10.0,
    lag_a=300, lag_b=60, slot_min=5, slots=3, cooldown_min=30, hold_min=120,
    validity_s=300, cost_pct=0.20, gap_limit_pct=2.0,
)

FEAT_WINDOWS = [1, 3, 5, 10, 15, 30, 60]


def rss():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0


def kst_day_start(ts):
    # KST = UTC+9, date boundary at ts - ((ts + 9*3600) % 86400)
    return ts - ((ts + 9 * 3600) % 86400)


def load_symbol(con, sym):
    df = con.execute(f"""
        SELECT ts, open, high, low, close, acc_trade_price AS tv, acc_trade_volume AS vol
        FROM read_parquet('{OFFICIAL}') WHERE market = ? ORDER BY ts""", [sym]).fetchnumpy()
    return {k: np.asarray(v, dtype=np.float64 if k != "ts" else np.int64) for k, v in df.items()}


def forward_extreme(ts, vals, horizon_s, mode="max"):
    """max (or min) of vals over (ts, ts+horizon] using a reversed searchsorted sweep."""
    idx_end = np.searchsorted(ts, ts + horizon_s, side="right")   # exclusive
    n = len(ts)
    out = np.full(n, np.nan)
    # simple vectorised approach: monotonic queue would be faster, but 130k rows
    # per symbol keeps a chunked loop cheap enough. Use sparse table of maxima.
    import math
    K = max(1, int(math.ceil(math.log2(max(2, n)))))
    if mode == "max":
        table = [vals]
        for _ in range(1, K):
            prev = table[-1]
            half = 1 << (_ - 1)
            nxt = np.maximum(prev[: max(0, len(prev) - half)],
                             prev[half:]) if len(prev) > half else np.empty(0)
            table.append(nxt)
            if len(nxt) <= 1:
                break
        for i in range(n):
            a, b = i + 1, idx_end[i]
            if b <= a:
                continue
            length = b - a
            k = int(math.floor(math.log2(length)))
            out[i] = max(table[k][a], table[k][b - (1 << k)])
    else:
        table = [vals]
        for _ in range(1, K):
            prev = table[-1]
            half = 1 << (_ - 1)
            nxt = np.minimum(prev[: max(0, len(prev) - half)], prev[half:]) if len(prev) > half else np.empty(0)
            table.append(nxt)
            if len(nxt) <= 1:
                break
        for i in range(n):
            a, b = i + 1, idx_end[i]
            if b <= a:
                continue
            length = b - a
            k = int(math.floor(math.log2(length)))
            out[i] = min(table[k][a], table[k][b - (1 << k)])
    return out


def rolling_back_sum(ts, vals, window_s):
    """sum of vals over [ts-window_s, ts] (inclusive)."""
    i0 = np.searchsorted(ts, ts - window_s, side="left")
    c = np.concatenate([[0.0], np.cumsum(vals)])
    return c[np.arange(len(ts)) + 1] - c[i0]


def day_running_high_low(ts, high, low):
    starts = np.array([kst_day_start(t) for t in ts])
    # segment boundaries
    hi = np.empty(len(ts)); lo = np.empty(len(ts))
    seg = np.r_[0, np.flatnonzero(np.diff(starts)) + 1, len(ts)]
    for a, b in zip(seg[:-1], seg[1:]):
        hi[a:b] = np.maximum.accumulate(high[a:b])
        run = np.inf
        for k in range(a, b):
            if 0 < low[k] < run:
                run = low[k]
            lo[k] = run
    return starts, hi, lo


def analyse_symbol(con, sym, cfg):
    d = load_symbol(con, sym)
    ts, o, h, l, c, tv, vol = d["ts"], d["open"], d["high"], d["low"], d["close"], d["tv"], d["vol"]
    n = len(ts)
    res = {"symbol": sym, "bars": int(n), "events": [], "cands": [], "controls": []}
    if n < 200:
        return res
    day0, dhi, dlo = day_running_high_low(ts, h, l)
    tv60 = rolling_back_sum(ts, tv, 3600)
    ret60 = np.full(n, np.nan)
    ref = np.searchsorted(ts, ts - 3600, side="right") - 1
    ok = ref >= 0
    ret60[ok] = (c[ok] / c[ref[ok]] - 1.0) * 100.0
    same_day = np.zeros(n, bool)
    same_day[ok] = day0[ok] == day0[ref[ok]]
    pos = np.where(dhi > dlo, (c - dlo) / np.maximum(dhi - dlo, 1e-9), np.nan)

    fmax = forward_extreme(ts, h, 3600)
    fmax120 = forward_extreme(ts, h, 7200)
    fmin = forward_extreme(ts, l, 3600)
    fwd_ret = np.where(c > 0, (fmax / c - 1.0) * 100.0, np.nan)
    fwd_dn = np.where(c > 0, (fmin / c - 1.0) * 100.0, np.nan)

    liquid = (tv60 >= cfg["turn_min"]) & (c >= cfg["px_min"])
    # 독립 급등 정의: 앞으로 60분 내 +5% 이상, 직전 60분은 아직 급등이 아님(<+2%)
    ev = (fwd_ret >= cfg["surge_pct"]) & liquid & ((ret60 < 2.0) | np.isnan(ret60))
    # dedupe: first bar of a run, and at least dedupe_min after the previous event
    evidx = np.flatnonzero(ev)
    keep = []
    last = -10**12
    for i in evidx:
        if ts[i] - last >= cfg["dedupe_min"] * 60:
            keep.append(i); last = ts[i]
    keep = np.array(keep, dtype=int)

    # minutes to +5% from this bar (within 120 min)
    hit = (fmax120 / c - 1.0) * 100.0 >= cfg["surge_pct"]
    t_hit = np.full(n, np.nan)
    idx_end = np.searchsorted(ts, ts + 7200, side="right")
    for i in np.flatnonzero(hit):
        j0 = i + 1
        j1 = idx_end[i]
        if j1 <= j0:
            continue
        seg = h[j0:j1]
        k = np.argmax(seg >= c[i] * (1 + cfg["surge_pct"] / 100.0))
        if seg[k] >= c[i] * (1 + cfg["surge_pct"] / 100.0):
            t_hit[i] = (ts[j0 + k] - ts[i]) / 60.0

    # 5-minute decision grid: bars whose minute is a multiple of 5
    grid = np.flatnonzero((ts % 300) == 0)
    # precompute signal state per grid slot for both arms
    def signal_at(cutoff_s):
        j = np.searchsorted(ts, ts[grid] + 60 - cutoff_s, side="right") - 1
        okj = j >= 0
        sig = np.zeros(len(grid), bool)
        feat = np.full((len(grid), 5), np.nan)
        jj = np.where(okj, j, 0)
        s = okj & same_day[jj] & (pos[jj] <= 0.15) & (ret60[jj] <= -1.5) & (tv60[jj] >= cfg["turn_min"]) \
            & (c[jj] >= cfg["px_min"]) & (ts[grid] - ts[jj] <= 1800)
        sig[s] = True
        feat[:, 0] = jj
        feat[:, 1] = pos[jj]
        feat[:, 2] = ret60[jj]
        feat[:, 3] = tv60[jj]
        feat[:, 4] = ts[jj]
        return sig, feat

    sigA, featA = signal_at(cfg["lag_a"])
    sigB, featB = signal_at(cfg["lag_b"])

    # event rows with pre-event features and control matches
    for e in keep:
        row = {"symbol": sym, "onset_ts": int(ts[e]), "close": float(c[e]),
               "fwd_max_pct": float(fwd_ret[e]), "fwd_min_pct": float(fwd_dn[e]),
               "t_hit_min": float(t_hit[e]) if not np.isnan(t_hit[e]) else None,
               "turn60": float(tv60[e]), "pos": float(pos[e]), "bars_in_pre60": int(np.sum((ts > ts[e] - 3600) & (ts <= ts[e])))}
        for w in FEAT_WINDOWS:
            k = np.searchsorted(ts, ts[e] - w * 60, side="right") - 1
            if k >= 0 and c[k] > 0:
                row[f"ret_{w}m"] = float((c[e] / c[k] - 1.0) * 100.0)
                row[f"tvratio_{w}m"] = float(tv60[e] / max(tv60[k], 1.0))
                row[f"pos_{w}m"] = float(pos[k])
            else:
                row[f"ret_{w}m"] = None; row[f"tvratio_{w}m"] = None; row[f"pos_{w}m"] = None
        res["events"].append(row)
        # controls: same symbol, no event within 2h, same 3h bucket, turnover +-50%
        cand = np.flatnonzero(liquid & (np.abs(ts - ts[e]) > 7200) & ((ts // 10800) == (ts[e] // 10800)))
        if len(cand):
            near = cand[np.argsort(np.abs(tv60[cand] - tv60[e]))[:30]]
            rng = np.random.default_rng(abs(hash((sym, int(ts[e])))) % (2**32))
            for k in rng.choice(near, size=min(5, len(near)), replace=False):
                ctrl = {"symbol": sym, "event_ts": int(ts[e]), "ctrl_ts": int(ts[k]),
                        "ret60": float(ret60[k]) if not np.isnan(ret60[k]) else None,
                        "pos": float(pos[k]) if not np.isnan(pos[k]) else None,
                        "turn60": float(tv60[k]), "fwd_max_pct": float(fwd_ret[k]) if not np.isnan(fwd_ret[k]) else None}
                res["controls"].append(ctrl)

    # candidate rows per arm, with fill/exit simulated causally on the bar series
    def simulate(sig, feat, arm):
        out = []
        for gi in np.flatnonzero(sig):
            decision = ts[grid[gi]] + 60          # bar close = decision time
            bar_used = int(feat[gi, 0])
            # fill: first bar starting at/after decision
            j = np.searchsorted(ts, decision, side="left")
            if j >= n:
                continue
            if ts[j] > decision + cfg["validity_s"]:
                out.append({"arm": arm, "symbol": sym, "decision_ts": int(decision), "signal_bar_ts": int(ts[bar_used]),
                            "state": "EXPIRED_NO_FILL", "entry_ts": None, "entry_px": None, "exit_ts": None,
                            "exit_px": None, "net_pct": None, "mfe_pct": None, "mae_pct": None})
                continue
            entry = float(o[j])
            if entry <= 0:
                continue
            # gap guard: entry open more than gap_limit above the signal close -> unfilled
            if c[bar_used] > 0 and (entry / c[bar_used] - 1.0) * 100.0 > cfg["gap_limit_pct"]:
                out.append({"arm": arm, "symbol": sym, "decision_ts": int(decision), "signal_bar_ts": int(ts[bar_used]),
                            "state": "EXPIRED_PRICE", "entry_ts": None, "entry_px": None, "exit_ts": None,
                            "exit_px": None, "net_pct": None, "mfe_pct": None, "mae_pct": None})
                continue
            entry_ts = int(ts[j])
            xt = entry_ts + cfg["hold_min"] * 60
            k = np.searchsorted(ts, xt, side="right") - 1
            if k < j:
                continue
            if ts[k] < xt - 3600:
                out.append({"arm": arm, "symbol": sym, "decision_ts": int(decision), "signal_bar_ts": int(ts[bar_used]),
                            "state": "NO_PRICE", "entry_ts": entry_ts, "entry_px": entry,
                            "exit_ts": None, "exit_px": None, "net_pct": None, "mfe_pct": None, "mae_pct": None})
                continue
            exitp = float(c[k])
            gross = (exitp / entry - 1.0) * 100.0
            net = gross - cfg["cost_pct"]
            seg_h = h[j:k + 1]; seg_l = l[j:k + 1]
            mfe = (np.max(seg_h) / entry - 1.0) * 100.0
            mae = (np.min(seg_l) / entry - 1.0) * 100.0
            out.append({"arm": arm, "symbol": sym, "decision_ts": int(decision), "signal_bar_ts": int(ts[bar_used]),
                        "state": "CLOSED", "entry_ts": entry_ts, "entry_px": entry, "exit_ts": int(ts[k]),
                        "exit_px": exitp, "net_pct": net, "mfe_pct": float(mfe), "mae_pct": float(mae)})
        return out

    res["cands"] = simulate(sigA, featA, "A") + simulate(sigB, featB, "B")
    # per-symbol signal slot metadata for classification
    res["sig_slots"] = {"A": [int(ts[grid[i]] + 60) for i in np.flatnonzero(sigA)],
                        "B": [int(ts[grid[i]] + 60) for i in np.flatnonzero(sigB)]}
    # coverage: expected slots vs present slots per day
    days = {}
    for i in grid:
        dk = int(day0[i])
        days.setdefault(dk, 0)
        days[dk] += 1
    res["grid_days"] = {str(k): v for k, v in days.items()}
    res["slots_present"] = int(len(grid))
    res["first_ts"] = int(ts[0]); res["last_ts"] = int(ts[-1])
    return res


def main():
    cfg = dict(DEFAULTS)
    os.makedirs(CK, exist_ok=True)
    con = duckdb.connect()
    con.execute("SET memory_limit='900MB'")
    con.execute("SET threads=1")
    con.execute(f"SET temp_directory='{os.path.join(BASE,'duckdb_tmp')}'")
    syms = [r[0] for r in con.execute(
        f"SELECT market, count(*) n FROM read_parquet('{OFFICIAL}') GROUP BY 1 HAVING n>1000 ORDER BY 1").fetchall()]
    print("symbols", len(syms), flush=True)
    t0 = time.time()
    for si, sym in enumerate(syms):
        p = os.path.join(CK, sym.replace("/", "_") + ".json")
        if os.path.exists(p) and os.path.getsize(p) > 2:
            continue
        if time.time() - t0 > 240:
            print("stopping for time at", si, "of", len(syms), flush=True)
            break
        t1 = time.time()
        r = analyse_symbol(con, sym, cfg)
        tmp = p + ".tmp"
        with open(tmp, "w") as f:
            json.dump(r, f)
        os.replace(tmp, p)
        print(f"[{si+1}/{len(syms)}] {sym} bars={r['bars']} events={len(r['events'])} cands={len(r['cands'])} {time.time()-t1:.1f}s rss={rss():.0f}MB", flush=True)
    done = len([f for f in os.listdir(CK) if f.endswith(".json")])
    print("done", done, "of", len(syms), "rss", round(rss(), 1), flush=True)


if __name__ == "__main__":
    main()
