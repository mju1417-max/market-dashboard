#!/usr/bin/env python3
"""P108 개편 보고서 백데이터 생성 — `research/evaluation_summaries/p108_...json`.

state/p108_engine.db · p108_status.json · check_heartbeat.log 실측값만 담는다(추정 없음).
실행: python3 research/p108_build_report.py
"""
import json
import re
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
SA = WS / "scheduled-actions" / "🔬-자가발전-패턴-연구"
ST = SA / "state"
DB = ST / "p108_engine.db"
OUT = WS / "research" / "evaluation_summaries" / "p108_self_evolving_engine_upgrade_20261129.json"


def ro(p):
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=10)
    c.execute("pragma temp_store=MEMORY")
    return c


def rows(c, q, a=()):
    return [dict(zip([d[0] for d in cur.description], r)) for cur in c.execute(q, a) for r in
            [cur.fetchone()]] if False else [
        dict(zip([d[0] for d in c.execute(q, a).description], r)) for r in c.execute(q, a).fetchall()]


def main():
    now = datetime.now(timezone(timedelta(hours=9)))
    out = dict(meta=dict(engine="p108/1.0.0", report="p108_self_evolving_engine_upgrade_20261129",
                         generated_at=now.strftime("%Y-%m-%d %H:%M:%S KST"),
                         paths=dict(engine_db=str(DB.relative_to(WS)),
                                    status=str((ST / "p108_status.json").relative_to(WS)),
                                    check_sh=str((SA / "check.sh").relative_to(WS)),
                                    action_md=str((SA / "action.md").relative_to(WS)),
                                    engine_py="research/p108_engine.py",
                                    binance_feed="research/p108_binance_feed.py")))
    hb = ST / "check_heartbeat.log"
    # ── 개편 전후 하트비트
    pre = post = 0
    pre_tested0 = post_tested0 = 0
    last_post = []
    if hb.exists():
        for line in hb.read_text(encoding="utf-8", errors="replace").splitlines():
            parts = line.split("\t")
            if len(parts) < 3:
                continue
            ts = parts[0].replace(" KST", "")
            try:
                t = datetime.strptime(ts, "%Y-%m-%d %H:%M:%S")
            except Exception:
                continue
            if t < datetime(2026, 11, 29, 6, 18):
                pre += 1
                if "tested=0 " in line or "tested=0\t" in line:
                    pre_tested0 += 1
            else:
                post += 1
                last_post.append(line)
    out["heartbeat"] = dict(rounds_before_cutover=pre, rounds_tested0_before=pre_tested0,
                            rounds_after_cutover=post,
                            last_6=last_post[-6:])
    c = ro(DB) if DB.exists() else None
    if c:
        out["samples"] = dict(total=rows(c, "select count(*) n, count(distinct symbol) syms,"
                                          " min(day) d0, max(day) d1 from p108_samples")[0],
                              per_day=rows(c, "select day, count(*) n, sum(lab5) ev5, sum(lab3) ev3"
                                              " from p108_samples group by day order by day"),
                              cost=rows(c, "select cost_src, count(*) n, round(avg(cost_pct),4) mean_cost_pct,"
                                           " round(avg(spread_bp),2) mean_spread_bp from p108_samples"
                                           " group by cost_src"),
                              delay=rows(c, "select round(avg(delay_s),1) mean_delay_s,"
                                            " round(min(delay_s),1) min_s, round(max(delay_s),1) max_s"
                                            " from p108_samples")[0],
                              bn_backfilled=(c.execute("select count(*) from p108_samples where m12 is not null")
                                             .fetchone()[0]),
                              micro_rows=(c.execute("select count(*) from p108_samples where micro_ts is not null")
                                          .fetchone()[0]))
        out["trials"] = dict(
            total=rows(c, "select count(*) n from p108_trials")[0]["n"],
            by=rows(c, "select family, verdict, reason, count(*) n from p108_trials"
                       " group by 1,2,3 order by n desc"),
            watch=rows(c, "select family, round(prec5,4) prec5, round(base5,4) base5,"
                          " round(mean_net,4) mean_net, round(hold_net,4) hold_net,"
                          " round(ci_lo,3) ci_lo, round(hold_ci_lo,3) hold_ci_lo,"
                          " round(hold_ci_hi,3) hold_ci_hi, lead_med, n_sel, oos_start, oos_end,"
                          " conds_json from p108_trials where verdict='watch'"
                          " order by hold_net desc limit 10"),
            best_precision=rows(c, "select family, round(prec5,4) prec5, round(base5,4) base5,"
                                   " round(mean_net,4) mean_net, round(hold_net,4) hold_net, n_sel,"
                                   " conds_json from p108_trials order by (prec5-base5) desc limit 8"),
            best_hold_ci=rows(c, "select family, round(prec5,4) prec5, round(hold_net,4) hold_net,"
                                 " round(hold_ci_lo,3) ci_lo, round(hold_ci_hi,3) ci_hi, n_sel, conds_json"
                                 " from p108_trials order by hold_ci_lo desc limit 5"))
        out["census"] = dict(
            m1=rows(c, "select feature, round(auc,4) auc, round(thr,8) thr, direction,"
                       " round(lift,3) lift, event_hit, all_hit from p108_census where family='m1'"
                       " order by score desc limit 12"),
            mx=rows(c, "select feature, round(auc,4) auc, round(thr,8) thr, direction,"
                       " round(lift,3) lift, event_hit, all_hit from p108_census where family='mx'"
                       " order by score desc limit 12"))
        out["rounds_db"] = dict(
            total=rows(c, "select count(*) n from p108_rounds")[0]["n"],
            tested_rounds=rows(c, "select count(*) n from p108_rounds where tested>0")[0]["n"],
            last=rows(c, "select at, tested, tested_new, tested_refresh, promoted, watch, sec"
                         " from p108_rounds order by at desc limit 8"))
        out["promotions"] = rows(c, "select * from p108_promotions")
        out["queue"] = rows(c, "select hypothesis_id, status, reason, checked_at from p108_queue"
                               " order by checked_at desc limit 10")
        c.close()
    st = {}
    try:
        st = json.loads((ST / "p108_status.json").read_text(encoding="utf-8"))
    except Exception:
        pass
    out["last_round"] = {k: st.get(k) for k in ("at", "ok", "tested", "tested_new", "tested_refresh",
                                                "promoted", "watch", "rejected", "sec", "ingest",
                                                "window", "families", "micro", "binance",
                                                "binance_backfill", "lifetime")}
    bst = {}
    try:
        bst = json.loads((ST / "p108_binance_status.json").read_text(encoding="utf-8"))
    except Exception:
        pass
    out["binance"] = bst
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    print(json.dumps({"ok": True, "out": str(OUT.relative_to(WS)),
                      "bytes": OUT.stat().st_size}, ensure_ascii=False))


if __name__ == "__main__":
    main()
