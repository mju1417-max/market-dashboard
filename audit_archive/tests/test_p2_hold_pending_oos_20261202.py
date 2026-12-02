#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P2-2 회귀시험 — 개발구간 적자 후보의 hold_pending_oos 강제(2026-12-02).

검증
  T1 개발구간 평균 < 0 + OOS 양호 → 승격이 아니라 hold_pending_oos
  T2 개발구간 평균 > 0 + OOS 동일 → promoted(기존 게이트 통과)
  T3 promote() 가 hold 후보를 원장에 쓰지 않는다(차단 사유 반환)
  T4 p108_holds 표·뷰가 없던 DB(구 스키마)에서도 promote() 가 예외 없이 동작한다
"""
from __future__ import annotations

import os
import sqlite3
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import p108_engine as E  # noqa: E402
import p108_hold_pending_oos as H  # noqa: E402


def synth(dev_net=1.0):
    """6일(DEV 3 + OOS 3) · 선택 60건 · 비선택 60건의 최소 배열."""
    days = [20780, 20781, 20782, 20783, 20784, 20785]
    rows = []
    for d in days:
        for i in range(20):                    # 선택 20건/일
            rows.append((d, i, 1, 100.0 + i, 1.0 if d < 20783 else 0.0))
        for i in range(20):                    # 비선택 20건/일 (base rate 용)
            rows.append((d, 100 + i, 0, 100.0 + i, 0.0))
    day = np.array([r[0] for r in rows])
    ts = np.array([1795000000 + (r[0] - 20780) * 86400 + r[1] * 60 for r in rows], dtype=np.int64)
    sym = np.array([r[1] for r in rows], dtype=np.int64)
    hit = np.array([1.0 if r[2] else 0.0 for r in rows], dtype=float)
    net = np.array([(dev_net if r[0] < 20783 else 2.0) if r[2] else 0.2 for r in rows], dtype=float)
    sel = np.where(np.array([r[2] for r in rows]) == 1)[0]
    s_dev = sel[np.isin(day[sel], [20780, 20781, 20782])]
    s_oos = sel[np.isin(day[sel], [20783, 20784, 20785])]
    pop_oos = np.isin(day, [20783, 20784, 20785])
    lead = np.full(len(rows), 20.0)
    return dict(df=None, sel=sel, s_dev=s_dev, s_oos=s_oos, day=day, ts=ts, sym=sym,
                pop_oos=pop_oos, n_oos=3, alpha_eff=0.05, n_sig=len(sel), hit=hit, net=net,
                lead=lead, extra=np.zeros(len(rows)), tp=5.0)


def spec_eval(dev_net):
    a = synth(dev_net)
    return E._spec_eval(a["df"], a["sel"], a["s_dev"], a["s_oos"], a["day"], a["ts"], a["sym"],
                        a["pop_oos"], a["n_oos"], a["alpha_eff"], a["n_sig"], a["hit"], a["net"],
                        a["lead"], a["extra"], a["tp"])


def main():
    ok = []
    r_neg = spec_eval(-1.0)
    ok.append(("T1 dev<0 → hold_pending_oos",
               r_neg["verdict"] == "hold_pending_oos" and r_neg["reason"] == "dev_mean_not_positive",
               r_neg["verdict"], r_neg["reason"], r_neg["dev"]["mean_net"], r_neg["oos"]["mean_net"]))
    r_pos = spec_eval(1.0)
    ok.append(("T2 dev>0 → promoted", r_pos["verdict"] == "promoted",
               r_pos["verdict"], r_pos["reason"], r_pos["dev"]["mean_net"], r_pos["oos"]["mean_net"]))

    # T3 promote() 차단 — 임시 DB
    import tempfile
    d = tempfile.mkdtemp(prefix="p108hold_")
    p = os.path.join(d, "e.db")
    c = sqlite3.connect(p)
    c.executescript(E.SCHEMA)
    rec = dict(cand_id="cand_x", window_id="w", family="m1", conds=[],
               verdict="hold_pending_oos", oos_start=20783, oos_end=20785, spec_pass=None)
    got, why = E.promote(c, rec)
    blocked = (got is False and why == "hold_pending_oos")
    c.commit()
    n_prom = c.execute("select count(*) from p108_promotions").fetchone()[0]
    ok.append(("T3 promote() hold 차단", blocked and n_prom == 0, got, why, n_prom))

    # T4 표가 없는 구 스키마에서도 예외 없음
    p2 = os.path.join(d, "old.db")
    c2 = sqlite3.connect(p2)
    c2.execute("create table p108_promotions(cand_id TEXT PRIMARY KEY, window_id TEXT, family TEXT,"
               " conds_json TEXT, metrics_json TEXT, status TEXT, promoted_at TEXT)")
    c2.execute("create table p108_oos_ledger(cand_id TEXT, oos_start TEXT, oos_end TEXT, decision TEXT,"
               " at TEXT, PRIMARY KEY(cand_id, oos_start, oos_end))")
    rec2 = dict(cand_id="cand_y", window_id="w", family="m1", conds=[], verdict="promoted",
                oos_start=20783, oos_end=20785, spec_pass="x5")
    try:
        g2, w2 = E.promote(c2, rec2)
        ok.append(("T4 구 스키마 예외 없음", g2 is True, g2, w2))
    except Exception as exc:
        ok.append(("T4 구 스키마 예외 없음", False, type(exc).__name__, str(exc)))

    passed = sum(1 for _, o, *_ in ok if o)
    for name, o, *rest in ok:
        print(("PASS " if o else "FAIL ") + name + "  " + str(rest))
    print("%d/%d PASS" % (passed, len(ok)))
    return 0 if passed == len(ok) else 1


if __name__ == "__main__":
    sys.exit(main())
