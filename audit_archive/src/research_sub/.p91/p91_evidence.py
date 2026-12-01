#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""91차 — 7단계: 등록된 가설에 **근거 사건 ID**(종목·봉 시각)를 붙인다.

- 각 가설의 조건을 패널에 적용해 신호를 만들고, 그 신호 60분 전~5분 후에 시작한 사건(중복 제거)을 근거로 뽑는다.
- 최대 10건을 validation_json.evidence_events 에 남긴다(사건 ID = 종목코드 + 사건 anchor epoch/KST).
"""
from __future__ import annotations

import datetime as dt
import json
import os
import sqlite3

import numpy as np
import pandas as pd

WS = "<WORKSPACE>"
OUT = os.path.join(WS, "research", ".p91")
LEDGER = os.path.join(WS, "scheduled-actions", "🔬-자가발전-패턴-연구", "state", "knowledge.db")
KST = dt.timezone(dt.timedelta(hours=9))
KS = [2, 3, 5]
FN = ["ret5", "ret15", "ret30", "ret60", "z_ret5", "z_ret15", "pct5", "vol_ratio", "z_vol", "vcontract",
      "range_pos", "dist_high60", "log_tv60", "ret_from_open", "up_frac10", "tv5_share", "prior15", "ret1_sum5"]
XN = ["r1", "r3", "r10", "tv1", "tv3", "tv5", "tv15", "tv30", "log_tv60x", "tvacc", "dist_dh", "daypos"]


def select_production(rows, sym, ts, day, budget=20, cd=1800):
    rows = np.asarray(rows, dtype=np.int64)
    if len(rows) == 0:
        return rows
    key = sym[rows].astype(np.int64) * 10_000_000 + (ts[rows] // cd)
    _, first = np.unique(key, return_index=True)
    rows = rows[np.sort(first)]
    rows = rows[np.lexsort((ts[rows], day[rows]))]
    d = day[rows]
    st = np.r_[0, np.flatnonzero(np.diff(d) != 0) + 1]
    lens = np.diff(np.r_[st, len(rows)])
    ranks = np.arange(len(rows)) - np.repeat(st, lens)
    return rows[ranks < budget]


def main():
    con = sqlite3.connect(LEDGER, timeout=60)
    con.execute("pragma busy_timeout=60000")
    rows = con.execute("select hypothesis_id, market, spec_json, validation_json from hypotheses "
                       "where hypothesis_id like 'P91_%'").fetchall()
    panels = {}
    for hid, mkt, spec_json, val_json in rows:
        P = panels.get(mkt)
        if P is None:
            d = np.load(os.path.join(OUT, f"panel_{mkt}.npz"))
            P = dict(sym=d["sym"], ts=d["ts"], day=d["day"], lab=d["lab"],
                     syms=[str(x) for x in d["symbols"]],
                     FF=np.concatenate([d["F"], d["X"], d["rs60"][:, None], d["rs15"][:, None],
                                        d["breadth"][:, None]], 1))
            panels[mkt] = P
        spec = json.loads(spec_json)
        conds = [[c["col"], c["op"], c["thr"]] for c in spec["conditions"]]
        col = {n: i for i, n in enumerate(FN + XN + ["rs60", "rs15", "breadth"])}
        m = np.ones(len(P["ts"]), bool)
        for c, op, thr in conds:
            v = P["FF"][:, col[c]]
            m &= (v >= thr) if op == ">=" else (v <= thr)
        sel = select_production(np.flatnonzero(m), P["sym"], P["ts"], P["day"])
        by = {}
        for i in sel:
            by.setdefault(P["syms"][int(P["sym"][i])], []).append(int(P["ts"][i]))
        idx = np.flatnonzero(P["lab"][:, 1] == 1)
        idx = idx[np.lexsort((P["ts"][idx], P["sym"][idx]))]
        last, ev = {}, []
        for i in idx:
            s = int(P["sym"][i])
            if int(P["ts"][i]) - last.get(s, -10 ** 12) >= 7200:
                ev.append(int(i))
                last[s] = int(P["ts"][i])
        evidence = []
        for i in ev:
            s = P["syms"][int(P["sym"][i])]
            t = int(P["ts"][i])
            hits = [x for x in by.get(s, []) if t - 3600 <= x <= t + 300]
            if not hits:
                continue
            evidence.append(dict(event_id=f"{s}@{t}", symbol=s, event_anchor_epoch=t,
                                 event_anchor_kst=dt.datetime.fromtimestamp(t, KST).strftime("%Y-%m-%d %H:%M"),
                                 signal_epoch=min(hits),
                                 signal_kst=dt.datetime.fromtimestamp(min(hits), KST).strftime("%Y-%m-%d %H:%M"),
                                 lead_min=round((t - min(hits)) / 60.0, 1),
                                 target="+3% within 60m"))
            if len(evidence) >= 10:
                break
        v = json.loads(val_json) if val_json else {}
        v["evidence_events"] = evidence
        v["evidence_note"] = ("사건 ID = 종목@anchor epoch. anchor 는 전방 60분 고가가 +3% 도달한 구간의 직전 판단봉. "
                              "lead_min 은 신호→사건 시작까지 분.")
        con.execute("update hypotheses set validation_json=? where hypothesis_id=?", (json.dumps(v, ensure_ascii=False), hid))
        print(hid, mkt, "evidence", len(evidence), evidence[0]["event_id"] if evidence else None)
    con.commit()
    con.close()


if __name__ == "__main__":
    main()
