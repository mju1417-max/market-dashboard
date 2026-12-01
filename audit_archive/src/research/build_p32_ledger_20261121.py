#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/build_p32_ledger_20261121.py — 32차 P0-1: US 연구 Shadow 27건 **비식별 원장**.

`knowledge.db:prod_signals` + `prod_late_observations` 를 읽어 신호 단위로 다음을 낸다.
  signal_id(=prod_id:market:symbol:bar_ts), registration_at, bar_close_at, collector_received_at,
  decision_at, entry_available_at, staleness_sec, event_at, result(TP/FP/censored), capture_class,
  catch_up 여부, stale_gate_applied, latency_source.

비식별: 종목 **코드**는 시장 심볼 그대로(공개 데이터), 계좌·개인정보·절대경로 없음.
"""
from __future__ import annotations

import datetime as dt
import json
import os
import sqlite3
import sys
from pathlib import Path

WS = Path("<WORKSPACE>")
LEDGER = WS / "scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db"
OUT = WS / "research/evaluation_summaries/gpt_32nd_us_shadow_ledger_20261121.json"
KST = dt.timezone(dt.timedelta(hours=9))


def iso(ep):
    return dt.datetime.fromtimestamp(int(ep), KST).strftime("%Y-%m-%dT%H:%M:%S+09:00") if ep else None


def main():
    c = sqlite3.connect(f"file:{LEDGER}?mode=ro", uri=True, timeout=20)
    c.row_factory = sqlite3.Row
    reg = {r["prod_id"]: dict(r) for r in c.execute("select * from prod_shadow where market='US'")}
    rows = [dict(r) for r in c.execute("select * from prod_signals where market='US' order by bar_ts")]
    late = {(r["prod_id"], r["symbol"], r["bar_ts"]): dict(r)
            for r in c.execute("select * from prod_late_observations where market='US'")}
    c.close()
    out_rows = []
    for r in rows:
        reg_at = reg.get(r["prod_id"], {}).get("registered_at")
        reg_ts = None
        if reg_at:
            try:
                reg_ts = int(dt.datetime.strptime(str(reg_at)[:19], "%Y-%m-%dT%H:%M:%S")
                             .replace(tzinfo=KST).timestamp())
            except ValueError:
                reg_ts = None
        bar_close = r.get("bar_close_at") or (int(r["bar_ts"]) + 60)
        stale_max = reg.get(r["prod_id"], {}).get("stale_max_sec")
        smax = int(stale_max) if stale_max is not None else None
        cls = r.get("capture_class") or ("late_observation" if r["status"] == "expired"
                                         else "prospective_early_capture")
        lab = r.get("lab")
        result = ("censored" if int(r.get("censored") or 0) == 1
                  else ("pending" if lab is None else ("TP" if int(lab) == 1 else "FP")))
        out_rows.append(dict(
            signal_id="%s:US:%s:%d" % (r["prod_id"], r["symbol"], int(r["bar_ts"])),
            prod_id=r["prod_id"], market="US", symbol=r["symbol"],
            registration_at=reg_at, registered_ts=reg_ts,
            bar_ts=int(r["bar_ts"]), bar_close_at=int(bar_close),
            collector_received_at=r.get("collector_received_at"),
            first_received_ts_legacy=r.get("first_received_ts"),
            scan_at=r.get("scan_at") or r.get("decision_at"),
            decision_at=r.get("decision_at"), entry_available_at=r.get("entry_available_ts"),
            feature_ready_at=r.get("feature_ready_at"), event_at=r.get("event_at") or r.get("event_ts"),
            staleness_sec=r.get("staleness_sec"), stale_max_sec=smax,
            stale_gate_applied=bool(smax is not None and r.get("staleness_sec") is not None),
            status=r.get("status"), result=result, lab=lab, code=r.get("code"),
            net_pct=r.get("net_pct"), fwd_max_pct=r.get("fwd_max_pct"),
            price_gain_err_pct=r.get("price_gain_err_pct"),
            event_vs_decision_sec=r.get("event_vs_decision_sec"),
            event_vs_entry_sec=r.get("event_vs_entry_sec"),
            capture_class=cls,
            catch_up=bool(cls == "catch_up_window" or (reg_ts and int(bar_close) < reg_ts)),
            late_observation=bool(cls == "late_observation"),
            late_reason=r.get("late_reason"),
            latency_source=json.loads(r.get("latency_source_json") or "{}"),
            in_late_ledger=bool((r["prod_id"], r["symbol"], int(r["bar_ts"])) in late),
        ))
    classes = {}
    for r in out_rows:
        classes[r["capture_class"]] = classes.get(r["capture_class"], 0) + 1
    tp_all = [r for r in out_rows if r["result"] == "TP"]
    tp_pros = [r for r in out_rows if r["result"] == "TP" and r["capture_class"] == "prospective_early_capture"]
    doc = dict(
        version="p32_us_shadow_ledger/1.0.0",
        generated_at=dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
        source_ledger="knowledge.db:prod_shadow(등록) / prod_signals(신호) / prod_late_observations(늦은 관측)",
        n_signals=len(out_rows),
        capture_classes=classes,
        counts=dict(tp=sum(1 for r in out_rows if r["result"] == "TP"),
                    fp=sum(1 for r in out_rows if r["result"] == "FP"),
                    censored=sum(1 for r in out_rows if r["result"] == "censored"),
                    pending=sum(1 for r in out_rows if r["result"] == "pending"),
                    expired=int(sum(1 for r in out_rows if r["status"] == "expired")),
                    catch_up=int(sum(1 for r in out_rows if r["catch_up"])),
                    late_observation=int(sum(1 for r in out_rows if r["late_observation"])),
                    prospective_early_capture=int(classes.get("prospective_early_capture", 0))),
        prospective_tp=int(len(tp_pros)),
        comparison=dict(
            before=dict(prospective=len(out_rows), tp=len(tp_all),
                        note="monitor/latest.json 03:40 게시분: research_shadow_signals_prospective=27, shadow_tp=2"),
            after=dict(prospective=int(classes.get("prospective_early_capture", 0)), tp=int(len(tp_pros)),
                       note="expired(늦은 관측)·catch-up 을 prospective 에서 제외한 뒤"),
            difference=dict(prospective=int(classes.get("prospective_early_capture", 0)) - len(out_rows),
                            tp=int(len(tp_pros)) - len(tp_all)),
            why=("27건은 모두 staleness 600~1680초(>420초)로 status='expired' 이며, 라벨 TP 2건도 "
                 "사건이 판단보다 360~660초 **먼저** 일어난 사후 관측이다. 사전포착 TP 는 0건이다."),
        ),
        rows=out_rows,
    )
    OUT.parent.mkdir(parents=True, exist_ok=True)
    tmp = OUT.with_suffix(".tmp")
    tmp.write_text(json.dumps(doc, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    os.replace(tmp, OUT)
    print("saved", OUT, "rows", len(out_rows), "classes", classes, "prospective_tp", len(tp_pros))
    return 0


if __name__ == "__main__":
    sys.exit(main())
