#!/usr/bin/env python3
"""85차 정정 — 게시본 ↔ 원장 대조(읽기 전용, 1회).

GitHub `monitor/latest.json` 의 `audit` 블록을 **실제 자동 게시 커밋**에서 받아
현재 원장·요약과 대조한다. 아무것도 쓰지 않는다(산출 JSON 만).
"""
from __future__ import annotations

import base64
import json
import sqlite3
import sys
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
R = WS / "research"
SA = WS / "scheduled-actions"
KST = timezone(timedelta(hours=9))
REPO = "mju1417-max/market-dashboard"
OUT = R / "test_results" / "verify_p85_audit_fix_ledger_20261125.json"
TOKEN = (R / ".dashboard_pat").read_text(encoding="utf-8").strip()


def api(path):
    req = urllib.request.Request("https://api.github.com/repos/%s/%s" % (REPO, path),
                                 headers={"Authorization": "Bearer %s" % TOKEN,
                                          "Accept": "application/vnd.github+json",
                                          "User-Agent": "audit-ledger-check"})
    return json.load(urllib.request.urlopen(req, timeout=15))


def load_remote():
    meta = api("contents/monitor/latest.json?ref=main")
    obj = json.loads(base64.b64decode(meta["content"]).decode())
    return obj, meta.get("sha")


def commits(n=6):
    return [{"sha": c["sha"], "date": c["commit"]["committer"]["date"],
             "message": c["commit"]["message"]}
            for c in api("commits?path=monitor/latest.json&per_page=%d" % n)]


def ro(path):
    con = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=5)
    con.execute("pragma busy_timeout=3000")
    return con


def main() -> int:
    obj, sha = load_remote()
    a = obj.get("audit") or {}
    perf = a.get("performance_0400") or {}
    rec = (a.get("recommendation_judgement") or {}).get("markets") or {}
    col = (a.get("collection") or {}).get("markets") or {}
    pre = a.get("precomputed") or {}
    checks = []

    def ck(name, ok, detail):
        checks.append({"check": name, "ok": bool(ok), "detail": detail})

    review = json.loads((R / "evaluation_summaries" / "daily_review_20261125.json").read_text(encoding="utf-8"))
    ta = json.loads((R / "evaluation_summaries" / "gpt_85th_track_a_20261125.json").read_text(encoding="utf-8"))
    head = review["headline"]
    p1 = ta["p1"]
    cm = perf.get("confirmed_metrics") or {}
    ck("04시 확정 n/합계/평균 = 원장(sum/n)",
       cm.get("n") == head["up_confirmed_n"] and abs(cm.get("sum_pnl_pct", 0) - head["up_confirmed_sum_pnl"]) < 1e-6
       and abs(cm.get("mean_pnl_pct", 0) - head["up_confirmed_sum_pnl"] / head["up_confirmed_n"]) < 1e-4,
       "게시 n=%s sum=%s mean=%s · 원장 n=%s sum=%s" % (cm.get("n"), cm.get("sum_pnl_pct"),
                                                     cm.get("mean_pnl_pct"), head["up_confirmed_n"],
                                                     head["up_confirmed_sum_pnl"]))
    g3 = perf.get("gen3_only") or {}
    ck("GEN3 단독 381 = 트랙A p1",
       g3.get("n") == p1["UPBIT_GEN3"]["confirmed_0400"]["n"]
       and abs(g3.get("mean_pnl_pct", 0) - round(p1["UPBIT_GEN3"]["confirmed_0400"]["mean"], 6)) < 1e-9,
       "게시 %s/%s · 원장 %s/%s" % (g3.get("n"), g3.get("mean_pnl_pct"),
                                 p1["UPBIT_GEN3"]["confirmed_0400"]["n"], p1["UPBIT_GEN3"]["confirmed_0400"]["mean"]))
    rule = perf.get("by_strategy_confirmed") or {}
    ck("전략별 합 = 전체 합",
       abs(sum(v["sum_pnl_pct"] for v in rule.values()) - cm.get("sum_pnl_pct", 9)) < 1e-3
       and sum(v["n"] for v in rule.values()) == cm.get("n"),
       json.dumps(rule, ensure_ascii=False)[:180])

    kr_ledger = json.loads((SA / "🇰🇷-한국주식-패턴-분석" / "state" / "forward_trades_kr_s16.json").read_text(encoding="utf-8"))
    kr_scoring = (col.get("KR") or {}).get("scoring") or {}
    ck("KR 채점 시각 = KR_S16 장부 last_run_at",
       kr_scoring.get("last_scored_at") == kr_ledger.get("last_run_at"),
       "게시 %s · 원장 %s" % (kr_scoring.get("last_scored_at"), kr_ledger.get("last_run_at")))
    status = json.loads((SA / "🚀-실시간-추천-발송-연결" / "state" / "rec_daily_status.json").read_text(encoding="utf-8"))
    kr_rec = rec.get("KR") or {}
    ck("KR 추천 상태 = 요약 + 채점 예정 판정",
       kr_rec.get("state") in ("scoring_pending", "scoring_delayed")
       and kr_rec.get("send_locked") is True,
       "게시 %s(%s) · 요약 category=%s" % (kr_rec.get("state"), kr_rec.get("state_reason"),
                                         (status["markets"]["KR"] or {}).get("category")))

    recon = ((col.get("UP") or {}).get("gap_evidence") or {}).get("reconciliation") or {}
    con = ro(SA / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db")
    lo = ((recon.get("recheck") or {}).get("window_kst") or [None, None])
    if all(lo):
        n_min, n_bars, n_sym = con.execute(
            "select count(distinct ts_kst), count(*), count(distinct market) from candles_1m "
            "where ts_kst>=? and ts_kst<=?", tuple(lo)).fetchone()
        r = (recon.get("recheck") or {})
        ck("UP 공백 재측정 = 현재 DB",
           r.get("minutes_with_any_bar") == n_min and r.get("bars") == n_bars and r.get("symbols") == n_sym,
           "게시 %s/%s/%s · DB %s/%s/%s" % (r.get("minutes_with_any_bar"), r.get("bars"), r.get("symbols"),
                                           n_min, n_bars, n_sym))
    con.close()
    caps = (recon.get("recheck") or {}).get("capped_200_markets")
    ck("공백 3분류 분리", (recon.get("classified") or {}).get("outage_minutes") == 359
       and isinstance(caps, int) and caps > 0,
       "공백 %s · 200봉 상한 %s종목" % ((recon.get("classified") or {}).get("outage_minutes"), caps))

    cu = (pre.get("cusum_ab") or {}).get("strata") or {}
    td = json.loads((R / "evaluation_summaries" / "gpt_85th_track_d_20261125.json").read_text(encoding="utf-8"))
    ck("CUSUM 3계층 = 트랙D",
       set(cu) == {"historical_oos_90d", "receipt_replay_layer2", "live_shadow"}
       and len(cu["historical_oos_90d"].get("arms") or {}) == len(td["ab"]["arms"]) - 1
       and len(cu["receipt_replay_layer2"].get("arms") or {}) == len(td["layer2"]["arms"]),
       "게시 %s · 트랙D ab %d/l2 %d" % (list(cu), len(td["ab"]["arms"]), len(td["layer2"]["arms"])))

    commits_now = commits(8)
    hm = (R / ".." / "scheduled-actions" / "📊-업비트-전진검증-채점" / "state" / "check_heartbeat.log")
    hb = [ln for ln in hm.read_text(encoding="utf-8").splitlines() if ln.strip()][-3:]
    out = {
        "generated_kst": datetime.now(KST).isoformat(timespec="seconds"),
        "published": {"sha": sha, "url": "https://github.com/%s/commit/%s" % (REPO, sha),
                      "generated_at": obj.get("generated_at"),
                      "audit_published_at": a.get("published_at"),
                      "audit_build": a.get("build")},
        "commits": commits_now,
        "heartbeat_tail": hb,
        "checks": checks,
        "n_pass": sum(1 for c in checks if c["ok"]),
        "n_fail": sum(1 for c in checks if not c["ok"]),
    }
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")
    for c in checks:
        print(("PASS " if c["ok"] else "FAIL ") + c["check"] + " :: " + str(c["detail"])[:160])
    print("%d/%d" % (out["n_pass"], len(checks)))
    print("sha", sha, obj.get("generated_at"))
    return 0 if out["n_fail"] == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
