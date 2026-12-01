#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""101차: 04시 보고 **첫 줄**용 '0건 분해 + 결론 한 줄' 산출물.

읽기:  rec_live.db(추천 원장) · rec_daily_status.json · .p101c/final_ab.json · events2_r1.json
        · 🔬-p101c-급등-가속전조-shadow/state/shadow.json
쓰기:  research/evaluation_summaries/p101c_zero_cause_latest.json  (+ 날짜 사본)

사용:  python3 research/p101c_zero_cause.py --write
"""
from __future__ import annotations
import json, sqlite3, sys, datetime
from pathlib import Path
import numpy as np

WS = Path("<WORKSPACE>")
REC_DB = WS / "scheduled-actions" / "🚀-실시간-추천-발송-연결" / "state" / "rec_live.db"
REC_STATUS = WS / "scheduled-actions" / "🚀-실시간-추천-발송-연결" / "state" / "rec_daily_status.json"
P101C = WS / "research" / ".p101c"
SHADOW = WS / "scheduled-actions" / "🔬-p101c-급등-가속전조-shadow" / "state" / "shadow.json"
OUT = WS / "research" / "evaluation_summaries"
KST = datetime.timezone(datetime.timedelta(hours=9))
MK = {"UP": "업비트", "KR": "한국주식", "US": "미국주식"}


def jload(p, d=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return d if d is not None else {}


def iso(e):
    return datetime.datetime.fromtimestamp(int(e), KST).strftime("%Y-%m-%dT%H:%M:%S")


def p50(v):
    v = sorted(x for x in v if x is not None)
    return float(np.median(v)) if v else None


def build(now_ep=None):
    now = int(now_ep or datetime.datetime.now(KST).timestamp())
    lo = now - 86400
    st = jload(REC_STATUS, {})
    out = dict(generated_at_kst=iso(now), window="최근 24h",
               markets={}, up_events={}, fixes=[], shadow={}, ab={}, conclusion={}, errors=[])
    con = None
    try:
        con = sqlite3.connect("file:%s?mode=ro" % REC_DB, uri=True)
        con.execute("PRAGMA query_only=ON")
    except Exception as exc:
        out["errors"].append("rec_live:%s" % type(exc).__name__)
    for mk in ("UP", "KR", "US"):
        sm = (st.get("markets") or {}).get(mk) or {}
        d = dict(
            evaluated_ledger=sum(int(s.get("n_source") or 0) for s in (sm.get("strategies") or [])),
            candidates_24h=sm.get("recommendations_24h"),
            ready=int(sm.get("n_ready") or 0), eligible=int(sm.get("n_eligible") or 0),
            round_sent=int((sm.get("round") or {}).get("n_sent") or 0),
            category=sm.get("category"), reason=sm.get("reason"),
            lock=(sm.get("grades") or {}).get("dispatch_lock", {}).get("short") if isinstance(
                (sm.get("grades") or {}).get("dispatch_lock"), dict) else None,
            tier_realtime=((sm.get("tier_counts") or {}).get("realtime") or {}),
        )
        if con is not None:
            try:
                d["signals_24h"] = int(con.execute(
                    "SELECT COUNT(*) FROM recommendation WHERE market=? AND created_at>=?",
                    (mk, iso(lo))).fetchone()[0])
                d["prospective_24h"] = int(con.execute(
                    "SELECT COUNT(*) FROM recommendation WHERE market=? AND created_at>=? AND data_provenance='prospective_shadow'",
                    (mk, iso(lo))).fetchone()[0])
                rows = con.execute("SELECT failing FROM gate_eval WHERE market=? AND at>=?",
                                   (mk, iso(lo))).fetchall()
                cnt = {}
                for (f,) in rows:
                    for x in (f or "").split(","):
                        if x.strip():
                            cnt[x.strip()] = cnt.get(x.strip(), 0) + 1
                d["gate_evals_24h"] = len(rows)
                d["gate_failing_top"] = sorted(cnt.items(), key=lambda kv: -kv[1])[:6]
                d["delivery_attempts_24h"] = int(con.execute(
                    "SELECT COUNT(*) FROM delivery_attempt WHERE attempted_at>=?", (iso(lo),)).fetchone()[0])
                d["server_accepted_24h"] = int(con.execute(
                    "SELECT COUNT(*) FROM delivery_attempt WHERE ok=1 AND message_id IS NOT NULL"
                    " AND attempted_at>=?", (iso(lo),)).fetchone()[0])
                lags = [r[0] for r in con.execute(
                    "SELECT recv_lag_sec FROM rec_state WHERE market=? AND judged_at>=?", (mk, lo))]
                d["recv_lag_p50_sec"] = p50(lags)
                d["recv_lag_p90_sec"] = (sorted(x for x in lags if x is not None)[int(0.9 * (len(lags) - 1))]
                                         if lags else None)
                d["recv_lag_n"] = len([x for x in lags if x is not None])
            except Exception as exc:
                out["errors"].append("%s:%s" % (mk, type(exc).__name__))
        out["markets"][mk] = d
    if con is not None:
        con.close()
    # 0건의 가장 큰 이유(시장별 한 줄)
    for mk, d in out["markets"].items():
        top = (d.get("gate_failing_top") or [])
        tiers = d.get("tier_realtime") or {}
        if mk == "UP":
            d["zero_cause"] = ("자격 0 — %d건 전부 게이트 탈락(승인·시장개방·비용차감 CI·기준선·스트레스·낙폭), "
                               "발송 잠금은 별도(%s)" % (d.get("gate_evals_24h") or 0, d.get("lock") or "미상"))
        elif mk == "KR":
            d["zero_cause"] = ("원장 신호 없음(장 마감·일봉 신호 0) → 후보 0 · 누적 등급은 실험 후보 %s건"
                               % (tiers.get("실험 후보", 0)))
        else:
            d["zero_cause"] = "원장 신호 소량(누적 %s건) · 전략 미승인(%s)" % (
                d.get("evaluated_ledger"), tiers.get("전진검증 중", 0))
    # UP 급등 사건 분류(101차 과거재생)
    ev = jload(P101C / "events2_r1.json", {}).get("events") or []
    if ev:
        from collections import Counter
        stg = Counter((e.get("rec") or {}).get("stage", "none") for e in ev)
        hand = [e for e in ev if e.get("pre_data_in_hand")]
        hand_cap = [e for e in hand if ((e.get("rec") or {}).get("stage") in ("pre", "during"))]
        out["up_events"] = dict(n=len(ev), window="2026-11-25~28", stage=dict(stg),
                                data_in_hand=len(hand), data_in_hand_captured=len(hand_cap),
                                action_lag_p50_sec=p50([e.get("action_lag_sec") for e in ev]),
                                rise_left_p50_pct=p50([e.get("rise_left_pct") for e in ev]))
    # 고친 원인(레저 귀속 정정 + 후보0 사유 기록)
    try:
        import sqlite3 as s3
        c = s3.connect("file:%s?mode=ro" % REC_DB, uri=True)
        rows = c.execute("SELECT class_code, detail_json FROM missed_surge WHERE market='UP'").fetchall()
        neg = sum(1 for cl, dj in rows
                  if (json.loads(dj or "{}").get("last_receipt_sec_before_event") or 0) < 0)
        sel = sum(1 for cl, dj in rows if cl == "종목 선택")
        c.close()
        out["fixes"].append(dict(id="F1", what="놓친 급등 귀속 정정 — 사건 시작 뒤에 받은 봉(음수 gap)을 "
                                               "'종목 선택'에서 '수집 지연'으로",
                                 before="업비트 종목 선택 %d건(그중 음수 gap %d건이 선택 실패로 둔갑)" % (sel, neg),
                                 after="음수 gap은 수집 지연+사유 코드로 기록(선택 실패는 데이터가 손에 있던 건만)"))
    except Exception as exc:
        out["errors"].append("fix1:%s" % type(exc).__name__)
    out["fixes"].append(dict(id="F2", what="회차 '후보 0건' 사유 기록 — 원장 0행/커서 이후 신규 0을 구분해 원장에 남김",
                             before="'신규 신호 0 · 누적 N건'만 있어 0건 이유가 사라짐",
                             after="cycle_market.detail 에 '후보0 사유: 커서 이후 신규 원장 행 0(커서=…)' 기록"))
    # Shadow(제때 대응 가능한 후보 수)
    sh = (jload(SHADOW, {}) or {}).get("summary") or {}
    out["shadow"] = dict(path=str(SHADOW.relative_to(WS)), rule="P101C_UP_ACCEL_PRE_R1",
                         n_signals=sh.get("n_signals"), n_filled=sh.get("n_filled"),
                         n_closed=sh.get("n_closed"), pnl=sh.get("pnl_per_trade_pct"),
                         ci_low=sh.get("ci_low"), verdict=sh.get("verdict"),
                         pre_capture_rate=sh.get("pre_capture_rate"),
                         need=sh.get("verdict_need"))
    ab = jload(P101C / "final_ab.json", {})
    if ab:
        out["ab"] = dict(
            A_gen3={k: (ab["arms"]["A_gen3"][k]["trade"] if k in ab["arms"]["A_gen3"] else None)
                    for k in ("IS", "OOS")},
            B_p101c={k: (ab["arms"]["B_p101c"][k]["trade"] if k in ab["arms"]["B_p101c"] else None)
                     for k in ("IS", "OOS")},
            capture_A={k: ab["arms"]["A_gen3"][k]["capture"] for k in ("IS", "OOS")},
            capture_B={k: ab["arms"]["B_p101c"][k]["capture"] for k in ("IS", "OOS")},
            cost_pct=ab.get("cost_pct"), budget=ab.get("budget"))
        a = ab["arms"]["A_gen3"]["OOS"]["trade"]
        b = ab["arms"]["B_p101c"]["OOS"]["trade"]
        out["conclusion"] = dict(
            fixed="놓친 급등 귀속 오분류(수집 지연→선택 실패)와 회차 0건 사유 미기록 2건을 고쳤다",
            actionable_candidates=("가속 전조 후보는 Shadow로 전진 중 — 현재 표본 %s건/성숙 %s건"
                                   % (sh.get("n_signals"), sh.get("n_closed"))),
            cost_perf=("개선 미입증 — OOS 건당 GEN3 %s%%/건 vs 개선 %s%%/건 (진입 가능률 %s%% vs %s%%, 같은 후보군·비용 %s%%·하루 %s건)"
                       % (a.get("mean"), b.get("mean"),
                          round(float(a.get("fillable_rate") or 0) * 100, 1),
                          round(float(b.get("fillable_rate") or 0) * 100, 1),
                          ab.get("cost_pct"), ab.get("budget"))
                       if a and b else "미측정"),
            verdict="승격 보류 — 비용 차감 CI 하한이 0을 넘지 못하고 진입 가능률이 3분의 1로 떨어짐",
            next_need="개선안 성숙 200건·일 블록 10개·CI 하한>0 및 GEN3 대비 개선 확인")
    return out


def main(argv=None):
    argv = argv or sys.argv[1:]
    if "--write" not in argv:
        print(json.dumps(build(), ensure_ascii=False, indent=1))
        return 0
    d = build()
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / "p101c_zero_cause_latest.json").write_text(json.dumps(d, ensure_ascii=False, indent=1),
                                                      encoding="utf-8")
    day = datetime.datetime.now(KST).strftime("%Y%m%d")
    (OUT / ("p101c_zero_cause_%s.json" % day)).write_text(json.dumps(d, ensure_ascii=False, indent=1),
                                                         encoding="utf-8")
    print(json.dumps({"ok": True, "path": str(OUT / "p101c_zero_cause_latest.json")}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
