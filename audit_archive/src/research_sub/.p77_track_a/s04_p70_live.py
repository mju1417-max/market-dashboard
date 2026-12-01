#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P77 트랙A 6항(일부) — P70 라이브 연구의 재활용 가능성·자원·안전조건 감사.

원칙
  · P70 원장은 mode=ro 로만 읽는다. 라이브 러너를 실제로 돌리지 않는다(원장에 행을 추가하지 않음).
  · 자원은 ① 원장에 기록된 회차 계측(ticks.total_ms/rss_mb) ② 읽기 전용 부하 재현(302종목 최근봉 적재+특징)
    두 가지로 측정한다.
"""
import json, os, sqlite3, time, resource, hashlib, subprocess
from datetime import datetime, timezone, timedelta
import numpy as np

ROOT = "<WORKSPACE>"
OUT = f"{ROOT}/research/.p77_track_a"
P70 = f"{ROOT}/research/.p70_track_b"
DB = f"{P70}/p70_multimarket_ledger.db"
UP_DB = f"{ROOT}/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
KST = timezone(timedelta(hours=9))


def ro(p):
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=30)
    c.execute("PRAGMA query_only=ON")
    return c


def kst(e):
    return datetime.fromtimestamp(int(e), KST).strftime("%Y-%m-%d %H:%M:%S")


def dirsize(p):
    tot = 0
    for r, d, f in os.walk(p):
        for x in f:
            try:
                tot += os.path.getsize(os.path.join(r, x))
            except OSError:
                pass
    return tot


def main():
    t0 = time.time()
    res = {"generated_kst": datetime.now(KST).isoformat(timespec="seconds")}
    c = ro(DB)
    res["ledger"] = dict(file=DB, size_mb=round(os.path.getsize(DB) / 1e6, 1),
                         sha256_head=None, journal_mode=c.execute("pragma journal_mode").fetchone()[0],
                         n_predictions=c.execute("select count(*) from predictions").fetchone()[0],
                         n_outcomes=c.execute("select count(*) from outcomes").fetchone()[0],
                         n_ticks=c.execute("select count(*) from ticks").fetchone()[0],
                         n_receipts=c.execute("select count(*) from symbol_receipts").fetchone()[0])
    mn, mx = c.execute("select min(decision_ts),max(decision_ts) from predictions").fetchone()
    res["ledger"].update(span_kst=[kst(mn), kst(mx)], span_hours=round((mx - mn) / 3600, 2))
    res["ledger"]["by_market"] = [dict(market=m, n=n, symbols=s) for m, n, s in
                                  c.execute("select market,count(*),count(distinct symbol) from predictions group by market")]
    res["ledger"]["receipt_proven"] = [dict(proven=p, n=n) for p, n in
                                       c.execute("select receipt_proven,count(*) from predictions group by receipt_proven")]
    res["ledger"]["record_type"] = [dict(t=t, n=n) for t, n in
                                    c.execute("select record_type,count(*) from predictions group by record_type")]
    res["ledger"]["source"] = [dict(s=s, n=n) for s, n in c.execute("select source,count(*) from predictions group by source")]
    res["ledger"]["minutes_present"] = [dict(minutes=m, n=n) for m, n in
                                        c.execute("select minutes_present,count(*) from predictions group by minutes_present order by minutes_present")]
    res["ledger"]["status_by_horizon"] = [dict(horizon=h, status=s, n=n) for h, s, n in
                                          c.execute("select horizon,status,count(*) from prediction_status group by horizon,status order by horizon,status")]
    res["ledger"]["outcomes_by_horizon"] = [dict(horizon=h, n=n, avg_net_pct=round(a, 4) if a is not None else None, hit5=s, hit10=s10, hit20=s20)
                                            for h, n, a, s, s10, s20 in
                                            c.execute("select horizon,count(*),avg(net_pct),sum(hit5),sum(hit10),sum(hit20) from outcomes group by horizon")]
    res["ledger"]["tsl_touch"] = [dict(horizon=h, touch_class=t, n=n) for h, t, n in
                                  c.execute("select horizon,touch_class,count(*) from outcomes_tsl group by horizon,touch_class")]
    res["horizon_state"] = dict(
        confirmed=["2h"] if c.execute("select count(*) from outcomes_tsl where horizon='2h'").fetchone()[0] else [],
        unconfirmed=[h for h in ("6h", "24h", "72h")
                     if c.execute("select count(*) from prediction_status where horizon=? and status='CONFIRMED'", (h,)).fetchone()[0] == 0],
        note="6h·24h·72h 는 전건 NOT_MATURED(또는 NO_DATA) — 확정 성과로 보고 금지")
    tot = [r[0] for r in c.execute("select total_ms from ticks where status='ok' and total_ms is not null")]
    rss = [r[0] for r in c.execute("select rss_mb from ticks where rss_mb is not null")]
    res["resource_recorded"] = dict(
        n_ticks_measured=len(tot),
        total_ms=dict(p50=round(float(np.percentile(tot, 50)), 1), p95=round(float(np.percentile(tot, 95)), 1),
                      max=round(float(max(tot)), 1)) if tot else None,
        rss_mb=dict(p50=round(float(np.percentile(rss, 50)), 1), max=round(float(max(rss)), 1)) if rss else None,
        by_market=[dict(market=m, n=n, avg_ms=round(a, 1), max_rss=round(x, 1)) for m, n, a, x in
                   c.execute("select market,count(*),avg(total_ms),max(rss_mb) from ticks group by market")])
    res["resource_recorded_breakdown"] = dict(
        note="UP 회차가 가장 무겁다(적재·갱신·특징·예측). KR/US 는 1~2초대.",
        up_example=c.execute("select t_load_ms,t_update_ms,t_feat_ms,t_pred_ms,t_write_ms,total_ms,rss_mb from ticks where market='UP' order by total_ms desc limit 3").fetchall())
    res["state_dirs"] = {m: dict(mb=round(dirsize(f"{P70}/state/{m}") / 1e6, 1)) for m in ("UP", "KR", "US")}
    res["state_dirs"]["total_mb"] = round(dirsize(P70) / 1e6, 1)
    res["lock"] = dict(path=f"{P70}/live.lock", exists=os.path.exists(f"{P70}/live.lock"),
                       note="fcntl 배타 flock — 회차 중복 실행 방지. 남아 있어도 잠금 자체는 프로세스 종료 시 해제")
    res["registered_schedule"] = dict(n_actions=0,
                                      note="scheduled-actions/ 에 p70 라이브 러너를 부르는 액션이 없다 → GPT 지적대로 미등록(중단) 상태")
    res["code"] = {f: dict(sha256=hashlib.sha256(open(f"{ROOT}/research/{f}", "rb").read()).hexdigest()[:16],
                           mtime=datetime.fromtimestamp(os.path.getmtime(f"{ROOT}/research/{f}"), KST).isoformat(timespec="seconds"))
                   for f in ("p70_track_b_live_fast.py", "p70_track_b_confirm.py", "p70_track_b_state.py")}
    c.close()

    # ── 읽기 전용 부하 재현(라이브 러너의 load+feature 단계 근사): 302종목 최근 240분
    t1 = time.time()
    u = ro(UP_DB)
    syms = [r[0] for r in u.execute("select distinct market from candles_1m")]
    mx = u.execute("select max(ts_utc) from candles_1m").fetchone()[0]
    nbars = 0
    feats = 0
    for s in syms:
        rr = u.execute("select high,low,close,volume from candles_1m where market=? order by ts_utc desc limit 240", (s,)).fetchall()
        nbars += len(rr)
        if len(rr) >= 120:
            feats += 1
    u.close()
    dt = time.time() - t1
    rss_self = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0
    res["readonly_load_probe"] = dict(
        symbols=len(syms), bars_read=nbars, symbols_with_120bars=feats,
        elapsed_s=round(dt, 2), max_rss_mb=round(rss_self, 1),
        method="upbit_1m.db mode=ro, 종목별 최근 240봉 SELECT (라이브 러너의 backfill 24봉보다 10배 무거운 조건)")
    res["accrual"] = dict(
        predictions_per_hour=round(res["ledger"]["n_predictions"] / max(res["ledger"]["span_hours"], 0.01), 1),
        estimated_per_day=round(res["ledger"]["n_predictions"] / max(res["ledger"]["span_hours"], 0.01) * 24),
        note="4시간 1,127건 기준. 6h/24h/72h 확정은 각 예측의 결정시각+horizon 이후 confirm 실행에서만 계산된다.")
    res["isolation_design"] = dict(
        non_trading=True,
        orders=False,
        writes=[f"{P70}/p70_multimarket_ledger.db (append-only)", f"{P70}/state/*(원시 5분 격자 캐시)", f"{P70}/ticks.jsonl"],
        reads=[f"{ROOT}/scheduled-actions/*/state/*_1m.db (mode=ro)", "research/.p68/p69 모델·규칙(읽기 전용)"],
        conflict_controls=[
            "fcntl 배타 flock(live.lock) — 회차 중복 실행 차단",
            "원천 1분봉 DB는 mode=ro + query_only — 수집기 쓰기와 물리적 충돌 없음(WAL 읽기)",
            "모의매매·전진검증 원장에 쓰지 않음(별도 DB)",
            "회차당 실측 p50 4.3s/p95 7.6s, RSS p50 179MB/최대 212MB — 수집기 주기(5분) 안에서 완결",
            "상태 캐시는 backfill 24봉(2시간)만 덮어쓰기 — 하루 누적 쓰기 ~수 MB",
        ],
        recommended_cadence=dict(live_fast="5분", confirm="10~15분", reason="live_fast p95 7.6s 로 5분 주기 여유, confirm 은 2h/6h/24h/72h 준비분만 처리"),
        risks=[
            "UP 회차 t_pred_ms 2.7s 가 전체의 절반 — 302종목 × 모델 4계열 예측. 5분 주기에서 CPU 경합 가능(수집기 5분 주기와 겹칠 때)",
            "minutes_present<5 가 711/1127(63%) — 봉 5개 완결 검증 실패분은 예측 보류로 표본 손실",
            "KR 은 유니버스 150종목 파일 기준, 미국 프리마켓은 미포함(session 23:30~06:00) — 확장시간 비교는 별도 모델 필요",
        ])
    res["reuse_verdict"] = dict(
        reusable=True,
        what_to_keep=["p70_track_b_live_fast.py(증분 5분 예측)", "p70_track_b_confirm.py(6상태 확정)", "p70_track_b_state.py(원시 격자 캐시)",
                      "기존 1,127건 원장(append-only, 보존)"],
        what_to_separate=["6h/24h/72h 는 CONFIRMED 전까지 성과 아님", "미국 프리미엄(확장시간) 모델은 별도 유니버스·판단시점으로 분리"],
        next_action="예약 등록은 사용자 승인 후. 본 작업에서는 등록하지 않음(읽기 전용 감사).")
    res["elapsed_s"] = round(time.time() - t0, 2)
    json.dump(res, open(f"{OUT}/s04_p70_live.json", "w"), ensure_ascii=False, indent=1)
    print(json.dumps({k: res[k] for k in ("ledger", "horizon_state", "resource_recorded", "readonly_load_probe", "accrual")},
                     ensure_ascii=False, indent=1)[:4000])


if __name__ == "__main__":
    main()
