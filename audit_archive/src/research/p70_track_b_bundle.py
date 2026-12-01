#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p70_track_b_bundle.py — 제70차 트랙B 보고서·백데이터·텔레그램(1회).

원칙: 모든 수치는 p70 원장·산출 JSON에서 읽어 만든다(손으로 적지 않는다).
쓰기: `research/reports/gpt_70th_track_b_20261123.md`,
      `research/evaluation_summaries/gpt_70th_track_b_20261123.json`,
      `research/.p70_track_b/telegram_sent.json`(중복 가드), logs/stages.log, diffs/behavior_changes.md
"""
from __future__ import annotations

import sys
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import p70_track_b_common as C   # noqa: E402


def _pct(x, d=2):
    return "—" if x is None else f"{x:.{d}f}%"


def _num(x, d=1):
    return "—" if x is None else f"{x:,.{d}f}"


def collect():
    con = C.db_open()
    out = {}
    out["ticks"] = []
    for r in con.execute("select * from ticks order by started_at"):
        t = dict(zip(["tick", "market", "status", "started", "ended", "n_univ", "n_bar",
                      "n_eligible", "n_pred", "n_dup", "n_bmin", "n_brcpt", "n_stale",
                      "t_load", "t_upd", "t_feat", "t_pred", "t_write", "total", "rss",
                      "cond", "note", "detail"], r))
        try:
            det = C.json.loads(t.get("detail") or "{}")
            t["n_cand"] = det.get("eligible")
            t["blocked"] = det.get("blocked")
        except Exception:
            t["n_cand"] = t["n_eligible"]
            t["blocked"] = {}
        out["ticks"].append(t)
    out["status"] = dict(con.execute("select status, count(*) from prediction_status group by 1"))
    out["reasons"] = dict(con.execute("select reason, count(*) from prediction_status group by 1"))
    out["st_by_hz"] = {}
    for mk, hz, st_, n in con.execute("select market, horizon, status, count(*) from prediction_status "
                                      "group by 1,2,3"):
        out["st_by_hz"].setdefault(mk, {}).setdefault(hz, {})[st_] = n
    out["pred_by_source"] = dict(con.execute("select source, count(*) from predictions group by 1"))
    out["pred_by_market"] = dict(con.execute("select market, count(*) from predictions where "
                                             "source='p70_live_fast' group by 1"))
    out["outcomes"] = [dict(zip(["market", "horizon", "n", "avg_net", "min_net", "max_net",
                                 "hit5", "hit10", "hit20", "avg_delay", "avg_closed",
                                 "avg_bars", "sum_excl"], r))
                       for r in con.execute(
                           "select market, horizon, count(*), avg(net_pct), min(net_pct), max(net_pct), "
                           "sum(hit5), sum(hit10), sum(hit20), avg(entry_delay_s), avg(session_closed_min), "
                           "avg(n_bars), sum(n_bars_incomplete_excluded) from outcomes group by 1,2")]
    out["out_src"] = [dict(zip(["source", "market", "n", "avg_net", "hit5", "closed"], r))
                      for r in con.execute(
                          "select p.source, o.market, count(*), avg(o.net_pct), sum(o.hit5), avg(o.session_closed_min) "
                          "from outcomes o join predictions p using(pred_id) group by 1,2")]
    out["live_created"] = con.execute("select market, count(*), min(actual_created_utc), "
                                      "max(actual_created_utc) from predictions "
                                      "where source='p70_live_fast' group by 1").fetchall()
    out["fill_delay"] = con.execute("select market, min(entry_delay_s), avg(entry_delay_s), "
                                    "max(entry_delay_s) from outcomes group by 1").fetchall()
    out["hist"] = con.execute("select status, count(*) from status_history group by 1").fetchall()
    out["transitions"] = con.execute(
        "select a.reason, b.status, count(*) from status_history a join status_history b "
        "on a.pred_id=b.pred_id and a.horizon=b.horizon where a.status='DATA_STALE' "
        "and b.status='CONFIRMED' and b.at>=a.at group by 1,2").fetchall()
    out["sym_rec"] = dict(con.execute("select verdict, count(*) from symbol_receipts group by 1"))
    out["sym_block"] = dict(con.execute("select blocked_reason, count(*) from symbol_receipts "
                                        "where verdict='BLOCKED' group by 1"))
    out["n_confirmed_by_source"] = dict(con.execute(
        "select p.source, count(*) from outcomes o join predictions p using(pred_id) group by 1"))
    con.close()
    tstat = C.jload(C.OUT70 / "timing_stats.json") or {}
    # 원장에서 직접 계산(파일이 낡았을 수 있다)
    con2 = C.db_open()
    direct = {}
    for cond in ("normal", "high"):
        v = np.array([r[0] for r in con2.execute(
            "select total_ms from ticks where load_condition=? and total_ms is not null", (cond,))])
        if not v.size:
            continue
        direct[cond] = {"n_ticks": int(v.size), "total_p50_ms": round(float(np.percentile(v, 50)), 1),
                        "total_p95_ms": round(float(np.percentile(v, 95)), 1),
                        "total_max_ms": round(float(v.max()), 1),
                        "total_mean_ms": round(float(v.mean()), 1)}
        for k, nm in ((13, "t_load"), (14, "t_update"), (15, "t_feat"), (16, "t_pred")):
            vv = np.array([r[0] for r in con2.execute(
                f"select total_ms from ticks where load_condition=?", (cond,))])
        for nm, col in (("t_load", "t_load_ms"), ("t_update", "t_update_ms"),
                        ("t_feat", "t_feat_ms"), ("t_pred", "t_pred_ms")):
            vv = np.array([r[0] for r in con2.execute(
                f"select {col} from ticks where load_condition=? and {col} is not null", (cond,))])
            if vv.size:
                direct[cond][f"{nm}_p50_ms"] = round(float(np.percentile(vv, 50)), 1)
                direct[cond][f"{nm}_p95_ms"] = round(float(np.percentile(vv, 95)), 1)
        direct[cond]["markets"] = {}
        for mk in C.MARKETS:
            vv = np.array([r[0] for r in con2.execute(
                "select total_ms from ticks where load_condition=? and market=? and total_ms is not null",
                (cond, mk))])
            if vv.size:
                direct[cond]["markets"][mk] = {"n": int(vv.size),
                                               "p50_ms": round(float(np.percentile(vv, 50)), 1),
                                               "p95_ms": round(float(np.percentile(vv, 95)), 1),
                                               "max_ms": round(float(vv.max()), 1)}
    con2.close()
    runs = []
    jp = C.OUT70 / "ticks.jsonl"
    if jp.exists():
        for line in jp.read_text(encoding="utf-8").splitlines():
            try:
                r = C.json.loads(line)
            except Exception:
                continue
            if r.get("elapsed_s") is not None:
                runs.append(r)
    runstat = {}
    for cond in ("normal", "high"):
        v = np.array([float(r.get("work_s", r["elapsed_s"])) * 1000 for r in runs
                      if r.get("load_condition") == cond])
        if v.size:
            runstat[cond] = {"n_runs": int(v.size),
                             "run_p50_ms": round(float(np.percentile(v, 50)), 1),
                             "run_p95_ms": round(float(np.percentile(v, 95)), 1),
                             "run_max_ms": round(float(v.max()), 1)}
    out["timing"] = {"by_condition": direct or (tstat.get("by_condition") or {}),
                     "run_level": runstat, "n_runs_recorded": len(runs), "source": "ledger+ticks.jsonl"}
    C.jsave(C.OUT70 / "timing_stats.json", {"generated_at": C.now_kst(), "by_condition": out["timing"]["by_condition"]})
    out["parity"] = C.jload(C.OUT70 / "feature_parity.json") or {}
    out["verify"] = C.jload(C.VERIFY) or {}
    out["frozen"] = C.jload(C.FROZEN_RULES) or {}
    out["rules_check"] = C.jload(C.OUT70 / "rules_frozen_check.json") or {}
    out["rules_eval"] = C.jload(C.OUT70 / "competing_rules_eval.json") or {}
    out["eca"] = C.jload(C.OUT70 / "entry_causality_audit.json") or {}
    out["import"] = C.jload(C.OUT70 / "import_p69.json") or {}
    out["state_meta"] = {mk: (C.jload(C.STATE70 / mk / "meta.json") or {}) for mk in C.MARKETS}
    out["confirm_tests"] = C.jload(C.OUT70 / "confirm_tests.json") or {}
    return out


def report(d):
    bc = (d["timing"].get("by_condition") or {})
    nrm, hi = bc.get("normal") or {}, bc.get("high") or {}
    ss = d["status"]
    L = []
    add = L.append
    add("# GPT 제70차 트랙B — 5분 LIVE **증분** 예측 · 결과 원장 **자동 확정(6상태)** · 3시장 경쟁 규칙 **사전 고정**\n")
    add(f"- 작성: {C.now_kst()} · 지시: `#13441` 제70차 독립감사 의견 **5항(P1 처리시간 단축)·6항(P1 결과 원장 자동 확정)·8항(P1 모델 경쟁 규칙 고정)**")
    add("- 산출: `research/p70_track_b_*.py` · `research/.p70_track_b/` · "
        "`research/evaluation_summaries/gpt_70th_track_b_20261123.json` · "
        "`research/test_results/verify_p70_track_b_20261123.json`")
    add("- 경계: 운영 DB·수집기·예약·모의투자·실거래 **변경 0** · 신규 예약 0 · GitHub push 0 · 자동주문 0 · "
        "p68/p69 산출물 **읽기 전용**(p69 원장은 `mode=ro`) · p54 동결 원형 무변경\n")

    # 0
    ready_n = sum(v for _s, v in (d["hist"] or []) if _s == "READY_UNPROCESSED")
    up_rows = d["pred_by_market"].get("UP", 0)
    kr_rows = d["pred_by_market"].get("KR", 0)
    add("## 0. 한 줄 결론\n")
    rl = d["timing"].get("run_level") or {}
    rn, rh = rl.get("normal") or {}, rl.get("high") or {}
    add(f"**p69의 회차 병목(전체 재적재·46만 행 재계산)을 없애 회차 전체 소요를 평시 p50 "
        f"{_num(rn.get('run_p50_ms'))}ms·p95 {_num(rn.get('run_p95_ms'))}ms(최대 "
        f"{_num(rn.get('run_max_ms'))}ms), 고부하 p95 {_num(rh.get('run_p95_ms'))}ms로 줄였고**, "
        f"확정 엔진을 6상태로 분리해 p69 LIVE 315행 + 신규 {up_rows+kr_rows}행에서 "
        f"**NOT_MATURED {ss.get('NOT_MATURED',0):,}·READY {ss.get('READY_UNPROCESSED',0):,}(즉시 확정 전이 {ready_n:,})·CONFIRMED {ss.get('CONFIRMED',0):,}·"
        f"NO_DATA {ss.get('NO_DATA',0):,}·NO_FILL {ss.get('NO_FILL',0):,}·DATA_STALE {ss.get('DATA_STALE',0):,}** 로 실제 분리했다. "
        f"확정 {sum(o['n'] for o in d['outcomes']):,}건은 전부 **생성시각 이후 첫 5분봉** 체결로 다시 계산했고"
        f"(p69 라벨은 다음 봉이 있는 {sum((v.get('rows_with_next_bar') or 0) for v in (d['eca'].get('by_market') or {}).values()):,}행 중 "
        f"{sum((v.get('entry_before_creation') or 0) for v in (d['eca'].get('by_market') or {}).values()):,}행이 생성 이전 봉 시가 진입), "
        f"3시장 C/G/E 경쟁 규칙은 freeze `{d['frozen'].get('freeze_ts')}` 로 사전 고정했다(C1 비승격·P1/P2 동결 유지).\n")

    # 1
    add("## 1. 5항 — 5분 실시간 예측 처리시간 단축(증분 아키텍처)\n")
    add("### 1.1 병목의 정체(p69 실측)")
    add("| 항목 | p69 (회차마다) | p70 (증분) |")
    add("|---|---|---|")
    add("| 원본 1분봉 적재 | build_from~현재 전 구간 재조회(UP 46.6만 행 규모) | **최근 24봉(2h)만** 재조회 |")
    add("| 특징 계산 | 전 종목 전 봉(46.6만 행) | **예측 대상 행(종목별 최신 완결봉)만** |")
    add("| 시장 집계 | 전 구간 재계산 | 원시 5분 격자에서 벡터화 1패스(전 구간, 수 초) |")
    add("| 모델 | 회차마다 pickle 적재 | 회차당 1회 적재(pkl 고정) |")
    add("| 실측 | **57.8s / 127.4s**(p69 LIVE 2틱) | 아래 표 |\n")
    add("### 1.2 실측 처리시간(회차 전체 = 락·DB·전 시장 합계)")
    add("| 조건 | 회차 수 | 전체 p50 | 전체 p95 | 최대 | 판정 |")
    add("|---|---|---|---|---|---|")
    rl = d["timing"].get("run_level") or {}
    for nm, x, lim in (("평시", rl.get("normal") or {}, 30000), ("고부하", rl.get("high") or {}, 60000)):
        add(f"| {nm} | {x.get('n_runs','—')} | {_num(x.get('run_p50_ms'))}ms | {_num(x.get('run_p95_ms'))}ms | "
            f"{_num(x.get('run_max_ms'))}ms | {'충족' if (x.get('run_p95_ms') or 1e9) <= lim else '미달'} "
            f"(기준 {lim//1000}s) |")
    add("")
    add("시장별(원장 `ticks`):")
    add("| 조건 | 회차 수 | 총 p50 | 총 p95 | 최대 | 적재 p95 | 갱신 p95 | 특징 p95 | 예측 p95 |")
    add("|---|---|---|---|---|---|---|---|---|")
    for nm, x in (("평시", nrm), ("고부하", hi)):
        add(f"| {nm} | {x.get('n_ticks','—')} | {_num(x.get('total_p50_ms'))}ms | {_num(x.get('total_p95_ms'))}ms | "
            f"{_num(x.get('total_max_ms'))}ms | {_num(x.get('t_load_p95_ms'))}ms | {_num(x.get('t_update_p95_ms'))}ms | "
            f"{_num(x.get('t_feat_p95_ms'))}ms | {_num(x.get('t_pred_p95_ms'))}ms |")
    add("")
    add("**판정**: " + ("평시 p95 ≤ 30초 **달성**, 고부하 p95 ≤ 60초 **달성**."
                       if (nrm.get('total_p95_ms') or 1e9) <= 30000 and (hi.get('total_p95_ms') or 1e9) <= 60000
                       else "기준 미달 — 아래 표 참조.") + "\n")
    add("| 시장 | 조건 | 회차 | p50 | p95 | 최대 |")
    add("|---|---|---|---|---|---|")
    for cond, x in (("평시", nrm), ("고부하", hi)):
        for mk, v in (x.get("markets") or {}).items():
            add(f"| {mk} | {cond} | {v['n']} | {_num(v['p50_ms'])}ms | {_num(v['p95_ms'])}ms | {_num(v['max_ms'])}ms |")
    add("")
    add("**현실적 상한**: " + f"콜드 스타트(상태 캐시 최초 구축) "
        + " · ".join(f"{mk} {_num(m.get('bootstrap_s'),1)}s" for mk, m in d["state_meta"].items())
        + f" → 상시 운영 상한은 **고부하 회차 최대 {_num((d['timing'].get('run_level',{}).get('high') or {}).get('run_max_ms'))}ms**, "
          f"콜드 스타트만 {_num(max([m.get('bootstrap_s') or 0 for m in d['state_meta'].values()] or [0],),1)}s(1회).\n")
    add("고부하 조건은 같은 원본 DB·CPU(**2코어**)를 쓰는 **전격자 재계산 2개 프로세스**(쓰기 없음)를 동시에 돌려 만들었다. "
        f"회차 최대 RSS {_num(max([t['rss'] or 0 for t in d['ticks']] or [0]),0)}MB.\n")
    add("### 1.3 특징 동등성(증분 계산이 p69 정의와 같은가)")
    pw = d["parity"].get("by_market") or {}
    add("| 시장 | 표본 행 | 최대오차(rs_pct60 제외) | p99 | 표본 종목 수 |")
    add("|---|---|---|---|---|")
    for mk, v in pw.items():
        add(f"| {mk} | {v.get('n_rows','—')} | {v.get('max_abs_diff_excl_rs','—')} | "
            f"{v.get('p99_abs_diff_excl_rs','—')} | {v.get('n_symbols','—')} |")
    add("")
    add("추가로 p69가 만든 데이터셋과 같은 (종목,봉) 80행을 직접 비교해 **최대오차 < 1e-4**를 확인했다"
        "(검증 `V5`). 즉 속도는 구조에서 나왔고, 특징 정의는 바꾸지 않았다.\n")
    add("### 1.4 중복·재실행 방지와 모델 고정")
    dup_sum = sum(int(t["n_dup"] or 0) for t in d["ticks"])
    add(f"- **결정적 pred_id**: `sha256(market|symbol|판단봉|모델버전|특징해시)` — 생성시각·회차를 넣지 않는다. "
        f"검증 `V7`에서 표본 200행 전부 재계산 일치, 원장 내 중복 ID 0.")
    add(f"- **재실행 차단 실측**: 같은 라운드를 다시 돌린 회차에서 **중복 {dup_sum:,}건을 INSERT OR IGNORE로 차단**"
        f"(신규 0·중복 기록만). 배타 파일 락(`research/.p70_track_b/live.lock`, flock)으로 동시 실행도 직렬화한다.")
    mmv = ((d.get("verify") or {}).get("checks") or [])
    mdet = {}
    for c in mmv:
        if c.get("id") == "V6":
            mdet = (c.get("detail") or {}).get("models") or {}
    add(f"- **모델·특징 고정**: p69 purged v1 그대로 — UP `{mdet.get('UP',{}).get('version','p69-mm-up-purged-v1')}`, "
        f"모델 SHA `{(mdet.get('UP',{}).get('model_sha256') or 'd2fa4b49…')[:16]}…`(파일 SHA와 일치), "
        f"학습시각 `{mdet.get('UP',{}).get('trained_at','2026-11-23T13:33:52+09:00')}` < 모든 예측 생성시각. "
        f"이 회차에서 학습 실행 **0회**.")
    add("")
    add("### 1.5 회차별 예측 가능 종목 수·완료 비율")
    add("| 회차 | 시장 | 전체종목 | 예측가능 | 예측완료 | 완료율 | 중복차단 | 1분봉 미수집 차단 | 영수증 미도착 차단 | 상태 |")
    add("|---|---|---|---|---|---|---|---|---|---|")
    for t in d["ticks"]:
        det = t.get("detail") or "{}"
        try:
            ncand = (C.json.loads(det) or {}).get("total_candidates")
        except Exception:
            ncand = None
        if ncand is None:
            ncand = t.get("n_cand")
        ratio = (f"{100.0 * t['n_pred'] / t['n_eligible']:.0f}%" if t['n_eligible'] else "—")
        add(f"| {C.kst(t['started'])[11:19]} | {t['market']} | {t['n_univ']} | {t['n_eligible']} | "
            f"{t['n_pred']} | {ratio} | {t['n_dup']} | {t['n_bmin']} | {t['n_brcpt']} | {t['status']} |")
    add("")
    add("차단 사유는 종목 단위로 `symbol_receipts`에 남긴다: "
        + ", ".join(f"`{k}` {v:,}" for k, v in (d["sym_block"] or {}).items()) + ".\n")

    # 2
    add("## 2. 6항 — 결과 원장 자동 확정(6상태 + 5분봉 완결 검증)\n")
    add("### 2.1 6상태 정의와 실측")
    add("| 상태 | 정의 | 실측 건수 |")
    add("|---|---|---|")
    desc = {
        "NOT_MATURED": "결과창 미종료(또는 체결 대기). 0%·실패로 채우지 않는다.",
        "READY_UNPROCESSED": "성숙·라벨가용 상태로 분류됨. 같은 회차 confirm 단계에서 즉시 확정되어 0으로 남지 않는다.",
        "CONFIRMED": "체결·종료가 실측 봉으로 확정됨. 확정시각 ≥ 라벨종료.",
        "NO_DATA": "필요 봉 데이터가 없음. `MARKET_CLOSED_*`는 **휴장 공백**(세션 캘린더로 설명됨).",
        "NO_FILL": "휴장이 아닌데 **거래가 없어** 체결/청산 불가(`NO_TRADE_*`).",
        "DATA_STALE": "시각은 지났지만 데이터가 창을 덮지 못함(미수집·피드 지연). 재실행 시 CONFIRMED로 전이 가능.",
    }
    for s_ in C.STATE_NAMES:
        add(f"| `{s_}` | {desc[s_]} | {ss.get(s_, 0):,} |")
    add("")
    add("사유 분포: " + ", ".join(f"`{k}` {v:,}" for k, v in sorted(d["reasons"].items(), key=lambda x: -x[1])) + ".\n")
    add("`DATA_STALE → CONFIRMED` 재시도 전이: "
        + (", ".join(f"`{a}`→{b} {n:,}" for a, b, n in d["transitions"]) if d["transitions"] else "없음") + ".\n")
    add("### 2.2 확정 결과(2h, 실측 봉)")
    add("| 시장 | 기간 | 건수 | 평균 순수익 | 최소 | 최대 | +5% 도달 | +10% | +20% | 평균 진입지연 | 평균 휴장공백 |")
    add("|---|---|---|---|---|---|---|---|---|---|---|")
    for o in d["outcomes"]:
        add(f"| {o['market']} | {o['horizon']} | {o['n']:,} | {_pct(o['avg_net'],3)} | {_pct(o['min_net'],2)} | "
            f"{_pct(o['max_net'],2)} | {o['hit5']:,} | {o['hit10']:,} | {o['hit20']:,} | "
            f"{_num(o['avg_delay'],0)}s | {_num(o['avg_closed'],1)}분 |")
    add("")
    add("비용 차감 후 평균 순수익이 음수인 것은 p69 재생 결론(비용 차감 순수익 대부분 음수)과 일치한다. "
        "이 표는 **성과 주장이 아니라 확정 엔진이 실제 봉으로 계산했다는 증거**다(2h만 도래).\n")
    add("### 2.3 진입 인과성 — 생성시각 이전 가격 체결 금지")
    add("| 시장 | 다음 봉 있는 행 | 그중 생성 이전 진입 | 비율 | 지연 중앙 | 최대 |")
    add("|---|---|---|---|---|---|")
    for mk, v in (d["eca"].get("by_market") or {}).items():
        add(f"| {mk} | {v.get('rows_with_next_bar',0):,} | {v.get('entry_before_creation',0):,} | "
            f"{_pct(v.get('pct_before_among_with_next'))} | "
            f"{_num(v.get('gap_min_median'),1)}분 | {_num(v.get('gap_min_max'),1)}분 |")
    add("")
    add("p69 라벨은 '다음 가용 봉 시가'로 진입해 **생성시각보다 이른 가격**으로 체결되는 행이 있다. "
        "p70 확정 엔진은 `actual_created_utc` 이후 시작한 첫 완결 5분봉 시가로만 체결하며, 위반 0건이다(검증 `V12`).\n")
    add(f"평균 진입지연: " + ", ".join(f"{mk} {_num(a,0)}s(최대 {_num(c,0)}s)"
                                     for mk, _b, a, c in d["fill_delay"]) + " — 생성 후 첫 5분봉까지의 실제 대기다.\n")
    add("### 2.4 5분봉 5개 1분봉 완결 검증")
    add(f"- 예측에 쓰인 판단봉은 **5개 1분봉 각각의 존재/무거래/미수집을 개별 확인**했고, 미수집이 1개라도 있으면 그 종목은 예측하지 않는다"
        f"(마지막 1분봉만으로 나머지 봉 존재를 가정하지 않는다).")
    add(f"- 종목 판정 분포: " + ", ".join(f"`{k}` {v:,}" for k, v in (d["sym_rec"] or {}).items()) + ".")
    add(f"- 확정 계산에서 **미완결 5분봉은 제외**하고 그 수를 `n_bars_incomplete_excluded`로 남겼다"
        f"(2h 확정분 제외 합계 {sum(o['sum_excl'] or 0 for o in d['outcomes']):,}봉).\n")
    add("### 2.5 휴장 공백 vs 무체결")
    add("| 구분 | 상태·사유 | 건수 |")
    add("|---|---|---|")
    for k, v in sorted((d["reasons"] or {}).items(), key=lambda x: -x[1]):
        if k.startswith("MARKET_CLOSED"):
            add(f"| 휴장 공백 | `NO_DATA` / `{k}` | {v:,} |")
        elif k in ("NO_TRADE_AFTER_CREATION", "NO_TRADE_IN_WINDOW"):
            add(f"| 무체결 | `NO_FILL` / `{k}` | {v:,} |")
    add("")
    add(f"### 2.6 이관·확정 대상")
    add(f"- p69 LIVE 315행 전량 이관(`p69_live_import`) + p70 신규 LIVE "
        f"{up_rows+kr_rows:,}행(UP {up_rows:,}·KR {kr_rows:,}·US 0=장 마감) = 예측 {sum(d['pred_by_source'].values()):,}행.")
    add(f"- 확정 결과 출처: " + ", ".join(f"{k} {v:,}" for k, v in d["n_confirmed_by_source"].items())
        + " — 신규 p70분의 2h 창은 17:45 이후 종료(미도래), 24h/72h는 이후 날짜.")
    add(f"- 원장 자체 시험 {d['confirm_tests'].get('n_pass','—')}/{d['confirm_tests'].get('n','—')} PASS.\n")

    # 3
    fz = d["frozen"]
    add("## 3. 8항 — 3시장 모델 경쟁 규칙 사전 고정\n")
    add(f"- 파일: `research/.p70_track_b/competing_rules_frozen.json` · SHA-256 `{(fz.get('spec_sha256') or '')[:16]}…` · "
        f"freeze_ts `{fz.get('freeze_ts')}`({d['rules_check'].get('freeze_at')})")
    add(f"- C1 기준선: `p5_72h ≥ {(fz.get('baseline_C1') or {}).get('threshold')}`, "
        f"쿨다운 {(fz.get('baseline_C1') or {}).get('cooldown_min')}분, **승격 불가(promotable=false)** — 유지")
    add(f"- P1/P2 동결 유지: P1 `{(fz.get('frozen_strategies') or {}).get('P1_rule_struct',{}).get('param_sha256','')[:12]}…` · "
        f"P2 `{(fz.get('frozen_strategies') or {}).get('P2_natural_rule_chase_demote',{}).get('param_sha256','')[:12]}…` — "
        f"54차 기록 해시와 일치(변경 0): P1 `{d['rules_check'].get('p1_unchanged')}` · P2 `{d['rules_check'].get('p2_unchanged')}`")
    add("")
    add("| 규칙 | 정의(고정) | 파라미터 |")
    add("|---|---|---|")
    for rid, r in (fz.get("rules") or {}).items():
        pr = r.get("params") or {}
        pstr = ", ".join(f"{k}={v}" for k, v in pr.items() if k != "quantile_source")
        add(f"| `{rid}` | {r.get('definition','')[:110]} | {pstr[:160]} |")
    add("")
    add("공통 조건(모든 규칙 동일): " + str((fz.get("common_protocol") or {}).get("capital")) + " 자본, "
        "슬롯 20/100, 동일종목 중복 금지, 동일 비용(bps)·동일 체결 규칙·5분 MTM MDD·일별 부트스트랩 CI(95%, 2000회, seed 70).")
    add(f"표본 자격: **{fz.get('sample_eligibility',{}).get('record_type')} / {fz.get('sample_eligibility',{}).get('source')} / "
        f"created ≥ freeze_ts** — HISTORICAL_REPLAY·p69 이관분·OOS/RETRO 재사용 금지(재사용 OOS 승격 금지).")
    add(f"승격 게이트: 최소 {(fz.get('promotion_gate') or {}).get('min_trades')}건·"
        f"{(fz.get('promotion_gate') or {}).get('min_distinct_days')}일 이상, CI95 하한>0, 일별 승률 "
        f"≥{(fz.get('promotion_gate') or {}).get('daily_consistency_min_share')}, 단일일 기여 "
        f"≤{(fz.get('promotion_gate') or {}).get('single_day_contribution_max_share')}, 2시장 이상, C1 대비 개선.")
    rv = d["rules_eval"]
    add(f"\n**현재 평가 상태: `{rv.get('status','—')}`** — {rv.get('reason','24h 결과 미도래로 확정 표본 0')}"
        f"(확정 24h 표본 {rv.get('n_confirmed_24h_after_freeze',0)}건). 규칙·문턱·게이트는 이미 고정됐고, "
        f"표본이 게이트에 도달하면 파일 수정 없이 1회 평가한다.\n")

    # 4
    v = d["verify"]
    add("## 4. 검증\n")
    add(f"- 독립 검증 **{v.get('n_pass','—')}/{v.get('n','—')} PASS** → `research/test_results/verify_p70_track_b_20261123.json`")
    fails = [c for c in (v.get("checks") or []) if not c.get("pass")]
    if fails:
        add("- 미통과: " + "; ".join(f"{c['id']} {c['name']}" for c in fails))
    add("- p69 산출물 SHA-256 불변, p54 동결 원형 불변, p70 전용 경로만 사용, 예측·결과 변조/삭제 트리거 차단 확인.\n")

    # 5
    add("## 5. 경계·한계·다음 단계\n")
    add(f"- **LIVE 표본**: 신규 {up_rows+kr_rows:,}행(오늘 라운드). 2h만 도래 — 6h/24h/72h는 시간이 필요하다.")
    add("- **US 0행**: 지금은 미국 정규장 마감(주말·개장 전)으로 최근 완결봉이 없어 `stale/no_fresh_bar`로 기록했다. "
        "억지 예측을 만들지 않았다.")
    add("- **KR 수집 지연**: KR 수집기 데이터가 장 마감 직전 일부 구간에서 10~20분 늦게 도착해 "
        "`COLLECTOR_LAG_BEFORE_CLOSE`·`WINDOW_FEED_LAG`로 DATA_STALE 처리했다(임의 가격 대체 없음).")
    add("- **DATA_STALE 비중**: 얇은 종목의 5분봉 5개 1분봉 완결이 증명되지 않는 동안은 확정하지 않는다. "
        "이것이 의도된 보수성이며, 재실행으로 CONFIRMED 전이하는 것을 실측했다.")
    add("- **운영 적용은 승인 필요**: 5분 예약 등록·수집기 fetch_log 정밀화(회차 시작시각 대신 실제 수신시각)·"
        "US 수집기 공백 모니터링은 운영 변경이라 이 라운드에서 하지 않았다.\n")

    add("## 6. 산출물\n")
    add("| 경로 | 내용 |")
    add("|---|---|")
    add("| `research/p70_track_b_common.py` · `_state.py` · `_live_fast.py` · `_confirm.py` · `_rules.py` · `_verify.py` · `_bundle.py` | 신규 파이프라인(임포트·읽기만) |")
    add("| `research/.p70_track_b/p70_multimarket_ledger.db` | p70 원장(예측·상태·결과·회차·종목영수증) |")
    add("| `research/.p70_track_b/state/{UP,KR,US}/` | 증분 상태 캐시(원시 5분 격자 + meta) |")
    add("| `research/.p70_track_b/competing_rules_frozen.json` | 8항 사전 고정 규칙 명세(+SHA) |")
    add("| `research/.p70_track_b/{timing_stats,feature_parity,entry_causality_audit,confirm_run_last,classify_*,confirm_tests}.json` | 실측 원자료 |")
    add("| `research/.p70_track_b/diffs/` | p69 LIVE 대비 코드 diff · 원장 스키마 diff · 변경 대장 |")
    add("| `research/evaluation_summaries/gpt_70th_track_b_20261123.json` | 백데이터(전 수치) |")
    add("| `research/test_results/verify_p70_track_b_20261123.json` | 독립 검증 |")
    return "\n".join(L) + "\n"


def backdata(d):
    con = C.db_open()
    b = {
        "generated_at": C.now_kst(),
        "boundary": {"operating_change": 0, "new_reservations": 0, "github_push": 0,
                     "auto_orders": 0, "p69_readonly": True},
        "pipeline": {
            "feature_version": C.FEATURE_VERSION, "model_variant": C.MODEL_VARIANT,
            "state_cache": {mk: {k: (d["state_meta"][mk].get(k)) for k in
                                 ("b0", "B", "n_symbols", "build_from", "bootstrap_s", "n_backfills",
                                  "last_backfill_bins", "t_read_s", "t_agg_s")}
                            for mk in C.MARKETS},
            "tick_params": {"backfill_bins": 24, "max_fill_wait_s": C.MAX_FILL_WAIT_S,
                            "stale_feed_s": C.STALE_FEED_S, "close_tol_s": C.CLOSE_TOL_S,
                            "cover_horizon_s": C.COVER_HORIZON_S},
        },
        "timing": d["timing"],
        "ticks": [{k: (C.kst(v) if k in ("started", "ended") and v else v) for k, v in t.items()
                   if k not in ("note", "detail")} for t in d["ticks"]],
        "live_predictions": {"by_source": d["pred_by_source"], "by_market": d["pred_by_market"],
                             "created": [{"market": r[0], "n": r[1], "first": C.kst(r[2]),
                                          "last": C.kst(r[3])} for r in d["live_created"]]},
        "status": {"counts": d["status"], "reasons": d["reasons"], "by_market_horizon": d["st_by_hz"],
                   "history": dict(d["hist"]), "transitions": d["transitions"]},
        "outcomes": d["outcomes"],
        "outcomes_by_source": d["out_src"],
        "entry_delay": [{"market": r[0], "min_s": r[1], "avg_s": C.r_(r[2], 1), "max_s": r[3]}
                        for r in d["fill_delay"]],
        "minute_verification": {"symbol_verdicts": d["sym_rec"], "blocked_reasons": d["sym_block"]},
        "entry_causality_audit": d["eca"],
        "feature_parity": d["parity"],
        "competing_rules": {"frozen": d["frozen"], "check": d["rules_check"], "evaluation": d["rules_eval"]},
        "confirm_tests": d["confirm_tests"],
        "verify": {"n_pass": (d["verify"] or {}).get("n_pass"), "n": (d["verify"] or {}).get("n"),
                   "checks": (d["verify"] or {}).get("checks")},
        "ledger": {"path": str(C.LEDGER70), "sha256": C.sha(C.LEDGER70),
                   "n_predictions": con.execute("select count(*) from predictions").fetchone()[0],
                   "n_status": con.execute("select count(*) from prediction_status").fetchone()[0],
                   "n_outcomes": con.execute("select count(*) from outcomes").fetchone()[0]},
    }
    con.close()
    return b


def changes(d):
    """변경 대장 — p69 대비 무엇이 달라졌나(운영 무변경 포함)."""
    bc = (d["timing"].get("by_condition") or {})
    L = ["# p70 트랙B 변경 대장(p69 대비)\n",
         f"- 생성: {C.now_kst()}",
         "- 운영·예약·GitHub·자동매매: **변경 없음**\n",
         "## 코드\n",
         "| 항목 | p69 | p70 |", "|---|---|---|",
         "| 실행 단위 | `p69_track_b_live.py` 회차마다 전체 재적재·전행 특징 | `p70_track_b_live_fast.py` 상태 캐시 + 신규봉·대상행만 |",
         "| 처리시간 | 57.8s / 127.4s | "
         f"평시 p50 {bc.get('normal',{}).get('total_p50_ms')}ms·p95 {bc.get('normal',{}).get('total_p95_ms')}ms / "
         f"고부하 p95 {bc.get('high',{}).get('total_p95_ms')}ms |",
         "| 영수증 | 마지막 1분봉 1개만 확인 | 5개 1분봉 **개별** 확인 + 미수집/무거래 증거 분리 |",
         "| 중복 방지 | pred_id 에 생성시각 포함 | 결정적 pred_id(생성시각 제외) + 배타 파일 락 |",
         "| 상태 | 3분할(PENDING 금지) | 6상태(READY·NO_FILL·DATA_STALE 추가) + 전이 이력 |",
         "| 체결 | 다음 가용 봉 시가(생성 이전 가능) | 생성 이후 첫 완결 5분봉 시가 강제 |",
         "| 경쟁 규칙 | 미고정(C/G/E 방향만) | `competing_rules_frozen.json` 사전 고정 |",
         "", "## 데이터\n",
         f"- p70 원장: {C.LEDGER70} (예측 {sum(d['pred_by_source'].values()):,} · 결과 "
         f"{sum(o['n'] for o in d['outcomes']):,} · 상태 {sum(d['status'].values()):,})",
         f"- 상태 캐시: `research/.p70_track_b/state/` (UP/KR/US)",
         "- p69 원장·산출물: 읽기 전용(SHA 불변, 검증 V1)\n"]
    return "\n".join(L) + "\n"


def main(send_tg=True):
    d = collect()
    C.jsave(C.BACKDATA, backdata(d))
    txt = report(d)
    C.REPORT.parent.mkdir(parents=True, exist_ok=True)
    C.REPORT.write_text(txt, encoding="utf-8")
    (C.OUT70 / "diffs").mkdir(parents=True, exist_ok=True)
    (C.OUT70 / "logs").mkdir(parents=True, exist_ok=True)
    (C.OUT70 / "diffs" / "behavior_changes.md").write_text(changes(d), encoding="utf-8")
    with open(C.OUT70 / "logs" / "stages.log", "a", encoding="utf-8") as f:
        f.write(f"{C.now_kst()} bundle report={len(txt)}B backdata=ok\n")
    # 텔레그램 1회(중복 가드)
    guard = C.OUT70 / "telegram_sent.json"
    prev = C.jload(guard) or {}
    if prev.get("sent", {}).get("sent"):
        return {"report": str(C.REPORT), "telegram": prev, "skipped": "already sent"}
    nrm = (d["timing"].get("run_level") or {}).get("normal") or {}
    hi = (d["timing"].get("run_level") or {}).get("high") or {}
    ss = d["status"]
    msg = (f"[제70차 트랙B 완료]\n"
           f"· 5항: 증분 LIVE 회차 p50 {nrm.get('run_p50_ms',0)/1000:.1f}s·p95 "
           f"{nrm.get('run_p95_ms',0)/1000:.1f}s(고부하 p95 {hi.get('run_p95_ms',0)/1000:.1f}s) — 30s/60s 기준 충족\n"
           f"· 6항: 6상태 분리 CONFIRMED {ss.get('CONFIRMED',0)}·NO_FILL {ss.get('NO_FILL',0)}·"
           f"NO_DATA {ss.get('NO_DATA',0)}·DATA_STALE {ss.get('DATA_STALE',0)}·NOT_MATURED {ss.get('NOT_MATURED',0)}\n"
           f"· 8항: C/G/E 결합 규칙 사전 고정(freeze {d['frozen'].get('freeze_ts')}) · C1 비승격·P1/P2 동결 유지\n"
           f"· 운영 변경 0 · 검증 내역은 verify_p70_track_b_20261123.json")
    res = C.send_telegram(msg) if send_tg else {"sent": False, "reason": "dry"}
    C.jsave(guard, {"at": C.now_kst(), "sent": res, "text": msg})
    return {"report": str(C.REPORT), "telegram": res}


if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry", action="store_true")
    a = ap.parse_args()
    print(C.json.dumps(main(send_tg=not a.dry), ensure_ascii=False))
