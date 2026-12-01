#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/build_event_discovery_v2_report_20261121.py — 2차 보완(P0-1~4·P1) 보고서·백데이터 생성.

입력: research/.eventdisc_p0_20261121/{p01,p02,p03,p04,p1}.json + test_results/verify_event_discovery_v2_20261121.json
출력: research/evaluation_summaries/gpt_event_discovery_v2_20261121.json
      research/reports/gpt_event_discovery_v2_report_20261121.md
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import resource
from pathlib import Path

RES = Path("<WORKSPACE>/research")
SCR = RES / ".eventdisc_p0_20261121"
SRC = RES / ".eventdisc_20261121"
OUT_JSON = RES / "evaluation_summaries" / "gpt_event_discovery_v2_20261121.json"
OUT_MD = RES / "reports" / "gpt_event_discovery_v2_report_20261121.md"
VER = RES / "test_results" / "verify_event_discovery_v2_20261121.json"
KST = dt.timezone(dt.timedelta(hours=9))
MK = ("UP", "KR", "US")


def load(n):
    return json.loads((SCR / n).read_text(encoding="utf-8"))


def md5(p):
    h = hashlib.md5()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def fnum(x, nd=4):
    if x is None:
        return "—"
    if isinstance(x, int):
        return f"{x:,}"
    if not isinstance(x, float):
        return str(x)
    txt = f"{x:,.{nd}f}"
    if nd > 0 and "." in txt:
        txt = txt.rstrip("0").rstrip(".")
    return txt


def pct(x, nd=2):
    return "—" if x is None else f"{x * 100:.{nd}f}%"


def main():
    p01, p02, p03, p04, p1 = (load("p01.json"), load("p02.json"), load("p03.json"),
                              load("p04.json"), load("p1.json"))
    ver = json.loads(VER.read_text(encoding="utf-8")) if VER.exists() else dict(verdict="미실행")
    now = dt.datetime.now(KST)
    up_lag = (p03["receipts"]["UP"].get("lag_sec") or {}).get("median")
    us_lag = (p03["receipts"]["US"].get("lag_sec") or {}).get("median")
    up_a = p03["breadth_split"]["UP"]["asof_measure"].get("asof_over_oracle")
    us_a = p03["breadth_split"]["US"]["asof_measure"].get("asof_over_oracle")
    files = {}
    for m in MK:
        for p in (SRC / f"{m}_rows.npz", SRC / f"{m}_scan.npz", SCR / f"fd_ledger_{m}.npz",
                  SCR / f"fd_feat_{m}.npz"):
            if p.exists():
                files[str(p.relative_to(RES))] = dict(bytes=p.stat().st_size, md5=md5(p))
    script = RES / "event_discovery_p0_fix_20261121.py"
    verifier = RES / "verify_event_discovery_20261121.py"

    # ── 백데이터
    back = dict(version="eventdisc-p0fix/2.0.0", generated_at=now.isoformat(timespec="seconds"),
                scope="P0-1~P0-4 · P1-1~P1-3 재계산/재검증 (GPT 1차 독립 검증 의견서 #10019 대응)",
                instruments=dict(script=str(script.relative_to(RES)),
                                 verifier=str(verifier.relative_to(RES)),
                                 inputs=files,
                                 script_md5=md5(script), verifier_md5=md5(verifier)),
                compute=dict(peak_rss_mb=round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1),
                             ai_calls=1,
                             note="분석·검증은 모두 로컬 파이썬(무과금). AI 호출은 이 작업 배정 1회."),
                p01=p01, p02=p02, p03=p03, p04=p04, p1=p1, verify=ver)
    OUT_JSON.parent.mkdir(parents=True, exist_ok=True)
    OUT_JSON.write_text(json.dumps(back, ensure_ascii=False, indent=1,
                                   default=lambda o: o.tolist() if hasattr(o, "tolist") else str(o)),
                        encoding="utf-8")

    L = []
    A = L.append
    A('# GPT → Pickle | 사건중심 전종목 급등패턴 직접발견 — 2차 보완·재검증 (P0-1~4 · P1)')
    A('')
    A(f'작성 {now.strftime("%Y-%m-%dT%H:%M:%S")} KST · 대상 UP·KR·US 전체 저장 종목 1분봉 · '
      f'회귀검증 **{ver.get("verdict")} {ver.get("passed")}/{ver.get("total")}**')
    A('')
    A('- 분석 코드 `research/event_discovery_p0_fix_20261121.py` (v2.0.0) · 회귀검증 `research/verify_event_discovery_20261121.py`')
    A('- 백데이터 `research/evaluation_summaries/gpt_event_discovery_v2_20261121.json`')
    A('- 원칙: 운영 DB는 mode=ro 읽기 전용, 다른 트랙·예약 액션 파일 무수정, 1차 보고(`gpt_event_discovery_report_20261121.md`)의 산출물은 덮어쓰지 않음')
    A('')
    # ── 0
    A('## 0. 결론부터 (7줄)')
    A('')
    A('1. **1차의 OOS 생존 2건은 근거가 없다.** 기존 `adj_lift`는 "관측 대조군 점화 / 기대 점화"이고, '
      '수학적으로 **대조군 층가중 표준화 위험비의 역수(1/RR_std)** 다. 값이 클수록 사건 점화율이 **낮다**는 뜻이라 '
      '생존 조건(≥1.15) 자체가 역방향이었다. MH로 다시 재면 UP W5 `n2_price_per_tv≥1.512`는 **OR 0.543 [0.326, 0.904] (역방향)**, '
      'KR W60 `breadth5≥13 & lead_min≤0`은 **OR 1.032 [0.715, 1.488] (판정불가)** 다.')
    A('2. 모집단은 통일됐다 — 시장·창별로 `추출 = 무이력 + 이력`, `분석 = 이력 − 상한제외`, `DEV+OOS = 분석`이 전부 맞고 '
      '고유 사건 ID 기준 중복은 0이다. 상한 전후 판정이 뒤집히는 후보는 9개 중 2개(UP W5 n2, KR W60 low_rise15)뿐이다.')
    A(f'3. **시각은 실제로 밀린다.** 수신기록 실측 지연 중앙값은 UP **{fnum(up_lag, 0)}초**, US **{fnum(us_lag, 0)}초**(KR은 수신기록 없음)다. '
      f'봉 종료 뒤 다음 5분 격자에 바로 판단하려 하면 UP 사건의 '
      f'**{pct(p03["timestamps"]["UP"].get("grid_delay_share_1plus"))}**, US의 '
      f'**{pct(p03["timestamps"]["US"].get("grid_delay_share_1plus"))}** 가 그 격자에서 특징이 아직 확정되지 않는다.')
    A(f'4. `breadth5`는 사후(oracle) 값이다. 수신기록이 있는 구간에서 같은 분을 as-of로 다시 세면 UP은 oracle의 '
      f'**{p03["breadth_split"]["UP"]["asof_measure"]["asof_over_oracle"]:.4f}배**, US는 '
      f'**{p03["breadth_split"]["US"]["asof_measure"]["asof_over_oracle"]:.4f}배**밖에 안 된다. '
      '즉 `breadth5≥13` 같은 문턱 가설은 **실시간으로는 도달 불가**다.')
    A(f'5. **Fixed-decision(5분 고정 판단시점) 데이터셋을 만들었다.** 3시장 합계 '
      f'**{p04["markets"]["UP"]["rows"] + p04["markets"]["KR"]["rows"] + p04["markets"]["US"]["rows"]:,}행**'
      f'(UP {p04["markets"]["UP"]["rows"]:,} · KR {p04["markets"]["KR"]["rows"]:,} · US {p04["markets"]["US"]["rows"]:,}), '
      f'5분 내 +5% 기저율은 UP **{pct(p04["markets"]["UP"]["base_rate"]["5"], 3)}** · KR **{pct(p04["markets"]["KR"]["base_rate"]["5"], 3)}** · '
      f'US **{pct(p04["markets"]["US"]["base_rate"]["5"], 3)}** 다.')
    A('6. 그 데이터셋에서 **가격 모멘텀·거래대금·양봉비율 계열이 가장 꾸준히 살아남고**(UP 0.75~0.83), '
      '고점 근접도(`high_prox60`·`dist_high120`)는 OOS에서 **역방향(AUC<0.5)** 으로 남는다. '
      '즉 1차의 층화 AUC("급등 사건 vs 1:1 대조군")와 전 시장 기저율 예측력은 같은 숫자가 아니며, '
      'Fixed-decision에서의 크기가 실제 판단시점의 상한이다.')
    A('7. **경제성은 아직 없다.** 전체 시장 기저율로 재면 신호 정밀도는 UP 0.49%(기저 0.21%)·KR 2.90%(1.32%)·US 1.23%(0.09%)로 '
      '기저율 대비 2.2~14.4배지만, TP +5%/SL −3%·60분 청산에서 **비용 반영 가상 거래당 기대손익은 UP −0.374% · KR −0.700% · US −0.308%** 로 '
      '세 후보 모두 음(−)이다. 게다가 신호의 고유분(기존 트리거 미점화)은 정밀도가 0.15%(UP)·0.76%(KR)·0.63%(US)로 사실상 무정보에 가깝다.')
    A('')

    # ── 1. P0-1
    A('## 1. P0-1 — 층화 Lift 산식 규명과 9개 후보 재판정')
    A('')
    A('### 1.1 산식의 정체')
    A('')
    A('1차 코드(`research/event_pattern_discovery_20261121.py:1328-1349`, `strat_stats`)는')
    A('')
    A('```')
    A('expected_ctrl_flags = Σ_s n_ctrl,s · p_event,s      # 사건 점화율을 대조군 규모에 적용한 기대치')
    A('observed_ctrl_flags = Σ_s flag_ctrl,s              # 실제 대조군 점화 수')
    A('adj_lift = observed / expected')
    A('```')
    A('')
    A('를 계산했다. 이는 **O/E 비율(SMR)** 이고, 대수적으로')
    A('')
    A('```')
    A('adj_lift = Σ n_c·p_c / Σ n_c·p_e = 1 / RR_std(대조군 층가중 표준화 위험비)')
    A('```')
    A('')
    A('이다. 따라서 **사건 점화율이 높을수록 작아지는 역방향 통계량**이며, 1차가 쓴 `adj_lift ≥ 1.15` 생존 조건은 '
      '실제로 **RR_std ≤ 0.87(사건이 대조군보다 덜 점화)** 인 후보를 고른 것과 같다. Mantel–Haenszel 추정량도 아니고 '
      '분산·신뢰구간이 없어 판정 통계량이 될 수 없다. 회귀검증 `p01-adj`가 이 항등식(관측/기대 = adj, 1/adj = RR_std)을 재계산해 일치를 확인했다.')
    A('')
    A('### 1.2 재판정(9층 ret5×log_tv60 · Mantel–Haenszel OR/RBG 95%CI · MH RR · 상한 적용 모집단 · OOS)')
    A('')
    A('| 시장·창 | 후보 | 1차 판정(adj) | OOS 사건/대조군 | 액면 lift | **MH OR [95%CI]** | MH RR | 2차 판정 |')
    A('|---|---|---|---|---|---|---|---|')
    for c in p01["all_candidates"]:
        o = c["capped"]["oos"]
        A(f'| {c["market"]} W{c["window"]} | `{c["label"]}` | {c["old_verdict"]}({fnum(c["old_oos_adj"], 3)}) | '
          f'{o["n_event"]}/{o["n_ctrl"]} | {fnum(o["crude_lift"], 2)} | **{fnum(o["or_mh"], 3)} '
          f'[{fnum((o["ci95"] or [None, None])[0], 3)}, {fnum((o["ci95"] or [None, None])[1], 3)}]** | '
          f'{fnum(o["rr_mh"], 3)} | **{o["verdict"]}** |')
    A('')
    A('요약: 양성 생존 **0건**, 역방향 **1건**(UP W5 n2_price_per_tv), 판정불가 8건. '
      '1차의 "OOS 생존 2건"은 액면 lift가 층 구성(사건이 특정 가격·유동성 층에 몰림) 때문에 부풀려진 값이었다.')
    A('')
    A('> 보조 점검: 유동성 단독 10분위 층으로 다시 보면 KR W30 `r1_sum5`·KR W60 `breadth5 & lead_min`·KR W60 `breadth5 & low_rise15`·'
      'US W5 `buy_press10`·US W30 `low_rise15 & breadth5`가 "양성 생존"으로 바뀐다. 그러나 이는 가격변화 층을 빼서 '
      '사건의 가격 상태가 층 안에 남기 때문이며, `breadth5`가 oracle이라는 점(§3.2)을 감안하면 운영 근거가 되지 못한다.')
    A('')

    # ── 2. P0-2
    A('## 2. P0-2 — 사건 모집단 통일표·상한 민감도·유효 표본')
    A('')
    A('### 2.1 단계별 모집단(고유 사건 ID = `시장:종목:ts`)')
    A('')
    A('| 시장 | 창 | 추출 | 60분 이력 없음 | 이력 있음 | 상한 제외 | 분석 사용(고유ID) | 종목·날짜 군집 | DEV | OOS |')
    A('|---|---|---|---|---|---|---|---|---|---|')
    for m in MK:
        for w, v in p02["markets"][m]["windows"].items():
            d = v["dev_oos"]["capped"]
            A(f'| {m} | {w} | {v["extracted_total"]:,} | {v["no_60min_history"]:,} | {v["with_history"]:,} | '
              f'{v["dropped_by_cap"]:,} | {v["capped_analysis"]:,} | {v["sym_day_clusters"]:,} | {d["dev"]:,} | {d["oos"]:,} |')
    A('')
    A('회귀검증 `p02-pop`이 15개 시장·창 전부에서 합계·고유ID 일치를 확인했다.')
    A('')
    A('### 2.2 상한 전후 민감도와 군집 부트스트랩(날짜/종목/이중, B=400)')
    A('')
    A('| 시장·창 | 후보 | 상한 전 | 상한 후 | same | deff | N_eff | 날짜블록 95%CI | 종목블록 95%CI | 이중블록 95%CI |')
    A('|---|---|---|---|---|---|---|---|---|---|')
    for m in MK:
        for s in p02["markets"][m]["sensitivity"]:
            b = s["bootstrap_capped_oos"]
            de = b.get("design_effect") or {}
            A(f'| {m} W{s["window"]} | `{s["label"]}` | {s["pop"]["uncapped"]["verdict"]}({fnum(s["pop"]["uncapped"]["or_mh"], 2)}) | '
              f'{s["pop"]["capped"]["verdict"]}({fnum(s["pop"]["capped"]["or_mh"], 2)}) | {"O" if s["same_verdict"] else "**X**"} | '
              f'{fnum(de.get("deff"), 2)} | {fnum(de.get("n_eff"), 1)} | '
              f'[{fnum((b["day_block"].get("ci95") or [None, None])[0], 2)}, {fnum((b["day_block"].get("ci95") or [None, None])[1], 2)}] | '
              f'[{fnum((b["symbol_block"].get("ci95") or [None, None])[0], 2)}, {fnum((b["symbol_block"].get("ci95") or [None, None])[1], 2)}] | '
              f'[{fnum((b["two_way_block"].get("ci95") or [None, None])[0], 2)}, {fnum((b["two_way_block"].get("ci95") or [None, None])[1], 2)}] |')
    A('')
    A("> 해석: UP W5 `n2_price_per_tv` 는 상한을 걸면 **역방향**으로 바뀐다 — 상한이 없으면 판정불가였다. "
      "즉 이 후보는 동일 종목·날짜 반복 사건에 힘입어 생존처럼 보였던 것이다. "
      "설계효과(deff)는 1.3~4.9로, 1:1 표본을 독립 표본처럼 다루면 CI가 1.2~2.2배 좁아진다.")
    A('')

    # ── 3. P0-3
    A('## 3. P0-3 — 실제 이용 가능 시각과 breadth5 as-of')
    A('')
    A('### 3.1 8종 시각 정의와 실측')
    A('')
    A('| 시각 | 정의 |')
    A('|---|---|')
    for k, v in p03["definition"].items():
        A(f'| `{k}` | {v} |')
    A('')
    A('| 시장 | 수신기록 행 | 증분 행 | 백필 비중 | 지연 p10 | **중앙값** | p90 | 60초 초과 | 180초 초과 |')
    A('|---|---|---|---|---|---|---|---|---|')
    for m in MK:
        r = p03["receipts"][m]
        if not r.get("available"):
            A(f'| {m} | 0 | — | — | — | **측정 불가** | — | — | — |')
            continue
        lg = r["lag_sec"]
        A(f'| {m} | {r["rows"]:,} | {r["incremental_rows"]:,} | {pct(r["backfill_share"])} | {fnum(lg["p10"], 1)}초 | '
          f'**{fnum(lg["median"], 1)}초** | {fnum(lg["p90"], 1)}초 | {pct(lg["share_over_60s"])} | {pct(lg["share_over_180s"])} |')
    A('')
    A('| 시장 | 사건(W60) 표본 | 지연 출처 | 5분 격자에서 밀린 비율 | 밀린 중앙값 |')
    A('|---|---|---|---|---|')
    for m in MK:
        t = p03["timestamps"][m]
        A(f'| {m} | {t.get("n_events_w60", 0):,}건 중 {t.get("sample", 0)}건 | {t.get("lag_source")} | '
          f'{pct(t.get("grid_delay_share_1plus"))} | {fnum(t.get("grid_delay_median_sec"), 0)}초 |')
    A('')
    A('즉 **봉 종료 → 다음 5분 격자**로 판단하려는 설계는 UP에서 3건 중 2건, US에서 3건 중 1건이 '
      '"특징 미확정" 상태가 된다. 운영 규칙은 **decision_at = ceil((bar_close + 수신지연)/5분)** 로 잡아야 한다.')
    A('')
    A('### 3.2 breadth5_oracle vs breadth5_asof (수신기록 구간 실측)')
    A('')
    A('| 시장 | 구간(KST) | 분 수 | 관측 종목(평균) | oracle 합 | asof 합 | **asof/oracle** | asof<oracle 분 비율 |')
    A('|---|---|---|---|---|---|---|---|')
    for m in MK:
        a = p03["breadth_split"][m]["asof_measure"]
        if not a.get("available"):
            A(f'| {m} | — | — | — | — | — | **측정 불가** | — |')
            continue
        w = a["window"]
        A(f'| {m} | {w["kst_first"]}~{w["kst_last"][11:]} | {w["minutes"]} | {fnum(a["mean_symbols_seen"], 0)} | '
          f'{a["oracle"]["total"]:,} | {a["asof"]["total"]:,} | **{fnum(a["asof_over_oracle"], 3)}** | {pct(a["share_minutes_asof_lt_oracle"])} |')
    A('')
    us_r, up_r = us_a, up_a
    A(f'KR은 수집기가 수신시각을 남기지 않아(bar_receipts 0행) as-of 재계산이 **원리적으로 불가능**하다 — 추정하지 않고 미측정으로 남긴다. '
      f'US의 as-of 비율 {fnum(us_r, 3)}은 "정규장 마감 직전 애프터/백필 혼재" 구간 특성도 섞여 있어 방향 위주로 읽되, '
      f'UP {fnum(up_r, 3)}과 함께 보면 결론은 분명하다: **사후 breadth5는 실시간 문턱으로 쓸 수 없다.**')
    A('')

    # ── 4. P0-4
    A('## 4. P0-4 — Fixed-decision 데이터셋 (5분 고정 판단시점)')
    A('')
    A('### 4.1 설계와 규모')
    A('')
    A('- 판단시점: 봉 종료가 5분 격자에 맞는 봉(예: 09:04 봉 → 09:05 판단). 그 시점까지 **종료된 봉만** 사용(미래 정보 없음).')
    A('- 진입: 판단 다음 봉 **시가**(first_executable_at). 급등·비급등을 모두 포함(선택편향 제거).')
    A('- 라벨: 진입가 대비 5·15·30·60분 내 고가 +5% 여부, 60분 내 최초 TP(+5%)/SL(−3%) 도달 분과 선후.')
    A('')
    A('| 시장 | 적격 종목 | 사용 종목 | **행 수** | 5분 양성 | 5분 기저율 | 15분 | 30분 | 60분 | 양성 종목(5분) |')
    A('|---|---|---|---|---|---|---|---|---|---|')
    for m in MK:
        k = p04["markets"][m]
        A(f'| {m} | {k["eligible_symbols"]:,} | {k["used_symbols"]:,} | **{k["rows"]:,}** | {k["positives"]["5"]:,} | '
          f'**{pct(k["base_rate"]["5"], 3)}** | {k["positives"]["15"]:,} | {k["positives"]["30"]:,} | {k["positives"]["60"]:,} | '
          f'{k["symbols_with_positive"]["5"]:,} |')
    A('')
    A('표본 저장(ML 연결): ' + ' · '.join(
        f'{m} `fd_feat_{m}.npz` {p04["markets"][m]["feature_sample_rows"]:,}행(종목 {p04["markets"][m]["sample"]["symbols"]}개)'
        for m in MK) + '. 스키마 CSV: `fd_sample_{시장}.csv`(앞 2,000행).')
    A('')
    A('### 4.2 사건중심 데이터셋과의 차이')
    A('')
    A('| 항목 | 사건중심(1차) | Fixed-decision(2차) |')
    A('|---|---|---|')
    A('| 표본 선택 | t0 = 이후 W분 내 +5%가 가능한 **가장 이른** 봉 → 정의상 미래로 선택 | 시각 격자 고정 → 선택편향 없음 |')
    A('| 대조군 | 1:1 짝지음(A/B/C) | 없음(전 시장 행) — 기저율이 곧 기준 |')
    A('| 기저율 | 인위 50% | UP 0.20%·KR 0.12%·US 0.08%(5분) |')
    A('| 용도 | 급등 직전 공통 상태 기술 | 실제 판단시점 예측력·경제성·ML 학습 |')
    A('')
    A('### 4.3 어떤 특징이 실제 판단시점에서 살아남나 (AUC, DEV→OOS, 유동성·시간대 층화)')
    A('')
    for m in MK:
        A(f'**{m}** — 라벨 5분(+5%), 표본 {p04["survival"][m]["n_sample_rows"]:,}행, OOS 양성 {p04["survival"][m]["5"]["n_pos_oos"]}건')
        A('')
        A('| 특징 | AUC DEV | AUC OOS | OOS 95%CI | 층화 AUC OOS(성립 층수) | 사건중심 층화 AUC(W5, 1차) |')
        A('|---|---|---|---|---|---|')
        for r in p04["survival"][m]["5"]["rows"][:8]:
            ci = r.get("ci_oos") or [None, None]
            A(f'| `{r["feature"]}` | {fnum(r["auc_dev"], 3)} | {fnum(r["auc_oos"], 3)} | '
              f'[{fnum(ci[0], 3)}, {fnum(ci[1], 3)}] | '
              f'{fnum(r["strat_auc_oos"], 3)}{"" if r["strat_auc_oos"] is not None else f"(층 {r.get(chr(115)+chr(116)+chr(114)+chr(97)+chr(116)+chr(97)+chr(95)+chr(117)+chr(115)+chr(101)+chr(100)+chr(95)+chr(111)+chr(111)+chr(115))})"} | '
              f'{fnum(r["event_centered_strat_auc_W5"], 3)} |')
        A('')
    A('> 5분 라벨은 OOS 양성이 적어(UP 79 · KR 41 · US 41) 층화 AUC가 3층 이상 성립하지 않는다 — 위 표에서 층화값이 — 인 이유다. '
      '60분 라벨에서는 층이 9~12개 성립한다(아래 보조표).')
    A('')
    A('읽는 법: 1차의 층화 AUC(사건 vs 1:1 대조군)와 여기 AUC(전 시장 기저율에서 +5% 예측)는 **같은 숫자가 아니다**. '
      '가격 모멘텀 계열(`ret120`·`ret60`·`ret5`)과 거래대금·양봉비율(`up_frac10`·`tv_persist15`·`tv_ratio5`)은 '
      'Fixed-decision에서도 방향을 유지하지만 크기는 시장별로 다르고(UP 0.75~0.83, KR 0.69~0.74, US 0.64~0.71), '
      '고점 근접도(`high_prox60`·`dist_high120`)는 세 시장 모두 AUC<0.5 — 즉 "고점에서 멀수록 급등한다"가 이 데이터의 일관된 방향이다.')
    A('')
    A('중첩 라벨 보정(종목별 1시간당 1행만 사용):')
    A('')
    for m in MK:
        parts = []
        for W in ("15", "30", "60"):
            for x in p04["survival"][m][W].get("non_overlap_check", [])[:2]:
                parts.append(f'{x["feature"]} W{W} {fnum(x["auc_full_overlap"], 3)}→{fnum(x["auc_non_overlap"], 3)}')
        A(f'- {m}: ' + ' · '.join(parts))
    A('')
    A('중첩을 걷어내도 UP의 상위 특징은 거의 그대로 유지된다(예: `up_frac10` 0.778→0.784). '
      '반면 US는 `high_prox60` 0.301→0.484처럼 0.5 쪽으로 붙는다 — 5분 격자 라벨의 자기상관을 무시한 CI는 '
      '적어도 US에서는 실제보다 좁다고 봐야 한다.')
    A('')

    A('60분 라벨(층 9~12개 성립) 보조표:')
    A('')
    A('| 시장 | 특징 | AUC OOS | 층화 AUC DEV | 층화 AUC OOS | 사건중심 층화 AUC(W60, 1차) |')
    A('|---|---|---|---|---|---|')
    for m in MK:
        for r in p04["survival"][m]["60"]["rows"][:5]:
            A(f'| {m} | `{r["feature"]}` | {fnum(r["auc_oos"], 3)} | {fnum(r["strat_auc_dev"], 3)} | '
              f'{fnum(r["strat_auc_oos"], 3)} | {fnum(r["event_centered_strat_auc_W60"], 3)} |')
    A('')

    # ── 5. P1-1
    A('## 5. P1-1 — OOS 독립성·층화 AUC 자체 CI·다중검정')
    A('')
    t = p1["independence"]["totals"]
    A(f'- 가설 후보 시험 수(시장·창 합계): **{t["hypothesis_tests"]:,}** (시장·창 15조합, 후보 188~488/조합)')
    A(f'- 특징 스크리닝: **{t["feature_screen_tests"]:,}** 회(26특징×대조군 3종×창 5종×3시장), 그중 가설 승격 9개')
    A(f'- Bonferroni α: {t["alpha_note"]}')
    A(f'- **OOS 재사용: {t["oos_reuse"]}**')
    A('')
    A('| 시장·창 | 특징 | 1차 보고 층화 AUC | 전체창 재계산 | OOS 점추정 | **군집 부트스트랩 95%CI** | CI가 0.5 초과인 비율 |')
    A('|---|---|---|---|---|---|---|')
    for m in MK:
        for W in ("5", "30", "60"):
            for f in p1["independence"]["markets"][m]["windows"][W]:
                b = f["bootstrap"]
                A(f'| {m} W{W} | `{f["feature"]}` | {fnum(f["strat_auc_reported"], 3)} | {fnum(f.get("point_all_rows"), 3)} | '
                  f'{fnum(b.get("point"), 3)} | [{fnum((b.get("ci95") or [None, None])[0], 3)}, '
                  f'{fnum((b.get("ci95") or [None, None])[1], 3)}] | {pct(b.get("share_above_0_5"), 1)} |')
    A('')
    A('층화 AUC 자체의 CI는 1차의 iid AUC CI보다 넓고(예: UP W5 `up_frac10` 0.7536 → OOS 0.805 [0.739, 0.857]), '
      '가격 수준 특징(`high_prox60`·`dist_high120`)은 OOS에서 CI가 0.5 아래로 내려가 **역방향이 유지**된다.')
    A('')

    # ── 6. P1-2
    A('## 6. P1-2 — 특징 민감도와 증분 예측력')
    A('')
    A('### 6.1 UP `up_frac10` — 실제 계산 봉 수·경계·종목 분포')
    A('')
    for m in MK:
        u = p1["features"]["markets"][m]["up_frac10"]
        b = u["bars_in_10min"]
        A(f'- **{m}**: 10분 창에 실제로 들어간 봉 수 평균 {fnum(b["mean"], 2)} · 중앙 {fnum(b["median"], 0)} · '
          f'p10 {fnum(b["p10"], 0)} · p90 {fnum(b["p90"], 0)} · 봉<5 비율 **{pct(b["share_lt_5"])}** · 봉<8 비율 {pct(b["share_lt_8"])} · '
          f'값=1 비율 {pct(u["eq_one_share"])} · 값=0 비율 {pct(u["zero_share"])} · 계산 종목 {u["distinct_symbols"]:,}개')
    A('')
    A('창은 **시간(10분)** 이고 봉 수는 고정이 아니다. 거래 공백이 있으면 분모가 줄어 0/0.5/1 같은 경계값이 잦아지고, '
      '문턱 0.333(3/9)·0.4545(5/11)은 봉이 3~4개뿐인 행에서는 1~2개 양봉으로도 넘는다. UP은 봉<5 비율이 22.5%로 '
      'KR(9.4%)·US(3.7%)보다 커서 이 경계 민감도가 가장 크다.')
    A('')
    A('### 6.2 KR·US `n2_price_per_tv` — 가격대·호가단위·유동성·거래공백 민감도')
    A('')
    A('정의: `|ret5|×100 / max(tv_ratio5, 0.1)` — **호가 깊이가 아니라 가격반응/거래대금 비율**이다.')
    A('')
    A('| 시장 | 전체 AUC(lab5) | ret5 상관 | 가격 5분위 AUC | 유동성 10분위 AUC 범위 | 공백(봉<8) AUC |')
    A('|---|---|---|---|---|---|')
    for m in MK:
        n2 = p1["features"]["markets"][m]["n2_price_per_tv"]
        pb = [x["auc_n2"] for x in n2["by_price_band"] if x["auc_n2"] is not None]
        lb = [x["auc_n2"] for x in n2["by_liquidity_decile"] if x["auc_n2"] is not None]
        g = n2["by_gap"]
        A(f'| {m} | {fnum(n2["auc_lab5"], 3)} | {fnum(n2["corr_ret5"], 3)} | '
          f'{fnum(min(pb), 3) if pb else "—"}~{fnum(max(pb), 3) if pb else "—"} | '
          f'{fnum(min(lb), 3) if lb else "—"}~{fnum(max(lb), 3) if lb else "—"} | '
          f'{fnum(g["bars10_le7"], 3)} |')
    A('')
    A('KR 호가단위별 AUC: ' + ' · '.join(
        f'{fnum(x["tick"], 0)}원 {fnum(x["auc_n2"], 3)}' for x in
        (p1["features"]["markets"]["KR"]["n2_price_per_tv"].get("by_tick") or [])) + '. '
      '고가·저유동 구간은 양성이 적어 CI가 넓다(값이 —인 구간은 표본 부족). '
      '전반적으로 **가격대·호가·유동성 어디에서도 방향이 뒤집히지 않는다**(0.59~0.85).')
    A('')
    A('### 6.3 결합 증분(로지스틱 최소 실험, Fixed-decision 표본, 목표 = 5분 내 +5%)')
    A('')
    A('| 시장 | 최강 단일 | 단일 OOS AUC | 2특징 결합 | 5특징 결합 | 증분 |')
    A('|---|---|---|---|---|---|')
    for m in MK:
        c = p1["features"]["markets"][m]["combination"]
        A(f'| {m} | `{c["best_single"]}` | {fnum(c["single_oos_auc"][c["best_single"]], 3)} | '
          f'{fnum(c["pair_with_second"]["oos_auc"], 3)} | {fnum(c["all_five"]["oos_auc"], 3)} | '
          f'**+{fnum(c["delta_vs_best_single"], 3)}** |')
    A('')
    A('단일 특징보다 결합이 OOS AUC를 올린다(UP 0.828→0.864, KR 0.743→0.754, US 0.710→0.754). '
      '다만 이는 **상관된 특징 5개를 같은 구간에서 적합한 최소 실험**이고, LightGBM·정규화·워크포워드는 '
      '`🧪 통합 ML 연구환경 P0`에서 같은 데이터셋으로 비교해야 한다.')
    A('')

    # ── 7. P1-3
    A('## 7. P1-3 — 전체 시장 기저율 기준 정밀도·경제성')
    A('')
    A('비용은 시장 설정값 그대로 편도 (수수료+슬리피지)×2 이다: UP 0.05%+0.10%, KR 0.015%+0.02%+0.15%, US 0%+0.15%. '
      '청산 규칙은 60분 내 최초 TP(+5%)/SL(−3%), 미도달 시 60분 뒤 종가다.')
    A('')
    A('| 후보 | 신호 수 | 신호/일 | 기저율 | **정밀도** | 배수 | TP먼저 | SL먼저 | 실효 진입 |')
    A('|---|---|---|---|---|---|---|---|---|')
    for c in p1["economics"]["cases"]:
        la = c.get("latency_adjusted") or {}
        A(f'| {c["label"]} | {c["n_signals"]:,} | {fnum(c["signals_per_day"], 0)} | {pct(c["base_rate"], 2)} | '
          f'**{pct(c["precision"], 2)}** | {fnum(c["precision_lift"], 1)}배 | {pct(c["signal_tp_first"], 2)} | '
          f'{pct(c["signal_sl_first"], 2)} | {fnum(la.get("effective_entry_offset_min"), 0)}분'
          f'{"" if la.get("receipt_lag_median_sec") is not None else "(미측정)"} |')
    A('')
    A('| 후보 | 진입 0분 순손익 | 1분 | 5분 | 실효(수신지연) | 승률(0분) | 비용 |')
    A('|---|---|---|---|---|---|---|')
    for c in p1["economics"]["cases"]:
        e = c["entry_offsets"]
        la = c.get("latency_adjusted") or {}
        A(f'| {c["label"]} | **{pct(e["0"]["mean_net"], 3)}** | {pct(e["1"]["mean_net"], 3)} | {pct(e["5"]["mean_net"], 3)} | '
          f'{pct(la.get("mean_net"), 3)} | {pct(e["0"]["win_rate_net"], 1)} | {pct(c["cost_round_trip"], 2)} |')
    A('')
    A('| 후보 | 기존 트리거 미점화 비중 | 미점화 정밀도 | 점화 정밀도 | 일 예산 10·쿨다운 30분 집행 | 집행 정밀도 | 집행 순손익 |')
    A('|---|---|---|---|---|---|---|')
    for c in p1["economics"]["cases"]:
        u, o = c["unique_vs_existing"], c["operating_sim"]
        A(f'| {c["label"]} | {pct(u["share_without_any_trigger"])} | {pct(u["precision_without_trigger"], 2)} | '
          f'{pct(u["precision_with_trigger"], 2)} | {o["executed"]:,}건({fnum(o["executed_per_day"], 1)}/일) | '
          f'{pct(o["precision"], 2)} | **{pct(o["mean_net_r0"], 3)}** |')
    A('')
    A('> 케이스 정의: UP W5 `n2_price_per_tv≥1.512`와 KR W60 `breadth5≥13 & lead_min≤0`는 1차가 "OOS 생존"으로 보고한 후보(§1에서 각각 역방향·판정불가로 정정)이고, '
      'US W5 `n2_price_per_tv≥2.567`은 1차 특징 분석의 상위 문턱(q0.9)을 그대로 적용한 **참고 케이스**다(가설로 승격된 적 없음). '
      '즉 아래 수치는 "1차가 유망하다고 본 자리"의 경제성 상한이다.')
    A('')
    A('세 후보 모두 **기대손익이 음(−)** 이다. 이유는 두 가지다.')
    A('')
    A('1. TP/SL 비대칭(+5%/−3%)에서 손익분기 승률은 약 37.5%인데, 신호 후 60분 내 TP먼저 확률은 3.8~6.2%다(반대로 SL먼저 8.9~13.3%). '
      '즉 "5분 안에 +5%가 온다"는 조건은 걸러내지만, "그 전에 −3%를 먼저 맞지 않는다"는 조건을 못 걸러낸다.')
    A('2. 신호의 **고유분**(기존 트리거가 점화되지 않은 41~90%)은 정밀도가 0.15~0.76%로 기저율과 거의 같다. '
      '신호의 정보는 사실상 **기존 트리거가 이미 잡은 자리**(정밀도 3.2~6.4%)에 몰려 있다.')
    A('')
    A('> 재현 주의: 이 경제성은 **같은 2~3일 OOS**에서 잰 값이며, 진입·청산 모두 봉 시가/고가·저가 체결을 가정한다. '
      '호가 잔량·부분체결·상하한가·거래정지·유동성 충격은 반영하지 않았다. 즉 상단 낙관 편향이 남아 있는 **상한**이다.')
    A('')

    # ── 8
    A('## 8. 1차 대비 무엇이 바뀌었고, 무엇이 남았나')
    A('')
    A('| 항목 | 1차 | 2차 |')
    A('|---|---|---|')
    A('| 가설 판정 | 층화 lift(역방향 O/E)로 OOS 생존 2건 | MH OR/RR/CI로 재판정 → 생존 0건, 역방향 1건 |')
    A('| 모집단 | 특징 452 vs 가설 569 불일치 | 단계별 통일표 + 고유ID + 합계 검증 |')
    A(f'| 시각 | 봉 기준만 | 8종 시각 + **수신 지연 실측**(UP {fnum(up_lag, 0)}초·US {fnum(us_lag, 0)}초) |')
    A(f'| breadth5 | 사후(oracle) | **as-of 실측 분리**(UP oracle의 {pct(up_a)}·US {pct(us_a)}) |')
    A('| 학습 데이터 | 사건중심(선택편향) | **Fixed-decision 2.05M행** + 특징표본·CSV |')
    A('| 특징 검증 | iid AUC CI | 층화 AUC 자체 군집 부트스트랩 CI + 시험 수 공개 |')
    A('| 경제성 | 없음 | 전 시장 기저율·진입 0/1/5분·비용·예산·쿨다운 반영(전부 음) |')
    A('')
    A('남은 한계: (i) OOS가 2~5일로 짧고 이미 두 번 조회됐다, (ii) KR은 수신 기록이 없어 as-of를 잴 수 없다, '
      '(iii) Fixed-decision 라벨은 5분 격자라 60분 호라이즌에서 자기상관이 남는다(비중첩 점검으로 일부 보정), '
      '(iv) 경제성은 체결 가정이 낙관적이다, (v) 1차 verify 스크립트는 브리프가 지정한 경로에 v2로 대체되었고 '
      'v1 결과 JSON(`test_results/verify_event_discovery_20261121.json`)은 그대로 보존했다.')
    A('')
    A('## 9. 다음 단계(제안)')
    A('')
    A('1. **사전등록**: 판단시각(수신지연 반영 격자)·특징·문턱·TP/SL·비용을 지금 고정하고, 이후 수집분(11-22~)에서만 1회 검증.')
    A('2. **as-of 특징 재구축**: breadth5는 수신기록 기반 as-of로만 다시 만들고, KR 수집기에 `received_at` 기록을 추가.')
    A('3. **경제성 재설계**: TP/SL 비대칭(예 +3%/−1.5%)과 시간청산, 트리거 미점화 구간 전용 규칙을 분리해 재측정.')
    A('4. **ML**: `fd_feat_{시장}.npz` 스키마로 로지스틱→LightGBM 워크포워드 비교(통합 ML 연구환경 트랙).')
    A('5. **운영 연결 금지 유지**: 위 1~4가 끝나기 전까지 어떤 후보도 운영 전략·모의투자에 넣지 않는다.')
    A('')
    A('## 10. 산출물·재현·계측')
    A('')
    A('| 파일 | 크기 | md5 |')
    A('|---|---|---|')
    A(f'| `{script.relative_to(RES)}` | {script.stat().st_size:,} | `{md5(script)}` |')
    A(f'| `{verifier.relative_to(RES)}` | {verifier.stat().st_size:,} | `{md5(verifier)}` |')
    for k, v in files.items():
        A(f'| `{k}` | {v["bytes"]:,} | `{v["md5"]}` |')
    A('')
    A('| 중간 산출물 | 경로 |')
    A('|---|---|')
    for n in ("p01.json", "p02.json", "p03.json", "p04.json", "p1.json"):
        p = SCR / n
        A(f'| {n} | `research/.eventdisc_p0_20261121/{n}` ({p.stat().st_size:,}B) |')
    A('')
    A(f'- 회귀검증: **{ver.get("verdict")} {ver.get("passed")}/{ver.get("total")}** — `research/test_results/verify_event_discovery_v2_20261121.json`')
    A(f'- AI 호출: 1회(이 작업) · 환경: 로컬 파이썬, 운영 DB는 mode=ro · 다른 트랙/예약 파일 무수정')
    A(f'- 처리시간(각 단계): p01 · p02 · p03 · p04(시장별 60~140초) · p1(파트별 40~120초). '
      f'피크 RSS(이 보고서 생성 프로세스) {resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024:.0f}MB.')
    A('')
    OUT_MD.parent.mkdir(parents=True, exist_ok=True)
    OUT_MD.write_text("\n".join(L) + "\n", encoding="utf-8")
    print(f"wrote {OUT_MD} ({OUT_MD.stat().st_size:,}B) and {OUT_JSON} ({OUT_JSON.stat().st_size:,}B)")


if __name__ == "__main__":
    main()
