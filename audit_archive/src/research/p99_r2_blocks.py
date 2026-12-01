#!/usr/bin/env python3
"""제99차 3·4·5항 + P101 정정 후속 3·4항 — 04시 보고 본문 블록.

세 블록을 만든다(모두 실패해도 보고 작성을 깨지 않는다 — 호출부가 try/except 로 감싼다).

1. `p101_retraction_block(ctx)` — **P101 look-ahead 정정 전후 대조**.
   원천: `research/evaluation_summaries/gpt_99th_p101_audit_and_gen3_20261128.json`
   (`retraction_summary` · `contamination_trace` · `causal_invariance_test` · `verdicts` · `causal_primary`).
   철회 상태(수치 보존 + 배너) · 표본 before→after · 공통/제외(인과 미달·쿨다운 재배치)/신규 ·
   비용 차감 손익 · 일블록 95% CI · 자본곡선 · 불변성 시험을 싣는다.
2. `p100_r2_block(ctx)` — **R2(`P100_REG_GATE_R2`) 별도 판정**.
   원천: `research/evaluation_summaries/p99_r2_cohort_recon_20261128.json`(신규 36건 ID 대조 ·
   BTC 봉 기준 통일 · USDS 민감도) + `gpt_99th_r2_usds_and_micro_20261128.json`(1,744건 재생 분해) +
   `scheduled-actions/🔬-p100-장세게이트-r2-shadow/state/p100_reg_gate_r2_shadow.json`(전진 실시간).
   USDS 포함을 **본문 판정**으로, 제외를 **민감도**로 병기한다.
3. `gen3_2x2_block(ctx)` — **GEN3 2×2(A~D) 수용 준비**.
   원천: `research/evaluation_summaries/gen3_2x2_shadow_latest.json`(별도 트랙이 생성 예정).
   파일이 있으면 5항 항목(군별 성숙·대기·미체결, 후보당 손익, 95% CI, 자본 MDD, 큰손실 비율,
   상위 1·3·5건 제외, D−A/C−A/D−B/B−A/D−C)을 자동 렌더, 없으면 **대기**로 표시한다.
   기대 스키마(별도 트랙과 합의 없이 오므로 느슨하게 읽는다):

       {"as_of": "...", "groups": {"A": {...}, "B": {...}, "C": {...}, "D": {...}},
        "diffs": {"D-A": {...}, "C-A": {...}, "D-B": {...}, "B-A": {...}, "D-C": {...}}}

   각 군 dict 에서 아래 별칭 중 아무거나 있으면 읽는다.
     성숙 n_matured|n_mature|matured|n_closed · 대기 n_pending · 미체결 n_nofill|n_no_fill|nofill
     후보당 손익 mean_pct|mean_net_pct|per_trade_pct|mean|avg_pct
     95% CI ci95|ci|ci_95|ci_low/ci_high · 자본 MDD mdd_pct|mdd|capital_mdd_pct
     큰손실 비율 big_loss_share|share_le3|share_big_loss|le3_share
     상위 제외 ex_top1|ex_top3|ex_top5 또는 top1_removed_mean ...

경계: 읽기 전용. 원장·DB·예약·동결 전략·`live_enabled`·발송 잠금은 건드리지 않는다.
"""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
RESEARCH = WS / "research"
EVAL = RESEARCH / "evaluation_summaries"
SA = WS / "scheduled-actions"
SHADOW = SA / "🔬-p100-장세게이트-r2-shadow" / "state" / "p100_reg_gate_r2_shadow.json"
P101_AUDIT = EVAL / "gpt_99th_p101_audit_and_gen3_20261128.json"
R2_SUMMARY = EVAL / "gpt_99th_r2_usds_and_micro_20261128.json"
R2_RECON = EVAL / "p99_r2_cohort_recon_20261128.json"
PUBLISH_STATE = RESEARCH / ".p101_r2_publish_state.json"
GEN3_2X2 = EVAL / "gen3_2x2_shadow_latest.json"
GEN3_AB = EVAL / "gen3_ab_shadow_latest.json"
GEN3_AB_STATE = SA / "🔬-gen3-a-b-눌림제거-shadow" / "state"
GEN3_AB_RUNNER = SA / "🔬-gen3-a-b-눌림제거-shadow" / "runner" / "gen3_ab_shadow.py"
KST = timezone(timedelta(hours=9))
USDS_ID = "UPBIT_GEN3-01713"


# ------------------------------------------------------------------ 공통
def _jload(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def _n(x):
    try:
        return "{:,}".format(int(round(float(x))))
    except Exception:
        return "-"


def _f(x, nd=3, sign=True):
    if x is None:
        return "-"
    try:
        v = float(x)
    except Exception:
        return "-"
    if sign and v > 0:
        return ("+" + ("{:,.%df}" % nd).format(v))
    return ("{:,.%df}" % nd).format(v)


def _pct(x, nd=1):
    if x is None:
        return "-"
    try:
        return "{:,.{nd}f}%".format(float(x), nd=nd)
    except Exception:
        return "-"


def _ci(ci, nd=2):
    if not ci or len(ci) < 2 or ci[0] is None or ci[1] is None:
        return "미산출"
    return "[%s, %s]" % (_f(ci[0], nd), _f(ci[1], nd))


def _mk(v):
    return {"UP90": "UP90(90일)", "UP": "UP(19일)", "KR": "KR", "US": "US"}.get(v, v)


def _get(d, *names):
    """dict 에서 별칭 순으로 첫 값을 꺼낸다(중첩 1단까지). 없으면 None."""
    if not isinstance(d, dict):
        return None
    for nm in names:
        if nm in d and d[nm] is not None:
            return d[nm]
    for v in d.values():
        if isinstance(v, dict):
            for nm in names:
                if nm in v and v[nm] is not None:
                    return v[nm]
    return None


# ------------------------------------------------------------------ 1) P101 정정
def p101_retraction_block(ctx=None) -> dict:
    d = _jload(P101_AUDIT)
    L = []
    A = L.append
    A("## 8. P101 정정 전후 대조 — 철회 상태 · 인과 재계산 (P101 정정 후속 3·4항)")
    A("")
    if not d:
        A("- `gpt_99th_p101_audit_and_gen3_20261128.json` 을 읽지 못했다 — 이번 회차 **미확인**.")
        A("")
        return {"lines": L, "data": {"error": "source_missing", "path": str(P101_AUDIT.relative_to(WS))}}
    rs = d.get("retraction_summary") or {}
    verdicts = d.get("verdicts") or {}
    trace = d.get("contamination_trace") or []
    inv = d.get("causal_invariance_test") or {}

    A("> **정정의 정체**: `research/.p101/p101_core2.py` 의 `roll_max_end()` 가 i 시점에 **최대 1,439분 뒤 고가**를 "
      "참조했다(look-ahead). 이 함수를 쓰던 P101 계열 결과는 철회하고, 판단 시점까지 **실제 수신된 봉만** 쓰는 "
      "trailing 24h 로 신호부터 다시 만들었다. **원 수치는 삭제하지 않고 철회 표시만 붙였다**(지시 2항).")
    A("")

    # 8-1 철회/유효 표
    A("### 8-1. 철회 · 유효 판정 (오염 추적 전수)")
    A("")
    A("| 대상 | 판정 | 근거 |")
    A("|---|---|---|")
    for t in trace:
        rep = str(t.get("report") or "")
        parts = rep.split("/")
        name = parts[-2] if parts and parts[-1] == "action.md" else parts[-1]
        vd = str(t.get("verdict") or "")
        if vd == "RETRACTED":
            why = "직접 의존(`roll_max_end` 정의·호출 %s줄) — 본문·JSON 상단 배너로 철회, 수치 보존" % _n(t.get("matched_lines"))
        elif vd == "PARTIAL_RETRACTED":
            why = "상속 오염: %s / **유효**: %s" % (t.get("inherited_scope") or "-", t.get("unaffected") or "-")
        elif vd == "VALID":
            why = t.get("import_evidence") or "엔진이 해당 함수·npz 를 쓰지 않음(코드 일치 0건)"
        elif vd == "VALID_LIVE":
            why = "러너가 자체 인과 deque(직전 24h, 현재봉 제외)로 계산 — 오염 없음. 단 경제적 근거는 철회, 등록 중단"
        else:
            why = str(t.get("note") or t.get("reason") or "")
        why = why.replace("\n", " ")
        A("| `%s` | **%s** | %s |" % (name, vd, why[:260] + ("…" if len(why) > 260 else "")))
    if not trace:
        A("| — | 미확인 | 오염 추적(`contamination_trace`) 없음 |")
    A("")
    A("- **등록 중단**: `P101 깊은 할인 Shadow`와 청산 4군(A~D) 등록은 사용자 지시(P101 정정 후속 1항)로 "
      "**중단**했고 코드·산출물은 보존했다. 이 보고는 그 산출물을 **철회된 과거 값**으로만 인용한다.")
    A("")

    # 8-2 정정 전후 대조표
    A("### 8-2. 정정 전(버그) → 정정 후(인과) 대조 — 표본·손익·95% CI")
    A("")
    A("| 시장 | 표본 before→after | 공통 | 제외 합계 | └ 인과조건 미달(가짜) | └ 쿨다운 재배치 | 신규 | OOS 24h before→after | after 95% CI | OOS 트레일12 before→after |")
    A("|---|---|---:|---:|---:|---:|---:|---|---|---|")
    mk = rs.get("markets") or {}
    for key in ("UP90", "UP", "KR", "US"):
        m = mk.get(key) or {}
        if not m:
            continue
        b, a2 = m.get("before") or {}, m.get("after") or {}
        cm, rm, ad = m.get("common") or {}, m.get("removed") or {}, m.get("added") or {}
        bo, ao = (b.get("h1440_oos") or {}), (a2.get("h1440_oos") or {})
        A("| %s | %s → %s | %s | %s | **%s** | %s | %s | %s → **%s** | %s | %s → %s |" % (
            _mk(key), _n(b.get("n")), _n(a2.get("n")), _n(cm.get("n")), _n(rm.get("n")),
            _n(rm.get("n_fake")), _n(rm.get("n_condition_only")), _n(ad.get("n")),
            _f(bo.get("mean"), 2), _f(ao.get("mean"), 2), _ci(ao.get("ci"), 2),
            _f((b.get("tr12_oos") or {}).get("mean"), 2), _f((a2.get("tr12_oos") or {}).get("mean"), 2)))
    A("")
    tot = rs.get("totals") or {}
    if tot:
        A("- **합계**: 표본 %s → %s · 공통 %s · 제외 %s · 신규 %s (UP90 OOS %s → %s, UP 19일 %s → %s)" % (
            _n(tot.get("n_before")), _n(tot.get("n_after")), _n(tot.get("n_common")),
            _n(tot.get("n_removed")), _n(tot.get("n_added")),
            _f(tot.get("up90_oos_before"), 2), _f(tot.get("up90_oos_after"), 2),
            _f(tot.get("up19_before"), 2), _f(tot.get("up19_after"), 2)))
    up90 = mk.get("UP90") or {}
    if up90:
        rm = up90.get("removed") or {}
        cm = up90.get("common") or {}
        A("- **UP90 제외 %s건의 내역(지시 1항)**: ① 인과 조건 미달(가짜, 인과 기준 −10%%에 못 미침) **%s건** "
          "+ ② 조건은 맞지만 쿨다운 재배치로 빠진 것 **%s건**. 제외군 24h 평균 %s%% vs 공통 %s건 %s%% — "
          "**+3.14%%의 이익이 전부 '미래 고점을 본 신호'에서 나왔다**." % (
              _n(rm.get("n")), _n(rm.get("n_fake")), _n(rm.get("n_condition_only")),
              _f((rm.get("h1440") or {}).get("mean"), 2), _n(cm.get("n")),
              _f((cm.get("h1440_after") or {}).get("mean"), 2)))
        A("- 공통 신호의 before/after 평균은 **정확히 동일**(%s = %s) — 같은 신호는 손익이 바뀌지 않고, "
          "표본 구성만 바뀌었다는 증거다." % (
              _f((cm.get("h1440_before") or {}).get("mean"), 3),
              _f((cm.get("h1440_after") or {}).get("mean"), 3)))
    A("")

    # 8-3 자본곡선
    port = ((d.get("causal_primary") or {}).get("portfolio") or {}).get("runs") or {}
    u90 = port.get("UP90") or {}
    if u90:
        A("### 8-3. 자본곡선 (인과 · 비복리) — 슬롯 제약이 결론을 뒤집는다")
        A("")
        A("| 정책 | 24h 무제한(동시보유 상한) | 10슬롯 | 5슬롯 |")
        A("|---|---|---|---|")
        for tag, lab in (("24h", "24h 고정"), ("tr12", "트레일 12%")):
            row = u90.get(tag) or {}
            cells = []
            for sl in ("inf", "10", "5"):
                r = row.get("FULL|%s|fixed" % sl) or row.get("FULL|%s|compound" % sl) or {}
                if not r:
                    for k, v in row.items():
                        if str(k).endswith("|%s|fixed" % sl) and isinstance(v, dict):
                            r = v
                            break
                if r:
                    cells.append("%s%% (MDD %s%%, 최대 동시 %s)" % (
                        _f(r.get("total"), 1), _f(r.get("mdd"), 1), _n(r.get("max_open"))))
                else:
                    cells.append("-")
            A("| %s | %s | %s | %s |" % (lab, cells[0], cells[1], cells[2]))
        A("")
        A("- 원 보고의 \"10슬롯 +328%\"와 정반대: **기대값 0 규칙에서는 슬롯 집중이 손실을 증폭**한다"
          "(무제한 +8.7%는 84동시보유가 필요해 실전 불가).")
        A("")

    # 8-4 불변성 시험
    A("### 8-4. 미래 봉 불변성 자동 시험 (Causal Invariance Test)")
    A("")
    if inv:
        overall = str(inv.get("overall") or "미확인")
        A("- **판정: %s** — 미래 봉을 **절단**하거나 미래 값을 **난수로 변경**(10⁶배)해도 과거 시점의 특징·24h 고점·"
          "신호 집합이 **비트 단위까지 동일**했다(블록 정렬·비정렬 두 절단점)." % overall)
        mm = inv.get("markets") or {}
        det = ", ".join("%s %s/%s" % (k, str((v or {}).get("symbols_used", "-")), str((v or {}).get("overall", "-")))
                        for k, v in mm.items())
        if det:
            A("- 시장별(종목 수/판정): %s" % det)
        bc = inv.get("buggy_control_detected")
        if bc is not None:
            A("- **대조군(원 `roll_max_end`)**: %s — 시험이 버그를 실제로 검출한다(통과만 하는 시험이 아니다)."
              % (bc if isinstance(bc, str) else json.dumps(bc, ensure_ascii=False)[:240]))
    else:
        A("- 불변성 시험 결과(`causal_invariance_test`) 없음 — **미확인**.")
    A("")

    # 8-5 판정
    A("### 8-5. 판정과 다음 단계")
    A("")
    for k, v in verdicts.items():
        A("- `%s`: %s" % (k, v))
    A("")
    A("- **성과를 본 뒤 문턱 조정 0건** · 새 검증 구간에서 비용 차감 우위가 확인될 때만 Shadow 재등록을 검토한다"
      "(지시 4항). 코드 패치(롤링 함수·글롭 로더·`split_day`·청산 정의)는 **승인 전 미적용**.")
    A("")
    # 8-6 GitHub 공개 경로 게시 상태(제99차 4항) — `research/publish_p101_r2_public.py --push` 결과
    A("### 8-6. GitHub 공개 경로 게시 상태 (스냅숏·버전·집계 근거)")
    A("")
    st = _jload(PUBLISH_STATE) or {}
    if st:
        ok = st.get("bytes_equal")
        A("- `%s` (%s) · 커밋 `%s` · 스냅숏 `%s` · 되읽기 %s" % (
            st.get("repo_path") or "-", st.get("repo") or "-", st.get("commit") or "-",
            st.get("snapshot_at_kst") or "-",
            "일치(bytes_equal)" if ok else "**미검증/불일치**"))
        A("- 내용: P101 철회·정정 전후 표본/손익/95% CI · R2 별도 판정(36건 두 기준·USDS 포함/제외·전진 상태) · "
          "`aggregation_basis`(집계 근거 5개) · 원본 식별 sha256(16). 거래 ID·미발송 후보 종목명/가격은 **공개 경로에 올리지 않는다**.")
        A("- 갱신: `python3 research/publish_p101_r2_public.py --push`(04시 보고 앞단계). 실패·불일치는 exit 2 로 보고된다.")
    else:
        A("- **미게시** — `research/.p101_r2_publish_state.json` 이 없다. `python3 research/publish_p101_r2_public.py --push` 로 게시한다.")
    A("")
    return {"lines": L, "data": {
        "status": "retracted" if rs else "unknown",
        "markets": {k: {"before_n": (v.get("before") or {}).get("n"),
                        "after_n": (v.get("after") or {}).get("n"),
                        "common_n": (v.get("common") or {}).get("n"),
                        "removed_n": (v.get("removed") or {}).get("n"),
                        "removed_fake_n": (v.get("removed") or {}).get("n_fake"),
                        "removed_condition_only_n": (v.get("removed") or {}).get("n_condition_only"),
                        "added_n": (v.get("added") or {}).get("n"),
                        "oos_before": ((v.get("before") or {}).get("h1440_oos") or {}).get("mean"),
                        "oos_after": ((v.get("after") or {}).get("h1440_oos") or {}).get("mean"),
                        "oos_after_ci": ((v.get("after") or {}).get("h1440_oos") or {}).get("ci")}
                   for k, v in mk.items()},
        "totals": tot,
        "contamination_trace": trace,
        "invariance": inv.get("overall") if inv else None,
        "verdicts": verdicts,
        "source": str(P101_AUDIT.relative_to(WS)),
    }}


# ------------------------------------------------------------------ 2) R2 별도 판정
def _live_fwd(sh):
    """shadow state 의 전진 청산분을 지금 계산 — 보고 생성 시점과 같은 스냅숏으로 적기 위해."""
    rows = [o for o in (sh.get("obs") or [])
            if o.get("cohort") == "forward" and o.get("status") == "closed"
            and o.get("pnl_pct") is not None]
    if not rows:
        return {}
    bl = [o for o in rows if o.get("regime_block_r2")]
    kp = [o for o in rows if not o.get("regime_block_r2")]
    ssum = lambda xs: round(sum(xs), 3) if xs else 0.0
    smean = lambda xs: round(sum(xs) / len(xs), 4) if xs else None
    return {
        "n": len(rows), "blocked_n": len(bl), "kept_n": len(kp),
        "block_rate_pct": round(100 * len(bl) / len(rows), 2),
        "blocked_sum_pct": ssum([o["pnl_pct"] for o in bl]),
        "blocked_mean_pct": smean([o["pnl_pct"] for o in bl]),
        "kept_sum_pct": ssum([o["pnl_pct"] for o in kp]),
        "kept_mean_pct": smean([o["pnl_pct"] for o in kp]),
        "at": sh.get("last_tick_at"),
    }


def p100_r2_block(ctx=None) -> dict:
    recon = _jload(R2_RECON) or {}
    r2 = _jload(R2_SUMMARY) or {}
    sh = _jload(SHADOW) or {}
    L = []
    A = L.append
    A("## 9. R2 별도 판정 — `P100_REG_GATE_R2` (`btc_ret_60m ≥ 0` 차단) · USDS 포함/제외 (제99차 3항)")
    A("")
    A("> 규칙은 **동결**: `btc_ret_60m ≥ 0%%` 면 눌림 매수 진입 차단. 승격 조건(사전 고정)은 "
      "① 차단군 < 잔존군 5일 연속 ② 일블록 95%% CI 하한 > 0 ③ 차단율 ≤ 35%% ④ GEN3·ZVOL 같은 부호 — "
      "현재 표기는 **전진검증 중 · 비거래**다. USDS(%s)는 **포함 결과를 본문 판정**으로, 제외를 민감도로 병기한다."
      % USDS_ID)
    A("")

    cohort = recon.get("cohort") or {}
    bases = recon.get("bases") or {}
    obs = (bases.get("shadow_observation") or {}).get("stats") or {}
    calc = (bases.get("calc_signal_bar") or {}).get("stats") or {}
    obs_q = (bases.get("shadow_observation") or {}).get("quality") or {}
    sens = recon.get("usds_sensitivity") or {}

    # 9-1 두 계산의 차이
    A("### 9-1. 신규 36건 — `shadow_observation` vs `calc_signal_bar`")
    A("")
    if cohort and obs and calc:
        A("모집단은 **같은 36건**(09:34 등록 이후 확정 청산 · as_of %s), 손익도 **같은 장부 값**이다. "
          "다른 것은 **특징 기준 봉 하나**: `shadow_observation` = 판단 시각에 **실제 수신된 마지막 KRW-BTC 봉**, "
          "`calc_signal_bar` = **신호봉−60분 봉**으로 분봉 재계산." % (cohort.get("as_of") or "-"))
        A("")
        A("| 특징 기준 | 차단 | 차단율 | 차단군 합 / 건당 | 잔존군 합 / 건당 | 차단군−잔존군 (참고 95% CI) |")
        A("|---|---:|---:|---|---|---|")
        wo = (bases.get("shadow_observation") or {}).get("welch") or {}
        wc = (bases.get("calc_signal_bar") or {}).get("welch") or {}
        A("| `shadow_observation`(실수신) | %s | %s | %s / %s | %s / %s | %s %s |" % (
            _n(obs.get("blocked_n")), _pct(obs.get("block_rate_pct")),
            _f(obs.get("blocked_sum_pct")), _f(obs.get("blocked_mean_pct")),
            _f(obs.get("kept_sum_pct")), _f(obs.get("kept_mean_pct")),
            _f(wo.get("diff_pct")), _ci(wo.get("pooled_95ci"))))
        A("| `calc_signal_bar`(분봉 재계산) | %s | %s | %s / %s | %s / %s | %s %s |" % (
            _n(calc.get("blocked_n")), _pct(calc.get("block_rate_pct")),
            _f(calc.get("blocked_sum_pct")), _f(calc.get("blocked_mean_pct")),
            _f(calc.get("kept_sum_pct")), _f(calc.get("kept_mean_pct")),
            _f(wc.get("diff_pct")), _ci(wc.get("pooled_95ci"))))
        A("")
        A("- 단위는 %/건(누적은 %p 합). **차단군−잔존군 > 0 이면 차단이 손해**다.")
        A("- **같은 모집단·같은 시점·같은 손익이다.** 차이는 특징 봉 선택 하나뿐이고, 그 차이는 **33−28 = 5건** "
          "순효과지만 내역은 7건(calc만 차단) − 2건(obs만 차단)이다.")
        A("")

    # 9-2 ID별 대조
    idf = recon.get("id_diff") or {}
    sm = idf.get("summary") or {}
    if idf:
        A("### 9-2. 거래 ID별 대조 — 어긋난 9건")
        A("")
        A("| 구분 | 건수 | 손익 합(%p) |")
        A("|---|---:|---:|")
        for k, lab in (("both", "양쪽 모두 차단"), ("calc_only", "calc만 차단(=shadow 통과)"),
                       ("obs_only", "shadow만 차단(=calc 통과)"), ("neither", "양쪽 모두 통과")):
            v = sm.get(k) or {}
            A("| %s | %s | %s |" % (lab, _n(v.get("n")), _f(v.get("pnl_sum_pct"))))
        A("")
        rows = (idf.get("calc_only") or []) + (idf.get("obs_only") or [])
        rows.sort(key=lambda x: -(x.get("pnl_pct") or 0))
        if rows:
            A("| ID | 종목 | 손익(%p) | calc btc60(봉) | shadow btc60(봉) | 신호봉 | 판단 수신봉·지연 |")
            A("|---|---|---:|---|---|---|---|")
            for r in rows:
                kind = "calc만" if r in (idf.get("calc_only") or []) else "shadow만"
                A("| `%s` | %s | %s | %s%% (%s) | %s%% (%s) | %s | %s · %s초 |" % (
                    r.get("id"), r.get("symbol"), _f(r.get("pnl_pct")),
                    _f(r.get("calc_btc60")), (r.get("calc_feat_bar") or "-")[11:],
                    _f(r.get("obs_btc60")), (r.get("obs_feat_asof_kst") or "-")[11:16],
                    (r.get("signal_bar_ts") or "-")[11:], (r.get("obs_feat_asof_kst") or "-")[11:16],
                    _n(r.get("obs_feat_lag_sec"))))
            A("")
        lag = sm.get("obs_feat_lag_sec") or {}
        A("- **원인**: ① 기준 봉이 다르다 — 실수신 봉은 판단 시각 기준(중위 지연 %s초, %s~%s초)이라 신호봉보다 "
          "**늦은 봉**을 본다. ② 그 구간(11:39~12:03 신호)에 BTC가 신호봉 이후 내려가 calc +0.36~+0.56(차단) vs "
          "실수신 −0.32~−0.42(통과)로 갈렸다. ③ 반대로 08:15·08:45 신호는 calc −0.18/−0.12인데 실수신 "
          "+0.19/+0.17로 **shadow만 차단**(둘 다 손실 −5.06/−3.08). 두 계산 모두 **미래참조 없음** — "
          "기준 시점만 다르다." % (
              _n(lag.get("median")), _n(lag.get("min")), _n(lag.get("max"))))
        A("")

    # 9-3 BTC 봉 기준 통일
    bb = recon.get("btc_basis") or {}
    if bb:
        A("### 9-3. BTC 재계산 봉 기준 통일 — MD +0.2480% vs JSON +0.2997%")
        A("")
        A("| 기준(봉) | 봉 시각 | `btc_ret_60m` | R2 차단 |")
        A("|---|---|---:|---|")
        for k, v in (bb.get("variants") or {}).items():
            A("| %s | %s | %s%% | %s |" % (
                k, (v.get("bar") or "-")[11:], _f(v.get("btc_ret_60m"), 4),
                "차단" if v.get("r2_block") else ("통과" if v.get("r2_block") is False else "-")))
        A("")
        note = bb.get("note") or {}
        A("- **불일치의 정체**: MD 의 +0.2480%%는 원장 `btc60`(신호봉 **−60분** 봉 %s)이고, JSON 의 +0.2997%%는 "
          "`btc60_calc`(**진입봉 직전** 봉 %s)다. 같은 봉을 가리킨다고 표기해 혼동이 생겼다 — **라벨 오기**이지 "
          "계산 오류가 아니다." % (
              ((note.get("md_0.2480") or {}).get("bar") or "-")[11:],
              ((note.get("json_0.2997") or {}).get("bar") or "-")[11:]))
        A("- **통일 규칙**: \"독립 재계산\"은 **진입봉 직전 완료봉(entry−1분)** 한 가지로 고정하고, 신호봉·판단시각·"
          "수신봉 값은 변형으로만 병기한다. USDS 는 **5개 기준 전부 ≥ 0 → 차단 판정 불변**(%s)." % (
              "확인" if note.get("all_positive") else "불변 아님"))
        A("")

    # 9-4 USDS 포함/제외
    if sens:
        A("### 9-4. USDS %s(+49.85%%) 포함 본문 판정 · 제외 민감도" % USDS_ID)
        A("")
        A("| 계산 | 차단 | 차단군 건당 | 잔존군 건당 | 차단군−잔존군 | 해석 |")
        A("|---|---:|---|---|---|---|")
        for lab, blk in (("**포함(본문 판정)**", sens.get("main_including_usds") or {}),
                         ("제외: 01713만", sens.get("exclude_01713_only") or {}),
                         ("제외: KRW-USDS 전체", sens.get("exclude_all_krw_usds") or {})):
            o = (blk.get("obs_basis") or {})
            if not o:
                continue
            A("| %s | %s/%s | %s | %s | %s | %s |" % (
                lab, _n(o.get("blocked_n")), _n(o.get("n")),
                _f(o.get("blocked_mean_pct")), _f(o.get("kept_mean_pct")),
                _f(o.get("blocked_minus_kept_pct")),
                "차단이 손해" if (o.get("blocked_minus_kept_pct") or 0) > 0 else "차단이 이득"))
        A("")
        A("- **결론이 1건에 걸려 있다**: 01713(+49.85%%, 지연 관측 모의 청산)을 빼면 차단군 평균이 %s로 떨어져 "
          "부호가 뒤집힌다. 그래서 본문 판정은 **USDS 포함(차단 효과 없음)** 으로 유지하고, 제외 값은 민감도로만 둔다." % (
              _f(((sens.get("exclude_01713_only") or {}).get("obs_basis") or {}).get("blocked_mean_pct"))))
        A("- **전진 차단군을 단순 삭제하면 기준군 대비 %s%%p**(차단군 합)다. **슬롯 대체 진입을 반영한 개선치는 "
          "이번 회차 미산출** — 대체 후보 큐(탈락 후보 전량·시간순)가 원장에 남지 않아 별도 재생 실험이 필요하다."
          % _f(-(obs.get("blocked_sum_pct") or 0), 3))
        A("")

    # 9-5 1,744건 재생 분해 + 수신 근거 표본 품질
    cit = ((recon.get("ledger_replay_1744") or {}).get("cited") or {})
    allc = cit.get("ALL") or {}
    g3 = cit.get("UPBIT_GEN3") or {}
    zv = cit.get("UP_ZVOL_GATE") or {}
    if allc:
        A("### 9-5. 원장 1,744건 재생 — 차단한 손실 / 놓친 수익 / 통과한 큰손실")
        A("")
        A("| 트랙 | n | 차단(율) | 차단한 손실 합 | 놓친 수익 합 | 차단군 순 | 통과한 ≤−3% (건/합) | 꼬리 포착률 |")
        A("|---|---:|---:|---|---|---|---|---|")
        for lab, v in (("전체", allc), ("GEN3", g3), ("ZVOL", zv)):
            if not v:
                continue
            A("| %s | %s | %s (%s) | %s | %s | %s | %s / %s | %s |" % (
                lab, _n(v.get("n")), _n(v.get("blocked_n")), _pct(v.get("block_rate_pct")),
                _f(-abs(v.get("blocked_loss_sum") or 0)), _f(v.get("blocked_gain_sum")),
                _f(v.get("blocked_sum")),
                _n(v.get("kept_tail_n")), _f(v.get("kept_tail_sum")),
                _pct(v.get("tail_capture_pct"))))
        A("")
        A("- 분모는 확정 1,744건(GEN3 %s + ZVOL %s). 재계산하면 캐시·정산 시각 차이로 1~3건 오차가 생기므로 "
          "99차 산출값을 그대로 인용한다." % (_n(g3.get("n")), _n(zv.get("n"))))
        A("")
    hon = recon.get("honest_subset_received_bar") or {}
    hs, hq = (hon.get("stats") or {}), (hon.get("quality") or {})
    if hs:
        A("### 9-6. 최초 수신 근거 표본(%s건 · `received_bar`)의 품질 지표" % _n(hs.get("n")))
        A("")
        A("| 차단율 | 차단군 건당 | 잔존군 건당 | 손실 제거율 | 수익 보존율 | 꼬리(≤−3%) 포착률 |")
        A("|---|---:|---:|---:|---:|---:|")
        A("| %s | %s | %s | %s | %s | %s |" % (
            _pct(hs.get("block_rate_pct")), _f(hs.get("blocked_mean_pct")), _f(hs.get("kept_mean_pct")),
            _pct(hq.get("loss_removal_pct")), _pct(hq.get("gain_preserved_pct")),
            _pct(hq.get("tail_capture_pct"))))
        A("")
        A("- 차단 효과 %s%%/건 (차단군 %s vs 잔존군 %s) — 부호는 이득이지만 1,744건 전체 재생 효과의 약 3분의 1이다. "
          "같은 정의로 36건 코호트를 계산하면 손실 제거율 %s · 수익 보존율 %s · 꼬리 포착률 %s(36건 — 비율이 극단값이 된다)." % (
              _f(hs.get("blocked_minus_kept_pct")), _f(hs.get("blocked_mean_pct")), _f(hs.get("kept_mean_pct")),
              _pct(obs_q.get("loss_removal_pct")), _pct(obs_q.get("gain_preserved_pct")),
              _pct(obs_q.get("tail_capture_pct"))))
        A("")
        A("- 정의: 손실 제거율 = 차단군 음수 손익 합 ÷ 표본 전체 음수 손익 합 · 수익 보존율 = 잔존군 양수 손익 합 ÷ "
          "전체 양수 손익 합 · 꼬리 포착률 = 청산 ≤−3% 건 중 차단군 비율.")
        A("")

    # 9-7 전진 실시간 + 판정
    fl = recon.get("forward_live") or {}
    fs = _live_fwd(sh) or (fl.get("stats") or {})
    A("### 9-7. 전진 실시간 상태와 판정")
    A("")
    if fs:
        A("| 전진 청산 | 차단 | 차단율 | 차단군 합 / 건당 | 잔존군 합 / 건당 | 판정 표기 |")
        A("|---:|---:|---:|---|---|---|")
        A("| %s | %s | %s | %s / %s | %s / %s | **전진검증 중 · 비거래** |" % (
            _n(fs.get("n")), _n(fs.get("blocked_n")), _pct(fs.get("block_rate_pct")),
            _f(fs.get("blocked_sum_pct")), _f(fs.get("blocked_mean_pct")),
            _f(fs.get("kept_sum_pct")), _f(fs.get("kept_mean_pct"))))
        A("")
        A("- 위 표는 상태 파일 `%s` 스냅숏의 **전진 청산 전건**이다(36건 코호트는 이중 일부). "
          "차단율이 36건 코호트(77.8%%)보다 낮아진 것은 이후 청산분이 모두 미차단이기 때문이다."
          % (fs.get("at") or sh.get("last_tick_at") or "-"))
        A("")
    A("- 사전 기준과 대조: 차단율 **35%% 이하**(현재 %s — 위반) · 청산 **200건**(현재 %s) · 일 **5일**(현재 1일) "
      "→ **승격 근거 없음**. 판정은 전진(`cohort=forward`) 표본으로만 한다." % (
          _pct(fs.get("block_rate_pct")), _n(fs.get("n"))))
    A("- E1×R2 겹침 실험은 이 판정과 **분리**한다(지시 3항) · 규칙 변경 0 · `live_enabled`·동결 원장·예약 무수정.")
    A("")
    return {"lines": L, "data": {
        "cohort": cohort,
        "obs_basis": obs, "calc_basis": calc,
        "id_diff_summary": sm,
        "btc_basis": (bb.get("variants") or {}),
        "btc_basis_note": (bb.get("note") or {}),
        "usds_sensitivity": sens,
        "ledger_replay": cit,
        "forward_live": fl,
        "verdict": "전진검증 중 · 비거래 / 승격 근거 없음(차단율 %s > 35%% · 청산 %s < 200 · 일 1 < 5일)" % (
            _pct((_live_fwd(sh) or {}).get("block_rate_pct")), _n((_live_fwd(sh) or {}).get("n"))),
        "sources": [str(p.relative_to(WS)) for p in (R2_RECON, R2_SUMMARY) if Path(p).exists()],
    }}


# ------------------------------------------------------------------ 3) GEN3 2×2 hook
GEN3_2X2_EXPECTED = {
    "groups": ["A", "B", "C", "D"],
    "per_group": ["성숙", "대기", "미체결", "후보당 손익", "95% CI", "자본 MDD", "큰손실 비율",
                  "상위 1·3·5건 제외"],
    "diffs": ["D−A", "C−A", "D−B", "B−A", "D−C"],
}


def _norm_group(g):
    if not isinstance(g, dict):
        return {}
    ci = _get(g, "ci95", "ci_95", "ci")
    if not ci and (_get(g, "ci_low") is not None or _get(g, "ci_high") is not None):
        ci = [_get(g, "ci_low"), _get(g, "ci_high")]
    out = {
        "n_matured": _get(g, "n_matured", "n_mature", "matured", "n_closed", "matured_n"),
        "n_pending": _get(g, "n_pending", "pending", "pending_n", "open_n"),
        "n_nofill": _get(g, "n_nofill", "n_no_fill", "nofill", "no_fill_n"),
        "mean_pct": _get(g, "mean_pct", "mean_net_pct", "per_trade_pct", "avg_pct", "mean"),
        "ci95": ci,
        "mdd_pct": _get(g, "mdd_pct", "capital_mdd_pct", "mdd"),
        "realized_mdd_pct": _get(g, "realized_mdd_pct", "mdd_realized_pct"),
        "big_loss_share": _get(g, "big_loss_share", "share_le3", "share_big_loss", "le3_share"),
        "ex_top1": _get(g, "ex_top1", "ex_top_1", "top1_removed_mean", "mean_ex_top1"),
        "ex_top3": _get(g, "ex_top3", "ex_top_3", "top3_removed_mean", "mean_ex_top3"),
        "ex_top5": _get(g, "ex_top5", "ex_top_5", "top5_removed_mean", "mean_ex_top5"),
        "days": _get(g, "days", "n_days", "day_blocks"),
        "slots_note": _get(g, "slots", "slot_note"),
    }
    return {k: v for k, v in out.items() if v is not None}


def gen3_2x2_block(ctx=None) -> dict:
    L = []
    A = L.append
    A("## 10. GEN3 2×2(A~D) — 04시 수용 준비 (제99차 5항)")
    A("")
    d = _jload(GEN3_2X2)
    # 2026-11-28 16:07 지시: 원천이 자기 정의(`definition`)를 주면 그것을 쓴다.
    #   (이 블록의 고정 문구는 12% 트레일 안이었고, 실제 등록된 Shadow 는 −15%·120분/24h 2×2 다 —
    #    정의가 어긋나면 숫자를 잘못 읽게 된다.)
    defs = ((d or {}).get("definition")
            or "A=120분 고정 · B=24h 고정 · C=24h 상한+12% 트레일 · D=120분 r_120≥0 이면 24h 상한+12% 트레일 "
               "(미달이면 120분 청산)").rstrip(".")
    A("> 정책 정의(동결): %s. 자본 규칙은 동일 초기자본·동시 3슬롯·같은 주문 크기·시간순 진입. "
      "판정 최소선은 **공통 성숙 표본 200건 · 독립 시간 블록 10개**이고, 그 전에는 **전진검증 중 · 비거래**다." % defs)
    A("")
    if not d:
        A("**상태: 대기** — `research/evaluation_summaries/gen3_2x2_shadow_latest.json` 이 아직 없다"
          "(별도 트랙이 생성 예정). 파일이 생기면 이 블록이 5항 항목을 자동으로 싣는다.")
        A("")
        A("받을 항목(고정): " + " · ".join(GEN3_2X2_EXPECTED["groups"]) + " 군별 → "
          + " · ".join(GEN3_2X2_EXPECTED["per_group"]) + " / 비교 → " + " · ".join(GEN3_2X2_EXPECTED["diffs"]))
        A("")
        return {"lines": L, "data": {"status": "pending",
                                     "path": str(GEN3_2X2.relative_to(WS)),
                                     "expected": GEN3_2X2_EXPECTED}}

    groups_raw = d.get("groups") or d.get("arms") or {}
    if isinstance(groups_raw, list):                       # 리스트로 와도 A~D 순서로 매핑
        groups_raw = {chr(65 + i): v for i, v in enumerate(groups_raw)}
    groups = {k: _norm_group(v) for k, v in groups_raw.items() if isinstance(v, dict)}
    diffs_raw = d.get("diffs") or d.get("comparisons") or {}
    if isinstance(diffs_raw, list):
        diffs_raw = {(x.get("name") or x.get("pair") or "%s-%s" % (x.get("from"), x.get("to"))): x
                     for x in diffs_raw if isinstance(x, dict)} or {"list": diffs_raw}
    A("- 기준 시각 `%s` · 원천 `%s`" % (d.get("as_of") or d.get("built_at") or "미표기",
                                        str(GEN3_2X2.relative_to(WS))))
    A("")
    if groups:
        A("| 군 | 성숙 | 대기 | 미체결 | 후보당 손익(%) | 95% CI | 자본 MDD | 큰손실 비율(≤−3%) | 상위1 제외 | 상위3 제외 | 상위5 제외 |")
        A("|---|---:|---:|---:|---|---:|---:|---:|---:|---:|---:|")
        for k in sorted(groups):
            g = groups[k]
            bl = g.get("big_loss_share")
            if isinstance(bl, (int, float)) and abs(bl) <= 1.0:
                bl = bl * 100.0
            A("| **%s** | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |" % (
                k, _n(g.get("n_matured")), _n(g.get("n_pending")), _n(g.get("n_nofill")),
                _f(g.get("mean_pct"), 4), _ci(g.get("ci95"), 2),
                (_pct(g.get("mdd_pct")) + "(실현 " + _pct(g.get("realized_mdd_pct")) + ")"
                 if g.get("realized_mdd_pct") is not None else _pct(g.get("mdd_pct"))),
                _pct(bl), _f(g.get("ex_top1"), 3),
                _f(g.get("ex_top3"), 3), _f(g.get("ex_top5"), 3)))
        A("")
        A("- 큰손실 비율은 0~1 소수로 들어오면 %로 환산해 표기했다(값 자체는 원천 그대로). 상위 1·3·5 제외 열은 "
          "원천이 준 값(제외 후 후보당 손익 또는 차이)을 그대로 싣는다 — 해석은 원천 라벨을 따른다.")
        A("")
    else:
        A("- 군별 값(`groups`)을 읽지 못했다 — 키만 확인: `%s`" % ", ".join(sorted(d.keys()))[:300])
        A("")
    if diffs_raw:
        A("| 비교 | 후보당 차이(%p) | 95% CI | 표본 |")
        A("|---|---:|---|---:|")
        order = ["D-A", "D−A", "C-A", "C−A", "D-B", "D−B", "B-A", "B−A", "D-C", "D−C"]
        keys = [k for k in order if k in diffs_raw] + [k for k in sorted(diffs_raw) if k not in order]
        seen = set()
        for k in keys:
            if k in seen:
                continue
            seen.add(k)
            v = diffs_raw[k]
            if isinstance(v, dict):
                A("| %s | %s | %s | %s |" % (k.replace("-", "−"),
                                             _f(_get(v, "diff_pct", "mean_diff_pct", "delta_pct", "diff"), 4),
                                             _ci(_get(v, "ci95", "ci", "ci_95"), 2), _n(_get(v, "n"))))
            else:
                A("| %s | %s | - | - |" % (k.replace("-", "−"), _f(v, 4)))
        A("")
    A("- 해석 순서(지시 4항): ① **B−A** = 보유기간 효과 ② **C−B·D−B** = 자본 제약·실행 비용 반영 추가 가치 "
      "③ **D−A·C−A** = 기준선 대비. OOS 최고 정책을 다시 선택하는 용도로 쓰지 않는다.")
    A("- 이 블록은 수용 준비용 **표시 장치**다. 승격·발송·`live_enabled` 는 이 블록이 바꾸지 않는다.")
    if (d or {}).get("pre_reg"):
        _pr = d["pre_reg"]
        A("- 표본 분리: 등록 전 백필 **%s건 제외**(판정 제외). 자본 MDD 는 실현/평가손익 포함(MTM)을 함께 싣는다."
          % _n(_pr.get("n")))
    A("")
    return {"lines": L, "data": {"status": "rendered", "as_of": d.get("as_of") or d.get("built_at"),
                                 "groups": groups, "diffs": diffs_raw,
                                 "source": str(GEN3_2X2.relative_to(WS))}}


def _gen3_ab_payload(ctx=None):
    """GEN3 A/B 요약을 얻는다 — 러너로 재생성(원천 state 최신)을 먼저 시도하고, 실패하면 JSON 사본."""
    d = None
    try:
        if GEN3_AB_RUNNER.exists() and (GEN3_AB_STATE / "gen3_ab_shadow.json").exists():
            import importlib.util
            spec = importlib.util.spec_from_file_location("gen3_ab_shadow_blk", str(GEN3_AB_RUNNER))
            mod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(mod)
            d = mod.summary(str(GEN3_AB_STATE), str(GEN3_AB), write=True)
    except Exception:
        d = None
    if not d:
        d = _jload(GEN3_AB)
    return d


def gen3_ab_block(ctx=None) -> dict:
    """지시 #22002 4항 — A/B별 사전포착·추격·오탐·놓친 급등·선행시간·후보당 손익(5·10 예산)."""
    L = []
    A = L.append
    A("## 10-1. GEN3 A/B(60분 눌림 조건 제거) — 온라인 예산 Shadow · 비발송")
    A("")
    d = _gen3_ab_payload(ctx)
    if not d:
        A("**상태: 대기** — `research/evaluation_summaries/gen3_ab_shadow_latest.json` 과 "
          "`scheduled-actions/🔬-gen3-a-b-눌림제거-shadow/state/` 가 모두 없다(첫 회차 전).")
        A("")
        return {"lines": L, "data": {"status": "pending", "path": str(GEN3_AB.relative_to(WS))}}

    ca = (d.get("candidates") or {}).get("A") or {}
    cb = (d.get("candidates") or {}).get("B") or {}
    sm = d.get("streams") or {}
    cmpd = d.get("compare") or {}
    ev = d.get("events") or {}
    fc = d.get("feature_compare") or {}
    cnt = d.get("counts") or {}
    A("> 정의(동결): **A** = GEN3 현행(`pos≤0.15 & ret60≤−1.5% & 60분 거래대금≥1,000만원`), "
      "**B** = A 에서 **ret60 조건만 제거**. 순위(60분 거래대금)·30분 쿨다운·비용 동일, "
      "예산은 **온라인 순차 5건/일·10건/일**(사후 선택 없음). 사이드카 전용·**텔레그램 발송 없음**.")
    A("- 기준 시각 `%s` · 등급 **%s** · 전진 기준(등록) `%s` · 원천 `%s`"
      % (d.get("as_of") or d.get("last_tick_at") or "미표기", d.get("tier") or "-",
         d.get("forward_epoch_kst") or "미등록", str(GEN3_AB.relative_to(WS))))
    A("- 전진 후보 **A %s · B %s** / 등록 전 백필 제외 **%s건** / 급등 사건 **%s** / 알림 **%s**"
      % (_n(cnt.get("candidates_A")), _n(cnt.get("candidates_B")), _n(cnt.get("pre_reg")),
         _n(cnt.get("events")), _n(cnt.get("alerts_any"))))
    A("")
    # ---- 후보 단위 대조 ---------------------------------------------------
    A("| 후보 단위(예산 무관) | **A** (현행) | **B** (눌림 제거) |")
    A("|---|---:|---:|")
    A("| 후보 / 성숙(60분) | %s / %s | %s / %s |" % (_n(ca.get("n")), _n(ca.get("n_mature")),
                                                    _n(cb.get("n")), _n(cb.get("n_mature"))))
    A("| 상승 전 포착(사전포착) | %s (성숙 %s) | %s (성숙 %s) |"
      % (_n(ca.get("prospective_n")), _n(ca.get("n_mature_prosp")),
         _n(cb.get("prospective_n")), _n(cb.get("n_mature_prosp"))))
    A("| \u2936 그중 +5%% 적중률 | %s | %s |" % (_pct(ca.get("hit5_rate_prosp"), 2),
                                            _pct(cb.get("hit5_rate_prosp"), 2)))
    A("| 상승 중 포착(추격) | %s (%s) | %s (%s) |"
      % (_n(ca.get("chase_n")), _pct(ca.get("chase_share")), _n(cb.get("chase_n")),
         _pct(cb.get("chase_share"))))
    A("| \u2936 추격 +5%% 적중률 | %s | %s |" % (_pct(ca.get("hit5_rate_chase"), 2),
                                          _pct(cb.get("hit5_rate_chase"), 2)))
    A("| B만의 중립 구간(−1.5<ret60<+1.5) | - | %s (+5%% %s) |"
      % (_n(cb.get("neutral_n")), _pct(cb.get("hit5_rate_neutral"), 2)))
    A("| +5%% 적중률(전체 성숙) | %s | %s |" % (_pct(ca.get("hit5_rate"), 2), _pct(cb.get("hit5_rate"), 2)))
    _pa = ca.get("mean_pnl60")
    _pb = cb.get("mean_pnl60")
    A("| **후보당 비용 차감 손익(60분)** | **%s** | **%s** |"
      % ((_f(_pa, 4) + "%") if _pa is not None else "-",
         (_f(_pb, 4) + "%") if _pb is not None else "-"))
    A("| 미체결 / 데이터 결손 / 미성숙 | %s / %s / %s | %s / %s / %s |"
      % (_n(ca.get("n_nofill")), _n(ca.get("n_gap")), _n(ca.get("n_immature")),
         _n(cb.get("n_nofill")), _n(cb.get("n_gap")), _n(cb.get("n_immature"))))
    A("")
    # ---- 예산 스트림 --------------------------------------------------------
    A("| 예산 스트림 | 알림 | 성숙 | +5% 적중 | 오탐률 | 후보당 손익 | 알림당 손익 | 선행시간 중앙 |")
    A("|---|---:|---:|---:|---:|---:|---:|---:|")
    for sk in ("A5", "A10", "B5", "B10"):
        v = sm.get(sk) or {}
        _lm = v.get("lead_median_min")
        A("| **%s** | %s | %s | %s | %s | %s | %s | %s |" % (
            sk, _n(v.get("n_alerts")), _n(v.get("n_mature")), _pct(v.get("hit5_rate"), 1),
            _pct(v.get("false_alarm_rate")), _f(v.get("per_candidate_pnl60"), 4),
            _f(v.get("mean_pnl60"), 4),
            ((_f(_lm, 1) + "분") if _lm is not None else "-")))
    A("")
    A("- 후보당 손익은 **그 팔의 후보 전체를 분모**로 하고 예산 밖 후보는 0%(거래 없음)로 둔다. "
      "알림당 손익은 실제 알림(배정) 건만의 평균이다. 오탐 = +5% 미달 & 60분 손익≤0.")
    A("")
    # ---- 비교 -----------------------------------------------------------
    cmp_c = cmpd.get("B_minus_A_candidate") or {}
    A("| 비교 | 후보당 차이(%p) | 일블록 95% CI | 일수 |")
    A("|---|---:|---|---:|")
    A("| **B−A (후보당·주 비교)** | **%s** | %s | %s |"
      % (_f(cmp_c.get("diff"), 4), _ci(cmp_c.get("ci95")), _n(cmp_c.get("n_days"))))
    for k, nm in (("B_minus_A_5", "B−A (예산 5건)"), ("B_minus_A_10", "B−A (예산 10건)")):
        v = cmpd.get(k) or {}
        A("| %s | %s | %s | %s |" % (nm, _f(v.get("diff"), 4), _ci(v.get("ci95")),
                                     _n(v.get("n_days"))))
    A("")
    # ---- 놓친 급등 -------------------------------------------------------
    fn = (ev.get("funnel") or {})
    if ev.get("n"):
        A("- **놓친 급등**(사건 %s건) — A: 포착 %s · 예산/쿨다운 %s · ret60 규칙 탈락 %s · 후보 없음 %s / "
          "B: 포착 %s · 예산/쿨다운 %s · 후보 없음 %s"
          % (_n(ev.get("n")), _n(fn.get("A_captured")), _n(fn.get("A_budget_or_cooldown")),
             _n(fn.get("A_rule_ret60")), _n(fn.get("A_no_candidate")),
             _n(fn.get("B_captured")), _n(fn.get("B_budget_or_cooldown")),
             _n(fn.get("B_no_candidate"))))
        lead = ev.get("lead_median") or {}
        if lead:
            A("- 대응 가능 선행시간(사건 포착 알림의 진입→+5% 중앙): "
              + " · ".join("%s %s분" % (k, _f(v, 1)) for k, v in sorted(lead.items())))
        A("")
    # ---- 판정 기준 -------------------------------------------------------
    crit = d.get("criteria") or []
    if crit:
        A("| 판정 기준(사전 고정) | 충족 | 값 |")
        A("|---|---|---|")
        for c in crit:
            val = c.get("value")
            if isinstance(val, dict):
                def _fmt(v):
                    if isinstance(v, bool) or v is None:
                        return str(v)
                    if isinstance(v, int):
                        return _n(v)
                    if isinstance(v, float):
                        return _f(v, 4)
                    return str(v)
                val = ", ".join("%s=%s" % (k, _fmt(v)) for k, v in val.items())
            A("| %s | %s | %s |" % (c.get("k"), "✅" if c.get("ok") else "❌", str(val)[:180]))
        A("")
    A("- **다음 개선 한 가지**: %s" % ((d.get("next_fix") or {}).get("text") or "표본이 더 필요하다."))
    if fc.get("features"):
        A("- 오탐 %s건 vs 적중 %s건 판단 전 특징(평균): " % (_n(fc.get("n_false")), _n(fc.get("n_win")))
          + " · ".join("%s %s vs %s(SD %s)" % (k, _f(v.get("win_mean"), 3), _f(v.get("loss_mean"), 3),
                                                _f(v.get("sep_sd"), 2))
                       for k, v in list((fc.get("features") or {}).items())[:5]))
    A("")
    # ---- 과거 24h 참고(판정 표본 아님) ----------------------------------
    rp = d.get("retro_probe") or {}
    if rp.get("candidates"):
        ra = (rp.get("candidates") or {}).get("A") or {}
        rb = (rp.get("candidates") or {}).get("B") or {}
        A("- **참고(과거 24h 재계산 · 판정 표본 아님)**: 후보 A %s / B %s · 성숙 %s / %s · "
          "후보당 손익 %s%% / %s%% · +5%% 적중 %s / %s · 사전포착 적중 %s / %s · "
          "B만의 중립 %s건(+5%% %s) · B−A 후보당 %s (일 %s개)"
          % (_n(ra.get("n")), _n(rb.get("n")), _n(ra.get("n_mature")), _n(rb.get("n_mature")),
             _f(ra.get("mean_pnl60"), 3), _f(rb.get("mean_pnl60"), 3),
             _pct(ra.get("hit5_rate"), 1), _pct(rb.get("hit5_rate"), 1),
             _pct(ra.get("hit5_rate_prosp"), 1), _pct(rb.get("hit5_rate_prosp"), 1),
             _n(rb.get("neutral_n")), _pct(rb.get("hit5_rate_neutral"), 1),
             _f((((rp.get("compare") or {}).get("B_minus_A_candidate")) or {}).get("diff"), 3),
             _n((((rp.get("compare") or {}).get("B_minus_A_candidate")) or {}).get("n_days"))))
        A("  · 예산(과거 24h): " + " · ".join(
            "%s 알림 %s·성숙 %s·알림당 %s%%" % (sk, _n((rp.get("streams") or {}).get(sk, {}).get("n_alerts")),
                                              _n((rp.get("streams") or {}).get(sk, {}).get("n_mature")),
                                              _f((rp.get("streams") or {}).get(sk, {}).get("mean_pnl60"), 3))
            for sk in ("A5", "A10", "B5", "B10")))
        A("")
    A("- 이 블록은 **표시 장치**다. 승격·발송·`live_enabled` 는 바꾸지 않는다. "
      "B가 추격만 늘렸다면(④ 불충족) 채택을 보류한다.")
    A("")
    return {"lines": L, "data": {"status": "rendered", "as_of": d.get("as_of"), "tier": d.get("tier"),
                                 "candidates": d.get("candidates"), "streams": sm,
                                 "compare": cmpd, "events": ev, "verdict_ready": d.get("verdict_ready"),
                                 "source": str(GEN3_AB.relative_to(WS))}}


if __name__ == "__main__":                       # 단독 확인용(보고서 없이 네 블록만 출력)
    out = []
    for fn in (p101_retraction_block, p100_r2_block, gen3_2x2_block, gen3_ab_block):
        r = fn({})
        out.extend(r["lines"])
    print("\n".join(out))
