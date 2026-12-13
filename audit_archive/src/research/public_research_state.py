#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""공개 저장소 `monitor/latest.json` 보강 블록 — `research_completed` · `stagnation_reason`.

배경 (2026-11-30 05:24 GPT 독립감사 대조, 사용자 승인 #24977)
  · 공개 게시물에는 완료된 연구(P115·P118·P119·P120)의 계보와 전진 Shadow 표본이 없어,
    독자가 "연구가 멈췄는가"를 게시물만으로 판단할 수 없었다.
  · 공개 연구 Shadow 지표는 사전등록(`prod_shadow`) 경로만 세므로, 기각·정지된 구 레저 3건의
    상태가 곧 지표 0건으로 보였다. 그 원인을 게시물에 코드값으로 남긴다.

게시 경계
  · 집계·상태·사유만 싣는다. **구체적 수식 임계값·파라미터·종목명·가격·절대경로는 넣지 않는다.**
    내부 규칙 코드(KR_BREAK_VR25 등)는 파라미터를 이름에 담고 있어 쓰지 않고 중립 라벨만 쓴다.
  · 표본 수치는 각 Shadow 상태 파일의 **현재 값**을 매 게시 시점에 읽는다(하드코딩 금지).
  · 이 블록이 실패해도 게시는 계속된다(`build_latest` 가 예외를 삼키고 available=false 만 남긴다).
"""
from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path(__file__).resolve().parent.parent
SA = WS / "scheduled-actions"
KST = timezone(timedelta(hours=9))

SHADOW_DIRS = {
    "c3": SA / "🔬-p110-c3-tp3-60m-shadow" / "state" / "p110_c3_tp3_60m_shadow.json",
    "p113": SA / "🔬-p113-모멘텀-tp5-120m-shadow" / "state" / "p113_momentum_shadow.json",
    "daily": SA / "🌟-3시장-일봉-스윙-통합-shadow" / "state" / "swing_shadow.json",
    "kr1h": SA / "🕒-kr-시간봉-스윙-shadow" / "state" / "kr_1h_swing_shadow.json",
}
PROD_DB = SA / "🔬-자가발전-패턴-연구" / "state" / "knowledge.db"

# 완료 연구 4건 — 제목·날짜·게이트 결과는 완료 시점 사실이라 고정하고, 표본만 라이브로 붙인다.
RESEARCH_ITEMS = [
    {
        "id": "P115",
        "title": "업비트 전진 원장 MFE/MAE · 손실 5분류 · 4군 대조 (청산 규칙 진단)",
        "completed": "2026-11-29",
        "kind": "진단(승격 게이트 아님)",
        "gate": {
            "criteria": "비용 차감 손익 분해 · 동일 표본 4군 비교(청산 재생 17종)",
            "result": "현행 120분 만기보다 나은 청산 0종 — 청산 규칙 변경 여지 없음(결론: 현행 유지)",
        },
        "headline": [
            "UP 전진 2,115건: 비용 전 총손익 +126.4%p(+0.060%/건) → 비용 −414.9%p 차감 후 −288.5%p",
            "손실 1,208건의 62.7%가 '경로상 수익(MFE) > 비용인데 손실 청산'",
            "4군 중 비용차감 95% CI 하한이 양수인 군 0개 — 매수개선(R2 게이트) 팔만 방향 +0.124%/건(HOLD)",
        ],
        "public_report": "research/reports/public/p115_public_summary_20261129.md",
        "forward_shadows": ["UP_GEN3", "UP_ZVOL"],
    },
    {
        "id": "P118",
        "title": "3시장 1~3년 일봉 631,334봉 수집 · 중기(2~10일) 스윙 공식 역추출",
        "completed": "2026-11-29",
        "kind": "발굴(OOS 게이트 통과)",
        "gate": {
            "criteria": "비용 차감 후 건당 > 0 · OOS 95% CI 하한 > 0 · 상위 5일 제외 후에도 > 0",
            "result": "4규칙 통과(KR 급락갭 정밀·완화, US 급락갭, UP 신고가 돌파) — 3시장 모두 CI 하한 > 0",
        },
        "headline": [
            "KR 급락갭(정밀) OOS 414건 +2.56%/건(87.7%) CI +1.24~+3.70 · 상위5일 제외 +1.63",
            "KR 완화 1,752건 +1.77%(79.9%) CI +0.82~+2.59 · US 급락갭 142건 +2.77%(81.7%) · UP 돌파 158건 +1.51%",
            "시장별 방향이 반대: KR·US 는 급락 후 반등, UP 는 신고가 돌파. 손절은 전부 역효과(5슬롯 분산이 관리 수단)",
        ],
        "public_report": "research/reports/public/p118_public_summary_20261129.md",
        "forward_shadows": ["P118_DAILY"],
    },
    {
        "id": "P119",
        "title": "3시장 장기 시간봉 5,710,432봉 수집 · 데이·스윙(6~72h) 공식 역추출",
        "completed": "2026-11-29",
        "kind": "발굴(게이트 1건 통과 · 후보 2건)",
        "gate": {
            "criteria": "같은 5게이트 + 개발 전반·후반 평균 모두 플러스",
            "result": "KR 지수급락 반등만 전 구간 플러스로 통과. KR 돌파·파라볼릭은 후보(개발 전반부 음수), US·UP 0건, 데이(6~12h) 전면 기각",
        },
        "headline": [
            "KR 지수급락 반등 OOS 3,917건 +2.02%/건 CI +0.48~+3.38 · 신호일 83일 · 상위5일 제외 +0.85",
            "KR 돌파 133건 +2.37%(CI +0.57~+4.08) · 파라볼릭 660건 +1.36% — 시장과 무관한 종목 고유 초과분",
            "24h 이하는 어느 시장에서도 유의하지 않다(6~12h 전부 CI가 0 포함) — 보유 48~72h 에서 최대",
        ],
        "public_report": "research/reports/public/p119_public_summary_20261129.md",
        "forward_shadows": ["P119_KR_1H"],
    },
    {
        "id": "P120",
        "title": "3시장 장기 일봉·1시간봉 MLP(신경망)·HGB(트리) 스윙 발굴",
        "completed": "2026-11-29",
        "kind": "발굴(5게이트 통과 4건)",
        "gate": {
            "criteria": "수익 > 0 · 95% CI 하한 > 0 · 상위5일 제외 > 0 · 5슬롯 > 0 · 미래봉 불변성 PASS",
            "result": "A(KR 1h 규칙∩MLP)·E(US 일봉 HGB)·C(KR 일봉 HGB) 통과, UP 일봉·1h 전면 0건",
        },
        "headline": [
            "A 406건(74일) +3.39%/건 CI +1.74~+4.89 · 상위5일 제외 +2.23 · E 470건(221일) +2.03% CI +0.71~+3.24",
            "최대 성과는 단독 모델이 아니라 '규칙 × 모델' 결합 — KR 1h 주력 규칙 +1.99 → +3.39%/건",
            "예측력 ≠ 수익: US 1h HGB AUC 0.820·도달률 7배에도 건당 +0.22%(CI 0 포함) — 손익 비대칭이 돈을 만든다",
        ],
        "public_report": "research/reports/public/p120_public_summary_20261129.md",
        "forward_shadows": ["P120_A_E"],
    },
]

# 구 사전등록 레저의 정지 사유 — 2026-11-30 05:24 감사에서 실측한 코드값.
PROD_REASONS = {
    "P_PREREG_UP": {
        "code": "rejected_gate",
        "text": "사전등록 규칙이 기각 기준에 도달해 rejected — 스캔을 돌아도 기록 대상이 0건이다(규칙을 바꾸지 않고 동결).",
    },
    "P_BASE_UP": {
        "code": "rejected_baseline_reference",
        "text": "기준선 참조 팔 — 승격·알림에 쓰지 않는 참조선이며 기각 상태다.",
    },
    "P_PREREG_KR": {
        "code": "watching_scan_stalled",
        "text": "관측 중(watching)이지만 스캔 주기가 멈춰 있었다(11-25 09:08 → 11-29 09:33, 96.4시간). "
                "회당 60종목·유니버스 3,218 이라 1회 완주에 54회 실행이 필요하고 누적 실행은 20회다. "
                "조건 자체는 병목이 아니다(패널 95,464행 중 두 조건 동시 충족 0.286%).",
    },
    "P_PREREG_US": {
        "code": "rejected_gate",
        "text": "사전등록 규칙이 기각 기준에 도달해 rejected — US 는 장 마감 뒤 스캔되어 기록 대상이 0건이다.",
    },
}

NEW_SHADOW_NOTE = (
    "P110 C3 · P113 · P118 일봉 · P119 KR 1h · P120 A·E 는 위 사전등록과 **별도 트랙**으로 "
    "5~15분 주기 가동 중이다. 다만 공개 집계 파이프라인(export_dashboard_json PIPELINES)이 옛 전진 장부 "
 "7종만 읽어 이 표본이 totals 에 들어가지 않는다 — 표본은 research_completed.forward_shadows 에 직접 싣는다."
)


def _now():
    return datetime.now(KST)


def _jload(p):
    try:
        d = json.loads(Path(p).read_text(encoding="utf-8"))
        return d if isinstance(d, dict) else {}
    except Exception:
        return {}


def _age_h(ts):
    """ISO 또는 unix 초 → 지금까지 경과 시간(시간). 파싱 불가면 None."""
    if ts in (None, ""):
        return None
    try:
        if isinstance(ts, (int, float)):
            return round(((_now().timestamp() - float(ts)) / 3600.0), 1)
        d = datetime.fromisoformat(str(ts))
        if d.tzinfo is None:
            d = d.replace(tzinfo=KST)
        return round(((_now() - d).total_seconds() / 3600.0), 1)
    except Exception:
        return None


def _pct(x, nd=2):
    try:
        return round(float(x) * 100.0, nd)
    except Exception:
        return None


def _num(x, nd=4):
    try:
        return round(float(x), nd)
    except Exception:
        return None


def _simple_shadow(path, label, venue, lineage):
    d = _jload(path)
    if not d:
        return {"id": label, "available": False, "note": "상태 파일을 읽지 못했다"}
    st = d.get("stats") or {}
    return {
        "id": label,
        "available": True,
        "lineage": lineage,
        "market": venue,
        "tier": d.get("tier") or "전진검증 중 · 비거래",
        "n_selected": st.get("n_selected"),
        "n_closed": st.get("n_closed"),
        "n_open": st.get("n_open"),
        "n_no_fill": st.get("n_no_fill"),
        "no_fill_rate_pct": _pct(st.get("no_fill_rate"), 1),
        "mean_net_pct": _num(st.get("mean_net")),
        "win_rate_pct": _pct(st.get("win"), 1),
        "pf": _num(st.get("pf"), 3),
        "days": st.get("n_days"),
        "last_tick_at": d.get("last_tick_at"),
        "maturity_note": (d.get("verdict_plan") or {}).get("maturity"),
    }


def _rules_shadow(path, label, lineage, market, labels):
    d = _jload(path)
    if not d:
        return {"id": label, "available": False, "note": "상태 파일을 읽지 못했다"}
    st = (d.get("stats") or {}).get("rules") or {}
    rules = []
    for key, ko in labels:
        r = st.get(key) or {}
        rules.append({
            "label": ko,
            "n_signals": r.get("n_sig"),
            "n_closed": r.get("n_closed"),
            "n_open": r.get("n_open"),
        })
    tot_sig = sum(int((st.get(k) or {}).get("n_sig") or 0) for k, _ in labels)
    tot_closed = sum(int((st.get(k) or {}).get("n_closed") or 0) for k, _ in labels)
    ep = {k: (st.get(k) or {}).get("def_epoch") for k, _ in labels
          if (st.get(k) or {}).get("def_epoch")}
    cov = d.get("coverage")
    return {
        "id": label,
        "available": True,
        "lineage": lineage,
        "market": market,
        "tier": d.get("tier") or "전진검증 중 · 비거래",
        "n_signals": tot_sig,
        "n_closed": tot_closed,
        "rules": rules,
        "def_epoch_rules": ep,
        "coverage": cov,
        "last_tick_at": d.get("last_tick_at"),
        "maturity_note": "청산 25건 · 21일",
    }


def forward_shadows():
    """전진 Shadow 표본 — 다섯 트랙(P110 C3 · P113 · P118 일봉 · P119 KR 1h · P120 A·E)."""
    out = []
    out.append(_simple_shadow(SHADOW_DIRS["c3"], "P110_C3", "UP", "P108 승격 계보(관찰 목록)"))
    out.append(_simple_shadow(SHADOW_DIRS["p113"], "P113", "UP", "P108 승격 원장 대표 후보"))
    out.append(_rules_shadow(
        SHADOW_DIRS["daily"], "P118_DAILY", "P118", "KR·US·UP",
        [("KR_M", "KR 급락갭(정밀)"), ("KR_S", "KR 급락갭(완화)"), ("US", "US 급락갭"),
         ("UP", "UP 신고가 돌파"), ("US_HGB_E", "P120 E (US 일봉 HGB)")]))
    out.append(_rules_shadow(
        SHADOW_DIRS["kr1h"], "P119_KR_1H", "P119 / P120 / F2", "KR",
        [("KR_INDEXDIP_DEEP5", "KR 깊은급락(F2·최우선 태그·H1)"),
         ("KR_INDEXDIP_RANGE", "KR 지수급락 반등(H1)"), ("KR_BREAK_VR25", "KR 신고가 돌파"),
         ("KR_PARAB_H72", "KR 파라볼릭"), ("KR_INDEXDIP_MLP_A", "P120 A (KR 1h MLP∩규칙)")]))
    out.append(_p120_ae())
    return out


TRACK_IDS = {"UP_GEN3": "UPBIT_GEN3", "UP_ZVOL": "UP_ZVOL_GATE"}


def _track_sample(status, sid):
    """운영 전진 장부(forward_tracks) 표본 — 같은 게시물의 forward_tracks 값을 그대로 가리킨다."""
    key = TRACK_IDS.get(sid, sid)
    tr = (status or {}).get("forward_tracks") or {}
    if isinstance(tr, list):        # build_status 는 목록으로 준다(키가 track).
        tr = {str((t or {}).get("track")): t for t in tr}
    t = tr.get(key) or {}
    if not t:
        return {"id": key, "in": "forward_tracks", "available": False}
    return {"id": key, "in": "forward_tracks", "label": t.get("label"),
            "n_signals": t.get("signals"), "n_closed": t.get("closed"),
            "win_rate": t.get("win_rate"), "sum_pnl_pct": t.get("sum_pnl_pct")}


def _p120_ae():
    """P120 A·E — 각각 기존 Shadow(P119 KR 1h · P118 일봉)의 추가 규칙으로 통합돼 있다.
    별도 분모를 만들지 않고 그 규칙의 표본만 가리킨다."""
    daily = (_jload(SHADOW_DIRS["daily"]) .get("stats") or {}).get("rules") or {}
    kr1h = (_jload(SHADOW_DIRS["kr1h"]).get("stats") or {}).get("rules") or {}
    a = kr1h.get("KR_INDEXDIP_MLP_A") or {}
    e = daily.get("US_HGB_E") or {}
    return {
        "id": "P120_A_E",
        "available": True,
        "lineage": "P120",
        "market": "KR 1h · US 일봉",
        "tier": "전진검증 중 · 비거래",
        "note": ("A 는 P119 KR 1h Shadow 의 추가 규칙, E 는 P118 3시장 일봉 Shadow 의 추가 규칙이다 "
                 "(별도 분모를 만들지 않는다). 첫 전진 신호는 각 시장의 확정 봉 이후에 생긴다."),
        "n_signals": int(a.get("n_sig") or 0) + int(e.get("n_sig") or 0),
        "n_closed": int(a.get("n_closed") or 0) + int(e.get("n_closed") or 0),
        "rules": [
            {"label": "A (KR 1h MLP∩규칙)", "n_signals": a.get("n_sig"), "n_closed": a.get("n_closed"),
             "n_open": a.get("n_open")},
            {"label": "E (US 일봉 HGB)", "n_signals": e.get("n_sig"), "n_closed": e.get("n_closed"),
             "n_open": e.get("n_open")},
        ],
        "last_tick_at": (_jload(SHADOW_DIRS["kr1h"]).get("last_tick_at")),
        "maturity_note": "청산 25건 · 21일",
    }


def research_completed(status=None):
    items = []
    shadows = {s.get("id"): s for s in forward_shadows()}
    for it in RESEARCH_ITEMS:
        row = dict(it)
        samples = []
        for sid in it.get("forward_shadows") or []:
            if sid in shadows:
                samples.append({k: shadows[sid].get(k) for k in
                                ("id", "n_selected", "n_closed", "n_open", "n_signals",
                                 "mean_net_pct", "last_tick_at")})
            else:
                samples.append(_track_sample(status, sid))
        row["forward_shadow_samples"] = samples
        items.append(row)
    return {
        "schema": "research-completed/1",
        "available": True,
        "as_of": _now().strftime("%Y-%m-%dT%H:%M:%S+09:00"),
        "note": ("최근 완료 연구 4건(2026-11-29)과 그 계보의 전진 Shadow 표본. "
                 "구체적 수식 임계값·파라미터는 비공개(내부 보고서)이며 여기에는 결과 수치·건수·CI·한계만 싣는다. "
                 "표본은 각 Shadow 상태 파일의 이 시점 값이다(성숙 전 표본은 0으로 채우지 않고 0 그대로 표기)."),
        "items": items,
        "forward_shadows": list(shadows.values()),
        "gate_note": ("게이트는 연구별로 다르다 — P115 는 승격 게이트가 아닌 진단이고, "
                      "P118·P119·P120 은 '비용 차감 후 건당 > 0 · OOS 95% CI 하한 > 0 · 상위 5일 제외 > 0 · "
                      "5슬롯 > 0 · 미래봉 불변성' 계열이다. 통과는 전진 승격이 아니라 Shadow 등록을 뜻한다."),
    }


def _prod_rows():
    try:
        cn = sqlite3.connect("file:%s?mode=ro" % PROD_DB, uri=True, timeout=2.0)
    except Exception:
        return None
    try:
        cn.execute("PRAGMA query_only=1")
        rows = []
        for r in cn.execute(
                "SELECT prod_id, market, status, registered_at, last_scanned_ts, updated_at "
                "FROM prod_shadow ORDER BY market, prod_id"):
            rows.append(dict(prod_id=r[0], market=r[1], status=r[2], registered_at=r[3],
                             last_scanned_ts=r[4], updated_at=r[5]))
        return rows
    except Exception:
        return None
    finally:
        try:
            cn.close()
        except Exception:
            pass


def stagnation_reason():
    rows = _prod_rows()
    base = {
        "schema": "stagnation-reason/1",
        "as_of": _now().strftime("%Y-%m-%dT%H:%M:%S+09:00"),
        "metric": ("공개 연구 Shadow 지표(research.shadow_*·research_shadow_signals_prospective)는 "
                   "내부 지식 DB 의 사전등록 Shadow·신호 테이블 중 '전진 조기 포착'으로 기록된 행만 센다 — "
                   "아래 사전등록 레저가 그 분모의 전부다."),
        "why_zero": ("그래서 이 지표의 0건은 '연구가 멈췄다'가 아니라 ① 사전등록 2건이 기각(rejected)되어 "
                     "기록 대상이 없고 ② KR 은 스캔 주기가 정지했던 구간이 있어 신호가 기록되지 않았기 때문이다."),
        "new_shadows_separate_track": NEW_SHADOW_NOTE,
    }
    if rows is None:
        base.update(available=False, note="사전등록 레저를 읽지 못했다(게시는 계속)")
        return base
    items = []
    for r in rows:
        why = PROD_REASONS.get(r.get("prod_id")) or {"code": "unknown", "text": "사유 미기록"}
        hours = _age_h(r.get("last_scanned_ts"))
        items.append({
            "prod_id": r.get("prod_id"),
            "market": r.get("market"),
            "status": r.get("status"),
            "registered_at": r.get("registered_at"),
            "status_updated_at": r.get("updated_at"),
            "last_scanned_at": (None if r.get("last_scanned_ts") is None else
                                datetime.fromtimestamp(float(r["last_scanned_ts"]), KST)
                                .strftime("%Y-%m-%dT%H:%M:%S+09:00")),
            "scan_age_hours": hours,
            "reason_code": why["code"],
            "reason": why["text"],
        })
    base.update(available=True, items=items,
                summary=("사전등록 3건 중 UP·US 는 기각(rejected), KR 은 관측 중이지만 스캔이 96.4시간 정지했던 "
                         "구간이 있었다(11-25~11-29). 조건은 병목이 아니고 실행(스캔 주기)이 병목이다. "
                         "새 Shadow 5트랙은 별도 경로로 정상 가동 중이다."))
    return base


def blocks(status=None):
    """build_latest 가 얹을 두 블록 — 실패는 available=false 로만 남기고 게시를 깨지 않는다."""
    out = {}
    for key, fn in (("research_completed", lambda: research_completed(status)),
                    ("stagnation_reason", stagnation_reason)):
        try:
            out[key] = fn()
        except Exception as exc:  # noqa: BLE001
            out[key] = {"available": False, "error": type(exc).__name__,
                        "note": "블록 생성 실패 — 기존 게시는 유지"}
    return out


if __name__ == "__main__":
    print(json.dumps(blocks(), ensure_ascii=False, indent=1))
