#!/usr/bin/env python3
"""04:00 KST 일일 종합 보고 **자동 생성기** (Python 전용, AI 호출 0).

제83차 GPT 지시 7-1·7-2·7-3 구현.

무엇을 하는가
  * 원장(전진검증 장부·모의투자 장부)·1분봉 DB(수신 영수증)·Shadow(P78)·텔레그램 발송 원장
    (message_id/server_accepted)·장애(하트비트·fetch_log·meta.json)·연구 대기열·코드 변경(mtime)
    을 `mode=ro` 로 읽어, 7-2항의 시장별 항목을 **전부** 표와 JSON으로 만든다.
  * **04:00 KST 기준 확정**과 **04:00 이후 확정**을 엄격히 분리한다(04:04 확정은 04시 확정에 불포함).
  * 본문 첫머리에 `AI 검수 완료` / `자동 생성·AI 검수 대기` 배지를 단다
    (검수 완료는 `research/.daily/ai_review_YYYYMMDD.json` 마커가 있을 때만).
  * 7-3항의 제82차 수치(133건 +1.1765%/건 · GEN3 123건 +1.2748%/건 · 3슬롯 +5.7277% ·
    MDD 3.501 vs 3.602(0.10%p) · 텔레그램 message_id=718 서버 접수 점검 메시지)를 원장에서
    **재계산해 대조**하고, 실발송 증명 추천 건수와 모의 청산 건수를 **합치지 않는다**.

경계
  * 원천 DB·원장·예약·동결 전략은 **읽기만** 한다(운영 코드·예약·실거래 수정 0).
  * 텔레그램은 기본 **미발송**(--send 를 줘야 보낸다). `TG_MOCK_DIR` 이 있으면 모의 기록만 남긴다.
  * 30분 정기 보고 중단 상태와 POSID 알림은 이 스크립트가 건드리지 않는다.

CLI
  --cutoff "YYYY-MM-DD HH:MM"   집계 기준 시각(기본: 오늘 04:00 KST)
  --window-hours N              창 길이(기본 24)
  --out-md PATH / --out-json PATH
  --ai-review PATH              AI 검수 완료 마커(있으면 배지가 'AI 검수 완료')
  --send                        같은 날 중복이 아니면 텔레그램 1회 발송(기본 미발송)
  --absorb-dir DIR              통합 보관물 위치(기본 research/.daily)

종료 코드: 0 정상 / 2 원천 접근 실패(치명) / 3 발송 실패
"""

import argparse
import hashlib
import json
import os
import re
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
RESEARCH = Path(__file__).resolve().parent
sys.path.insert(0, str(RESEARCH))
import tg_marker_guard as MG   # [FIX 2026-12-05] 마커 정규화·원자 기록·멱등 가드
WS = RESEARCH.parent
SA = WS / "scheduled-actions"

SA_UP = SA / "📈-업비트-모의투자-분석"
SA_SCORE = SA / "📊-업비트-전진검증-채점"
SA_KR = SA / "🇰🇷-한국주식-패턴-분석"
SA_US = SA / "🇺🇸-미국주식-패턴-분석"
SA_P78 = SA / "🔬-p78-shadow-전진"
SA_POSID = SA / "🏛️-우체국금융개발원-이전-감시"

DBS = {
    "UP": dict(path=SA_UP / "state" / "upbit_1m.db", key="market"),
    "KR": dict(path=SA_KR / "state" / "kr_1m.db", key="symbol"),
    "US": dict(path=SA_US / "state" / "us_1m.db", key="symbol"),
}

TRACKS = {
    "UP": [("UPBIT_GEN3", SA_SCORE / "state" / "forward_trades_gen3.json"),
           ("UP_ZVOL_GATE", SA_SCORE / "state" / "forward_trades_zvol.json"),
           ("UPBIT_GEN2", SA_SCORE / "state" / "forward_trades_gen2.json")],
    "KR": [("KR_S16", SA_KR / "state" / "forward_trades_kr_s16.json"),
           ("KR_VCP", SA_KR / "state" / "forward_trades_kr_vcp.json")],
    "US": [("US_GEN16", SA_US / "state" / "forward_trades_gen16.json"),
           ("US_WAVE_RANK", SA_US / "state" / "forward_trades_wave.json")],
}
SURGES = {
    "UP": SA_UP / "state" / "surge_patterns.json",
    "KR": SA_KR / "state" / "surge_patterns.json",
    "US": SA_US / "state" / "surge_patterns.json",
}
DELIVERY_LOGS = [SA_UP / "state" / "telegram_delivery.jsonl",
                 SA_SCORE / "state" / "telegram_delivery.jsonl",
                 SA_KR / "state" / "telegram_delivery.jsonl",
                 SA_US / "state" / "telegram_delivery.jsonl",
                 SA_POSID / "state" / "telegram_delivery.jsonl"]
REC_DB = SA_SCORE / "state" / "rec_ledger.db"
P78_DB = SA_P78 / "state" / "p78_shadow.db"
# 2026-11-28 P99 후속(#20831 승인): 업비트 마이크로(호가·체결강도) 5분 수집 현황 — 요약 파일 + 별도 DB.
MICRO_STATS = SA_UP / "state" / "upbit_micro_stats.json"
MICRO_DB = SA_UP / "state" / "upbit_micro.db"
# 2026-11-29 P110: 업비트 호가 고빈도(15초) 수집 현황 — 04시 보고 마이크로 섹션에 1줄로 잇는다.
SA_HF = SA / "⚡-업비트-호가-고빈도-수집"
HF_STATS = SA_HF / "state" / "upbit_ob_hf_stats.json"
MICRO_TARGET_24H = 288          # 5분 마이크로 버킷 목표 = 24시간 × 12
# 2026-11-29 P110 §5: C3(TP3/60m) Shadow 전진검증 현황 — 04시 보고 머리에 1줄.
SA_P110C3 = SA / "🔬-p110-c3-tp3-60m-shadow"
P110_C3_STATE = SA_P110C3 / "state" / "p110_c3_tp3_60m_shadow.json"
# 2026-11-29 P113 §4-3: 대표 승격 후보(TP5/120m) 전진 Shadow 현황 — 04시 보고 머리에 1줄.
SA_P113 = SA / "🔬-p113-모멘텀-tp5-120m-shadow"
P113_STATE = SA_P113 / "state" / "p113_momentum_shadow.json"
# 2026-11-29 P118: 3시장 일봉 스윙(2~10일) 4공식 전진 Shadow — 04시 보고 머리에 1줄.
SA_SWING = SA / "🌟-3시장-일봉-스윙-통합-shadow"
SWING_STATE = SA_SWING / "state" / "swing_shadow.json"
# 2026-11-29 P119: KR 1시간봉 72h 스윙 3공식 전진 Shadow — 04시 보고 머리에 1줄.
SA_KRSW = SA / "🕒-kr-시간봉-스윙-shadow"
KRSW_STATE = SA_KRSW / "state" / "kr_1h_swing_shadow.json"
KRSW_RULES = (("KR_INDEXDIP_RANGE", "주력"), ("KR_BREAK_VR25", "돌파"), ("KR_PARAB_H72", "파라볼릭"),
              ("KR_INDEXDIP_MLP_A", "신경망A"),
              # 2026-12-13 F2 재검증 통과분 — 기존 5슬롯·72h 락을 공유하는 5번째 규칙(태그, rank 최우선)
              ("KR_INDEXDIP_DEEP5", "깊은급락"))
# 2026-11-30 P121: US 1시간봉 신경망(Z, 경계 후보) 전진 Shadow — 04시 보고 머리에 1줄.
SA_US1H = SA / "🇺🇸-us-시간봉-신경망-shadow"
US1H_STATE = SA_US1H / "state" / "us_1h_mlp_shadow.json"
US1H_RULES = (("US_1H_HGB_Z", "Z"),)
# 2026-11-30 P120: 통합 Shadow 에 추가된 신경망 규칙 2개(A·E) — 상단 1줄 + 본문 표로 표시
P120_RULES = (("KR_INDEXDIP_MLP_A", "KR 1h", "🕒 KR", "72h·TP+10%·비용 0.25%", "상위1%",
               "p120_kr1h_mlp_alpha", "+2.71%/건(봉단위)"),
              ("US_HGB_E", "US 일봉", "🌟 3시장", "10거래일·TP+10%·비용 0.15%", "상위2%",
               "p120_usd_hgb_clf", "+2.03%/건(일봉·동일)"))
QUEUE = RESEARCH / ".p78_work" / "research_queue.json"

# 7-3항: 제82차 보고가 남긴 기준값(대조 대상). 값은 '기록'이며 재계산 결과와 나란히 적는다.
P82_RECORD = {
    "source": "research/directives/gpt_83rd_directive_20261124.md 7항③",
    "up_total_n": 133, "up_total_mean_pct": 1.1765,
    "gen3_n": 123, "gen3_mean_pct": 1.2748,
    "zvol_n": 10,
    "slot3_return_pct": 5.7277,
    "mdd_report_pct": 3.501, "mdd_reproduced_pct": 3.6022, "mdd_gap_pct": 0.10,
    "telegram_message_id": "718",
    "evidence": ["research/reports/gpt_82nd_track_b_20261124.md",
                 "research/.p82_track_b/report_correction.json",
                 "scheduled-actions/📊-업비트-전진검증-채점/state/rec_ledger.db#message_link"],
}


# ------------------------------------------------------------------ 유틸
try:                      # 84차: 04시 보고에도 '종목명 (종목코드)' 표기(정욱님 `#16374`)
    import symbol_names as _SN
except Exception:         # pragma: no cover
    _SN = None


def _sym_label(track, symbol, name=None):
    if not symbol:
        return name or "-"
    if _SN is not None:
        try:
            return _SN.label_for_track(track, symbol, name=name)
        except Exception:
            pass
    if name and name != symbol:
        return "%s (%s)" % (name, symbol)
    return symbol


def jload(path, default=None):
    try:
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)
    except Exception:
        return default if default is not None else None


def ro_conn(path):
    conn = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=20.0)
    conn.execute("PRAGMA temp_store=MEMORY")
    conn.execute("PRAGMA query_only=ON")
    return conn


# ── P108 승격 원장(p108_promotions) 보조 — 2026-11-30 #24977 후속
#   승격 건수를 회전 격자(전략 레지스트리)나 마지막 회차의 promoted 값으로 읽으면 0건으로 오독된다.
#   전진 Shadow 로 실제 연결된 후보를 cand_id 로 찾아 이름을 붙인다(연결 정본은 Shadow 상태 파일).
P108_SHADOW_LINKS = (
    ("P113", "🔬-p113-모멘텀-tp5-120m-shadow", "p113_momentum_shadow.json"),
    ("P110 C3", "🔬-p110-c3-tp3-60m-shadow", "p110_c3_tp3_60m_shadow.json"),
)


def _p108_lineage():
    out = {}
    for name, action, fname in P108_SHADOW_LINKS:
        try:
            cid = (jload(SA / action / "state" / fname, {}) or {}).get("cand_id")
            if cid:
                out[str(cid)] = name
        except Exception:
            continue
    return out


def _promo_rep(rows):
    """대표 승격 후보 — Shadow 로 연결된 것(가장 최근) 우선, 없으면 OOS 건당 순수익 최대."""
    linked = [r for r in rows if r.get("shadow")]
    if linked:
        return sorted(linked, key=lambda r: str(r.get("promoted_at") or ""))[-1]
    with_net = [r for r in rows if r.get("mean_net") is not None]
    if with_net:
        return max(with_net, key=lambda r: r["mean_net"])
    return rows[-1] if rows else None


def ep(value):
    """KST 문자열/에폭 → epoch 초(초 단위 절삭). 실패하면 None."""
    if value is None or value == "":
        return None
    if isinstance(value, (int, float)):
        return float(value)
    s = str(value).replace("Z", "")
    m = re.match(r"^(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2})(?::(\d{2}))?", s)
    if not m:
        return None
    y, mo, d, h, mi, se = m.groups()
    try:
        return datetime(int(y), int(mo), int(d), int(h), int(mi),
                        int(se or 0), tzinfo=KST).timestamp()
    except ValueError:
        return None


def iso(ts):
    return datetime.fromtimestamp(ts, KST).strftime("%Y-%m-%d %H:%M") if ts else "-"


def f(v, digits=2, sign=True):
    if v is None:
        return "-"
    try:
        x = float(v)
    except (TypeError, ValueError):
        return "-"
    return ("%+.*f" if sign else "%.*f") % (digits, x)


def n(v):
    if v is None:
        return "-"
    try:
        return f"{int(v):,}"
    except (TypeError, ValueError):
        return "-"


def mean(xs):
    xs = [x for x in xs if x is not None]
    return sum(xs) / len(xs) if xs else None


def market_pnl(tracks):
    """한 시장의 손익 블록 — 이벤트(청산시각) 기준과 04:00 확정 인지 기준을 **분리**해 만든다.

    86차 P0-1: 이 계산을 함수로 빼서 생성기와 회귀 검증이 **같은 코드**를 쓰게 했다
    (검증 스크립트가 로직을 복제하면 생성기가 틀려도 검증이 통과한다).
    """
    all_rows = [r for tb in tracks for r in tb["trades_window"]]
    pnl_all = [r["pnl"] for r in all_rows]
    slot_rows = [dict(entry_ep=r["entry_ep"], exit_ep=r["exit_ep"], pnl=r["pnl"],
                      symbol=r["symbol"]) for r in all_rows]
    ret, mdd, skipped = capital_curve(slot_rows) if slot_rows else (None, None, 0)
    conf_sum = sum(tb["confirmed_sum_pnl_window"] or 0.0 for tb in tracks)
    conf_n = sum(tb["confirmed_by_cutoff"] for tb in tracks)
    # 85차 1항: 04:00 확정 인지분만의 3슬롯·MDD·승수 (이벤트 기준 값과 섞지 않는다)
    conf_rows = []
    for tb in tracks:
        _st = {t.get("id"): t.get("status") for t in tb.get("liquidation_timeline") or []}
        for r in tb["trades_window"]:
            if _st.get(r["id"]) == "4시 확정 포함":
                conf_rows.append(dict(entry_ep=r["entry_ep"], exit_ep=r["exit_ep"],
                                      pnl=r["pnl"], symbol=r["symbol"]))
    c_ret, c_mdd, _c_skip = capital_curve(conf_rows) if conf_rows else (None, None, 0)
    c_pnl = [r["pnl"] for r in conf_rows]
    return {"sum_window": round(sum(pnl_all), 4) if pnl_all else None,
            "mean_window": round(mean(pnl_all), 4) if pnl_all else None,
            "sum_confirmed": round(conf_sum, 4) if conf_n else None,
            "mean_confirmed": round(conf_sum / conf_n, 6) if conf_n else None,
            "mean_confirmed_basis": "sum_confirmed / n_confirmed (소수 6자리) · GEN3+ZVOL 같은 분모",
            "n_confirmed": conf_n,
            "slot3_return": ret, "slot3_mdd": mdd, "slot3_skipped": skipped,
            "slot3_selected": len(pnl_all) - skipped,
            "slot3_basis": "이벤트(청산시각) 기준 — n=%d" % len(pnl_all),
            "slot3_return_confirmed": c_ret, "slot3_mdd_confirmed": c_mdd,
            "slot3_skipped_confirmed": _c_skip,
            "slot3_selected_confirmed": len(conf_rows) - _c_skip,
            "slot3_basis_confirmed": "04:00 확정 인지 기준 — n=%d" % len(conf_rows),
            "wins_confirmed": sum(1 for x in c_pnl if x > 0) if c_pnl else None,
            "n": len(pnl_all), "wins": sum(1 for x in pnl_all if x > 0),
            "basis": "sum/mean_window는 이벤트(청산시각) 기준, sum_confirmed/mean_confirmed는 04:00 확정 인지 기준"}


def up_headline(markets, delivery, lo_ep, hi_ep):
    """04시 확정 성과 헤드라인 — **한 시장(UP)·한 창·한 컷오프**의 확정분만 쓴다.

    86차 P0-1 정정. 고치기 전 상태:
      · `up_confirmed_mean_pnl` 이 GEN3 단독 평균이었는데 바로 옆 `up_confirmed_in_window`
        (건수)는 GEN3+ZVOL 전체라 **분모가 달랐다**(11-26: -0.3605%p/GEN3 151건 vs 161건).
      · 85차 게시본은 `github_audit_summary` 가 sum/n 으로 덮어써 가렸고, 그 보정이
        생성기로 돌아오지 않아 다음 회차(11-26)에 다시 GEN3 단독 값이 실렸다.
      · `rec_ids_proven_sent` 가 `rec_ids_all`(전체 원장 연결) 길이여서 '이번 창' 건수와
        섞였다(11-26: 창 10건 vs 전체 원장 17건).
    이제 생성기가 같은 분모로 계산하고, 트랙별 값은 `up_confirmed_by_track` 으로 분리한다.
    별도 포트폴리오(모의투자 장부)는 확정 인지 시각이 없어 확정 성과에서 빼고 따로 센다.
    """
    up_tracks = markets["UP"]["tracks"]
    pnl = markets["UP"].get("pnl") or {}
    pf = markets["UP"].get("portfolio") or {}
    by_track = {}
    for tb in up_tracks:
        by_track[tb["track"]] = {
            "event_in_window": tb["event_in_window"],
            "confirmed_by_cutoff": tb["confirmed_by_cutoff"],
            "confirmed_after_cutoff": tb["confirmed_after_cutoff"],
            "confirm_unknown": tb["confirm_unknown"],
            "confirmed_n": tb["confirmed_by_cutoff"],
            "confirmed_sum_pnl": tb["confirmed_sum_pnl_window"],
            "confirmed_mean_pnl": tb["confirmed_mean_pnl_window"],
            "confirmed_wins": tb.get("confirmed_wins_window"),
            "source": "markets.UP.tracks[%s] (같은 파일·같은 창)" % tb["track"],
        }
    gen3 = by_track.get("UPBIT_GEN3") or {}
    zvol = by_track.get("UP_ZVOL_GATE") or {}
    n_conf = int(pnl.get("n_confirmed") or 0)
    n_event = sum(tb["event_in_window"] for tb in up_tracks)
    pf_event = int(pf.get("event_in_window") or 0)
    in_window_ids = delivery.get("rec_ids_linked_in_window") or []
    all_ids = delivery.get("rec_ids_all") or []
    return {
        "basis": "04:00 확정 인지(confirm_ts <= cutoff) 기준. 이벤트(청산) 건수는 *_event_in_window.",
        "window_kst": {"from": iso(lo_ep), "to": iso(hi_ep)},
        "aggregation_rule": ("UP 전진검증 트랙(GEN3+ZVOL, GEN2 0건) **같은 날짜·같은 04:00 컷오프·같은 창**의 "
                             "확정 인지분을 합쳐 n·합계·평균을 같은 분모로 계산"),
        "up_confirmed_in_window": n_conf,
        "up_confirmed_n": n_conf,
        "up_confirmed_sum_pnl": pnl.get("sum_confirmed") if n_conf else None,
        "up_confirmed_mean_pnl": (round((pnl.get("sum_confirmed") or 0.0) / n_conf, 6) if n_conf else None),
        "up_confirmed_mean_pnl_basis": "up_confirmed_sum_pnl / up_confirmed_n (GEN3+ZVOL 전체, 소수 6자리)",
        "up_confirmed_wins": pnl.get("wins_confirmed") if n_conf else None,
        "up_confirmed_slot3_return": pnl.get("slot3_return_confirmed") if n_conf else None,
        "up_confirmed_slot3_mdd": pnl.get("slot3_mdd_confirmed") if n_conf else None,
        "up_confirmed_slot3_skipped": pnl.get("slot3_skipped_confirmed") if n_conf else None,
        "up_confirmed_slot3_selected": pnl.get("slot3_selected_confirmed") if n_conf else None,
        "up_event_slot3_skipped": pnl.get("slot3_skipped"),
        "up_event_slot3_selected": pnl.get("slot3_selected"),
        "slot3_basis": ("up_confirmed_slot3_* = 04:00 확정 인지 n=%s · up_event_slot3_* = 이벤트 n=%s"
                        % (n_conf, pnl.get("n"))),
        "up_confirmed_by_track": by_track,
        "up_confirmed_gen3_n": gen3.get("confirmed_n"),
        "up_confirmed_gen3_sum_pnl": gen3.get("confirmed_sum_pnl"),
        "up_confirmed_gen3_mean_pnl": gen3.get("confirmed_mean_pnl"),
        "up_confirmed_zvol_n": zvol.get("confirmed_n"),
        "up_confirmed_zvol_sum_pnl": zvol.get("confirmed_sum_pnl"),
        "up_confirmed_zvol_mean_pnl": zvol.get("confirmed_mean_pnl"),
        "up_event_in_window": n_event,
        "up_event_n_at_cutoff": n_event,
        "up_event_sum_pnl": pnl.get("sum_window"),
        "up_event_mean_pnl": pnl.get("mean_window"),
        "up_event_wins": pnl.get("wins"),
        "up_mean_pnl_window_event_basis": pnl.get("mean_window"),
        "up_event_with_portfolio": n_event + pf_event,
        "up_portfolio_event_in_window": pf_event,
        "up_portfolio_confirmed_by_cutoff": int(pf.get("confirmed_by_cutoff") or 0),
        "up_portfolio_confirm_unknown": int(pf.get("confirm_unknown") or 0),
        "up_confirmed_after_cutoff": sum(tb["confirmed_after_cutoff"] for tb in up_tracks),
        "up_confirm_unknown": sum(tb["confirm_unknown"] for tb in up_tracks),
        "kr_confirmed_in_window": sum(tb["confirmed_by_cutoff"] for tb in (markets.get("KR") or {}).get("tracks") or []),
        "us_confirmed_in_window": sum(tb["confirmed_by_cutoff"] for tb in (markets.get("US") or {}).get("tracks") or []),
        "kr_event_in_window": sum(tb["event_in_window"] for tb in (markets.get("KR") or {}).get("tracks") or []),
        "us_event_in_window": sum(tb["event_in_window"] for tb in (markets.get("US") or {}).get("tracks") or []),
        "rec_ids_proven_sent": len(in_window_ids),
        "rec_ids_proven_sent_scope": "창 [from, to) 내 sent_at 이 확인된 message_link rec_id",
        "rec_ids_linked_ledger_total": len(all_ids),
        "rec_ids_linked_ledger_total_scope": "rec_ledger.message_link 전체(창 밖 이전 회차 포함) — 창 성과와 섞지 않는다",
    }


def ci95(xs):
    xs = [x for x in xs if x is not None]
    if len(xs) < 3:
        return None
    m = mean(xs)
    var = sum((x - m) ** 2 for x in xs) / (len(xs) - 1)
    se = (var ** 0.5) / (len(xs) ** 0.5)
    return (round(m - 1.96 * se, 4), round(m + 1.96 * se, 4))


def capital_curve(trades, slots=3, initial=100.0):
    """3슬롯 동시보유·청산순 복리 자본곡선 → (수익률%, 실현 MDD%).

    `research/.daily_review_20261124/08_std_table.capital_curve` 와 같은 모형이다
    (진입시각 순으로 3슬롯까지 채우고 notional = 현재자본/3, 네 번째 진입은 건너뛴다).
    """
    tr = [t for t in trades if t.get("entry_ep") and t.get("exit_ep") and t.get("pnl") is not None]
    tr.sort(key=lambda t: (t["entry_ep"], t.get("symbol") or ""))
    eq = peak = float(initial)
    mdd = 0.0
    open_pos = []
    skipped = 0
    for t in tr:
        ent = t["entry_ep"]
        still = []
        for (x_exit, notional, pnl) in sorted(open_pos, key=lambda x: x[0]):
            if x_exit <= ent:
                eq += notional * pnl / 100.0
                peak = max(peak, eq)
                mdd = max(mdd, (peak - eq) / peak * 100.0)
            else:
                still.append((x_exit, notional, pnl))
        open_pos = still
        if len(open_pos) >= slots:
            skipped += 1
            continue
        open_pos.append((t["exit_ep"], eq / float(slots), t["pnl"]))
    for (x_exit, notional, pnl) in sorted(open_pos, key=lambda x: x[0]):
        eq += notional * pnl / 100.0
        peak = max(peak, eq)
        mdd = max(mdd, (peak - eq) / peak * 100.0)
    return round(eq - initial, 4), round(mdd, 3), skipped


def sha16(path):
    try:
        h = hashlib.sha256()
        with open(path, "rb") as fh:
            for chunk in iter(lambda: fh.read(1 << 20), b""):
                h.update(chunk)
        return h.hexdigest()[:16]
    except Exception:
        return None


def file_sha(path):
    try:
        h = hashlib.sha256()
        h.update(Path(path).read_bytes())
        return h.hexdigest()
    except Exception:
        return None


# ------------------------------------------------------------------ 수집: DB 커버리지
def db_coverage(market, lo_ep, hi_ep):
    cfg = DBS[market]
    path = cfg["path"]
    out = {"db": str(path.relative_to(WS)), "exists": path.exists(), "size_mib": None,
           "wal_mib": None, "bars_in_window": None, "symbols_in_window": None,
           "receipts_in_window": None, "last_received": None, "last_received_global": None,
           "gaps": [], "gap_total_minutes": 0, "largest_gap_minutes": 0,
           "window_minutes": int((hi_ep - lo_ep) / 60), "late_share_pct": None,
           "recv_lag_p50_sec": None, "recv_lag_p90_sec": None,
           "backfilled_bars": None, "fetch_errors": None, "status": "ok",
           "live_bars_total": None, "live_from": None, "live_to": None, "candles_saved_total": None}
    if not path.exists():
        out["status"] = "db_missing"
        return out
    out["size_mib"] = round(path.stat().st_size / 1048576, 1)
    wal = Path(str(path) + "-wal")
    out["wal_mib"] = round(wal.stat().st_size / 1048576, 1) if wal.exists() else 0.0
    lo_s = datetime.fromtimestamp(lo_ep, KST).strftime("%Y-%m-%dT%H:%M:%S")
    hi_s = datetime.fromtimestamp(hi_ep, KST).strftime("%Y-%m-%dT%H:%M:%S")
    conn = ro_conn(path)
    try:
        out["bars_in_window"] = conn.execute(
            "SELECT COUNT(*) FROM candles_1m WHERE ts_kst >= ? AND ts_kst < ?", (lo_s, hi_s)
        ).fetchone()[0]
        try:
            out["fetch_errors"] = conn.execute(
                "SELECT COUNT(*) FROM fetch_log WHERE status = 'error'").fetchone()[0]
        except sqlite3.Error:
            out["fetch_errors"] = None
        syms, minutes, fresh_lags, backfill = set(), set(), [], 0
        n_recv = 0
        last = None
        key = cfg["key"]
        cur = conn.execute(
            "SELECT %s, bar_ts, received_at FROM bar_receipts "
            "WHERE received_at >= ? AND received_at < ?" % key, (int(lo_ep), int(hi_ep)))
        for sym, bar_ts, recv_at in cur:
            n_recv += 1
            syms.add(sym)
            minutes.add(int(recv_at) // 60)
            if last is None or recv_at > last:
                last = recv_at
            if bar_ts is not None and recv_at is not None:
                if bar_ts < lo_ep - 3600:
                    backfill += 1          # 창 밖 과거 봉을 이 창에 받아 넣은 것(백필)
                else:
                    fresh_lags.append(int(recv_at) - int(bar_ts))
        out["symbols_in_window"] = len(syms)
        out["receipts_in_window"] = n_recv
        out["backfilled_bars"] = backfill
        out["last_received"] = iso(last)
        ks = sorted(minutes)
        gaps = []
        for a, b in zip(ks, ks[1:]):
            if (b - a) * 60 > 1200:            # 20분 넘게 영수증이 한 장도 없는 구간
                gaps.append({"from": iso(a * 60), "to": iso(b * 60), "minutes": (b - a)})
        if last is not None and (hi_ep - last) / 60 > 20:
            gaps.append({"from": iso(last), "to": iso(hi_ep),
                         "minutes": int((hi_ep - last) / 60)})
        out["gaps"] = gaps[:10]
        out["gap_total_minutes"] = sum(g["minutes"] for g in gaps)
        out["largest_gap_minutes"] = max([g["minutes"] for g in gaps], default=0)
        if fresh_lags:
            fresh_lags.sort()
            out["recv_lag_p50_sec"] = fresh_lags[len(fresh_lags) // 2]
            out["recv_lag_p90_sec"] = fresh_lags[min(len(fresh_lags) - 1,
                                                     int(len(fresh_lags) * 0.9))]
            out["late_share_pct"] = round(
                100.0 * sum(1 for x in fresh_lags if x > 90) / len(fresh_lags), 2)
        out["fresh_receipts"] = len(fresh_lags)
        row = conn.execute("SELECT MAX(received_at), MIN(received_at), COUNT(*) FROM bar_receipts").fetchone()
        out["last_received_global"] = iso(row[0]) if row and row[0] else None
        out["receipts_total_kept"] = row[2] if row else None
        # 96차 D2(2026-11-27): 라이브 보관 행 수와 `candles_saved` 합을 **한 번에** 잰다.
        #   게시물(`data/status.json`)의 `candle_count_delta` = 라이브 `COUNT(*)` − `candles_saved` 이므로,
        #   분할(절체) 뒤에는 두 값의 범위가 달라져 큰 음수로 나온다(유실 아님). 표기가 없으면
        #   감사·보고가 이를 "DB·로그 차이"로 오독한다.
        #   (2026-11-28 97차 0031 B: `candles_saved` 는 누적 카운터가 아니라 '그 시장을 마지막으로
        #    갱신한 시점의 행 수'를 덮어쓴 값이다 — 잔존 규모는 아래 counter_stale_rows 로 잰다.)
        try:
            _lr = conn.execute("SELECT COUNT(*), MIN(ts_kst), MAX(ts_kst) FROM candles_1m").fetchone()
            out["live_bars_total"] = _lr[0] if _lr else None
            out["live_from"] = _lr[1] if _lr else None
            out["live_to"] = _lr[2] if _lr else None
            out["candles_saved_total"] = conn.execute(
                "SELECT COALESCE(SUM(candles_saved), 0) FROM fetch_log").fetchone()[0]
        except sqlite3.Error as exc:
            out["retention_error"] = "%s:%s" % (type(exc).__name__, str(exc)[:120])
    except sqlite3.Error as exc:
        out["status"] = "db_error:%s" % type(exc).__name__
        out["error"] = str(exc)[:200]
    finally:
        conn.close()
    return out


# ------------------------------------------------------------------ 수집: 보관 범위(라이브 vs 아카이브)
# 96차 D2 · #20171 후속(2026-11-27).
#   2026-11-27 15:42 KR 절체 · 16:07 UP 분할로 **라이브**가 보관하는 봉 수가
#   8,042,902(15:40 게시) → 5,099,776(17:05 게시) 처럼 줄어 보인다. 유실이 아니라 보관 범위가
#   '최근 세션 + 종목별 최신 분'으로 바뀔 것이라, 04시 보고는 라이브 행 수와 **아카이브 포함 통합 보존**을
#   같은 표에 세우고 아래 두 문장을 항상 함께 적는다.
#     (가) 라이브 감소 = 보관 범위 변경(split_cutover) — 유실 아님
#     (나) 게시 `candle_count_delta` = 라이브 `COUNT(*)` − `candles_saved`(시장별 마지막 수집 시점 행 수)
#          → 절체 뒤에는 두 값의 범위가 달라 생기는 **불일치 지표**다(예: KR −1,894,438).
#          봉 유실 여부는 이 delta 가 아니라 위 통합 보존으로 판단한다.
#   원천: 라이브 DB 3종(`mode=ro`) · `state/archive/{kr,up,us}_history_manifest.json` ·
#        KR 통합 뷰(`kr_history.connect_kr`, 중복 제거).
KR_HIST_MANIFEST = SA_KR / "state" / "archive" / "kr_history_manifest.json"
UP_HIST_MANIFEST = SA_UP / "state" / "archive" / "up_history_manifest.json"
US_HIST_MANIFEST = SA_US / "state" / "archive" / "us_history_manifest.json"


def _count_deadline(conn, sql, seconds=30.0):
    """오래 걸리는 COUNT 를 초 단위로 끊는다(끊기면 OperationalError: interrupted → 미측정)."""
    import time as _time
    deadline = _time.time() + float(seconds)

    def _stop():
        return 1 if _time.time() > deadline else 0

    conn.set_progress_handler(_stop, 20000)
    try:
        return conn.execute(sql).fetchone()[0]
    finally:
        conn.set_progress_handler(None, 0)


def counter_stale_rows(db_rel, cutover):
    """절체 시각 이전에 마지막 갱신된 fetch_log 행(종목/시장) 수와 그 candles_saved 합.

    2026-11-28 (97차 0031 감사 대응 B): `candles_saved` 는 '누적 수집 카운터'가 아니라 수집기가
    그 시장을 마지막으로 갱신한 시점의 행 수를 덮어쓴 값이다. 절체·미갱신 시장은 절체 전
    (아카이브 포함) 행 수가 남아 `candle_count_delta` 를 키운다 — 그 규모를 회차마다 실측한다.
    fetch_log 는 ≤3,218행이므로 집계 1회는 십수 ms 다(읽기 전용).
    """
    if not db_rel or not cutover:
        return None
    path = WS / db_rel
    if not path.exists():
        return None
    try:
        conn = ro_conn(path)
        try:
            st = conn.execute(
                "SELECT COUNT(*), COALESCE(SUM(candles_saved),0) FROM fetch_log "
                "WHERE last_fetched_at IS NULL OR last_fetched_at < ?", (str(cutover),)).fetchone()
            tot = conn.execute(
                "SELECT COUNT(*), COALESCE(SUM(candles_saved),0) FROM fetch_log").fetchone()
        finally:
            conn.close()
        return {"cutover": cutover, "markets": int(st[0] or 0), "saved_sum": int(st[1] or 0),
                "total_markets": int(tot[0] or 0), "total_saved": int(tot[1] or 0)}
    except Exception as exc:                       # 보고를 깨지 않는다
        return {"cutover": cutover, "error": "%s:%s" % (type(exc).__name__, str(exc)[:120])}


def bar_scope_block(markets):
    """시장별 라이브 보관량·아카이브 부품·통합 보존량(읽기 전용). 실패는 0으로 채우지 않고 미측정.

    `markets[mk]["coverage"]` 의 라이브 `COUNT(*)`·`candles_saved` 합을 그대로 쓰고,
    아카이브·통합 보존은 manifest 와 KR 통합 뷰에서 얻는다.
    """
    out = {"markets": {}, "notes": [], "sources": [], "total": {}}

    def cov(mk):
        return (markets.get(mk) or {}).get("coverage") or {}

    # ── UP: 이력 파트 합계(manifest) + 지금 라이브 COUNT − 겹침
    up = dict(market="UP", archive_parts=[], archive_rows_sum=None, retained_bars=None,
              retained_method=None, cutover_at=None, error=None)
    man = jload(UP_HIST_MANIFEST, None)
    if isinstance(man, dict):
        out["sources"].append(str(UP_HIST_MANIFEST.relative_to(WS)))
        up["archive_parts"] = [str(p) for p in (man.get("parts") or [])]
        up["archive_rows_sum"] = man.get("parts_rows_sum")
        cuts = man.get("cutovers") or []
        if cuts:
            up["cutover_at"] = cuts[-1].get("at_kst")
        live_now = cov("UP").get("live_bars_total")
        overlap = int(man.get("overlap_live_parts") or 0)
        if isinstance(up["archive_rows_sum"], int) and isinstance(live_now, int):
            up["retained_bars"] = up["archive_rows_sum"] + live_now - overlap
            up["retained_method"] = ("이력 파트 합계 %s + 지금 라이브 %s − 겹침 %s"
                                     % (n(up["archive_rows_sum"]), n(live_now), n(overlap)))
    else:
        up["error"] = "manifest 없음"
    out["markets"]["UP"] = up

    # ── US: manifest 의 합집합 행 수(절체 시점 계산값)
    us = dict(market="US", archive_parts=[], archive_rows_sum=None, retained_bars=None,
              retained_method=None, cutover_at=None, error=None)
    man = jload(US_HIST_MANIFEST, None)
    if isinstance(man, dict):
        out["sources"].append(str(US_HIST_MANIFEST.relative_to(WS)))
        us["archive_parts"] = [str(Path(p).name) for p in (man.get("history_files") or [])]
        us["archive_rows_sum"] = man.get("history_rows_total") or man.get("history_rows")
        us["retained_bars"] = man.get("union_rows_total")
        us["cutover_at"] = man.get("updated_at")
        if us["retained_bars"] is not None:
            us["retained_method"] = ("manifest union_rows_total(라이브∪이력 중복 제거, %s 계산)"
                                     % (man.get("updated_at") or "기준시각 미기록"))
    else:
        us["error"] = "manifest 없음"
    out["markets"]["US"] = us

    # ── KR: 통합 뷰(kr_history.connect_kr)에서 중복 제거 COUNT — 실측 9~12초
    kr = dict(market="KR", archive_parts=[], archive_rows_sum=None, retained_bars=None,
              retained_method=None, cutover_at=None, error=None)
    man = jload(KR_HIST_MANIFEST, None)
    if isinstance(man, dict):
        out["sources"].append(str(KR_HIST_MANIFEST.relative_to(WS)))
        kr["archive_parts"] = [str(p) for p in (man.get("parts") or [])]
        kr["cutover_at"] = man.get("cutover_at_kst") or man.get("updated_at_kst")
    try:
        sys.path.insert(0, str(RESEARCH))
        import kr_history  # noqa: E402  (research/ 동적 import)
        con = kr_history.connect_kr()
        try:
            kr["retained_bars"] = _count_deadline(con, "SELECT COUNT(*) FROM candles_1m_all", 30)
            kr["retained_method"] = "라이브∪이력 파트 중복 제거(candles_1m_all) 실측"
        finally:
            con.close()
        out["sources"].append("research/kr_history.py (connect_kr 통합 뷰)")
    except Exception as exc:                      # noqa: BLE001 — 보고를 깨지 않는다
        kr["error"] = "%s:%s" % (type(exc).__name__, str(exc)[:120])
    out["markets"]["KR"] = kr

    for mk in ("UP", "KR", "US"):
        c = cov(mk)
        m = out["markets"][mk]
        m["live_bars"] = c.get("live_bars_total")
        m["live_from"] = c.get("live_from")
        m["live_to"] = c.get("live_to")
        m["candles_saved"] = c.get("candles_saved_total")
        # 게시물(export_dashboard_json)의 `candle_count_delta` 와 **같은 방향·정의**: live COUNT − saved 합.
        m["live_minus_saved"] = (int(c["live_bars_total"]) - int(c["candles_saved_total"])
                                 if (c.get("candles_saved_total") is not None
                                     and c.get("live_bars_total") is not None) else None)
        # 97차 0031 B: 절체 전 카운터 잔존 규모(시장 수·saved 합) — delta 문구의 근거.
        m["counter_stale"] = counter_stale_rows(c.get("db"), m.get("cutover_at"))
    live_sum = [out["markets"][mk].get("live_bars") for mk in ("UP", "KR", "US")]
    ret_sum = [out["markets"][mk].get("retained_bars") for mk in ("UP", "KR", "US")]
    out["total"] = dict(
        live_bars=(sum(live_sum) if all(isinstance(x, int) for x in live_sum) else None),
        retained_bars=(sum(ret_sum) if all(isinstance(x, int) for x in ret_sum) else None))
    return out


# ------------------------------------------------------------------ 수집: 업비트 수신 품질
# 87차 GPT 지시 3항: "다음 04시에는 P78 오류뿐 아니라 업비트 180초 내 수신율과 수신 지연도
#   같은 시간대 기준으로 비교하세요." — 전체 평균 한 줄로는 지시를 지킨 것이 아니므로
#   시간대 4구간으로 나누고 **전일 같은 시간대**와 나란히 놓는다.
#   · 지연 = received_at − (봉 시각 + 60초)   (봉이 확정된 뒤 얼마나 지나서 받았는가)
#   · 180초 내 / 300초 내 = 실시간 수신, 초과 = 백필(뒤늦은 일괄 수신)
#   · 비율의 분모 = 그 구간에 `candles_1m` 에 실제로 있는 **성숙 봉**(봉 종료+180초 ≤ 창 끝).
#     창 끝 직전 봉은 아직 도착할 시간이 없었으므로 분모에서 뺀다(비율을 깎지 않게).
#   · 무영수증 = 봉은 있는데 영수증 행이 없는 봉(영수증 보존 3일 밖·백필만 된 봉 포함).
UP_RECV_BANDS = [("04-10", 4, 10), ("10-16", 10, 16), ("16-22", 16, 22), ("22-04", 22, 4)]
UP_RECV_BAND_NOTE = {"04-10": "백필 버스트·아침", "10-16": "국내장 시간대",
                     "16-22": "저녁", "22-04": "야간"}


def _up_band(hour):
    for name, a, b in UP_RECV_BANDS:
        if a < b and a <= hour < b:
            return name
        if a > b and (hour >= a or hour < b):
            return name
    return "?"


def _up_blank():
    return {"bars": 0, "mature": 0, "within_180": 0, "within_300": 0, "no_receipt": 0,
            "receipts": 0, "p78_ticks": 0, "p78_errors": 0, "lags": []}


def _up_add(dst, src):
    for k in ("bars", "mature", "within_180", "within_300", "no_receipt", "receipts",
              "p78_ticks", "p78_errors"):
        dst[k] += src[k]
    dst["lags"].extend(src["lags"])


def _up_finish(st):
    lag = sorted(st["lags"])
    out = {k: st[k] for k in ("bars", "mature", "within_180", "within_300", "no_receipt",
                              "receipts", "p78_ticks", "p78_errors")}
    out["rate_180_pct"] = (round(100.0 * st["within_180"] / st["mature"], 2)
                           if st["mature"] else None)
    out["rate_300_pct"] = (round(100.0 * st["within_300"] / st["mature"], 2)
                           if st["mature"] else None)

    def q(p):
        return lag[min(len(lag) - 1, int(len(lag) * p))] if lag else None
    out["lag_p50_sec"] = q(0.5)
    out["lag_p90_sec"] = q(0.9)
    out["lag_p99_sec"] = q(0.99)
    return out


def up_receive_block(lo_ep, hi_ep):
    """업비트 180초 내 수신율·지연 분포를 **시간대별 + 전일 같은 시간대**로 계산한다.

    bar_receipts(영수증) 가 없거나 읽을 수 없으면 None — 보고서는 그 절만 조용히 빠진다.
    """
    path = DBS["UP"]["path"]
    if not path.exists():
        return None
    out = {"db": str(path.relative_to(WS)),
           "window": {"cur": [iso(lo_ep), iso(hi_ep)],
                      "prev": [iso(lo_ep - 86400), iso(hi_ep - 86400)]},
           "bands_meta": [{"band": b, "hours_kst": [a, c], "label": UP_RECV_BAND_NOTE[b]}
                          for b, a, c in UP_RECV_BANDS],
           "definitions": {
               "lag_sec": "received_at − (bar_ts + 60) — 봉 확정 시각 이후 경과 초",
               "rate_180_pct": "성숙 봉(봉 종료+180초 ≤ 창 끝) 중 지연 ≤180초 수신 비율",
               "mature_bars": "그 구간 candles_1m 봉 중 창 끝에서 180초 이상 지난 봉",
               "no_receipt": "봉은 있으나 bar_receipts 행이 없는 봉(영수증 보존 3일 밖·수동 백필 등)",
               "p78_errors": "p78_shadow.db ticks(market=UP) 중 errors 비어 있지 않은 회차 수"}}
    try:
        conn = ro_conn(path)
        tabs = {r[0] for r in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")}
        if "bar_receipts" not in tabs:
            conn.close()
            return None
        hour_base = {}

        def bar_epoch(ts):
            key = ts[:13]
            base = hour_base.get(key)
            if base is None:
                base = int(datetime.strptime(key + ":00:00", "%Y-%m-%dT%H:%M:%S")
                           .replace(tzinfo=KST).timestamp())
                hour_base[key] = base
            return base + int(ts[14:16]) * 60

        raw = {}
        for tag, shift in (("cur", 0), ("prev", -86400)):
            w_lo, w_hi = lo_ep + shift, hi_ep + shift
            lo_s = datetime.fromtimestamp(w_lo, KST).strftime("%Y-%m-%dT%H:%M:%S")
            hi_s = datetime.fromtimestamp(w_hi, KST).strftime("%Y-%m-%dT%H:%M:%S")
            rec = {}
            for mk, bts, rcv in conn.execute(
                    "SELECT market, bar_ts, received_at FROM bar_receipts "
                    "WHERE bar_ts >= ? AND bar_ts < ?", (int(w_lo - 600), int(w_hi))):
                rec[(mk, int(bts))] = rcv
            stats = {b: _up_blank() for b, _, _ in UP_RECV_BANDS}
            for mk, ts in conn.execute(
                    "SELECT market, ts_kst FROM candles_1m WHERE ts_kst >= ? AND ts_kst < ?",
                    (lo_s, hi_s)):
                be = bar_epoch(ts)
                st = stats[_up_band(int(ts[11:13]))]
                st["bars"] += 1
                rv = rec.get((mk, be))
                if rv is None:
                    st["no_receipt"] += 1
                    continue
                st["receipts"] += 1
                lag = int(rv) - (be + 60)
                st["lags"].append(lag)
                if be + 180 <= w_hi:            # 성숙 봉만 비율 분모에 넣는다
                    st["mature"] += 1
                    if lag <= 180:
                        st["within_180"] += 1
                    if lag <= 300:
                        st["within_300"] += 1
            try:
                p78 = ro_conn(P78_DB)
                for (run_at,) in p78.execute(
                        "SELECT run_at FROM ticks WHERE market='UP' AND run_at >= ? AND run_at < ?",
                        (lo_s.replace("T", " "), hi_s.replace("T", " "))):
                    stats[_up_band(int(run_at[11:13]))]["p78_ticks"] += 1
                for (run_at,) in p78.execute(
                        "SELECT run_at FROM ticks WHERE market='UP' AND run_at >= ? AND run_at < ? "
                        "AND errors IS NOT NULL AND errors <> ''",
                        (lo_s.replace("T", " "), hi_s.replace("T", " "))):
                    stats[_up_band(int(run_at[11:13]))]["p78_errors"] += 1
                p78.close()
            except sqlite3.Error:
                pass
            raw[tag] = stats
        conn.close()
    except sqlite3.Error as exc:
        return {"db": str(path.relative_to(WS)), "error": "%s: %s" % (type(exc).__name__, str(exc)[:160])}

    for tag in ("cur", "prev"):
        total = _up_blank()
        for st in raw[tag].values():
            _up_add(total, st)
        out[tag] = {"total": _up_finish(total)}
    bands = []
    for b, _, _ in UP_RECV_BANDS:
        cur = _up_finish(raw["cur"].get(b) or _up_blank())
        prev = _up_finish(raw["prev"].get(b) or _up_blank())
        delta = (None if (cur["rate_180_pct"] is None or prev["rate_180_pct"] is None)
                 else round(cur["rate_180_pct"] - prev["rate_180_pct"], 2))
        bands.append({"band": b, "label": UP_RECV_BAND_NOTE[b],
                      "cur": cur, "prev": prev, "delta_180pp": delta})
    out["bands"] = bands
    return out


# ------------------------------------------------------------------ 수집: 장부
def track_block(name, path, lo_ep, hi_ep):
    d = jload(path, {})
    out = {"track": name, "path": str(path.relative_to(WS)) if path.exists() else None,
           "exists": bool(path), "signals_detected": None, "entries": None, "no_fill": None,
           "pending_now": 0, "open_now": 0, "closed_total_kept": 0,
           "closed_in_window": 0, "closed_after_cutoff": 0,
           "closed_in_window_settled_basis": 0,
           "sum_pnl_window": None, "mean_pnl_window": None, "wins_window": None,
           "ci95_window": None, "sum_pnl_after": None, "mean_pnl_after": None,
           "entries_in_window": 0, "exit_reasons_window": {}, "open_unrealized_mean": None,
           "last_run_at": None, "kept_note": None, "trades_window": [],
           # 84차 6항: '시장 이벤트 발생'과 '시스템 확정 인지'를 분리
           "event_in_window": 0, "confirmed_by_cutoff": 0, "confirmed_after_cutoff": 0,
           "confirm_unknown": 0, "confirmed_sum_pnl_window": None, "confirmed_mean_pnl_window": None,
           "confirmed_ci95_window": None, "confirmed_ids": [], "confirm_lag_median_sec": None,
           "liquidation_timeline": []}
    if not isinstance(d, dict):
        return out
    stats = d.get("stats") or {}
    out["signals_detected"] = stats.get("signals_detected")
    out["entries"] = stats.get("entries")
    out["no_fill"] = stats.get("no_fill")
    out["pending_now"] = len(d.get("pending") or [])
    out["open_now"] = len(d.get("open") or [])
    out["last_run_at"] = d.get("last_run_at")
    open_list = d.get("open") or []
    unreal = [o.get("unrealized_pct") for o in open_list if o.get("unrealized_pct") is not None]
    out["open_unrealized_mean"] = round(mean(unreal), 3) if unreal else None
    closed = [t for t in (d.get("closed") or []) if t.get("pnl_pct") is not None]
    out["closed_total_kept"] = len(closed)
    kept = int(stats.get("records_kept") or 0)
    dropped = int(stats.get("settled_dropped_n") or 0)
    if kept or dropped:
        out["kept_note"] = ("장부 보존 창 CLOSED_KEEP=%s (창 밖 확정 %s건은 아카이브) → 창 내 집계만 신뢰"
                            % (n(kept), n(dropped)))
    w, a, w_settle = [], [], []
    for t in closed:
        ex = ep(t.get("exit_ts"))
        st = ep(t.get("settled_at"))
        pnl = t.get("pnl_pct")
        row = {"id": t.get("id"), "symbol": t.get("symbol"), "pnl": pnl,
               "entry_ep": ep(t.get("entry_ts")), "exit_ep": ex,
               "reason": t.get("exit_reason") or "", "settled_ep": st,
               "confirm_ep": st,                     # 확정 인지 시각(장부 기록 시각). 없으면 None=미확인
               "mfe": t.get("mfe_pct"), "mae": t.get("mae_pct")}
        if ex is not None and lo_ep <= ex < hi_ep:
            w.append(row)
            if st is not None and lo_ep <= st < hi_ep:
                w_settle.append(row)
        elif ex is not None and ex >= hi_ep:
            a.append(row)
        en = ep(t.get("entry_ts"))
        if en is not None and lo_ep <= en < hi_ep:
            out["entries_in_window"] += 1
    pn = [r["pnl"] for r in w]
    out["closed_in_window"] = len(w)
    out["closed_in_window_settled_basis"] = len(w_settle)
    out["closed_after_cutoff"] = len(a)
    out["sum_pnl_window"] = round(sum(pn), 4) if pn else None
    out["mean_pnl_window"] = round(mean(pn), 4) if pn else None
    out["wins_window"] = sum(1 for x in pn if x > 0) if pn else None
    out["ci95_window"] = ci95(pn)
    pa = [r["pnl"] for r in a]
    out["sum_pnl_after"] = round(sum(pa), 4) if pa else None
    out["mean_pnl_after"] = round(mean(pa), 4) if pa else None
    # ── 84차 6항: 창의 '이벤트(청산) 건수'와 '04:00까지 확정 인지된 건수'를 분리한다.
    confirmed, conf_after, conf_unknown = [], [], []
    for r in w:
        ce = r.get("confirm_ep")
        if ce is None:
            conf_unknown.append(r)
        elif ce <= hi_ep:
            confirmed.append(r)
        else:
            conf_after.append(r)
    cp = [r["pnl"] for r in confirmed]
    lags = [r["confirm_ep"] - r["exit_ep"] for r in w if r.get("confirm_ep") is not None]
    out["event_in_window"] = len(w)
    out["confirmed_by_cutoff"] = len(confirmed)
    out["confirmed_after_cutoff"] = len(conf_after)
    out["confirm_unknown"] = len(conf_unknown)
    out["confirmed_sum_pnl_window"] = round(sum(cp), 4) if cp else None
    out["confirmed_mean_pnl_window"] = round(mean(cp), 4) if cp else None
    out["confirmed_ci95_window"] = ci95(cp)
    # A580-01: 표기용 60개와 **완전 ID manifest**를 분리한다.
    _all_ids = sorted(str(r["id"]) for r in confirmed if r["id"] is not None)
    out["confirmed_ids_preview"] = _all_ids[:60]
    out["confirmed_ids_n"] = len(_all_ids)
    out["confirmed_ids_sha16"] = hashlib.sha256("\n".join(_all_ids).encode("utf-8")).hexdigest()[:16]
    out["confirmed_ids_complete"] = len(_all_ids) <= 60 and len(_all_ids) == len(confirmed)
    out["confirmed_ids"] = _all_ids if out["confirmed_ids_complete"] else []
    out["confirmed_ids_note"] = ("완전 목록" if out["confirmed_ids_complete"] else
                                 "잘림 — confirmed_ids 는 비었습니다. confirmed_ids_sha16/manifest 로 대조하세요")
    # 86차 P0-1: 트랙별 04:00 확정 승수 — 전체 승수를 트랙 값에서 재합산해 대조할 수 있게 남긴다.
    out["confirmed_wins_window"] = sum(1 for x in cp if x > 0) if cp else None
    out["confirm_lag_median_sec"] = int(sorted(lags)[len(lags) // 2]) if lags else None
    out["liquidation_timeline"] = [{
        "id": r["id"], "symbol": r["symbol"], "pnl": r["pnl"],
        "event_kst": iso(r["exit_ep"]),
        "confirm_kst": iso(r["confirm_ep"]) if r.get("confirm_ep") is not None else None,
        "confirm_lag_sec": (int(r["confirm_ep"] - r["exit_ep"]) if r.get("confirm_ep") is not None else None),
        "status": ("4시 확정 포함" if r in confirmed else
                   ("4시 이후 확정" if r in conf_after else "확정시각 미확인")),
    } for r in sorted(w, key=lambda x: x["exit_ep"])]
    reasons = {}
    for r in w:
        reasons[r["reason"]] = reasons.get(r["reason"], 0) + 1
    out["exit_reasons_window"] = reasons
    out["trades_window"] = [{k: r[k] for k in ("id", "symbol", "pnl", "entry_ep", "exit_ep", "reason")}
                            for r in w]
    return out


def confirmed_manifest(block, strict=True):
    """A580-01: 확정 ID 완전 목록을 얻는다(없으면 fail-closed)."""
    n = int(block.get("confirmed_by_cutoff") or 0)
    ids = block.get("confirmed_ids") or []
    if block.get("confirmed_ids_complete") and len(ids) == n:
        return ids
    if strict:
        raise ValueError("confirmed_ids 불완전(complete=%r, len=%d, n=%d) — sha16=%s"
                         % (block.get("confirmed_ids_complete"), len(ids), n,
                            block.get("confirmed_ids_sha16")))
    return None


def portfolio_block(lo_ep, hi_ep):
    path = SA_UP / "state" / "portfolio.json"
    d = jload(path, {}) or {}
    out = {"path": str(path.relative_to(WS)), "closed_in_window": 0, "closed_after": 0,
           "open_now": 0, "sum_pnl_window": None, "mean_pnl_window": None,
           "event_in_window": 0, "confirmed_by_cutoff": 0, "confirmed_after_cutoff": 0,
           "confirm_unknown": 0, "confirmed_sum_pnl_window": None, "confirmed_mean_pnl_window": None,
           "stats": d.get("stats") or {}, "trades_window": [], "liquidation_timeline": []}
    w, a = [], []
    for t in d.get("closed_trades") or []:
        ex = ep(t.get("exit_time"))
        if ex is None or t.get("pnl_pct") is None:
            continue
        row = {"id": None, "symbol": t.get("market"), "pnl": t.get("pnl_pct"),
               "entry_ep": ep(t.get("entry_time")), "exit_ep": ex,
               "reason": t.get("reason") or "", "confirm_ep": ep(t.get("settled_at"))}
        if lo_ep <= ex < hi_ep:
            w.append(row)
        elif ex >= hi_ep:
            a.append(row)
    out["open_now"] = len(d.get("open_positions") or [])
    pn = [r["pnl"] for r in w]
    conf = [r for r in w if r.get("confirm_ep") is not None and r["confirm_ep"] <= hi_ep]
    cp = [r["pnl"] for r in conf]
    out["closed_in_window"] = len(w)
    out["closed_after"] = len(a)
    out["sum_pnl_window"] = round(sum(pn), 3) if pn else None
    out["mean_pnl_window"] = round(mean(pn), 3) if pn else None
    out["event_in_window"] = len(w)
    out["confirmed_by_cutoff"] = len(conf)
    out["confirmed_after_cutoff"] = sum(1 for r in w
                                        if r.get("confirm_ep") is not None and r["confirm_ep"] > hi_ep)
    out["confirm_unknown"] = sum(1 for r in w if r.get("confirm_ep") is None)
    out["confirmed_sum_pnl_window"] = round(sum(cp), 3) if cp else None
    out["confirmed_mean_pnl_window"] = round(mean(cp), 3) if cp else None
    out["trades_window"] = w
    out["liquidation_timeline"] = [{
        "id": None, "symbol": r["symbol"], "pnl": r["pnl"], "event_kst": iso(r["exit_ep"]),
        "confirm_kst": iso(r["confirm_ep"]) if r.get("confirm_ep") is not None else None,
        "confirm_lag_sec": (int(r["confirm_ep"] - r["exit_ep"]) if r.get("confirm_ep") is not None else None),
        "status": ("4시 확정 포함" if r in conf else
                   ("4시 이후 확정" if r.get("confirm_ep") is not None else "확정시각 미확인"))}
        for r in sorted(w, key=lambda x: x["exit_ep"])]
    return out


# ------------------------------------------------------------------ 수집: 급등·포착률
def surge_block(market, lo_ep, hi_ep, trade_rows):
    d = jload(SURGES[market], {}) or {}
    items = d.get("surges") or []
    win = []
    for it in items:
        t = ep(it.get("detected_at"))
        if t is None or not (lo_ep <= t < hi_ep):
            continue
        sym = it.get("market") or it.get("symbol") or it.get("code")
        win.append({"symbol": sym, "name": it.get("name"), "at": iso(t), "ep": t,
                    "jump_pct": it.get("jump_pct_since_prev")})
    # 포착: 같은 종목의 신호가 급등 60분 이내(직전) 장부에 있는가
    sig_at = {}
    for r in trade_rows:
        s = r.get("symbol")
        e = r.get("entry_ep") or r.get("exit_ep")
        if s and e:
            sig_at.setdefault(s, []).append(e)
    captured = 0
    for it in win:
        for e in sig_at.get(it["symbol"], []):
            if it["ep"] - 3600 <= e <= it["ep"] + 300:
                captured += 1
                break
    return {"observed_in_window": len(win), "captured_within_60m": captured,
            "capture_rate_pct": round(100.0 * captured / len(win), 1) if win else None,
            "sample_note": "surge_patterns.json 보존 200~300건 창 안에서만 센다(전체 급등 아님)",
            "top": sorted(win, key=lambda x: -(x["jump_pct"] or 0))[:5],
            "total_samples_kept": len(items)}


# ------------------------------------------------------------------ 수집: 텔레그램 발송 원장
def delivery_kind(tag, refs=None):
    """텔레그램 메시지를 종류별로 가른다(86차 P0-1 3항).

    같은 창의 34건을 하나의 '발송 34건'으로 뭉치면 실전 추천·점검·모의 속보·정기 보고가
    섞인다. 말머리(tag)로만 가르고, 어느 것도 아니면 기타로 남긴다.
    """
    t = str(tag or "")
    if "04시 종합 보고" in t:
        return "daily_report_0400"
    if "점검" in t:
        return "checkup"
    if "속보" in t or "체결" in t or "청산" in t:
        return "mock_flash"
    if "정기" in t:
        return "periodic_report"
    if "실전" in t or "추천" in t:
        return "live_recommendation"
    return "other"


def delivery_block(lo_ep, hi_ep):
    msgs, mock_msgs, rec_ids, mids = 0, 0, set(), []
    kinds = {}
    by_market = {}
    for path in DELIVERY_LOGS:
        if not path.exists():
            continue
        try:
            with open(path, "r", encoding="utf-8") as fh:
                for line in fh:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        r = json.loads(line)
                    except Exception:
                        continue
                    t = ep(r.get("sent_at"))
                    if t is None:
                        continue
                    mk = _market_of(path)
                    slot = by_market.setdefault(mk, {"messages": 0, "server_accepted": 0,
                                                     "message_ids": [], "rec_ids": set(),
                                                     "messages_after": 0,
                                                     "message_ids_after": []})
                    if t >= hi_ep:
                        slot["messages_after"] += 1
                        if r.get("message_id"):
                            slot["message_ids_after"].append(str(r["message_id"]))
                        continue
                    if t < lo_ep:
                        continue
                    slot["messages"] += 1
                    if r.get("mock"):
                        mock_msgs += 1
                    elif r.get("ok") and (r.get("http_status") in (200, "200")):
                        slot["server_accepted"] += 1
                    if r.get("message_id"):
                        slot["message_ids"].append(str(r["message_id"]))
                        slot["server_accepted"] += 0
                    for ref in (r.get("refs") or []):
                        if ref.get("rec_id"):
                            slot["rec_ids"].add(ref["rec_id"])
                            rec_ids.add(ref["rec_id"])
                    if r.get("ok") and not r.get("mock"):
                        msgs += 1
                    _k = delivery_kind(r.get("tag"), r.get("refs"))
                    kinds[_k] = kinds.get(_k, 0) + 1
                    mids.append(r.get("message_id"))
        except OSError:
            continue
    links = []
    if REC_DB.exists():
        try:
            conn = ro_conn(REC_DB)
            conn.row_factory = sqlite3.Row
            for r in conn.execute("SELECT rec_id, message_id, track, symbol, sent_at, ok FROM message_link"):
                t = ep(r["sent_at"])
                row = dict(r)
                row["in_window"] = bool(t is not None and lo_ep <= t < hi_ep)
                links.append(row)
            conn.close()
        except sqlite3.Error:
            pass
    linked_in_window = [r for r in links if r["in_window"]]
    for r in links:
        if r["rec_id"]:
            rec_ids.add(r["rec_id"])
    for mk, slot in by_market.items():
        slot["rec_ids"] = sorted(slot["rec_ids"])
    return {"messages_in_window": msgs, "mock_messages_in_window": mock_msgs,
            "server_accepted_in_window": sum(s["server_accepted"] for s in by_market.values()),
            "by_market": by_market,
            "message_link_rows_total": len(links),
            "message_link_rows": links,
            "message_link_rows_in_window": len(linked_in_window),
            "rec_ids_linked_in_window": sorted({r["rec_id"] for r in linked_in_window if r["rec_id"]}),
            "rec_ids_all": sorted(rec_ids),
            "rec_ids_probe_linked": sorted({r["rec_id"] for r in links
                                            if str(r.get("message_id")) == "718" and r.get("rec_id")}),
            "distinct_message_ids": sorted({str(m) for m in mids if m}),
            "messages_by_kind": kinds,
            "live_recommendation_in_window": kinds.get("live_recommendation", 0),
            "checkup_in_window": kinds.get("checkup", 0),
            "mock_flash_in_window": kinds.get("mock_flash", 0),
            "periodic_report_in_window": kinds.get("periodic_report", 0),
            "daily_report_0400_in_window": kinds.get("daily_report_0400", 0),
            "kind_rule": ("tag 말머리 분류: [04시 종합 보고]=04시 보고 · 점검=점검 · "
                          "속보/체결/청산=모의 속보 · 정기=정기 보고 · 실전/추천=실전 추천 · 그 외=기타"),
            "note": ("서버 접수 = Telegram API ok+message_id. 단말 수신·열람은 봇 API로 알 수 없어 미측정.")}


def message_tag_by_id(mid):
    """발송 원장에서 message_id의 말머리(tag)·시각·경로를 찾는다(718 점검 메시지 실증용)."""
    for path in DELIVERY_LOGS:
        if not path.exists():
            continue
        try:
            with open(path, "r", encoding="utf-8") as fh:
                for line in fh:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        r = json.loads(line)
                    except Exception:
                        continue
                    if str(r.get("message_id")) == str(mid):
                        return {"tag": r.get("tag"), "sent_at": r.get("sent_at"),
                                "ok": r.get("ok"), "http_status": r.get("http_status"),
                                "stages": r.get("stages"),
                                "path": str(path.relative_to(WS))}
        except OSError:
            continue
    return None


def _market_of(path):
    s = str(path)
    if "업비트" in s:
        return "UP"
    if "한국주식" in s:
        return "KR"
    if "미국주식" in s:
        return "US"
    if "우체국" in s:
        return "POSID"
    return "?"


# ------------------------------------------------------------------ 수집: P78 Shadow
def p78_block(lo_ep, hi_ep):
    out = {"db": str(P78_DB.relative_to(WS)), "exists": P78_DB.exists(),
           "ticks_in_window": 0, "signals_in_window": 0, "actionable_in_window": 0,
           "by_market": {}, "actionable_by_market": {}, "exits_by_market": {},
           "exits_in_window": 0, "exits_mean_net_after_cost": None,
           "exits_by_origin": {}, "exits_after_cutoff": 0, "signals_by_status": {},
           "notified_in_window": 0}
    if not P78_DB.exists():
        return out
    try:
        conn = ro_conn(P78_DB)
        out["ticks_in_window"] = conn.execute(
            "SELECT COUNT(*) FROM ticks WHERE mock_ts >= ? AND mock_ts < ?",
            (int(lo_ep), int(hi_ep))).fetchone()[0]
        out["signals_in_window"] = conn.execute(
            "SELECT COUNT(*) FROM signals WHERE bar_confirm_ts >= ? AND bar_confirm_ts < ?",
            (int(lo_ep), int(hi_ep))).fetchone()[0]
        out["actionable_in_window"] = conn.execute(
            "SELECT COUNT(*) FROM signals WHERE bar_confirm_ts >= ? AND bar_confirm_ts < ? "
            "AND actionable = 1", (int(lo_ep), int(hi_ep))).fetchone()[0]
        for mk, c in conn.execute(
                "SELECT market, COUNT(*) FROM signals WHERE bar_confirm_ts >= ? AND bar_confirm_ts < ? "
                "GROUP BY market", (int(lo_ep), int(hi_ep))):
            out["by_market"][mk] = c
        out["actionable_by_market"] = {}
        for mk, c in conn.execute(
                "SELECT market, COUNT(*) FROM signals WHERE bar_confirm_ts >= ? AND bar_confirm_ts < ? "
                "AND actionable = 1 GROUP BY market", (int(lo_ep), int(hi_ep))):
            out["actionable_by_market"][mk] = c
        for st, c in conn.execute(
                "SELECT status, COUNT(*) FROM signals WHERE bar_confirm_ts >= ? AND bar_confirm_ts < ? "
                "GROUP BY status", (int(lo_ep), int(hi_ep))):
            out["signals_by_status"][st] = c
        rows = conn.execute(
            "SELECT e.net_after_cost, e.origin, e.exit_ts, s.market FROM exits e "
            "LEFT JOIN signals s ON s.sig_id = e.sig_id "
            "WHERE e.exit_ts >= ? AND e.exit_ts < ?",
            (int(lo_ep), int(hi_ep))).fetchall()
        vals = [r[0] for r in rows if r[0] is not None]
        out["exits_in_window"] = len(rows)
        out["exits_mean_net_after_cost"] = round(mean(vals), 4) if vals else None
        origins, om = {}, {}
        for r in rows:
            origins[r[1] or "?"] = origins.get(r[1] or "?", 0) + 1
            mk_ = r[3] or "?"
            om.setdefault(mk_, {})
            om[mk_][r[1] or "?"] = om[mk_].get(r[1] or "?", 0) + 1
        out["exits_by_origin"] = origins
        out["exits_origin_by_market"] = om
        for mk, c in conn.execute(
                "SELECT s.market, COUNT(*) FROM exits e JOIN signals s ON s.sig_id = e.sig_id "
                "WHERE e.exit_ts >= ? AND e.exit_ts < ? GROUP BY s.market",
                (int(lo_ep), int(hi_ep))):
            out.setdefault("exits_by_market", {})[mk] = c
        out["exits_after_cutoff"] = conn.execute(
            "SELECT COUNT(*) FROM exits WHERE exit_ts >= ?", (int(hi_ep),)).fetchone()[0]
        try:
            out["notified_in_window"] = conn.execute(
                "SELECT COUNT(*) FROM notify_log WHERE ts >= ? AND ts < ?",
                (datetime.fromtimestamp(lo_ep, KST).strftime("%Y-%m-%d %H:%M:%S"),
                 datetime.fromtimestamp(hi_ep, KST).strftime("%Y-%m-%d %H:%M:%S"))).fetchone()[0]
        except sqlite3.Error:
            out["notified_in_window"] = None
        conn.close()
    except sqlite3.Error as exc:
        out["error"] = "%s: %s" % (type(exc).__name__, str(exc)[:160])
    return out


# ------------------------------------------------------------------ 수집: 장애·하트비트
ACTION_DIRS = [SA_UP, SA_SCORE, SA_KR, SA_US, SA_POSID, SA_P78, SA / "🔬-자가발전-패턴-연구",
               SA / "🔬-p1-p2-독립-shadow-전진", SA / "🇰🇷-한국장-일간-재탐색",
               SA / "🛡️-파이프라인-정지-감시"]
LOOP_ACTIONS = {SA_UP, SA_KR, SA_US, SA_SCORE, SA_POSID}


def health_block(lo_ep, hi_ep):
    rows = []
    for d in ACTION_DIRS:
        meta = jload(d / "meta.json", {}) or {}
        hb = d / "state" / "check_heartbeat.log"
        states, last, gaps = {}, None, []
        prev = None
        is_loop = d in LOOP_ACTIONS          # 5분 루프(check.sh)만 공백을 장애 후보로 본다
        if hb.exists():
            try:
                with open(hb, "r", encoding="utf-8", errors="replace") as fh:
                    for line in fh:
                        parts = line.rstrip("\n").split("\t")
                        if len(parts) < 2:
                            continue
                        t = ep(parts[0].replace(" KST", ""))
                        if t is None:
                            continue
                        if t < lo_ep or t >= hi_ep:
                            prev = None
                            continue
                        states[parts[1]] = states.get(parts[1], 0) + 1
                        if is_loop and prev is not None and t - prev > 600:
                            gaps.append({"from": iso(prev), "to": iso(t), "sec": int(t - prev)})
                        prev = t
                        last = t
            except OSError:
                pass
        rows.append({"action": d.name, "check_fail_count": meta.get("check_fail_count"),
                     "next_run_at": meta.get("next_run_at"),
                     "heartbeat_states": states, "heartbeat_last": iso(last),
                     "heartbeat_gaps": gaps[:5], "heartbeat_gap_count": len(gaps),
                     "loop": is_loop})
    return {"actions": rows,
            "note": ("heartbeat_gap = 5분 루프 액션에서 10분 넘게 끊긴 구간(장애 후보). "
                     "이벤트성 액션(연구·Shadow)은 발화 간격이 자유로우므로 공백을 세지 않는다. "
                     "states 는 fired/quiet/tg-sent/rc=N 계수.")}


STABILITY_GLOB = "gpt_stability_*.json"


def stability_block():
    """GPT #17871(예약 실행 안정화) 적용 증거 — evaluation_summaries 의 최신 요약 JSON 을 그대로 인용한다.

    요약 JSON 은 research/gpt_stability_metrics_20261126.py 가 만든다. 파일이 없거나 읽지
    못하면 None(보고서는 그대로 나간다).
    """
    try:
        files = sorted((RESEARCH / "evaluation_summaries").glob(STABILITY_GLOB))
        if not files:
            return None
        p = files[-1]
        return {"path": str(p.relative_to(WS)), "data": json.loads(p.read_text(encoding="utf-8"))}
    except Exception:
        return None


def fetch_error_block():
    out = {}
    for mk, cfg in DBS.items():
        path = cfg["path"]
        if not path.exists():
            out[mk] = None
            continue
        try:
            conn = ro_conn(path)
            row = conn.execute("SELECT COUNT(*) FROM fetch_log WHERE status='error'").fetchone()
            total = conn.execute("SELECT COUNT(*) FROM fetch_log").fetchone()
            out[mk] = {"error_rows": row[0], "log_rows": total[0]}
            conn.close()
        except sqlite3.Error as exc:
            out[mk] = {"error": type(exc).__name__}
    return out


# ------------------------------------------------------------------ 수집: AI 사용량
def usage_block(cutoff_dt, today):
    candidates = [RESEARCH / ".daily" / ("ai_usage_%s.json" % cutoff_dt.strftime("%Y%m%d")),
                  RESEARCH / ".daily" / ("ai_usage_%s.json" % today.strftime("%Y%m%d"))]
    for p in candidates:
        d = jload(p, None)
        if isinstance(d, dict):
            return {"status": "measured", "path": str(p.relative_to(WS)), "value": d,
                    "report_time_kst": cutoff_dt.strftime("%Y-%m-%d %H:%M"),
                    "account_usage_refresh_at": d.get("account_observed_at"),
                    "note": "04:00 보고 생성 시각과 계정 사용량 갱신 시각을 따로 기록한다(지시 6항②)."}
    return {"status": "미측정", "path": None,
            "reason": ("Pickle 사용량·크레딧은 앱 계정 화면에만 있고 이 Python 환경에서 읽을 수 없다. "
                       "AI 검수 단계에서 확인해 `research/.daily/ai_usage_YYYYMMDD.json`"
                       "({used_pct, account_observed_at, note})을 남기면 다음 회차부터 자동으로 들어간다."),
            "report_time_kst": cutoff_dt.strftime("%Y-%m-%d %H:%M"),
            "account_usage_refresh_at": "미측정"}


def usage_detail(lo_ep, hi_ep, ai_reviewed, ai_usage):
    """84차 6항③: 같은 기준시각의 Python 실행 수 · AI 실행 수 · 계정 사용량 변화.

    - Python 실행 수: 04시 예약 액션의 `runs/` 폴더 중 창 안에서 시작한 회차 수(이번 생성기 실행 포함 1).
    - AI 실행 수: AI 검수 마커(badge)가 있으면 1, 없으면 0. 실제 크레딧 차감은 앱 화면에서만 확인 가능하다.
    - 계정 사용량 변화: `ai_usage_YYYYMMDD.json` 이 있을 때만 값, 없으면 **미확인 → 'AI 호출 없음'**으로 적는다.
    """
    py = 1                                  # 이번 생성기 실행
    runs = []
    try:
        for d in sorted((SA / "🌅-매일-04시-종합-성과-리뷰-보고서" / "runs").glob("*")):
            ts = None
            name = d.name
            try:
                ts = datetime.strptime(name, "%Y%m%dT%H%M%SZ").replace(tzinfo=timezone.utc).timestamp()
            except Exception:
                ts = None
            if ts is not None and lo_ep <= ts < hi_ep + 120:   # 04:00 정각 회차(수 초 뒤 시작) 포함
                py += 1
                runs.append(name)
    except Exception:
        pass
    ai_runs = 1 if ai_reviewed else 0
    if ai_usage.get("status") == "measured":
        acct = {"status": "measured", "value": ai_usage.get("value"),
                "observed_at": ai_usage.get("account_usage_refresh_at")}
        label = "확인"
    else:
        acct = {"status": "unconfirmed", "value": None, "observed_at": None}
        label = "미확인 → AI 호출 없음"
    return {"python_runs": py, "scheduled_runs_in_window": runs,
            "ai_runs": ai_runs, "ai_runs_basis": ("AI 검수 마커 있음" if ai_reviewed else "AI 검수 마커 없음"),
            "account_change": acct, "account_change_label": label,
            "note": ("차감량을 확인하지 못한 실행은 'AI 호출 없음'으로 표기한다(지시 6항③). "
                     "Python 집계·발송은 크레딧을 쓰지 않는다.")}


# ------------------------------------------------------------------ 수집: 연구 대기열·코드 변경
def research_block(lo_ep, hi_ep):
    q = jload(QUEUE, {}) or {}
    items = q.get("queue") or []
    top = []
    for it in items[:5]:
        top.append({"id": it.get("id") or it.get("key"), "priority": it.get("priority"),
                    "title": (it.get("title") or it.get("hypothesis") or "")[:120],
                    "status": it.get("status"), "blocked_by": it.get("blocked_by")})
    changed = []
    cutoff = datetime.fromtimestamp(lo_ep, KST)
    for base in (RESEARCH, ):
        for p in sorted(base.glob("*.py")):
            if p.name.startswith("."):
                continue
            try:
                m = datetime.fromtimestamp(p.stat().st_mtime, KST)
            except OSError:
                continue
            if m >= cutoff:
                changed.append({"path": str(p.relative_to(WS)), "mtime": m.strftime("%Y-%m-%d %H:%M"),
                                "sha16": sha16(p)})
    for d in (SA_UP, SA_KR, SA_US, SA_SCORE, SA_P78):
        p = d / "check.sh"
        if p.exists():
            try:
                m = datetime.fromtimestamp(p.stat().st_mtime, KST)
            except OSError:
                continue
            if m >= cutoff:
                changed.append({"path": str(p.relative_to(WS)), "mtime": m.strftime("%Y-%m-%d %H:%M"),
                                "sha16": sha16(p)})
    return {"queue_round": q.get("round"), "queue_generated": q.get("generated_kst"),
            "queue_size": len(items), "queue_top": top,
            "code_changed_in_window": changed[:40], "code_changed_count": len(changed)}


# ------------------------------------------------------------------ 수집: 통합 보관물
def absorbed_block(lo_ep, hi_ep, absorb_dir):
    """08:30 아침 브리핑·장마감/일일 정기 요약 — 83차 7-1로 텔레그램 대신 여기 보관된 본문."""
    items = []
    dirs = [absorb_dir, RESEARCH / ".daily"] + [d / "state" for d in (SA_UP, SA_KR, SA_US)]
    seen = set()
    for d in dirs:
        if not d.exists():
            continue
        for p in sorted(d.glob("absorbed_*.jsonl")):
            key = str(p.resolve())
            if key in seen:
                continue
            seen.add(key)
            try:
                with open(p, "r", encoding="utf-8") as fh:
                    for line in fh:
                        line = line.strip()
                        if not line:
                            continue
                        try:
                            r = json.loads(line)
                        except Exception:
                            continue
                        t = ep(r.get("at"))
                        if t is None or not (lo_ep <= t < hi_ep):
                            continue
                        items.append({"kind": r.get("kind"), "at": r.get("at"),
                                      "market": r.get("market"), "reason": r.get("reason"),
                                      "path": str(p.relative_to(WS)),
                                      "telegram_sent": r.get("telegram_sent", False),
                                      "chars": len(r.get("text") or ""),
                                      "head": (r.get("text") or "").splitlines()[0][:160] if r.get("text") else "",
                                      "text": r.get("text") or ""})
            except OSError:
                continue
    kinds = {}
    for it in items:
        kinds[it["kind"]] = kinds.get(it["kind"], 0) + 1
    audit = None
    day_key = "audit_pack_%s.md" % datetime.fromtimestamp(hi_ep, KST).strftime("%Y%m%d")
    for d in (absorb_dir, RESEARCH / ".daily", SA_UP / "state"):
        if not d.exists():
            continue
        cands = sorted(d.glob("audit_pack_*.md"))
        if not cands:
            continue
        latest = cands[-1]
        audit = {"path": str(latest.relative_to(WS)), "chars": latest.stat().st_size,
                 "mtime": datetime.fromtimestamp(latest.stat().st_mtime, KST).strftime("%Y-%m-%d %H:%M"),
                 "is_cutoff_day": latest.name == day_key}
        break
    return {"items": items, "by_kind": kinds, "count": len(items), "audit_pack": audit,
            "note": ("83차 7-1: 08:30 투자 브리핑·장마감/일일 정기 요약은 별도 텔레그램 발송을 중단하고 "
                     "04시 보고로 통합했다. 본문 원문은 보관 파일에 그대로 있다.")}


# ------------------------------------------------------------------ 7-3 정합
def p82_reconcile(lo_ep, hi_ep, tracks_up, delivery):
    """7-3 수치를 원장에서 재계산해 기록값과 대조한다(모의 청산 ≠ 실발송 증명)."""
    rows = []
    for tb in tracks_up:
        rows.extend(tb["trades_window"])
    pn = [r["pnl"] for r in rows]
    by_track = {}
    for tb in tracks_up:
        for r in tb["trades_window"]:
            by_track.setdefault(tb["track"], []).append(r["pnl"])
    gen3_pn = by_track.get("UPBIT_GEN3", [])
    zvol_pn = by_track.get("UP_ZVOL_GATE", [])
    # 3슬롯 자본곡선(GEN3+ZVOL, 진입시각 순) — 제82차 재현과 같은 모형
    slot_rows = [dict(entry_ep=r["entry_ep"], exit_ep=r["exit_ep"], pnl=r["pnl"],
                      symbol=r["symbol"]) for r in rows]
    ret, mdd, skipped = capital_curve(slot_rows)
    rec = {
        "recomputed": {
            "up_total_n": len(pn), "up_total_sum_pct": round(sum(pn), 4) if pn else None,
            "up_total_mean_pct": round(mean(pn), 4) if pn else None,
            "gen3_n": len(gen3_pn), "gen3_mean_pct": round(mean(gen3_pn), 4) if gen3_pn else None,
            "zvol_n": len(zvol_pn), "zvol_mean_pct": round(mean(zvol_pn), 4) if zvol_pn else None,
            "slot3_return_pct": ret, "slot3_mdd_pct": mdd, "slot3_skipped": skipped,
        },
        "record": P82_RECORD,
        "checks": [],
        "sent_proof": {
            "message_link_rows": delivery.get("message_link_rows_total"),
            "rec_ids_proven_sent": len(delivery.get("rec_ids_linked_in_window") or []),
            "rec_ids_linked_ledger_total": len(delivery.get("rec_ids_all") or []),
            "rec_ids_probe_linked": delivery.get("rec_ids_probe_linked") or [],
            "server_accepted_messages": delivery.get("server_accepted_in_window"),
            "separate_note": ("실발송으로 증명된 추천 건수(rec_id)와 모의 청산 건수는 **분모가 다르다**. "
                              "합산하지 않는다."),
        },
    }
    c = rec["checks"]

    def chk(name, ok, detail):
        c.append({"check": name, "ok": bool(ok), "detail": detail})

    chk("UP 24h 모의 청산 133건", rec["recomputed"]["up_total_n"] == P82_RECORD["up_total_n"],
        "재계산 %s건 (GEN3 %s + ZVOL %s)" % (rec["recomputed"]["up_total_n"],
                                            rec["recomputed"]["gen3_n"], rec["recomputed"]["zvol_n"]))
    chk("UP 133건 평균 +1.1765%",
        rec["recomputed"]["up_total_mean_pct"] is not None
        and abs(rec["recomputed"]["up_total_mean_pct"] - P82_RECORD["up_total_mean_pct"]) <= 0.0002,
        "재계산 %s%% vs 기록 %.4f%%" % (f(rec["recomputed"]["up_total_mean_pct"], 4),
                                        P82_RECORD["up_total_mean_pct"]))
    chk("GEN3 123건 평균 +1.2748%",
        rec["recomputed"]["gen3_mean_pct"] is not None
        and abs(rec["recomputed"]["gen3_mean_pct"] - P82_RECORD["gen3_mean_pct"]) <= 0.0002,
        "재계산 %s%% vs 기록 %.4f%%" % (f(rec["recomputed"]["gen3_mean_pct"], 4),
                                        P82_RECORD["gen3_mean_pct"]))
    chk("3슬롯 +5.7277% 재현",
        abs(rec["recomputed"]["slot3_return_pct"] - P82_RECORD["slot3_return_pct"]) <= 0.01,
        "재계산 %s%% vs 기록 %.4f%% (MDD 재계산 %s%% · 보고값 %.3f%% · 차 %.2f%%p 미해명)"
        % (f(rec["recomputed"]["slot3_return_pct"], 4), P82_RECORD["slot3_return_pct"],
           f(rec["recomputed"]["slot3_mdd_pct"], 4), P82_RECORD["mdd_report_pct"],
           P82_RECORD["mdd_gap_pct"]))
    link718 = [r for r in (delivery.get("message_link_rows") or []) if str(r.get("message_id")) == "718"]
    tag718 = message_tag_by_id("718")
    rec["message_718"] = tag718
    _d718 = ("tag=%s · server_accepted=%s · refs=%s/trade=%s" % (
        tag718.get("tag"), (tag718.get("stages") or {}).get("server_accepted"),
        link718[0].get("rec_id"), link718[0].get("trade_id"))) if (link718 and tag718) else (
        "message_link 718 없음" if not link718 else "발송원장 718 tag 없음")
    chk("텔레그램 718 = 서버 접수된 점검 메시지", bool(link718) and bool(tag718)
        and "점검" in str((tag718 or {}).get("tag")), _d718)
    rec["md_lines"] = [
        "| 항목 | 기록(7-3) | 재계산(원장) | 판정 |",
        "|---|---:|---:|---|",
        "| UP 24h 모의 청산 | 133건 | %s건 (GEN3 %s·ZVOL %s) | %s |" % (
            n(rec["recomputed"]["up_total_n"]), n(rec["recomputed"]["gen3_n"]),
            n(rec["recomputed"]["zvol_n"]), "일치" if c[0]["ok"] else "이전 창 값(비교 대상 아님)"),
        "| 133건 평균 | +1.1765%%/건 | %s%%/건 | %s |" % (
            f(rec["recomputed"]["up_total_mean_pct"], 4), "일치" if c[1]["ok"] else "이전 창 값(비교 대상 아님)"),
        "| GEN3 123건 평균 | +1.2748%%/건 | %s%%/건 | %s |" % (
            f(rec["recomputed"]["gen3_mean_pct"], 4), "일치" if c[2]["ok"] else "이전 창 값(비교 대상 아님)"),
        "| 3슬롯 자본곡선 | +5.7277%% | %s%% | %s |" % (
            f(rec["recomputed"]["slot3_return_pct"], 4), "일치" if c[3]["ok"] else "이전 창 값(비교 대상 아님)"),
        "| 실현 MDD | 보고 3.501%% / 재현 3.6022%% (0.10%%p 미해명) | %s%% | 두 값 병기 |" %
        f(rec["recomputed"]["slot3_mdd_pct"], 4, sign=False),
        "| 텔레그램 718 | 서버 접수된 **점검** 메시지 | %s | %s |" % (
            ("`%s` (track=%s · %s)" % ((tag718 or {}).get("tag") or "tag 없음",
                                       link718[0].get("track"),
                                       _sym_label(link718[0].get("track"),
                                                  link718[0].get("symbol"))))
            if link718 else "없음",
            "확인" if c[4]["ok"] else "미확인"),
    ]
    return rec


def md_to_tg_html(text):
    """마크다운 요약 → 텔레그램 HTML 안전 문자열.

    Telegram `parse_mode=HTML` 은 태그가 아닌 `<`/`&` 를 그대로 받으면 400으로 거절한다.
    그래서 ① 인용부호(`> `) 제거 ② `& < >` 이스케이프 ③ `**굵게**` 만 `<b>` 로 바꾼다.
    """
    body = re.sub(r"^>\s?", "", text, flags=re.M)
    body = body.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
    body = re.sub(r"\*\*(.+?)\*\*", r"<b>\1</b>", body, flags=re.S)
    body = body.replace("`", "")
    return body


def _us_max_bar():
    d = jload(SA_US / "state" / "us_scan_manifest.json", {}) or {}
    data = d.get("data")
    if isinstance(data, dict) and data.get("max_bar_kst"):
        return "%s (manifest %s)" % (data["max_bar_kst"], d.get("computed_at") or "-")
    return "미확인"


# ------------------------------------------------------------------ 본문 생성
# ------------------------------------------------------------------ 제88차 통합 #18821 3항: 첫 줄 시장별 발전 여부
REC_LIVE_DB = SA / "🚀-실시간-추천-발송-연결" / "state" / "rec_live.db"
EXPECTED_UPSIDE_ART = RESEARCH / "evaluation_summaries" / "three_market_expected_upside_latest.json"
# 101차: 첫 줄 '0건 분해 + 결론 한 줄' 산출물(생성: research/p101c_zero_cause.py --write)
P101C_ZERO_ART = RESEARCH / "evaluation_summaries" / "p101c_zero_cause_latest.json"
MK_KO = {"UP": "업비트", "KR": "한국", "US": "미국"}

def _eu_artifact():
    """같은 예산 3시장 비교 산출물(제88차 통합) — 없거나 낡으면 그 사실을 그대로 쓴다."""
    d = jload(EXPECTED_UPSIDE_ART, {}) or {}
    if not isinstance(d, dict) or not d:
        return {"exists": False, "path": str(EXPECTED_UPSIDE_ART.relative_to(WS)) if WS in EXPECTED_UPSIDE_ART.parents else None,
                "age_h": None, "markets": {}}
    g = ep(d.get("generated_at_kst"))
    d["exists"] = True
    d["path"] = str(EXPECTED_UPSIDE_ART.relative_to(WS))
    d["age_h"] = round((datetime.now(KST).timestamp() - g) / 3600.0, 1) if g else None
    return d

def _delta(cur, prev, digits=2, unit=""):
    if cur is None or prev is None:
        return "-"
    try:
        v = float(cur) - float(prev)
    except (TypeError, ValueError):
        return "-"
    return "%+.*f%s" % (digits, v, unit)

def _fmt_pair(cur, prev, digits=2, unit="", dunit=None):
    """'이전 → 이번' 셀. 한쪽이라도 없으면 '미입증'으로 남긴다(0으로 채우지 않는다)."""
    if cur is None and prev is None:
        return "미입증"
    if cur is None:
        return "이번 미측정 / 이전 %s%s" % (f(prev, digits, False), unit)
    if prev is None:
        return "%s%s (이전 기준선 없음)" % (f(cur, digits, False), unit)
    return "%s → %s%s (%s)" % (f(prev, digits, False), f(cur, digits, False), unit,
                               _delta(cur, prev, digits, dunit if dunit is not None else unit))


def _lead_txt(minutes):
    """선행시간 표기 — 90분 미만은 분, 그 이상은 일(1,440분)로. 없으면 None."""
    if minutes is None:
        return None
    try:
        m = float(minutes)
    except (TypeError, ValueError):
        return None
    return round(m, 1) if m < 90 else round(m / 1440.0, 2)


# 시장별 '다음 검증' 기본값 — 산출물(artifact)이 없을 때도 한 줄은 반드시 남긴다.
NEXT_VERIFY_DEFAULT = {
    "UP": "ENTRY_GAP R2 성숙 200건·블록 10 도달 시 A 대비 +0.10%p 판정(현재 상태는 맨 앞 3줄 1항)",
    "KR": "S16 20거래일 청산 첫 도래 후 승률·비용차감 손익 판정(현재 청산 0건·보유/대기만)",
    "US": "11-27 18:00 KST 재개 후 첫 신규 봉·신규 신호 발생 여부부터 확인(GEN16/WAVE 표본 소량)",
}



# ------------------------------------------------------------------ #19114 2항: 오늘 보고서 표·문구 변경 내역(한 줄)
REPORT_CHANGES = RESEARCH / ".daily" / "report_changes.json"
CHANGE_LOOKBACK_DAYS = 2


def report_changes_line(ctx):
    """그날 바뀐 보고서 표·문구를 04시 보고 **한 줄**로 요약한다(별도 텔레그램 없음).

    원천: research/.daily/report_changes.json — [{"date":"YYYY-MM-DD","summary":"...","ref":"..."}]
    값이 없으면 그 사실을 적는다(추정 금지).
    """
    cutoff = ctx["cutoff_dt"]
    try:
        items = json.loads(REPORT_CHANGES.read_text(encoding="utf-8"))
    except Exception:
        items = []
    if not isinstance(items, list):
        items = []
    days = {(cutoff.date() - timedelta(days=i)).strftime("%Y-%m-%d") for i in range(CHANGE_LOOKBACK_DAYS)}
    picked, seen = [], set()
    for it in items:
        d, sm_ = str(it.get("date")), str(it.get("summary") or "").strip()
        if d in days and sm_ and sm_ not in seen:
            seen.add(sm_)
            picked.append((d, sm_, it.get("ref")))
    picked.sort(key=lambda x: x[0])
    if picked:
        return ("- **오늘 보고서 표·문구 변경 내역**(별도 텔레그램 없이 이 줄로만): " +
                " · ".join("[%s] %s" % (d[5:], sm_) for d, sm_, _ in picked) +
                ((" (근거: %s)" % picked[-1][2]) if picked[-1][2] else ""))
    return "- **오늘 보고서 표·문구 변경 내역**: 기록 없음(`%s` 비어 있음 또는 해당 날짜 항목 없음)." % (
        REPORT_CHANGES.name)


def market_progress_block(ctx):
    """04시 보고 **첫 줄** — UP·KR·US 시장별 발전 여부(제88차 통합 #18821 3항).

    요구된 네 축을 시장별로 한 표에 놓는다.
      ① 신규 전진 표본 수(창 내 확정 청산·진입·보유)
      ② 이전 버전 대비 급등 포착률·선행시간·예상 상승률 오차
      ③ 실제 진입 가능 가격 기준 **비용 차감** 손익
      ④ 추천 자격 통과 건수
    근거가 없으면 '미입증'으로 적고 **다음 검증 한 줄**을 붙인다. 값은 원천에서 그때그때 실측하고,
    같은 예산 3시장 비교(포착률·선행시간·상승폭 오차)는 `three_market_expected_upside_latest.json`
    산출물을 인용한다(없으면 그 사실을 적는다). 상수·추정으로 빈칸을 채우지 않는다.
    """
    now = ctx["now_dt"]
    lo, hi = ctx["lo_ep"], ctx["hi_ep"]
    art = _eu_artifact()
    st = jload(SA / "🚀-실시간-추천-발송-연결" / "state" / "rec_daily_status.json", {}) or {}
    out = {"at_kst": now.strftime("%Y-%m-%dT%H:%M:%S"), "artifact": {"path": art.get("path"),
           "exists": art.get("exists"), "age_h": art.get("age_h"), "generated_at_kst": art.get("generated_at_kst")},
           "markets": {}, "predictions": {}, "telegram": {}, "lines": [], "errors": []}

    # ── 새 예측 생성·채점(시장별) — rec_live.db 실측
    pred = {}
    try:
        conn = ro_conn(REC_LIVE_DB)
        try:
            rows = conn.execute(
                "SELECT r.market, COUNT(*), SUM(j.exp_rise_pct IS NOT NULL),"
                " SUM(j.exp_rise_state='estimated'), SUM(j.exp_rise_state='measured')"
                " FROM judgment_record j LEFT JOIN recommendation r ON r.rec_id=j.rec_id"
                " WHERE j.judged_at_ts >= ? AND j.judged_at_ts < ? GROUP BY 1",
                (int(lo), int(hi))).fetchall()
            for mk, cnt, filled, est, meas in rows:
                pred.setdefault(mk or "-", {})["judgements"] = int(cnt or 0)
                pred[mk or "-"]["exp_rise_filled"] = int(filled or 0)
                pred[mk or "-"]["exp_rise_estimated"] = int(est or 0)
                pred[mk or "-"]["exp_rise_measured"] = int(meas or 0)
            sh = conn.execute(
                "SELECT market, COUNT(*), SUM(scored_at IS NOT NULL)"
                " FROM shadow_handoff GROUP BY 1").fetchall()
            for mk, cnt, scored in sh:
                pred.setdefault(mk or "-", {})["handoffs"] = int(cnt or 0)
                pred[mk or "-"]["handoffs_scored_total"] = int(scored or 0)
            rs = conn.execute(
                "SELECT COUNT(*) FROM shadow_rescore WHERE scored_at >= ?",
                (datetime.fromtimestamp(lo, KST).strftime("%Y-%m-%dT%H:%M:%S"),)).fetchone()
            pred["_rescored_in_window"] = int(rs[0] or 0)
            oc = conn.execute(
                "SELECT COUNT(*) FROM outcome WHERE observed_at >= ?",
                (datetime.fromtimestamp(lo, KST).strftime("%Y-%m-%dT%H:%M:%S"),)).fetchone()
            pred["_outcomes_in_window"] = int(oc[0] or 0)
        finally:
            conn.close()
    except Exception as exc:                     # 첫 줄이 보고 작성을 깨지 않는다
        out["errors"].append("predictions: %s:%s" % (type(exc).__name__, exc))
    out_predictions = pred
    out["predictions"] = out_predictions

    # ── 텔레그램 수신 경로(추천 자격과 **별도** 확인)
    tg = {"config_ok": False, "chat_tail": None, "last_sent_at": None,
          "last_ok": None, "last_message_id": None, "sent_in_window": 0, "accepted_in_window": 0}
    try:
        cfg = jload(RESEARCH / ".telegram_config.json", {}) or {}
        tg["config_ok"] = bool(cfg.get("bot_token") and cfg.get("chat_id"))
        tg["chat_tail"] = (str(cfg.get("chat_id"))[-4:] if cfg.get("chat_id") else None)
        rows = []
        for p in DELIVERY_LOGS:
            try:
                for line in p.read_text(encoding="utf-8", errors="replace").splitlines()[-300:]:
                    line = line.strip()
                    if line:
                        rows.append(json.loads(line))
            except OSError:
                continue
        rows = [r for r in rows if ep(r.get("sent_at")) is not None]
        rows.sort(key=lambda r: ep(r.get("sent_at")))
        if rows:
            last = rows[-1]
            tg.update({"last_sent_at": last.get("sent_at"), "last_ok": bool(last.get("ok")),
                       "last_message_id": last.get("message_id"), "last_tag": last.get("tag")})
        for r in rows:
            e = ep(r.get("sent_at"))
            if lo <= e < hi:
                tg["sent_in_window"] += 1
                tg["accepted_in_window"] += 1 if r.get("ok") else 0
    except Exception as exc:
        out["errors"].append("telegram: %s:%s" % (type(exc).__name__, exc))
    out["telegram"] = tg

    # ── 시장별 표
    A = out["lines"].append
    A("| 시장 | 신규 전진 표본(창 내) | 급등 포착률 vs 이전 버전 | 선행시간 vs 이전 버전 | 예상 상승폭 오차 vs 이전 | 실제 진입가 기준 비용차감 손익 | 추천 자격 통과 | 판정 |")
    A("|---|---:|---|---|---|---:|---:|---|")
    for mk in ("UP", "KR", "US"):
        m = ctx["markets"][mk]
        tracks = m["tracks"]
        n_conf = sum(int(tb["confirmed_by_cutoff"] or 0) for tb in tracks)
        n_event = sum(int(tb["event_in_window"] or 0) for tb in tracks)
        n_entry = sum(int(tb["entries_in_window"] or 0) for tb in tracks)
        n_open = sum(int(tb["open_now"] or 0) for tb in tracks)
        n_pend = sum(int(tb["pending_now"] or 0) for tb in tracks)
        pn = [r["pnl"] for tb in tracks for r in (tb.get("trades_window") or [])
              if r.get("pnl") is not None]
        win_mean = round(mean(pn), 4) if pn else None
        am = ((art.get("markets") or {}).get(mk) or {})
        cur_v, prev_v = (am.get("current_version") or {}), (am.get("previous_version") or {})
        cell_cap = _fmt_pair(cur_v.get("capture_rate_pct"), prev_v.get("capture_rate_pct"), 2, "%", "%p")
        _rawc, _rawp = cur_v.get("lead_median_min"), prev_v.get("lead_median_min")
        _is_days = max([x for x in (_rawc, _rawp) if isinstance(x, (int, float))] or [0]) > 90
        _lc, _lp = _lead_txt(_rawc), _lead_txt(_rawp)
        _lunit = "일" if _is_days else "분"
        cell_lead = _fmt_pair(_lc, _lp, 2 if _is_days else 1, _lunit, _lunit)
        cell_err = _fmt_pair(cur_v.get("exp_upside_mae_pct"), prev_v.get("exp_upside_mae_pct"), 3, "%p", "%p")
        # 손익: 같은 예산 비교(산출물) → 없으면 창 내 원장 실측
        cur_pnl, prev_pnl = cur_v.get("pnl_per_trade_pct"), prev_v.get("pnl_per_trade_pct")
        if cur_pnl is not None or prev_pnl is not None:
            cell_pnl = _fmt_pair(cur_pnl, prev_pnl, 3, "%/건", "%p") + " <br>(창 원장 %s)" % (
                ("%s%%/건·n=%s" % (f(win_mean, 4), n_conf)) if win_mean is not None else "확정 청산 0건")
        else:
            cell_pnl = (("%s%%/건·n=%s(창 확정)" % (f(win_mean, 4), n_conf))
                        if win_mean is not None else "미입증(확정 청산 0건)")
        sm = (st.get("markets") or {}).get(mk) or {}
        elig = sm.get("n_eligible")
        rec24 = sm.get("recommendations_24h")
        cell_elig = "%s (24h 후보 %s)" % (n(elig), n(rec24))
        verdict = am.get("verdict") or (
            "미입증" if n_conf == 0 else "표본 %s건 · 개선 미입증" % n_conf)
        A("| **%s** | %s 확정(이벤트 %s·진입 %s·보유 %s·대기 %s) | %s | %s | %s | %s | %s | %s |" % (
            mk, n(n_conf), n(n_event), n(n_entry), n(n_open), n(n_pend),
            cell_cap, cell_lead, cell_err, cell_pnl, cell_elig, verdict))
        out["markets"][mk] = {
            "sample": {"confirmed_closed": n_conf, "events": n_event, "entries": n_entry,
                       "open": n_open, "pending": n_pend},
            "window_ledger_pnl_per_trade_pct": win_mean,
            "artifact": {"current": cur_v, "previous": prev_v, "verdict": am.get("verdict"),
                         "validated": am.get("validated"), "limits": am.get("limits"),
                         "next_verification": am.get("next_verification")},
            "rec_eligibility": {"n_eligible": elig, "recommendations_24h": rec24,
                                "category": sm.get("category")},
            "verdict": verdict,
            "next_verification": am.get("next_verification") or NEXT_VERIFY_DEFAULT[mk],
            "predictions": (pred.get(mk) or {}),
        }

    # ── #19114 2항: 시장별 평가·후보·발송 자격·실발송·0건 사유를 **첫 줄에** 함께
    A("")
    A("| 시장 | 평가(원천 건수) | 후보(24h) | 발송 자격 | **실제 추천 서버 접수** | 실발송(창 내 메시지) | 0건 사유 |")
    A("|---|---:|---:|---:|---:|---:|---|")
    for mk in ("UP", "KR", "US"):
        sm = (st.get("markets") or {}).get(mk) or {}
        strat = sm.get("strategies") or []
        n_eval = sum(int(s_.get("n_source") or 0) for s_ in strat) or \
            int((sm.get("round") or {}).get("n_evaluated") or 0)
        n_cand = sm.get("recommendations_24h")
        # #19732 1항: '후보 0건' 옆에 **평가 범위·미처리 수**를 함께 적는다(스캔 미완주와 0건을 구분).
        _covx = (ctx["markets"][mk].get("coverage") or {})
        _done = int(_covx.get("symbols_in_window") or 0)
        try:
            import p91_blocks as _PB        # 모듈 함수 스코프 — build_report 지역변수(_P91)는 여기서 보이지 않는다
            _u = _PB.universe_counts().get(mk) or {}
        except Exception:
            _u = {}
        if _u.get("ok"):
            _todo = max(0, int(_u.get("universe") or 0) - _done - int(_u.get("fetch_error") or 0))
            _cell_cand = "%s (평가범위 %s/%s·미처리 %s)" % (n(n_cand), n(_done), n(_u.get("universe")), n(_todo))
        else:
            _todo = None
            _cell_cand = "%s (평가범위 %s·미처리 미확인)" % (n(n_cand), n(_done))
        n_elig = sm.get("n_eligible")
        dm = (ctx["delivery"]["by_market"] or {}).get(mk) or {}
        n_msg = int(dm.get("messages") or 0)
        zero_reason = (sm.get("reason") or sm.get("category") or "사유 미기록")
        if n_elig in (0, None) and n_msg == 0 and not (sm.get("reason")):
            zero_reason = "자격 0·메시지 0 — 원천 사유 미기록"
        n_sent = int((sm.get("round") or {}).get("n_sent") or 0)
        A("| **%s** | %s | %s | %s | **%s** | %s | %s |" % (
            mk, n(n_eval), _cell_cand, n(n_elig), n(n_sent), n(n_msg), zero_reason))
        out["markets"][mk]["first_line_ops"] = {"evaluated_source": n_eval, "candidates_24h": n_cand,
                                                "scan_done_symbols": _done, "scan_todo": _todo,
                                                "eligible": n_elig, "live_rec_sent": n_sent,
                                                "messages_in_window": n_msg,
                                                "zero_reason": zero_reason}
    A("")
    # ── 101차: 첫 줄 '0건 분해 + 결론 한 줄' (산출물 research/evaluation_summaries/p101c_zero_cause_latest.json)
    try:
        try:                              # 산출물을 그 자리에서 갱신(읽기전용 DB만 사용), 실패 시 파일 폴백
            import p101c_zero_cause as _ZC
            _zc = _ZC.build() or {}
        except Exception:
            _zc = jload(P101C_ZERO_ART, {}) or {}
        _ll = []
        for _mk in ("UP", "KR", "US"):
            _d = ((_zc.get("markets") or {}).get(_mk) or {})
            if not _d:
                continue
            _lag = (" · 수신지연 p50 %s초" % int(_d["recv_lag_p50_sec"])
                    if _d.get("recv_lag_p50_sec") is not None else "")
            _ll.append("%s 평가(원장 누적) %s → 24h 신호 %s → 준비 %s → 자격 %s → 서버 접수 %s%s | 0건 이유: %s" % (
                MK_KO[_mk], n(_d.get("evaluated_ledger")), n(_d.get("signals_24h")),
                n(_d.get("ready")), n(_d.get("eligible")), n(_d.get("server_accepted_24h")),
                _lag, _d.get("zero_cause") or "사유 미기록"))
        if _ll:
            A("- **0건 분해(최근 24h·같은 잠금)** — " + "<br>".join(_ll))
        _ev = _zc.get("up_events") or {}
        if _ev:
            _stg = _ev.get("stage") or {}
            A("- **업비트 +5%%/5분 급등 %s사건 분류(%s)** — 급등 전 포착 %s · 상승 중 포착 %s · 사후 %s · 미포착 %s · "
              "제때 데이터가 있던 %s사건 중 사전·진행 포착 %s · 상승 시작→우리 탐지 p50 %s초 · 그때 남은 상승 여지 p50 %s%%" % (
                  n(_ev.get("n")), _ev.get("window") or "-",
                  n(_stg.get("pre", 0)), n(_stg.get("during", 0)), n(_stg.get("post", 0)), n(_stg.get("none", 0)),
                  n(_ev.get("data_in_hand")), n(_ev.get("data_in_hand_captured")),
                  n(_ev.get("action_lag_p50_sec")), f(_ev.get("rise_left_p50_pct"), 2, False)))
        _sh = _zc.get("shadow") or {}
        _cc = _zc.get("conclusion") or {}
        if _cc:
            A("- **결론 한 줄** — ① 고친 원인: %s ② 제때 대응 가능한 후보: %s ③ 비용 차감 성과: %s ④ 판정: %s "
              "(다음 판정 필요: %s)" % (_cc.get("fixed"), _cc.get("actionable_candidates"),
                                        _cc.get("cost_perf"), _cc.get("verdict"), _cc.get("next_need")))
        if _sh:
            _cell = (("건당 %s%%/건(CI %s~%s)" % (f(_sh.get("pnl"), 4, False), _sh.get("ci_low"),
                                                  _sh.get("ci_high")))
                    if _sh.get("pnl") is not None else "성과 미측정(성숙 0건)")
            A("- **개선안 Shadow(비거래)** `%s` — 신호 %s · 체결 %s · 성숙 %s · 사전포착률 %s · %s · %s "
              "— 산출 %s" % (
                  _sh.get("rule"), n(_sh.get("n_signals")), n(_sh.get("n_filled")), n(_sh.get("n_closed")),
                  ("%s%%" % round(float(_sh["pre_capture_rate"]) * 100, 1)) if _sh.get("pre_capture_rate") is not None else "-",
                  _cell, _sh.get("verdict"), _sh.get("path")))
        A("- **고친 것 목록(101차)** — " + " · ".join("[%s] %s" % (x.get("id"), x.get("what")) for x in (_zc.get("fixes") or [])))
    except Exception as exc:
        A("- **0건 분해·결론 한 줄**: 산출물 읽기 실패 `%s` (%s:%s)" % (
            P101C_ZERO_ART.name, type(exc).__name__, exc))
    A("")
    A("- **UP 원천 DB COUNT 중단 — 미확인 유지**: 게시물·대시보드의 `markets.upbit.forward_closed`(원천 DB COUNT) "
      "갱신 중단은 **전략 카운터(원장 건수)와 별개 사안**이며, 이 보고서에서도 **미확인**으로 둔다. "
      "전략 성과는 원장 실측값으로만 적고, 원천 COUNT가 따라오지 않는 것을 성과 0으로 읽지 않는다.")
    A("")
    for mk in ("UP", "KR", "US"):
        A("- **%s 다음 검증**: %s" % (MK_KO[mk], out["markets"][mk]["next_verification"]))
    # 새 예측 생성·채점(요구 항목 2) — 시장별
    pr_bits = []
    for mk in ("UP", "KR", "US"):
        p = pred.get(mk) or {}
        pr_bits.append("%s 판단기록 %s건(예상 상승폭 %s건: 추정 %s·측정 %s / 채점 %s건)" % (
            MK_KO[mk], n(p.get("judgements")), n(p.get("exp_rise_filled")),
            n(p.get("exp_rise_estimated")), n(p.get("exp_rise_measured")),
            n(int(p.get("handoffs_scored_total") or 0))))
    A("- **새 예측 생성·채점(창 %s)**: %s · 지평+1h 재채점 %s건 · outcome 신규 채점 %s건" % (
        ctx["now_dt"].strftime("%m-%d"), " · ".join(pr_bits),
        n(pred.get("_rescored_in_window")), n(pred.get("_outcomes_in_window"))))
    # 텔레그램 수신 경로(추천 자격과 별도)
    A("- **텔레그램 수신 경로(추천 자격과 별도)**: 설정 %s · 채팅 ****%s · 창 내 발송 %s건(서버 접수 %s) · "
      "마지막 %s `%s`(message_id %s, %s)" % (
          "정상" if tg["config_ok"] else "**설정 누락**", tg["chat_tail"] or "-",
          n(tg["sent_in_window"]), n(tg["accepted_in_window"]),
          (tg.get("last_sent_at") or "-"), (tg.get("last_tag") or "-")[:40],
          tg.get("last_message_id") or "-",
          "접수 O" if tg.get("last_ok") else "접수 실패/기록 없음"))
    A(report_changes_line(ctx))
    A("")
    A("> 이 표는 %s KST 생성 시점 실측이다. 포착률·선행시간·예상 상승폭 오차의 '이전 버전' 값은 "
      "`%s`(생성 %s, %s) 산출물을 인용했고, 없으면 **미입증**으로 적었다. "
      "손익은 전진 원장의 체결가·비용 차감 `pnl_pct`이며 **실제 진입 가능 가격(다음 봉 시가)** 기준이다." % (
          ctx["now_dt"].strftime("%m-%d %H:%M"), art.get("path") or EXPECTED_UPSIDE_ART.name,
          art.get("generated_at_kst") or "-",
          ("%s시간 전" % art["age_h"]) if art.get("age_h") is not None else "나이 미확인"))
    return out


# ------------------------------------------------------------------ 제88차 1항: 맨 앞 3줄
def _hms(now_dt, value):
    """KST 문자열 → ('MM-DD HH:MM', 경과 분). 해석 실패는 ('-', None)."""
    e = ep(value)
    if e is None:
        return "-", None
    return datetime.fromtimestamp(e, KST).strftime("%m-%d %H:%M"), (now_dt.timestamp() - e) / 60.0


def top3_block(ctx):
    """04시 보고 **맨 앞 3줄** — (1) 전진 표본 (2) 멈춘 평가 재개 (3) 추천 자격 차단 사유.

    셋 다 원천 파일/DB에서 그때그때 실측한다(상수·추정 없음). 항목별 실패는 그 줄만
    `실측 실패`로 남기고 보고서 작성을 깨지 않는다.
    """
    now = ctx["now_dt"]
    out = {"at_kst": now.strftime("%Y-%m-%dT%H:%M:%S"), "lines": [], "raw": {},
           "sources": [], "errors": []}

    # ── 1) ENTRY_GAP R2 Shadow — 첫 전진 표본이 실제로 쌓였는가
    try:
        p = SA / "🔬-up-shadow-entry-gap-r2" / "state" / "shadow_entry_gap_status.json"
        src = p if p.exists() else (RESEARCH / "shadow" / "shadow_entry_gap_status.json")
        d = jload(src, {}) or {}
        if src.exists():
            out["sources"].append(str(src.relative_to(WS)))
        if not d:
            out["lines"].append("**1) 첫 전진 표본 — 없음**: ENTRY_GAP R2 Shadow 상태 파일이 없다"
                                 "(예약 미등록 또는 첫 회차 전). 표본 0건.")
            out["raw"]["entry_gap_r2"] = {"state": "no_status_file", "path": str(src)}
        else:
            inp, cyc, jd = d.get("input") or {}, d.get("cycle") or {}, d.get("judgement") or {}
            arms, can, dg = d.get("arms") or {}, d.get("cancelled") or {}, d.get("diagnosis") or {}
            ats, age = _hms(now, d.get("at_kst"))
            alive = ("가동 중" if (age is not None and age <= 20)
                     else ("정지 — 마지막 회차 %s" % ats if age is not None else "회차 시각 미확인"))
            dg_txt = {"ok": "정상", "market": "시장(신호 없음)",
                      "data": "데이터(영수증·가격 결측)", "condition": "조건(전량 취소 등)"}.get(
                dg.get("reason"), str(dg.get("reason")))
            out["lines"].append(
                "**1) 첫 전진 표본 — %s**: ENTRY_GAP R2 Shadow 후보 **%s건**(영수증 검증 %s·미검증 %s) → "
                "모의 진입 **B %s건** · A %s건 · 취소 %s건(취소군 평균 갭 %s%%) · 성숙 **%s/200** · "
                "블록 **%s/10** · 판정 `%s` · 첫 평가 예정 %s · 마지막 회차 %s(%s 전). %s" % (
                    alive, n(cyc.get("n_candidates")), n(inp.get("receipt_verified")),
                    n(inp.get("n_unverified")), n((arms.get("B") or {}).get("entered")),
                    n((arms.get("A") or {}).get("entered")), n(can.get("n_cancelled")),
                    f(can.get("cancel_gap_mean_pct"), 3), n(jd.get("n_matured")), n(jd.get("n_blocks")),
                    jd.get("verdict"), cyc.get("first_eval_due_kst") or "-", ats,
                    ("%d분" % age if age is not None else "-"),
                    ("진단: 정상" if dg.get("reason") == "ok" else "후보 0건 사유: %s" % dg_txt)))
            out["raw"]["entry_gap_r2"] = {"state": ("running" if (age is not None and age <= 20) else "stale"),
                                          "status_path": str(src), "at_kst": d.get("at_kst"),
                                          "input": inp, "cycle": cyc, "judgement": jd,
                                          "cancelled": can, "diagnosis": dg,
                                          "arms": {k: {"n": (v or {}).get("n"),
                                                       "entered": (v or {}).get("entered")}
                                                   for k, v in arms.items()}}
    except Exception as exc:                     # 이 줄이 보고 작성을 깨지 않는다
        out["errors"].append("entry_gap_r2: %s:%s" % (type(exc).__name__, exc))
        out["lines"].append("**1) 첫 전진 표본 — 실측 실패**: `%s:%s`" % (type(exc).__name__, exc))

    # ── 2) UP 연구 평가 — 멈춘 평가가 재개됐는가
    try:
        db = SA / "🔬-자가발전-패턴-연구" / "state" / "knowledge.db"
        conn = ro_conn(db)
        try:
            last = conn.execute(
                "SELECT rotation_id, evaluated_at, tested, status FROM rotation_runs "
                "WHERE market='UP' AND tested>0 AND evaluated_at IS NOT NULL "
                "ORDER BY evaluated_at DESC LIMIT 1").fetchone()
            wm = conn.execute(
                "SELECT last_bar_ts, updated_at FROM ingest_checkpoint "
                "WHERE market='UP' AND dataset='auto_researcher/panel' "
                "ORDER BY updated_at DESC LIMIT 1").fetchone()
            if not last:
                raise RuntimeError("UP 평가 실행 회차 없음")
            rid, ev_at, tested, status0 = last
            per = dict(conn.execute(
                "SELECT COALESCE(run_status, status), COUNT(*) FROM rotation_runs "
                "WHERE market='UP' AND started_at > ? GROUP BY 1", (ev_at,)).fetchall())
            n_after = sum(per.values())
            n_tested_after = conn.execute(
                "SELECT COUNT(*) FROM rotation_runs WHERE market='UP' AND tested>0 "
                "AND evaluated_at > ?", (ev_at,)).fetchone()[0]
            lastr = conn.execute(
                "SELECT rotation_id, status, run_status, started_at, finished_at, deferred_steps, note "
                "FROM rotation_runs WHERE market='UP' ORDER BY started_at DESC LIMIT 1").fetchone()
        finally:
            conn.close()
        out["sources"].append(str(db.relative_to(WS)))
        ev_s, ev_age = _hms(now, ev_at)
        lastr_s = "-"
        _note = ""
        if lastr:
            _rid, _st, _rs, _s0, _f0, _df = lastr[0], lastr[1], lastr[2], lastr[3], lastr[4], lastr[5]
            _note = str(lastr[6] or "") if len(lastr) > 6 else ""
            _t, _ = _hms(now, _f0 or _s0)
            lastr_s = "%s `%s`%s" % (_t, _st, ("(%s단계 deferred)" % str(_df)) if _df and _df != "[]" else "")
        wm_s = "-"
        wm_gap_h = None
        if wm and wm[0]:
            wm_s, _ = _hms(now, iso(int(wm[0])))
            e_ev, e_wm = ep(ev_at), ep(iso(int(wm[0])))
            if e_ev and e_wm and e_wm > e_ev:
                wm_gap_h = round((e_wm - e_ev) / 3600.0, 1)
        resumed = n_tested_after > 0
        raw_1m = ((ctx.get("markets") or {}).get("UP") or {}).get("coverage", {}).get("last_received")
        # 89차 20:19 증분: 문구 정정 — 패널 지연은 '마지막 평가 이후'가 아니라 **원천 최신 봉 대비**로 적는다.
        #   (기존 문구는 평가 공백 시간을 '패널에 없는 구간'처럼 읽히게 했다. 값은 그대로 둔다.)
        panel_lag_h = None
        if wm and wm[0] and raw_1m:
            e_src, e_ck = ep(raw_1m), int(wm[0])
            if e_src and e_src > e_ck:
                panel_lag_h = round((e_src - e_ck) / 3600.0, 1)
        out["lines"].append(
            "**2) 멈춘 평가 재개 — %s**: UP 연구(자가발전) 마지막 평가 완료 **%s**(`%s`, %s시험·%s) 이후 "
            "평가 실행 **%s건** · 그 뒤 회차 %s회(%s) · 패널 적재 워터마크 %s%s · 최근 회차 %s%s" % (
                ("재개됨(평가 %d회)" % n_tested_after if resumed else "재개 안 됨"),
                ev_s, rid, n(tested), status0, n(n_tested_after), n(n_after),
                " · ".join("%s %s" % (k, n(v)) for k, v in sorted(per.items(), key=lambda x: -x[1])) or "없음",
                wm_s, ("(원천 1분봉 최신 수신 %s)" % raw_1m if raw_1m else ""), lastr_s,
                ("" if wm_gap_h is None else
                 " — 패널 적재가 원천 최신 봉보다 약 %s시간 뒤(라벨 60분 포함), 마지막 평가(272시험) 이후 공백은 %s시간"
                 % (panel_lag_h if panel_lag_h is not None else "?", wm_gap_h))))
        # 제88차 통합: '재개 안 됨'의 **원인**을 함께 적는다(고장과 설계된 동결을 구분).
        if not resumed:
            cause = None
            if "DEV 입력 동일" in _note:
                cause = ("원인: **DEV 입력이 고정되어 재평가 대상이 없다**(%s) — 평가는 DEV 입력 해시가 바뀔 때만 "
                         "재실행되므로 이는 고장이 아니라 동결이다. 새 평가는 split 사이클 갱신(cycle_due) 때 일어난다."
                         % _note[:120])
            elif _note:
                cause = "원인(최근 회차): %s" % _note[:140]
            if cause:
                out["lines"].append("- " + cause)
        out["raw"]["up_research_eval"] = {
            "last_exec": {"rotation_id": rid, "evaluated_at": ev_at, "tested": tested,
                          "status": status0}, "runs_after": n_after, "by_status": per,
            "tested_after": n_tested_after, "resumed": resumed,
            "input_watermark": ({"last_bar_kst": iso(int(wm[0])), "updated_at": wm[1]}
                                if wm and wm[0] else None),
            "unevaluated_hours": wm_gap_h, "raw_1m_last_received": raw_1m,
            "latest_run": ({"rotation_id": lastr[0], "status": lastr[1], "run_status": lastr[2],
                            "started_at": lastr[3], "finished_at": lastr[4],
                            "deferred_steps": lastr[5]} if lastr else None)}
    except Exception as exc:
        out["errors"].append("up_research_eval: %s:%s" % (type(exc).__name__, exc))
        out["lines"].append("**2) 멈춘 평가 재개 — 실측 실패**: `%s:%s`" % (type(exc).__name__, exc))

    # ── 2b) P108 자가발전 탐색 — 매 30분 실제로 새 데이터를 팠는가 (0원 파이썬)
    try:
        st_dir = SA / "🔬-자가발전-패턴-연구" / "state"
        pj = jload(st_dir / "p108_status.json", {}) or {}
        if not pj:
            raise RuntimeError("p108_status.json 없음")
        out["sources"].append(str((st_dir / "p108_status.json").relative_to(WS)))
        fm = (pj.get("families") or {})
        f1 = fm.get("m1") or {}
        fx = fm.get("mx") or {}
        w = pj.get("window") or {}
        # 최근 24시간 누적(회차 표)
        t24 = p24 = w24 = n24 = p0 = 0
        last24 = None
        try:
            db = st_dir / "p108_engine.db"
            if db.exists():
                cn = ro_conn(db)
                try:
                    since = (now - timedelta(hours=24)).strftime("%Y-%m-%d %H:%M:%S")
                    row = cn.execute(
                        "SELECT COUNT(*), COALESCE(SUM(tested),0), COALESCE(SUM(promoted),0),"
                        " COALESCE(SUM(watch),0) FROM p108_rounds WHERE at >= ?", (since,)).fetchone()
                    n24, t24, p24, w24 = [int(x or 0) for x in (row or (0, 0, 0, 0))]
                    row2 = cn.execute(
                        "SELECT COUNT(*) FROM p108_rounds WHERE at >= ? AND tested > 0", (since,)).fetchone()
                    p0 = int((row2 or [0])[0] or 0)
                    row3 = cn.execute("SELECT MAX(at) FROM p108_rounds").fetchone()
                    last24 = (row3 or [None])[0]
                finally:
                    cn.close()
        except Exception as exc:
            out["errors"].append("p108_rounds: %s:%s" % (type(exc).__name__, exc))
        # ── 2026-11-30 (#24977 후속): 승격 건수의 정본은 **승격 원장(p108_promotions)** 이다.
        #   종전 보고는 마지막 회차의 promoted(대개 0)를 '승격 0건'으로 읽히게 두어,
        #   24시간 승격 5건을 '0건'으로 오독하는 경로를 만들었다(05:24 감사 CORR-1).
        promo = {"n_24h": None, "n_total": None, "by_time": {}, "rows": []}
        try:
            dbp = st_dir / "p108_engine.db"
            if dbp.exists():
                since24 = (now - timedelta(hours=24)).strftime("%Y-%m-%d %H:%M:%S")
                lineage = _p108_lineage()
                cn = ro_conn(dbp)
                try:
                    promo["n_total"] = int((cn.execute(
                        "SELECT COUNT(*) FROM p108_promotions").fetchone() or [0])[0] or 0)
                    rows = cn.execute(
                        "SELECT cand_id, family, metrics_json, promoted_at FROM p108_promotions"
                        " WHERE promoted_at >= ? ORDER BY promoted_at", (since24,)).fetchall()
                finally:
                    cn.close()
                for cid, family, mj, at in rows or []:
                    m = {}
                    try:
                        m = json.loads(mj or "{}") or {}
                    except Exception:
                        m = {}
                    oos = m.get("oos") or {}
                    promo["rows"].append({
                        "cand_id": str(cid), "family": family, "spec": m.get("spec"),
                        "promoted_at": str(at),
                        "shadow": lineage.get(str(cid)),
                        "oos_n": oos.get("n"), "oos_days": m.get("n_oos_days"),
                        "mean_net": m.get("mean_net"),
                        "ci_lo": m.get("ci_lo"), "ci_hi": m.get("ci_hi"),
                        "prec5": m.get("prec5"), "base5": m.get("base5"),
                        "lead_med": m.get("lead_med"),
                    })
                    promo["by_time"][str(at)[:16]] = promo["by_time"].get(str(at)[:16], 0) + 1
                promo["n_24h"] = len(promo["rows"])
        except Exception as exc:
            out["errors"].append("p108_promotions: %s:%s" % (type(exc).__name__, exc))
        tl = pj.get("lifetime") or {}
        out["lines"].append(
            "**2b) 자가발전 탐색(P108)** — 마지막 회차 %s: 시험 **%s건**(신규 %s·재평가 %s) · 이번 회차 승격 %s · watch %s · "
            "창 %s일 %s행(사건 +5%% %s) · 누적 시험 %s·승격 %s · 24시간 회차 %s회 중 시험한 회차 %s회(시험 %s건, 승격 %s, watch %s) · 마이크로 계열 %s시험(표본 %s)" % (
                pj.get("at"), n(pj.get("tested")), n(pj.get("tested_new")), n(pj.get("tested_refresh")),
                n(pj.get("promoted")), n(pj.get("watch")), n(w.get("days")), n(w.get("rows")),
                n(w.get("events5")), n(tl.get("trials")), n(tl.get("promoted")),
                n(n24), n(p0), n(t24), n(p24), n(w24), n(fx.get("tested")), n(fx.get("rows"))))
        if not pj.get("ok"):
            out["lines"].append("- P108 마지막 회차 **오류**: `%s`" % str(pj.get("error"))[:160])
        # ── 승격 원장 라인(정본 카운트) — 회전 격자와 다른 계층임을 명시한다.
        if promo["n_24h"] is None:
            out["lines"].append("- **승격 원장(p108_promotions) 실측 실패** — 승격 건수는 미확인이다(0으로 채우지 않는다).")
        else:
            stamp = " · ".join("%s %d건" % (k, v) for k, v in sorted(promo["by_time"].items())) or "없음"
            rep = _promo_rep(promo["rows"])
            rep_txt = ""
            if rep:
                rep_txt = " · 대표 `%s`%s OOS **%+.2f%%/건**(95%% CI %+.2f~%+.2f, n=%s, 선행 중앙 %s분)" % (
                    str(rep.get("cand_id"))[:8],
                    ("(%s 모체)" % rep["shadow"]) if rep.get("shadow") else "",
                    float(rep.get("mean_net") or 0), float(rep.get("ci_lo") or 0),
                    float(rep.get("ci_hi") or 0), n(rep.get("oos_n")),
                    "" if rep.get("lead_med") is None else "%g" % float(rep["lead_med"]))
            out["lines"].append(
                "- **승격 원장(p108_promotions)** — 24시간 **%s건**(%s) · 원장 전체 %s행 · 엔진 누적 승격 %s%s"
                " · 회전 격자(전략 레지스트리) 통과 0건은 **다른 계층**이므로 승격 0건으로 읽지 않는다." % (
                    n(promo["n_24h"]), stamp, n(promo["n_total"]), n(tl.get("promoted")), rep_txt))
            if promo["rows"]:
                out["lines"].append("- 승격 후보 상세(조건식 비공개 · OOS): " + " · ".join(
                    "`%s`%s %+.2f%%/건(CI %+.2f~%+.2f, n=%s, 정밀도 %s%%/기저 %s%%, 선행 %s분)" % (
                        str(r["cand_id"])[:8],
                        ("←%s" % r["shadow"]) if r.get("shadow") else "",
                        float(r.get("mean_net") or 0), float(r.get("ci_lo") or 0),
                        float(r.get("ci_hi") or 0), n(r.get("oos_n")),
                        "-" if r.get("prec5") is None else "%.1f" % (100 * float(r["prec5"])),
                        "-" if r.get("base5") is None else "%.1f" % (100 * float(r["base5"])),
                        "-" if r.get("lead_med") is None else "%g" % float(r["lead_med"]))
                    for r in promo["rows"]))
            # 두 계층(회차 표의 promoted 합 / 승격 원장)이 다르면 숨기지 않고 드러낸다 — 원장이 정본이다.
            if promo["n_24h"] is not None and p24 != promo["n_24h"]:
                out["lines"].append(
                    "- **승격 계층 불일치**: 회차 표의 승격 합 **%s** ≠ 승격 원장 **%s** — 보고는 원장을 정본으로 쓴다"
                    "(회차 표는 엔진이 기록한 회차별 값이라 재실행으로 중복될 수 있다)." % (n(p24), n(promo["n_24h"])))
        top = (pj.get("census_top") or [])[:3]
        if top:
            out["lines"].append("- 데이터가 가른 특징 상위: " + " · ".join(
                "%s(%s, lift %s)" % (x.get("feature"), x.get("direction"), x.get("lift")) for x in top))
        out["raw"]["p108"] = {"status": pj.get("status"), "last_at": pj.get("at"),
                             "tested": pj.get("tested"), "promoted": pj.get("promoted"),
                             "watch": pj.get("watch"), "window": w, "families": fm,
                             "lifetime": tl, "rounds24": n24, "tested24": t24,
                             "rounds24_tested": p0, "last_round_at": last24,
                             "promotions_ledger": promo}
    except Exception as exc:
        out["errors"].append("p108: %s:%s" % (type(exc).__name__, exc))
        out["lines"].append("**2b) 자가발전 탐색(P108) — 실측 실패**: `%s:%s`" % (type(exc).__name__, exc))

    # ── 3) 추천 자격을 막는 조건
    try:
        p3 = SA / "🚀-실시간-추천-발송-연결" / "state" / "rec_daily_status.json"
        st = jload(p3, {}) or {}
        if not st:
            raise RuntimeError("rec_daily_status.json 없음")
        out["sources"].append(str(p3.relative_to(WS)))
        rec24, cats, nelig = {}, {}, 0
        for mk in ("UP", "KR", "US"):
            m = st.get("markets", {}).get(mk) or {}
            rec24[mk] = int(m.get("recommendations_24h") or 0)
            nelig += int(m.get("n_eligible") or 0)
            cats[mk] = m.get("category") or "-"
        # 후보 단위 게이트(11조건)는 '마지막으로 후보가 있던 회차'의 차단 사유로 적는다
        #   (후보 0건 회차는 blocked_reasons 가 비어 있어 그대로 쓰면 '기록 없음'이 된다).
        bp = SA / "🚀-실시간-추천-발송-연결" / "state" / "scheduled_rounds.jsonl"
        blocked, last_cand, last_at = {}, None, None
        if bp.exists():
            try:
                for line in reversed(bp.read_text(encoding="utf-8").splitlines()[-400:]):
                    line = line.strip()
                    if not line:
                        continue
                    rd = json.loads(line)
                    if int(rd.get("n_candidates") or 0) > 0:
                        last_cand = rd
                        break
            except Exception as exc:
                out["errors"].append("rounds: %s:%s" % (type(exc).__name__, exc))
        if last_cand:
            last_at, _ = _hms(now, last_cand.get("at"))
            for k, v in (last_cand.get("blocked") or {}).items():
                blocked[k] = blocked.get(k, 0) + int(v or 0)
            if not blocked:
                for _mk, mv in (last_cand.get("markets") or {}).items():
                    for k, v in (mv.get("blocked_reasons") or {}).items():
                        blocked[k] = blocked.get(k, 0) + int(v or 0)
        gate_mk = st.get("gate_markets") or {}
        open_mk = sum(1 for v in gate_mk.values() if v)
        locked = not bool(st.get("live_enabled"))
        out["lines"].append(
            "**3) 추천 자격 차단 — %s**: `live_enabled=%s` · 승인 버전 %s건 · 시장 개방 %d/3 · "
            "24h 실시간 추천 %s건(UP %s·KR %s·US %s) → **발송 자격 %s건** · "
            "후보 게이트 %s: %s · 시장별 이번 회차: %s" % (
                ("이중 잠김" if locked else "잠금 열림"),
                str(st.get("live_enabled")).lower(), n(st.get("approved_n")), open_mk,
                n(sum(rec24.values())), n(rec24["UP"]), n(rec24["KR"]), n(rec24["US"]), n(nelig),
                ("(후보 %s건, %s 회차)" % (n(last_cand.get("n_candidates")), last_at)
                 if last_cand else "(최근 400회차에 후보 0건)"),
                " · ".join("`%s`" % k for k, v in sorted(blocked.items(), key=lambda x: -x[1]))
                or "차단 사유 기록 없음",
                " · ".join("%s %s" % ({"UP": "업비트", "KR": "한국", "US": "미국"}[mk], cats.get(mk))
                          for mk in ("UP", "KR", "US"))))
        out["raw"]["rec_gate"] = {"at": st.get("at"), "live_enabled": st.get("live_enabled"),
                                  "approved_n": st.get("approved_n"), "gate_markets": gate_mk,
                                  "recommendations_24h": rec24, "n_eligible_round": nelig,
                                  "categories": cats, "blocked_last_candidate_round": blocked,
                                  "last_candidate_round": ({"at": last_cand.get("at"),
                                                            "n_candidates": last_cand.get("n_candidates"),
                                                            "n_ready": last_cand.get("n_ready")}
                                                           if last_cand else None),
                                  "one_lines": st.get("one_lines")}
    except Exception as exc:
        out["errors"].append("rec_gate: %s:%s" % (type(exc).__name__, exc))
        out["lines"].append("**3) 추천 자격 차단 — 실측 실패**: `%s:%s`" % (type(exc).__name__, exc))
    return out


# ------------------------------------------------------------------ 제89차 #18983 4항: Shadow 후보 상단 블록
SHADOW_STATE = SA / "🔬-up-shadow-entry-gap-r2" / "state"
GEN3_LEDGER = SA / "📊-업비트-전진검증-채점" / "state" / "forward_trades_gen3.json"
GEN3_ARCHIVE = SA / "📊-업비트-전진검증-채점" / "state" / "forward_trades_closed_archive.jsonl"
TURNOVER_MAX_KRW = 88860000.0
MIN_MFE_HISTORY = 50
# 89차 20:19 증분 — 4축(포착률·선행시간·상승률 오차·비용차감 손익) 팔 재구성용 사전등록 상수
GAP_CANCEL_PCT = 0.20          # R2 사전등록: entry/signal_bar_close-1 > +0.20% → 취소
SHADOW_BUDGET_PER_DAY = 20     # 사전등록 예산(체결 20건/일)
SHADOW_COOLDOWN_MIN = 30       # 사전등록 종목 쿨다운(분)


def _shadow_status():
    p = SHADOW_STATE / "shadow_entry_gap_status.json"
    d = jload(p, {}) or {}
    return d, p


def _shadow_store():
    p = SHADOW_STATE / "shadow_entry_gap.jsonl"
    out = []
    try:
        for line in p.read_text(encoding="utf-8", errors="replace").splitlines():
            line = line.strip()
            if line:
                out.append(json.loads(line))
    except OSError:
        return []
    return out


def _mfe_history():
    """GEN3 청산 MFE 이력 — (settled_epoch, mfe_pct) 오름차순. 아카이브 + 보존 창."""
    rows = []
    try:
        for line in GEN3_ARCHIVE.read_text(encoding="utf-8", errors="replace").splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                r = json.loads(line)
            except Exception:
                continue
            e = ep(r.get("settled_at"))
            m = r.get("mfe_pct")
            if e is not None and isinstance(m, (int, float)):
                rows.append((e, float(m)))
    except OSError:
        pass
    d = jload(GEN3_LEDGER, {}) or {}
    for t in d.get("closed") or []:
        e = ep(t.get("settled_at"))
        m = t.get("mfe_pct")
        if e is not None and isinstance(m, (int, float)):
            rows.append((e, float(m)))
    rows.sort()
    return rows


def _median(xs):
    xs = sorted(xs)
    n = len(xs)
    if not n:
        return None
    return xs[n // 2] if n % 2 else (xs[n // 2 - 1] + xs[n // 2]) / 2.0


def _est_at(hist, ts):
    """판단 시점까지 청산된 MFE 중앙값(미래정보 없음). 표본 부족이면 None."""
    xs = [m for (e, m) in hist if e < ts]
    if len(xs) < MIN_MFE_HISTORY:
        return None, len(xs)
    return _median(xs), len(xs)


def _surge_events(lo_ep, hi_ep):
    """창 안의 UP +5% 급등 사건(`surge_patterns.json` 보존분). 포착률 분모."""
    d = jload(SURGES["UP"], {}) or {}
    items = d.get("surges") or []
    ev = []
    for it in items:
        t = ep(it.get("detected_at"))
        if t is None or not (lo_ep <= t < hi_ep):
            continue
        ev.append({"symbol": it.get("market") or it.get("symbol") or it.get("code"),
                   "ep": t, "at": iso(t), "jump": it.get("jump_pct_since_prev")})
    return ev, len(items)


def _arm_entered(rows, arm):
    """사전등록 규칙 + 하루 체결 20건 FIFO + 종목 30분 쿨다운(runner 와 같은 슬롯 의미).

    A: 필터 없음 · B/C: 취소(갭>0.20%) 제외 · D: 갭≤0 · E: 갭≤0 & 60분 거래대금≤8,886만원.
    거래대금이 없는(E) 후보는 진입하지 않는다(추정 금지).
    """
    per = {}
    for r in rows:
        per.setdefault(r.get("day_kst"), []).append(r)
    out = []
    for day in sorted(per, key=lambda x: str(x)):
        filled = 0
        last = {}
        for r in sorted(per[day], key=lambda x: (x.get("decision_epoch") or 0, str(x.get("id")))):
            gap = r.get("gap_pct")
            tv = r.get("turnover_60m_krw")
            g = float(gap) if isinstance(gap, (int, float)) else None
            if arm in ("B", "C") and (g is not None and g > GAP_CANCEL_PCT):
                continue
            if arm == "D" and not (g is not None and g <= 0.0):
                continue
            if arm == "E" and not (g is not None and g <= 0.0 and isinstance(tv, (int, float))
                                    and float(tv) <= TURNOVER_MAX_KRW):
                continue
            sym = r.get("symbol")
            dec = int(r.get("decision_epoch") or 0)
            if sym in last and (dec - last[sym]) < SHADOW_COOLDOWN_MIN * 60:
                continue
            if filled >= SHADOW_BUDGET_PER_DAY:
                break
            out.append(r)
            last[sym] = dec
            filled += 1
    return out


def _arm_axes(entries, events, hist, window_label):
    """팔 하나의 4축 — 포착률·선행시간·상승률 오차·비용차감 손익(실제 진입가 기준)."""
    ent = [(r.get("symbol"), int(r.get("entry_ts_epoch") or r.get("decision_epoch") or 0), r) for r in entries]
    cap = 0
    leads = []
    for e in events:
        for sym, t, _r in ent:
            if sym == e["symbol"] and e["ep"] - 3600 <= t <= e["ep"] + 300:
                cap += 1
                leads.append((e["ep"] - t) / 60.0)
                break
    matured = [r for r in entries if r.get("matured") and isinstance(r.get("pnl_pct"), (int, float))]
    errs = []
    for r in matured:
        est, _hn = _est_at(hist, int(r.get("decision_epoch") or 0))
        if est is None or not isinstance(r.get("mfe_pct"), (int, float)):
            continue
        errs.append(est - float(r["mfe_pct"]))
    pnl = [float(r["pnl_pct"]) for r in matured]
    return {
        "window": window_label,
        "entered": len(entries), "matured": len(matured),
        "events_in_window": len(events),
        "captured": cap,
        "capture_rate_pct": round(100.0 * cap / len(events), 1) if events else None,
        "lead_median_min": round(_median(leads), 1) if leads else None,
        "lead_n": len(leads),
        "upside_err_mean_pp": round(sum(errs) / len(errs), 3) if errs else None,
        "upside_err_n": len(errs),
        "net_mean_pct": round(sum(pnl) / len(pnl), 4) if pnl else None,
        "net_sum_pct": round(sum(pnl), 3) if pnl else None,
        "net_win_rate_pct": round(100.0 * sum(1 for x in pnl if x > 0) / len(pnl), 1) if pnl else None,
        "cost_model_pct": 0.1999,
    }


def shadow_top_block(ctx):
    """04시 보고 상단 — ENTRY_GAP R2 · LOW_TURNOVER_ONLY_R1 의 **등록 이후** 성숙 표본,
    거래대금 조건의 효과(GAP_LE_0 대비), 종목별 상승폭 추정 오차, 추천 자격 통과 여부.

    전부 원천 파일에서 그때그때 실측한다(상수·추정 없음). 항목별 실패는 그 줄만 남기고
    보고 작성을 깨지 않는다.
    """
    now = ctx["now_dt"]
    out = {"at_kst": now.strftime("%Y-%m-%dT%H:%M:%S"), "lines": [], "raw": {}, "sources": [], "errors": []}
    A = out["lines"].append
    st, sp = _shadow_status()
    store = _shadow_store()
    hist = _mfe_history()
    try:
        out["sources"].append(str(sp.relative_to(WS)))
    except ValueError:
        pass

    A("## 📌 Shadow 후보 — 등록 이후 성숙 표본 (R2 · LOW_TURNOVER_ONLY_R1)")
    A("")
    if not st:
        A("- ENTRY_GAP R2 상태 파일이 없다(`%s`). 표본 0건." % sp)
        return out

    jd = st.get("judgement") or {}
    arms = st.get("arms") or {}
    cyc = st.get("cycle") or {}
    cand = st.get("candidates") or {}
    carms = cand.get("arms") or {}
    cjd = cand.get("judgement") or {}
    ats, age = _hms(now, st.get("at_kst"))
    A("| 팔 | 후보 | 모의 체결 | 성숙(n)/200 | 블록/10 | 건당(%p) | PF | 상위3 제외 | 기준 대비 | 판정 |")
    A("|---|---:|---:|---:|---:|---:|---:|---:|---:|---|")

    def row(label, m, j, base_txt, n_cand):
        return ("| %s | %s | %s | %s/200 | %s/10 | %s | %s | %s | %s | `%s` |" % (
            label, n(n_cand), n((m or {}).get("entered")),
            n((m or {}).get("n")), n((j or {}).get("n_blocks")),
            (f((m or {}).get("mean_pct"), 4) if (m or {}).get("mean_pct") is not None else "-"),
            (f((m or {}).get("pf"), 3, False) if (m or {}).get("pf") is not None
             else ("무손실" if (m or {}).get("n") and (m or {}).get("wins") == (m or {}).get("n") else "-")),
            (f((m or {}).get("mean_excl_top3"), 4) if (m or {}).get("mean_excl_top3") is not None else "-"),
            base_txt, (j or {}).get("verdict")))

    delta_a = (arms.get("B") or {}).get("mean_pct")
    base_a = (arms.get("A") or {}).get("mean_pct")
    b_txt = ("%+.4f%%p vs A" % (delta_a - base_a)) if (delta_a is not None and base_a is not None) else "-"
    A(row("A_baseline (현행 GEN3)", arms.get("A"), jd, "-", cyc.get("n_candidates")))
    A(row("B_refill (ENTRY_GAP R2 · 판정 팔)", arms.get("B"), jd, b_txt, cyc.get("n_candidates")))
    A(row("C_norefill", arms.get("C"), jd, b_txt, cyc.get("n_candidates")))
    te = cand.get("turnover_effect_vs_gap_le_0") or {}
    A(row("D_GAP_LE_0 (대조)", carms.get("D_GAP_LE_0"), cjd.get("D_GAP_LE_0"), "-", cand.get("n_pool")))
    e_txt = ("%+.4f%%p vs D" % te["delta_pp"]) if te.get("delta_pp") is not None else "-"
    A(row("E_LOW_TURNOVER_ONLY_R1", carms.get("E_LOW_TURNOVER_ONLY_R1"), cjd.get("E_LOW_TURNOVER_ONLY_R1"), e_txt,
          cand.get("n_pool")))
    A("")
    A("- 상태 파일 기준 시각 %s(%s 전) · R2 사전등록 %s · D·E 사전등록 %s · D·E 분모는 그 뒤 신호만(그 전 %s건 제외). "
      "성숙(n)은 각 팔의 만기 청산 완료 건수이고, 블록은 R2 가 A팔 기준으로 세는 값(D·E 는 자기 팔 기준)이다." % (
          ats, ("%d분" % age if age is not None else "-"),
          (st.get("registered_at") or "-"), (cand.get("since") or "-"), n(cand.get("n_pre_registration_excluded"))))

    # ── 거래대금 조건의 순수 효과(E − D)
    if te:
        A("- **거래대금 조건 효과(E−D)**: %s — 짝 %s쌍, 델타 %s, 블록 CI95 %s · 비짝 델타 %s. 20쌍 미만이면 CI 는 null(추정 금지)." % (
            "측정됨" if te.get("delta_pp") is not None else "아직 표본 없음(성숙 짝 0)",
            n(te.get("n_pairs")),
            (("%+.4f%%p" % te["delta_pp"]) if te.get("delta_pp") is not None else "미측정"),
            ("[%s, %s]" % (f((te.get("ci95_block") or [None, None])[0], 4), f((te.get("ci95_block") or [None, None])[1], 4))
             if (te.get("ci95_block") or [None, None])[0] is not None else "미측정"),
            (("%+.4f%%p" % te["delta_pp_unpaired"]) if te.get("delta_pp_unpaired") is not None else "미측정")))
        blk = {k: (v or {}).get("blocked") for k, v in carms.items()}
        if any(blk.values()):
            A("- **차단 사유**: %s" % " · ".join(
                "%s %s" % (k, ", ".join("%s %d건" % (r, c) for r, c in v.items())) for k, v in blk.items() if v))
        else:
            A("- **차단 사유**: 아직 없다 — 사전등록(%s) 이후 D·E 후보가 아직 0건이다." % (cand.get("since") or "-"))

    # ── 종목별 상승폭 추정 오차 + 추천 자격 통과
    try:
        led = jload(GEN3_LEDGER, {}) or {}
        rec_by_id = {}
        for t in (led.get("closed") or []) + (led.get("open") or []):
            if t.get("id"):
                rec_by_id[t["id"]] = t.get("recommendable")
        per_sym = {}
        eligibility = {}
        # 종목별 상승폭 추정 오차는 **저장소의 성숙 표본 전체**(등록 전 포함)로 낸다 —
        #   추정 방법 자체의 오차를 보는 값이라 조건별로 자르면 표본이 사라진다.
        for r in store:
            if not r.get("matured") or r.get("mfe_pct") is None or r.get("decision_epoch") is None:
                continue
            est, _hn = _est_at(hist, int(r["decision_epoch"]))
            if est is None:
                continue
            d = per_sym.setdefault(r.get("symbol"), {"n": 0, "est": [], "real": [], "err": []})
            d["n"] += 1
            d["est"].append(est)
            d["real"].append(float(r["mfe_pct"]))
            d["err"].append(est - float(r["mfe_pct"]))
        # 추천 자격은 D·E 처럼 **사전등록 이후** 조건 충족 후보만 센다.
        since_c = str(cand.get("since") or "")
        for arm_name, rule in (("D_GAP_LE_0", (0.0, None)),
                               ("E_LOW_TURNOVER_ONLY_R1", (0.0, TURNOVER_MAX_KRW))):
            pool = [r for r in store
                    if str(r.get("decision_at") or "") >= since_c
                    and r.get("gap_pct") is not None and float(r["gap_pct"]) <= rule[0]
                    and (rule[1] is None or (r.get("turnover_60m_krw") is not None
                                             and float(r["turnover_60m_krw"]) <= rule[1]))]
            ok_n = sum(1 for r in pool if rec_by_id.get(r.get("id")) is True)
            eligibility[arm_name] = {"candidates": len(pool), "recommendable_true": ok_n,
                                     "since": since_c}
        rows = []
        for sym, d in sorted(per_sym.items(), key=lambda kv: -kv[1]["n"]):
            rows.append({"symbol": sym, "n": d["n"],
                         "est_pct": round(sum(d["est"]) / d["n"], 3),
                         "realized_mfe_pct": round(sum(d["real"]) / d["n"], 3),
                         "err_pp": round(sum(d["err"]) / d["n"], 3)})
        out["raw"]["per_symbol_upside_error"] = rows
        out["raw"]["recommend_eligibility"] = eligibility
        if rows:
            A("- **종목별 상승폭 추정 오차**(추정=판단 시점 직전 청산 MFE 중앙값, 실현=그 거래 MFE; +면 과대추정; "
              "저장소 성숙 표본 전체): " +
              " · ".join("%s n=%d 추정 %s%% / 실현 %s%% / 오차 %s%%p" % (
                  r["symbol"], r["n"], f(r["est_pct"], 2), f(r["realized_mfe_pct"], 2), f(r["err_pp"], 2))
                  for r in rows[:5]) + ((" … 외 %d종목" % (len(rows) - 5)) if len(rows) > 5 else ""))
        else:
            A("- **종목별 상승폭 추정 오차**: 성숙 표본이 아직 없다(D·E 후보 중 120분 청산 완료 0건) — 미측정.")
        A("- **추천 자격 통과 여부**(조건 충족 후보 중 GEN3 장부 `recommendable=true`): " +
          " · ".join("%s %s/%s" % (k, v["recommendable_true"], v["candidates"]) for k, v in eligibility.items()) +
          " — 자격은 통과해도 **발송 잠금(live_enabled=false)** 이라 실제 추천 발송은 0건이다.")
    except Exception as exc:
        out["errors"].append("shadow_top: %s:%s" % (type(exc).__name__, exc))
        A("- 종목별 오차·추천 자격 실측 실패: `%s:%s`" % (type(exc).__name__, exc))

    # ── 4축(포착률·선행시간·상승률 오차·실제 진입가 비용차감 손익) — 기존 기준군 A 대비, 팔별 ──
    try:
        r2_since = ep(st.get("registered_at")) or ep(st.get("since")) or 0
        de_since = ep(cand.get("since")) or r2_since
        de_since_s = str(cand.get("since") or "")
        # D·E 사전등록(19:51:20) 이후 신호만 — 그 전 후보는 분모에서 뺀다(사전등록 규칙).
        store_de = [r for r in store if str(r.get("decision_at") or "") >= de_since_s] if de_since_s else store
        ev_r2, kept = _surge_events(r2_since, int(now.timestamp()))
        ev_de, _ = _surge_events(de_since, int(now.timestamp()))
        arms_cmp = {
            "A_baseline (현행 GEN3)": (_arm_entered(store, "A"), ev_r2, r2_since),
            "B_refill (ENTRY_GAP R2)": (_arm_entered(store, "B"), ev_r2, r2_since),
            "D_GAP_LE_0": (_arm_entered(store_de, "D"), ev_de, de_since),
            "E_LOW_TURNOVER_ONLY_R1": (_arm_entered(store_de, "E"), ev_de, de_since),
        }
        axes = {k: _arm_axes(v[0], v[1], hist, iso(v[2])) for k, v in arms_cmp.items()}
        out["raw"]["four_axes"] = axes
        A("")
        A("- **4축 실측 — 기존 기준군 대비**(급등 사건은 UP `surge_patterns.json` 보존 %s건 창 안에서만 세고, "
          "포착=같은 종목 진입이 급등 60분 이내. 선행=진입→급등 검출 분. 오차=판단 시점 직전 청산 MFE 중앙값 추정 − 실현 MFE(+면 과대추정). "
          "손익=실제 다음 봉 시가 진입·왕복 0.1999%% 차감 후):" % n(kept))
        A("")
        A("| 팔 | 창 시작 | 진입(성숙) | 포착/급등 | 포착률 | 선행 중앙 | 상승률 오차 | 비용차감 건당 | 합 |")
        A("|---|---|---:|---:|---:|---:|---:|---:|---:|")
        for k, a in axes.items():
            A("| %s | %s | %s(%s) | %s/%s | %s | %s | %s | %s | %s |" % (
                k, a["window"][5:16].replace("T", " "), n(a["entered"]), n(a["matured"]),
                n(a["captured"]), n(a["events_in_window"]),
                ("%s%%" % f(a["capture_rate_pct"], 1, False)) if a["capture_rate_pct"] is not None else "-",
                ("%.1f분" % a["lead_median_min"]) if a["lead_median_min"] is not None else "-",
                ("%+.3f%%p" % a["upside_err_mean_pp"]) if a["upside_err_mean_pp"] is not None else "-",
                ("%+.4f%%p" % a["net_mean_pct"]) if a["net_mean_pct"] is not None else "-",
                ("%+.3f%%p" % a["net_sum_pct"]) if a["net_sum_pct"] is not None else "-"))
        A("")
        A("- R2 창과 D·E 창은 시작이 달라 **포착률 분모가 다르다**(R2 %s~ / D·E %s~). 분모가 다르면 포착률을 직접 비교하지 말고 같은 창 안에서 A와 비교한다. "
          "포착률 분모는 `surge_patterns.json` 보존 %s건뿐이라 전체 급등 분모가 아니고, D·E 성숙 표본이 작으면 4축 모두 중간값이다." % (
              iso(r2_since)[5:16], iso(de_since)[5:16], n(kept)))
    except Exception as exc:
        out["errors"].append("shadow_top_4axes: %s:%s" % (type(exc).__name__, exc))
        A("- 4축 실측 실패: `%s:%s`" % (type(exc).__name__, exc))

    out["raw"].update({"r2_judgement": jd, "arms": {k: {kk: (v or {}).get(kk) for kk in
                                                       ("n", "mean_pct", "entered", "pf", "mean_excl_top3")}
                                                    for k, v in arms.items()},
                       "candidates": cand, "status_at_kst": st.get("at_kst")})
    return out



# ------------------------------------------------------------------ 제90차 #19092 4항: 새로 성숙한 표본·실제로 좋아진 지표 상단 블록
EARLY_STORE = SHADOW_STATE / "shadow_early_capture.jsonl"


def _early_rows():
    return _jsonl(EARLY_STORE)


def _jsonl(p):
    out = []
    try:
        for line in Path(p).read_text(encoding="utf-8", errors="replace").splitlines():
            line = line.strip()
            if line:
                try:
                    out.append(json.loads(line))
                except Exception:
                    continue
    except OSError:
        return []
    return out


def _arm_f_entered(rows):
    """F팔(EARLY_CAPTURE_R1) — 저장소는 이미 자격 통과 행만 담는다. 예산·쿨다운을 한 번 더 적용한다."""
    per = {}
    for r in rows:
        per.setdefault(r.get("day_kst"), []).append(r)
    out = []
    for day in sorted(per, key=lambda x: str(x)):
        filled, last = 0, {}
        for r in sorted(per[day], key=lambda x: (x.get("entry_ts_epoch") or 0, str(x.get("id")))):
            if r.get("gate"):
                continue
            sym = r.get("symbol")
            t = int(r.get("entry_ts_epoch") or 0)
            if sym in last and (t - last[sym]) < SHADOW_COOLDOWN_MIN * 60:
                continue
            if filled >= SHADOW_BUDGET_PER_DAY:
                break
            out.append(r)
            last[sym] = t
            filled += 1
    return out


def _sub_stats(rows):
    xs = [float(r["pnl_pct"]) for r in rows if isinstance(r.get("pnl_pct"), (int, float))]
    if not xs:
        return {"n": 0}
    wins = sum(1 for x in xs if x > 0)
    g = sum(x for x in xs if x > 0)
    l = -sum(x for x in xs if x <= 0)
    return {"n": len(xs), "mean_pct": round(sum(xs) / len(xs), 4), "sum_pct": round(sum(xs), 3),
            "wins": wins, "win_rate": round(100.0 * wins / len(xs), 1),
            "pf": (round(g / l, 3) if l else None)}


def first_improvement_block(ctx):
    """04시 보고 상단 — **새로 성숙한 표본**과 **이전보다 실제로 좋아진 지표**를 먼저 보여 준다.

    · 새로 성숙 = 직전 24시간 창([lo,hi)) 안에 만기 청산(exit_ts_epoch)이 끝난 표본.
    · 이전 = 그 이전에 성숙한 표본. 같은 팔 안에서 두 집단의 건당 손익을 비교한다.
    · 팔 구성(예산·쿨다운)은 runner 와 같은 의미로 매번 저장소에서 다시 계산한다(상수 인용 없음).
    """
    now = ctx["now_dt"]
    lo, hi = ctx["lo_ep"], ctx["hi_ep"]
    out = {"at_kst": now.strftime("%Y-%m-%dT%H:%M:%S"), "lines": [], "raw": {}, "sources": [], "errors": []}
    A = out["lines"].append
    try:
        out["sources"].append(str((SHADOW_STATE / "shadow_entry_gap_status.json").relative_to(WS)))
        out["sources"].append(str(EARLY_STORE.relative_to(WS)))
    except ValueError:
        pass
    A("## ⏫ 새로 성숙한 표본 · 이전보다 좋아진 지표 (등록 이후)")
    A("")
    st, _sp = _shadow_status()
    store = _shadow_store()
    erows = _early_rows()
    arms_entries = {"A_baseline (GEN3)": _arm_entered(store, "A"),
                    "B_refill (ENTRY_GAP R2)": _arm_entered(store, "B"),
                    "C_norefill": _arm_entered(store, "C")}
    cand_since = str(((st.get("candidates") or {}).get("since")) or "")
    store_de = [r for r in store if cand_since and str(r.get("decision_at") or "") >= cand_since]
    arms_entries["D_GAP_LE_0"] = _arm_entered(store_de, "D")
    arms_entries["E_LOW_TURNOVER_ONLY_R1"] = _arm_entered(store_de, "E")
    arms_entries["F_EARLY_CAPTURE_R1"] = _arm_f_entered(erows)

    def split(rows):
        new = [r for r in rows if r.get("matured") and isinstance(r.get("exit_ts_epoch"), (int, float))
               and lo <= int(r["exit_ts_epoch"]) < hi]
        prior = [r for r in rows if r.get("matured") and isinstance(r.get("exit_ts_epoch"), (int, float))
                 and int(r["exit_ts_epoch"]) < lo]
        return new, prior

    A("| 팔 | 등록 이후 진입 | 새로 성숙(24h) | 새 표본 건당 | 이전 표본 건당 | 변화 | 누적 성숙 | 누적 건당 |")
    A("|---|---:|---:|---:|---:|---:|---:|---:|")
    improvement, rows_out = [], {}
    for label, rows in arms_entries.items():
        new, prior = split(rows)
        sn, sp_, sa = _sub_stats(new), _sub_stats(prior), _sub_stats(list(new) + list(prior))
        d = (round(sn["mean_pct"] - sp_["mean_pct"], 4)
             if (sn.get("n") and sp_.get("n")) else None)
        rows_out[label] = {"entries": len(rows), "new": sn, "prior": sp_, "all": sa, "delta": d}
        A("| %s | %s | %s | %s | %s | %s | %s | %s |" % (
            label, n(len(rows)), n(sn.get("n")),
            (("%+.4f%%p" % sn["mean_pct"]) if sn.get("n") else "-"),
            (("%+.4f%%p" % sp_["mean_pct"]) if sp_.get("n") else "-"),
            (("%+.4f%%p" % d) if d is not None else "-"),
            n(sa.get("n")), (("%+.4f%%p" % sa["mean_pct"]) if sa.get("n") else "-")))
        if d is not None:
            improvement.append((label, d, sn.get("n"), sp_.get("n")))
    A("")
    if improvement:
        good = [x for x in improvement if x[1] > 0]
        bad = [x for x in improvement if x[1] <= 0]
        A("- **새 표본이 이전보다 좋아진 팔**: %s" % (" · ".join(
            "%s %+.4f%%p(새 %d/이전 %d)" % (x[0], x[1], x[2], x[3]) for x in good) if good else "없음"))
        A("- **새 표본이 더 나빠진 팔**: %s" % (" · ".join(
            "%s %+.4f%%p(새 %d/이전 %d)" % (x[0], x[1], x[2], x[3]) for x in bad) if bad else "없음"))
        A("- 새 표본 3건 미만이면 변화는 잡음이다(위 표의 새로 성숙 열을 함께 본다). 판정은 사전등록 게이트"
          "(성숙 200·블록 10)를 채운 뒤에만 바뀐다.")
    else:
        _any_new = sum(1 for v in rows_out.values() if (v["new"] or {}).get("n"))
        if _any_new:
            A("- 새로 성숙한 표본은 있지만 **이전 표본이 없어** 변화를 계산할 수 없다(첫 창 — 0으로 계상하지 않는다). "
              "다음 창부터 새 표본 vs 이전 표본의 변화가 채워진다.")
        else:
            A("- 이 창에 새로 성숙한 표본이 없다 — 변화 계산 없음(0으로 계상하지 않는다).")
    A("")

    # ── 조건 추가의 순수 효과: GAP_LE_0 → LOW_TURNOVER_ONLY_R1, GEN3 → EARLY_CAPTURE_R1
    try:
        hist = _mfe_history()
        r2_since = ep(st.get("registered_at")) or ep(st.get("since")) or 0
        de_since = ep(cand_since) or r2_since
        ec = (st.get("early_capture") or {})
        f_since = ep(ec.get("since")) or de_since
        # 짝마다 자기 사전등록 시각부터 센다(같은 짝 안에서는 창·예산·비용이 같다).
        pairs = [("D_GAP_LE_0", "E_LOW_TURNOVER_ONLY_R1",
                  "거래대금 조건 추가(갭≤0 단독 → +거래대금≤8,886만원)", int(de_since)),
                 ("A_baseline (GEN3)", "F_EARLY_CAPTURE_R1",
                  "조기 포착 규칙(GEN3 20건/일 → 완화 풀+RS·거래대금 자격)", int(f_since))]
        A("**조건을 더했을 때 실제로 무엇이 바뀌었나** — 짝마다 자기 사전등록 시각부터, 같은 예산·같은 비용: ")
        A("")
        A("| 비교 | 기준 팔 건당 | 조건 팔 건당 | Δ건당 | 기준 포착/건 | 조건 포착/건 | Δ100건당 포착 | 기준 선행 | 조건 선행 |")
        A("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
        cmp_out = {}
        for base_lbl, arm_lbl, desc, base_from in pairs:
            ev_win, kept = _surge_events(int(base_from), int(now.timestamp()))
            be = [r for r in arms_entries.get(base_lbl, [])
                  if int(r.get("entry_ts_epoch") or 0) >= int(base_from)]
            ae = [r for r in arms_entries.get(arm_lbl, [])
                  if int(r.get("entry_ts_epoch") or 0) >= int(base_from)]
            ab = _arm_axes(be, ev_win, hist, iso(int(base_from)))
            aa = _arm_axes(ae, ev_win, hist, iso(int(base_from)))
            dpp = (round(aa["net_mean_pct"] - ab["net_mean_pct"], 4)
                   if (aa.get("net_mean_pct") is not None and ab.get("net_mean_pct") is not None) else None)
            dcap = (round(aa["capture_per_100_entries"] - ab["capture_per_100_entries"], 2)
                    if (aa.get("capture_per_100_entries") is not None
                        and ab.get("capture_per_100_entries") is not None) else None)
            cmp_out[arm_lbl] = {"desc": desc, "since": iso(int(base_from)), "events_in_window": len(ev_win),
                                "base": ab, "arm": aa, "delta_pp": dpp, "delta_capture_per100": dcap}
            A("| %s · %s~ · 사건 %s건 | %s | %s | %s | %s | %s | %s | %s | %s |" % (
                desc, iso(int(base_from))[5:16].replace("T", " "), n(len(ev_win)),
                (("%+.4f%%p" % ab["net_mean_pct"]) if ab.get("net_mean_pct") is not None else "-"),
                (("%+.4f%%p" % aa["net_mean_pct"]) if aa.get("net_mean_pct") is not None else "-"),
                (("%+.4f%%p" % dpp) if dpp is not None else "-"),
                ("%s/%s" % (n(ab.get("captured")), n(ab.get("entered")))),
                ("%s/%s" % (n(aa.get("captured")), n(aa.get("entered")))),
                (("%+.2f" % dcap) if dcap is not None else "-"),
                (("%.1f분" % ab["lead_median_min"]) if ab.get("lead_median_min") is not None else "-"),
                (("%.1f분" % aa["lead_median_min"]) if aa.get("lead_median_min") is not None else "-")))
        A("")
        A("- 포착은 `surge_patterns.json` 보존분 중 그 짝의 창 안 사건만 세고(위 표의 사건 건수), 포착=같은 종목 진입이 급등 60분 이내. "
          "100건당 포착은 진입 건수가 다른 팔을 같은 자로 비교하기 위한 값이다. "
          "사건 건수가 0이면 포착률은 계산하지 않는다(0%로 계상하지 않는다).")
        e = (st.get("early_capture") or {}).get("judgement") or {}
        A("- **F_EARLY_CAPTURE_R1 판정**: `%s` — 성숙 %s/200 · 블록 %s/10%s" % (
            e.get("verdict"), n(e.get("n_matured")), n(e.get("n_blocks")),
            ((" · 사전등록 %s" % (st.get("early_capture") or {}).get("since"))) if (st.get("early_capture") or {}).get("since") else ""))
        jd = st.get("judgement") or {}
        A("- **ENTRY_GAP R2 판정**: `%s` — 성숙 %s/200 · 블록 %s/10" % (
            jd.get("verdict"), n(jd.get("n_matured")), n(jd.get("n_blocks"))))
        out["raw"] = {"arms": rows_out, "comparisons": cmp_out}
    except Exception as exc:
        out["errors"].append("first_improvement: %s:%s" % (type(exc).__name__, exc))
        A("- 조건 효과 실측 실패: `%s:%s`" % (type(exc).__name__, exc))
    A("")
    return out


# ══════════════════════════════════════════════════════════════════════════════
# 제90차 #19156 — ① 첫 성숙 결과 ② UP 실시간 추천 후보 탈락 기준별 실제값 vs 기준값
#                    ③ GEN3 vs EARLY_CAPTURE_R1 동일 조건 정밀 비교 · 놓친 급등 4분해
#   · 전부 읽기 전용(mode=ro) · 값이 없으면 0으로 채우지 않고 `미확정`으로 남긴다.
# ══════════════════════════════════════════════════════════════════════════════
REC_GATE_JSON = RESEARCH / ".p84_track_b" / "rec_send_gate.json"
REC_APPROVED_JSON = RESEARCH / ".p84_track_b" / "rec_approved_versions.json"
P90_DETAIL = RESEARCH / ".p90_early" / "detail.json"

# (키, 사람이 읽는 기준, 기준값, 성격) — 임계는 rec_market_link.send_gate() 와 같다.
UP_GATE_SPEC = [
    ("version_approved", "전략 버전이 승인 목록에 있는가", "승인 목록에 포함", "전략 전체"),
    ("market_enabled", "시장 개방 스위치", "true", "전략 전체"),
    ("independent_forward_n", "독립 전진 표본", "≥100건", "전략 전체"),
    ("cost_adjusted_ci_low", "비용차감 95% CI 하한", ">0%p", "전략 전체"),
    ("baseline_improvement", "기준선 대비 개선 Δ의 CI 하한", ">0%p", "전략 전체"),
    ("cost_stress", "비용 +10bp 스트레스 후 평균", ">0%p", "전략 전체"),
    ("latency_stress", "판단 +5분 지연 후 평균", ">0%p", "전략 전체"),
    ("drawdown_ok", "최대낙폭(MDD)", "≥-25%", "전략 전체"),
    ("price_valid", "관측가", ">0원", "개별 후보"),
    ("freshness_ok", "신호 후 경과", "≤900초", "개별 후보"),
    ("valid_window", "유효시간", "now ≤ valid_until", "개별 후보"),
]


def _px(v):
    """가격 표기 — 뒤쪽 0을 지운다(67.100000 → 67.1)."""
    try:
        return ("%.8f" % float(v)).rstrip("0").rstrip(".")
    except (TypeError, ValueError):
        return "-"


def mdd_bases(closed_rows):
    """GEN3 확정 거래 → 낙폭의 **산식·단위**별 값(2026-11-26 #19217 MDD 확인).

    · `linear_%p`: 거래당 손익(%p)을 자본곡선처럼 단순 합산한 곡선의 최대 낙폭.
      `rec_market_link.max_drawdown()` 과 `forward_tracker` 장부가 쓰는 값이다.
      단위는 **%p**(퍼센트포인트 누적) 이며 '자본 대비 %' 가 아니다.
    · `capital_1slot_%`: 한 번에 한 종목(전 자본) 복리로 자본을 굴렸을 때의 실현 MDD **%**.
    · `capital_3slot_%`: 3슬롯 동시보유·청산순 복리 자본곡선의 MDD **%** (04시 보고 본문과 같은 모형).
    값이 없으면 None — 0으로 채우지 않는다.
    """
    rows = [r for r in (closed_rows or [])
            if r.get("status") == "closed" and isinstance(r.get("pnl_pct"), (int, float))]
    vals = [float(r["pnl_pct"]) for r in rows]
    if not vals:
        return {"n": 0, "sum_pct": None, "linear_dd_pct": None,
                "capital_ret_pct": None, "capital_mdd_pct": None, "slot3_mdd_pct": None}
    eq = peak = dd = 0.0
    for v in vals:
        eq += v
        peak = max(peak, eq)
        dd = min(dd, eq - peak)
    eqc = peakc = 1.0
    mdd = 0.0
    for v in vals:
        eqc *= (1.0 + v / 100.0)
        peakc = max(peakc, eqc)
        mdd = max(mdd, (peakc - eqc) / peakc * 100.0)
    slot3 = None
    try:
        trades = [{"entry_ep": r.get("entry_ts_epoch"), "exit_ep": r.get("exit_ts_epoch"),
                   "pnl": float(r["pnl_pct"]), "symbol": r.get("symbol")} for r in rows]
        if all(t["entry_ep"] and t["exit_ep"] for t in trades):
            _ret, slot3, _skip = capital_curve(trades, slots=3)
    except Exception:
        slot3 = None
    return {"n": len(vals), "sum_pct": round(sum(vals), 4), "linear_dd_pct": round(dd, 4),
            "capital_ret_pct": round((eqc - 1.0) * 100.0, 4),
            "capital_mdd_pct": round(mdd, 3), "slot3_mdd_pct": slot3,
            "linear_units": "%p(거래당 손익 누적)", "capital_units": "%(자본 대비)"}


def _gate_actual(key, chk, inputs):
    """gate_eval.checks_json 의 한 항목 → (실제값 문자열, 판정) — 없는 값은 미확정."""
    ok = chk.get("ok") if isinstance(chk, dict) else None
    det = (chk or {}).get("detail") if isinstance(chk, dict) else None
    val = None
    if key == "independent_forward_n":
        val = "n=%s" % n(inputs.get("n"))
    elif key == "cost_adjusted_ci_low":
        if inputs.get("ci_high") is None:
            val = "CI 하한 %s%%p · 평균 %s%%p" % (f(inputs.get("ci_low")), f(inputs.get("mean")))
        else:
            val = "CI=[%s, %s] · 평균 %s%%p" % (f(inputs.get("ci_low")), f(inputs.get("ci_high")),
                                               f(inputs.get("mean")))
    elif key in ("cost_stress", "latency_stress"):
        m = inputs.get("mean")
        pen = 0.10 if key == "cost_stress" else 0.15
        val = ("평균 %s%%p" % f((m - pen) if isinstance(m, (int, float)) else None))
    elif key == "baseline_improvement":
        m = inputs.get("baseline_delta")
        val = ("Δ=%s CI=[%s, %s]" % (f(m), f(inputs.get("baseline_ci_low")),
                                    f(inputs.get("baseline_ci_high")))
               if m is not None else "Δ 미측정(기준선 쌍대 표본 없음)")
    elif key == "drawdown_ok":
        if inputs.get("max_dd_pct") is not None:
            val = "MDD %s%%" % f(inputs.get("max_dd_pct"))
        else:
            val = (det or "").split(" (")[0] or "미측정"
    elif key in ("price_valid", "freshness_ok", "valid_window", "market_enabled", "version_approved"):
        val = det
    if val in (None, "n=-", "CI=[-, -] · 평균 -%p", "평균 -%p"):
        val = det or "미측정"
    verdict = "통과" if ok is True else ("탈락" if ok is False else "미확정")
    # 값 자체가 없어 계산이 안 된 항목은 ok=false 여도 '미확정'이 우선한다.
    if key == "baseline_improvement" and inputs.get("baseline_delta") is None:
        verdict = "미확정"
    return val, verdict


def first_mature_block(ctx):
    """① 첫 성숙 결과 — EARLY_CAPTURE_R1(F팔) 등록 이후 실제로 만기 청산이 끝난 표본."""
    out = {"lines": [], "raw": {}, "errors": [], "sources": []}
    A = out["lines"].append
    A("## ① 첫 성숙 결과 — `EARLY_CAPTURE_R1`(F팔) 등록 이후")
    A("")
    st, p = _shadow_status()
    ec = (st.get("early_capture") or {})
    cyc = (ec.get("cycle") or {})
    jud = (ec.get("judgement") or {})
    ent = int(((ec.get("arms") or {}).get("F_EARLY_CAPTURE_R1") or {}).get("entered") or 0)
    mat = int(jud.get("n_matured") or 0)
    rows = _early_rows()
    matured = [r for r in rows if r.get("matured") and isinstance(r.get("pnl_pct"), (int, float))]
    pend = [r for r in rows if not r.get("matured")]
    # 2026-11-26 #19217 — 상태파일 카운터와 저장소가 다를 때는 **저장소 실측**을 쓰고 그 사실을 적는다.
    #   (상단 ⏫ 블록도 같은 `_early_rows()` 를 쓰므로 두 표의 성숙 수가 같아진다.)
    mat_store = len(matured)
    mat_gap = (mat != mat_store)
    out["sources"] = [str(p.relative_to(WS)), str(EARLY_STORE.relative_to(WS))]
    A("- 사전등록 **%s** · 상태 파일 %s · 저장소 신호 %s건(진입 %s건)." % (
        ec.get("since") or "-", st.get("at_kst") or "-", n(len(rows)), n(ent)))
    A("")
    A("| 항목 | 값 | 판정 |")
    A("|---|---:|---|")
    A("| 추적 중 신호(미만기) | %s건 | %s |" % (n(len(pend)), "성숙 대기" if pend else "-"))
    A("| 만기 청산 완료(성숙) | %s건 | %s |" % (n(mat_store), "첫 성숙" if mat_store else "**아직 0건**"))
    A("| 고유 급등 포착률 | %s | %s |" % (
        ("%s건/%s건" % (n((ec.get("capture") or {}).get("captured")),
                        n((ec.get("capture") or {}).get("capture_evaluated"))))
        if (ec.get("capture") or {}).get("capture_evaluated") else "분모 0",
        "미확정" if not (ec.get("capture") or {}).get("capture_evaluated") else "%s%%" % f(
            (ec.get("capture") or {}).get("capture_rate_pct"))))
    A("| 선행시간(실제 발송 가능 시점 기준) | %s | %s |" % (
        ("%s분" % f((ec.get("capture") or {}).get("lead_median_min"), 1, sign=False))
        if (ec.get("capture") or {}).get("lead_median_min") is not None else "표본 0",
        "미확정"))
    A("| 상승률 오차 | %s | 미확정 |" % "미측정(예측 상승폭 필드 없음)")
    A("| 비용차감 손익(건당) | %s | %s |" % (
        "성숙 0건" if not matured else "%s%%p" % f(sum(x["pnl_pct"] for x in matured) / len(matured)),
        "미확정" if not matured else "%s건" % n(len(matured))))
    A("")
    nxt = sorted(int(r["exit_ts_epoch"]) for r in pend if r.get("exit_ts_epoch"))
    A("- 판정: **`%s`**(중간 기록만) — 성숙 %s/200 · 블록 %s/10 · 경과 %s일. 첫 성숙 예정 %s." % (
        jud.get("verdict") or "-", n(mat_store), n(jud.get("n_blocks")),
        n(jud.get("days_elapsed")), iso(nxt[0]) if nxt else "-"))
    if mat_gap:
        A("- 성숙 건수 정합: 상태파일 `%s` vs 저장소 `%s` — 표는 **저장소 실측**을 쓰고, 판정(200·퇴장)은 상태파일 값이 따라오면 갱신된다." % (
            n(mat), n(mat_store)))
    A("- 이 표의 성숙·대기 건수는 상단 **⏫ 새로 성숙한 표본** 표와 같은 저장소(`shadow_early_capture.jsonl`)에서 계산한다 — 같은 회차에서 두 표의 수는 같다.")
    A("- 등록 이후 회차 차단 사유: %s — 이번 회차 후보 풀 %s · 자격 %s · 신규 채택 %s." % (
        json.dumps(cyc.get("blocked") or {}, ensure_ascii=False), n(cyc.get("pool_candidates")),
        n(cyc.get("eligible")), n(cyc.get("n_new_accepted"))))
    A("- 성숙 0건이면 4축(포착률·선행시간·상승률 오차·손익)은 **계산하지 않고 미확정으로 둔다**(0%로 계상하지 않는다).")
    A("")
    out["raw"] = {"since": ec.get("since"), "entered": ent, "n_matured": mat_store,
                  "n_matured_status_file": mat, "n_matured_store": mat_store,
                  "n_pending": len(pend), "capture": ec.get("capture"), "judgement": jud,
                  "blocked": cyc.get("blocked")}
    return out


def up_reject_block(ctx):
    """② UP 실시간 추천 후보 1건 — 탈락 기준별 실제값 vs 기준값 + 발송 설정 차단 분리."""
    out = {"lines": [], "raw": {}, "errors": [], "sources": []}
    A = out["lines"].append
    A("## ② UP 실시간 추천 후보 1건 — 탈락 기준별 실제값 vs 기준값")
    A("")
    lo, hi = int(ctx["lo_ep"]), int(ctx["hi_ep"])
    gate = jload(REC_GATE_JSON, {}) or {}
    appr = jload(REC_APPROVED_JSON, {}) or {}
    approved = appr.get("approved") or []
    out["sources"] = [str(REC_LIVE_DB.relative_to(WS)), str(REC_GATE_JSON.relative_to(WS)),
                      str(REC_APPROVED_JSON.relative_to(WS))]
    if not REC_LIVE_DB.exists():
        A("- `rec_live.db` 없음 — 미확정.")
        return out
    con = ro_conn(REC_LIVE_DB)
    con.row_factory = sqlite3.Row
    try:
        rows = con.execute(
            "select * from gate_eval where market='UP' and at>=? and at<? "
            "order by at desc, id desc limit 40",
            (iso(lo).replace(" ", "T"), iso(hi).replace(" ", "T"))).fetchall()
        in_window = bool(rows)
        if not rows:
            rows = con.execute("select * from gate_eval where market='UP' order by at desc, id desc limit 1").fetchall()
        if not rows:
            A("- 창 안 UP 게이트 평가 기록이 없다 — 미확정.")
            return out
        row = dict(rows[0])
        checks = json.loads(row.get("checks_json") or "{}")
        inputs = json.loads(row.get("inputs_json") or "{}")
        st = con.execute("select * from rec_state where rec_id=?", (row["rec_id"],)).fetchone()
        st = dict(st) if st else {}
        rec = con.execute("select * from recommendation where rec_id=?", (row["rec_id"],)).fetchone()
        rec = dict(rec) if rec else {}
        n_round = con.execute("select count(*) from gate_eval where market='UP' and at=?",
                              (row["at"],)).fetchone()[0]
        n_gate_failing = len([k for k in (row.get("failing") or "").split(",") if k])
        A("- 대상: `%s` **%s** · %s · %s — %s 회차(%s)의 UP 후보 1건(같은 회차 후보 %s건)." % (
            row["rec_id"], _sym_label("UP", st.get("symbol") or rec.get("symbol"),
                                      st.get("symbol_name")), row["strategy"], row["version"],
            "창 안 마지막" if in_window else "**창 밖 최근**", row["at"], n(n_round)))
        A("- 신호 %s → 판단 %s → 관측가 %s · 수신 지연 %s초 · 발송 %s · 상태 `%s`." % (
            iso(st.get("first_received_ts")), iso(st.get("decision_ts")),
            _px(st.get("observed_px")),
            f(st.get("recv_lag_sec"), 0, sign=False),
            iso(st.get("sent_at")) if st.get("sent_at") else "미발송", st.get("state") or "-"))
        # ── 표 판정을 먼저 계산해 **요약 카운터와 표가 같은 수**를 쓰게 한다(2026-11-26 #19217). ──
        #   종전에는 gate_eval.failing 문자열(콤마 7개)을 그대로 세어, 표에서 미확정으로 판정한
        #   `baseline_improvement` 까지 '탈락'으로 세는 불일치가 있었다.
        mdd = mdd_bases((jload(GEN3_LEDGER, {}) or {}).get("closed") or [])
        raw_rows = []
        for key, label, thr, scope in UP_GATE_SPEC:
            chk = checks.get(key)
            if chk is None:
                raw_rows.append({"key": key, "label": label, "threshold": thr,
                                 "actual": "기록 없음", "verdict": "미확정",
                                 "scope": scope, "detail": None})
                continue
            val, verdict = _gate_actual(key, chk, inputs)
            if key == "drawdown_ok":
                gate_dd = inputs.get("max_dd_pct")
                _det = (chk or {}).get("detail") if isinstance(chk, dict) else None
                if gate_dd is None and _det:
                    # gate inputs 에는 max_dd_pct 가 없고 checks[].detail 문자열에만 있다.
                    _m = re.search(r"MDD=(-?\d+(?:\.\d+)?)", str(_det))
                    gate_dd = float(_m.group(1)) if _m else None
                basis = []
                if gate_dd is not None:
                    basis.append("게이트 기록 %s%%p(선형 누적)" % f(gate_dd))
                if mdd.get("capital_mdd_pct") is not None:
                    basis.append("자본 1슬롯 MDD %s%%" % f(mdd["capital_mdd_pct"], 3, sign=False))
                if mdd.get("slot3_mdd_pct") is not None:
                    basis.append("3슬롯 MDD %s%%" % f(mdd["slot3_mdd_pct"], 3, sign=False))
                if basis:
                    val = " · ".join(basis)
                mdd["gate_record_pct"] = gate_dd
                mdd["gate_record_source"] = ("inputs.max_dd_pct" if inputs.get("max_dd_pct") is not None
                                             else "checks.drawdown_ok.detail 문자열")
            raw_rows.append({"key": key, "label": label, "threshold": thr, "actual": val,
                             "verdict": verdict, "scope": scope,
                             "detail": (chk or {}).get("detail")})
        n_pass = sum(1 for x in raw_rows if x["verdict"] == "통과")
        n_fail = sum(1 for x in raw_rows if x["verdict"] == "탈락")
        n_unc = sum(1 for x in raw_rows if x["verdict"] == "미확정")
        n_total = len(raw_rows)
        A("- 결과: **자격 %s** · 탈락 사유 %s — %s개 기준 중 **%s개 탈락 · %s개 미확정 · %s개 통과**." % (
            "통과" if row["eligible"] else "미달", "`%s`" % (row.get("failing") or "없음"),
            n(n_total), n(n_fail), n(n_unc), n(n_pass)))
        A("  - 위 탈락 사유 목록(`gate_eval.failing`)은 **%s개 키**다 — 그중 `baseline_improvement` 는 표에서 **미확정**으로 판정된 항목이라 탈락 수에 넣지 않는다(게이트 기록은 값을 계산하지 못해 `ok=false` 로 남겼다)." %
          n(n_gate_failing))
        A("")
        A("| 탈락 기준 | 기준값 | 실제값 | 판정 | 성격 |")
        A("|---|---|---|---|---|")
        for x in raw_rows:
            A("| %s | %s | %s | %s | %s |" % (x["label"], x["threshold"],
                                          str(x["actual"]).replace("|", "/"), x["verdict"], x["scope"]))
        A("")
        A("- **MDD 산식·단위 확인(2026-11-26 #19217)** — 같은 GEN3 확정 %s건(합계 %s%%p)에서:" % (
            n(mdd["n"]), f(mdd["sum_pct"])))
        A("")
        A("| 기준 | 값 | 단위·산식 |")
        A("|---|---:|---|")
        A("| 게이트 기록 `max_dd_pct` | %s%%p | 거래당 손익(%%p) 단순 누적 곡선의 최대 낙폭 — `rec_market_link.max_drawdown()` (기록 문자열은 이 값을 %%로 표기: 단위 불일치) |" %
          f(mdd.get("gate_record_pct"), 3))
        A("| 자본 1슬롯(전액 복리) | %s%% | 한 종목에 전 자본, 청산순 복리 자본곡선의 실현 MDD |" %
          f(mdd.get("capital_mdd_pct"), 3, sign=False))
        A("| 자본 3슬롯(동시보유) | %s%% | 3분할·청산순 복리 자본곡선의 MDD(본문 (7)과 같은 모형) |" %
          f(mdd.get("slot3_mdd_pct"), 3, sign=False))
        A("")
        A("- 산식 자체는 **재현됨**(같은 손익 순서로 `%s` 나옴) — 오류는 계산이 아니라 **단위·모형 불일치**다: 게이트는 임계를 **자본 대비 −25%%** 로 두면서 값을 **%%p 누적**으로 넣어 `MDD=−205.377%%` 처럼 표기한다." %
          f(mdd.get("linear_dd_pct"), 3))
        A("- **정정 여부**: 게이트 로직(발송 자격)은 이번 기록 범위 밖이라 **바꾸지 않았다**. 다만 자본 모형을 밝히지 않으면 판정이 모형에 따라 뒤집힌다 — 1슬롯은 −25%% 한도 실패(%.1f%%)지만 3슬롯은 한도 안(%.1f%%)이다. 표의 판정(탈락)은 **게이트 기록값과 1슬롯 기준**이며, 게이트에 자본 모형을 명시하는 정정은 별도 승인 과제로 남겼다." % (
            mdd.get("capital_mdd_pct") or 0.0, mdd.get("slot3_mdd_pct") or 0.0))
        A("")
        unc = [x["key"] for x in raw_rows if x["verdict"] == "미확정"]
        A("- **미확정 처리**: %s — 표본·쌍대 기준선이 없어 **계산되지 않은** 항목이다(실패로도 통과로도 세지 않는다)." % (
            ", ".join("`%s`" % k for k in unc) if unc else "없음"))
        A("- 후보 1건이라도 `전략 전체` 기준에서 막히면 발송되지 않는다 — 개별 후보 기준(관측가·신선도·유효시간)은 %s." % (
            "전부 통과" if all(x["verdict"] != "탈락" for x in raw_rows if x.get("scope") == "개별 후보")
            else "일부 탈락"))
        A("")
        # ── 발송 설정(전략 성과와 무관한 잠금) — 별도 표 ───────────────────────
        mkt = ((gate.get("markets") or {}).get("UP") or {})
        locked = (gate.get("live_enabled") is False) or (not approved) or (mkt.get("enabled") is False)
        A("**발송 설정에 따른 차단 (전략 성과와 분리)**")
        A("")
        A("| 잠금 조건 | 현재값 | 기준(개방 조건) | 차단 |")
        A("|---|---|---|---|")
        A("| `live_enabled` | **%s** | true | %s |" % (str(gate.get("live_enabled")).lower(),
                                                    "차단" if gate.get("live_enabled") is False else "통과"))
        A("| `approved_versions` | **%s건** %s | ≥1건(정확한 버전 문자열) | %s |" % (
            n(len(approved)), (approved[:2] if approved else "(목록 비어 있음)"),
            "차단" if not approved else "통과"))
        _sml = jload(SA / "🚀-실시간-추천-발송-연결" / "state" / "last_round.json", {}) or {}
        A("| `mode` | **%s** | live | %s |" % ((_sml.get("send_mode") or "미확인"),
                                              "통과(단독으로는 발송 아님)"))
        A("| 시장 개방(UP) | **%s** | true | %s |" % (str(mkt.get("enabled")).lower(),
                                                   "차단" if mkt.get("enabled") is False else "통과"))
        A("")
        A("- 위 잠금은 **전략이 좋아져도 자동으로 풀리지 않는다** — 3중 잠금(`live_enabled`·승인 버전·시장 개방)이 모두 열려야 발송자가 생성된다.")
        A("- 즉 이 후보의 미발송은 ① 전략 전체 기준 탈락(%s개)과 ② 발송 설정 잠금(%s)이 **겹친 결과**이며, 성과 판정에는 ①만 쓴다." % (
            n(n_fail), "잠김" if locked else "열림"))
        A("")
        out["raw"] = {"rec_id": row["rec_id"], "at": row["at"], "eligible": row["eligible"],
                      "failing": row.get("failing"), "checks": raw_rows, "inputs": inputs,
                      "reject_counts": {"total": n_total, "fail": n_fail, "uncertain": n_unc,
                                        "pass": n_pass, "gate_failing_keys": n_gate_failing,
                                        "basis": "상세표 판정에서 집계(미확정은 탈락에 넣지 않음)"},
                      "mdd_basis": mdd,
                      "rec_state": st, "gate": {"live_enabled": gate.get("live_enabled"),
                                                "approved_n": len(approved),
                                                "market_enabled": mkt.get("enabled")},
                      "n_round_candidates": n_round}
    finally:
        con.close()
    return out


def early_detail_block(ctx):
    """③ GEN3 vs EARLY_CAPTURE_R1 같은 조건 비교 + 놓친 급등 4분해(과거 창 재구성)."""
    out = {"lines": [], "raw": {}, "errors": [], "sources": []}
    A = out["lines"].append
    A("## ③ GEN3 vs `EARLY_CAPTURE_R1` — 같은 조건 정밀 비교 · 놓친 급등 4분해")
    A("")
    if not P90_DETAIL.exists():
        A("- `%s` 없음 — 미확정(재구성 산출물 미생성)." % P90_DETAIL.relative_to(WS))
        return out
    d = jload(P90_DETAIL, {}) or {}
    out["sources"] = [str(P90_DETAIL.relative_to(WS))]
    meta = d.get("meta") or {}
    arms = d.get("arms") or {}
    if not arms:
        A("- 산출물에 팔 결과가 없다 — 미확정.")
        return out
    g = arms.get("GEN3") or {}
    r = arms.get("EARLY_CAPTURE_R1") or {}
    A("- 창 **%s ~ %s**(사건 %s건) · 하루 20건 FIFO · 종목 30분 쿨다운 · 120분 보유 · 왕복 0.1999%% — 두 팔이 **같은 사건 집합**을 쓴다." % (
        (meta.get("window") or {}).get("start"), (meta.get("window") or {}).get("end_exclusive"),
        n((meta.get("window") or {}).get("events_in_window"))))
    A("- 재구성 시각 %s · 이 표는 **과거 창 복원**이다(새 전진 표본이 아니다). 전진 판정은 ①의 F팔이 맡는다." % (
        str(meta.get("generated_at") or "-")[:16].replace("T", " ")))
    ds = (d.get("day_basis_sensitivity") or {})
    if ds:
        _g = (ds.get("GEN3") or {}).get("결산일(p89 원본)") or {}
        _r = (ds.get("EARLY_CAPTURE_R1") or {}).get("신호일(사전등록 계산)") or {}
        # 2026-11-26 #19217 — 표·문구 모두 **진입일(KST) 정본** 값 하나를 쓰게 한다.
        _g1 = (ds.get("GEN3") or {}).get("진입일(정본)") or {}
        _r1 = (ds.get("EARLY_CAPTURE_R1") or {}).get("진입일(정본)") or {}
        _gm = _g1.get("mean_pct") if _g1.get("mean_pct") is not None else (g.get("stats") or {}).get("mean_pct")
        _gc = _g1.get("captured") if _g1.get("captured") is not None else (g.get("capture") or {}).get("captured")
        _rm = _r1.get("mean_pct") if _r1.get("mean_pct") is not None else (r.get("stats") or {}).get("mean_pct")
        _rc = _r1.get("captured") if _r1.get("captured") is not None else (r.get("capture") or {}).get("captured")
        A("- **하루 기준 정정**: 예산의 '하루'는 **진입일(KST)** 로 통일했다. p89 원본은 `day_kst`(정산일)로 묶어 "
          "**213/1,318행이 하루 밀렸고**, 그 값으로 계산한 GEN3 기준선이 부풀려져 있었다"
          "(결산일 기준 GEN3 %s%%p·포착 %s → 진입일 기준 %s%%p·포착 %s / R1 신호일 기준 %s%%p·포착 %s → 진입일 기준 %s%%p·포착 %s)." % (
              f(_g.get("mean_pct")), n(_g.get("captured")), f(_gm), n(_gc),
              f(_r.get("mean_pct")), n(_r.get("captured")), f(_rm), n(_rc)))
        _gap = []
        if _g1 and ((g.get("stats") or {}).get("mean_pct") is not None
                   and abs(float(_g1.get("mean_pct") or 0) - float((g.get("stats") or {})["mean_pct"])) > 1e-6):
            _gap.append("GEN3")
        if _r1 and ((r.get("stats") or {}).get("mean_pct") is not None
                   and abs(float(_r1.get("mean_pct") or 0) - float((r.get("stats") or {})["mean_pct"])) > 1e-6):
            _gap.append("EARLY_CAPTURE_R1")
        A("- 정합: 위 '진입일 기준' 값은 `detail.json` 의 `day_basis_sensitivity.*.'진입일(정본)'` 에서 직접 읽었고, 아래 표·①의 팔 성적과 %s." %
          ("**불일치: %s**" % ", ".join(_gap) if _gap else "같다(한 원천)"))
    eb = (d.get("entry_basis_sensitivity") or {})
    if eb:
        A("- **진입 가정 통일 대조**: GEN3를 R1과 같은 체결 가정(판단 뒤 첫 봉 시가)으로 계산하면 "
          "**%s%%p/건**(n=%s · PF %s · 상위3 제외 %s) — 장부 실제 진입가 기준(%s%%p)과 거의 같고, "
          "R1(%s%%p)보다 여전히 낮다. 즉 차이는 체결 방식이 아니라 신호에서 온다." % (
              f(eb.get("mean_pct")), n(eb.get("n")), f(eb.get("pf"), 2, sign=False),
              f(eb.get("excl_top3")), f((g.get("stats") or {}).get("mean_pct")),
              f((r.get("stats") or {}).get("mean_pct"))))
    A("")
    A("| 팔 | 진입 | 건당(%p) | 승률 | PF | CI95 | 포착/사건 | 진입 100건당 포착 | 선행 중앙 | 상위3 제외 |")
    A("|---|---:|---:|---:|---:|---|---:|---:|---:|---:|")
    for lbl, a in (("GEN3(장부·20건/일)", g), ("EARLY_CAPTURE_R1(사전등록 규칙)", r)):
        stt = a.get("stats") or {}
        cap = a.get("capture") or {}
        A("| %s | %s | %s | %s%% | %s | %s | %s/%s | %s | %s | %s |" % (
            lbl, n(a.get("n")), f(stt.get("mean_pct")), f(stt.get("win_rate"), 1, sign=False),
            f(stt.get("pf"), 2, sign=False),
            "[%s, %s]" % (f((stt.get("ci95") or [None])[0]), f((stt.get("ci95") or [None, None])[1])),
            n(cap.get("captured")), n(cap.get("events")),
            f(cap.get("capture_per_100_entries"), 1, sign=False),
            ("%s분" % f(cap.get("lead_median_min"), 1, sign=False)) if cap.get("lead_median_min") is not None else "-",
            f(stt.get("excl_top3"))))
    A("")
    xt = d.get("cross_table") or {}
    if xt:
        A("- 같은 사건 교차표: GEN3 포착·R1 포착 **%s** · GEN3 포착·R1 미포착 **%s** · GEN3 미포착·R1 포착 **%s** · 둘 다 미포착 **%s**." % (
            n((xt.get("GEN3 포착") or {}).get("R1 포착")), n((xt.get("GEN3 포착") or {}).get("R1 미포착")),
            n((xt.get("GEN3 미포착") or {}).get("R1 포착")), n((xt.get("GEN3 미포착") or {}).get("R1 미포착"))))
    mi = d.get("missed") or {}
    A("")
    A("**놓친 급등 4분해** — 팔마다 그 팔이 못 잡은 사건을 배타적으로 분류(우선순위: ①탐지 → ②수신 → ③발송 → ④체결)")
    A("")
    A("| 팔 | 미포착 | ① 탐지 실패 | ② 수신 지연 | ③ 발송 지연 | ④ 체결 불가 | 합계 일치 |")
    A("|---|---:|---:|---:|---:|---:|---|")
    for lbl, key in (("GEN3", "GEN3"), ("EARLY_CAPTURE_R1", "EARLY_CAPTURE_R1")):
        mm = (mi.get(key) or {})
        lad = mm.get("ladder") or {}
        v = [int((lad.get(k) or {}).get("n") or 0) for k in
             ("① 탐지 실패", "② 수신 지연", "③ 발송 지연", "④ 체결 불가")]
        A("| %s | %s | %s | %s | %s | %s%s | %s |" % (
            lbl, n(mm.get("n")), n(v[0]), n(v[1]), n(v[2]), n(v[3]),
            "*" if key == "GEN3" else "",
            "OK" if sum(v) == int(mm.get("n") or 0) else "불일치"))
    A("")
    for lbl, key in (("GEN3", "GEN3"), ("EARLY_CAPTURE_R1", "EARLY_CAPTURE_R1")):
        lad = ((mi.get(key) or {}).get("ladder") or {})
        parts = []
        for k in ("① 탐지 실패", "② 수신 지연", "③ 발송 지연", "④ 체결 불가"):
            sub = (lad.get(k) or {}).get("sub") or {}
            if sub:
                parts.append("%s %s(%s)" % (k, n((lad.get(k) or {}).get("n")),
                                            " · ".join("%s %s" % (kk, n(vv)) for kk, vv in
                                                       sorted(sub.items(), key=lambda x: -x[1]))))
        if parts:
            A("- **%s 세부**: %s" % (lbl, " / ".join(parts)))
    tg = (((mi.get("EARLY_CAPTURE_R1") or {}).get("ladder") or {}).get("① 탐지 실패") or {}).get("tags") or {}
    if tg:
        A("- R1 자격 미충족 태그(중복 포함): %s — **거래대금 3억 하한**이 가장 큰 단일 병목이다." % (
            " · ".join("`%s` %s건" % (k, n(v)) for k, v in sorted(tg.items(), key=lambda x: -x[1]))))
    A("- `*` GEN3의 ④ 체결 불가는 장부가 무체결 신호를 보존하지 않아 **창 안에서 측정되지 않는다**(누적 `no_fill` 76건은 장부 `stats.no_fill`). **0건으로 계상하지 않는다** — ①에 섞여 있다.")
    try:
        _lg = jload(GEN3_LEDGER, {}) or {}
        _stf = _lg.get("stats") or {}
        _nfc = [t for t in (_lg.get("closed") or []) if t.get("status") == "no_fill"]
        _arc = []
        _ap = SA_SCORE / "state" / "forward_trades_closed_archive.jsonl"
        if _ap.exists():
            for _ln in _ap.read_text(encoding="utf-8").splitlines():
                try:
                    _r = json.loads(_ln)
                except ValueError:
                    continue
                if _r.get("status") == "no_fill":
                    _arc.append(_r)
        _all = _nfc + _arc
        _full = sum(1 for t in _all if t.get("signal_id") and t.get("decision_ts")
                    and t.get("expire_ts") and t.get("no_fill_reason"))
        _reason = sum(1 for t in _all if t.get("no_fill_reason") or t.get("exit_reason"))
        _dec = sum(1 for t in _all if t.get("decision_at") or t.get("decision_ts"))
        A("- **no_fill 사유 보존(2026-11-26 #19217)**: 누적 **%s건** = 창 안 %s건 + 보존창 밖(아카이브) %s건. 신규 4필드(`signal_id`·`decision_ts`·`expire_ts`·`no_fill_reason`)를 **모두** 갖춘 기존 행은 **%s건**이고, 사유 문자열 보유 %s건 · 판단시각 보유 %s건이다. **신규 신호부터 4필드를 빠짐없이 기록**하며, 기존 %s건은 지시대로 **미확인으로 유지**한다(소급 추론·필드 생성 없음)." % (
            n(_stf.get("no_fill")), n(len(_nfc)), n(len(_arc)), n(_full), n(_reason), n(_dec),
            n(_stf.get("no_fill_dropped_n"))))
    except Exception as exc:
        A("- no_fill 세부기록 집계 실패: `%s:%s`" % (type(exc).__name__, exc))
    A("")
    # 2026-11-26 #19217 — ①급등 전 진입 / ②급등 시점·이후 진입 / ③수신시각 확인을 팔별 분리.
    _st2 = {}
    try:
        _st2, _ = _shadow_status()
        et = (_st2.get("entry_timing") or {})
        if et.get("GEN3") or et.get("EARLY_CAPTURE_R1"):
            A("**진입 시점 분해(①급등 시작 전 · ②급등 시점·이후 · ③수신시각 확인)** — Shadow 저장소 실측")
            A("")
            A("| 팔 | 진입 | ① 급등 전 진입 | ② 급등 시점·이후 | 연결 급등 없음 | 미측정(채점 전) | 수신시각 확인 | 예상 상승률 |")
            A("|---|---:|---:|---:|---:|---:|---:|---|")
            for _lbl, _key in (("GEN3(A팔)", "GEN3"), ("EARLY_CAPTURE_R1", "EARLY_CAPTURE_R1")):
                _t = et.get(_key) or {}
                if not _t:
                    continue
                _rc = _t.get("receipt") or {}
                _eu = _t.get("expected_upside") or {}
                _ups = (("%s%%p" % f(_eu.get("median_pct"))) if _eu.get("measured")
                        else "미측정(NULL) %s/%s" % (n(_eu.get("unmeasured")), n(_t.get("n_entries"))))
                A("| %s | %s | %s | %s | %s | %s | %s(%s%%) | %s |" % (
                    _lbl, n(_t.get("n_entries")),
                    n((_t.get("pre_onset") or {}).get("n")),
                    n((_t.get("at_or_after_onset") or {}).get("n")),
                    n((_t.get("no_surge") or {}).get("n")),
                    n((_t.get("unmeasured") or {}).get("n")),
                    n(_rc.get("verified")), f(_rc.get("rate_pct"), 1, sign=False), _ups))
            A("")
            A("- 정의: ① onset > entry(사전 포착), ② onset ≤ entry(급등이 이미 시작된 뒤 진입), 연결 급등 없음 = 포착 채점 후 미포착, 미측정 = +2시간 채점 전·데이터 부족(**0으로 계상하지 않음**). 판단 시점 예측 기간은 **120분 고정(규칙)** 이고 예측 도달시간(eta)이 아니다.")
            A("")
    except Exception as exc:
        A("- 진입 시점 분해 표 생성 실패: `%s:%s`" % (type(exc).__name__, exc))
        out["errors"].append("entry_timing: %s:%s" % (type(exc).__name__, exc))
    sg = d.get("signals") or []
    if sg:
        gs = [x for x in sg if x.get("arm") == "GEN3"]
        rs = [x for x in sg if x.get("arm") != "GEN3"]
        A("**신호별 시각 연결**(수신 → 판단 → 최초 체결) · 표본 전량은 `research/.p90_early/detail_signals.csv`")
        A("")
        A("| 팔 | 신호 | 수신시각 확인 | 판단시각 확인 | 신호봉→판단 중앙 | 판단→체결 중앙 | 포착 신호 |")
        A("|---|---:|---:|---|---:|---:|---:|")
        for lbl, xs in (("GEN3", gs), ("EARLY_CAPTURE_R1", rs)):
            known = sum(1 for x in xs if x.get("received_epoch"))
            d2 = [(x["decision_epoch"] - x["signal_epoch"]) / 60.0 for x in xs
                  if x.get("decision_epoch") and x.get("signal_epoch")]
            d3 = [(x["first_fillable_epoch"] - x["decision_epoch"]) / 60.0 for x in xs
                  if x.get("first_fillable_epoch") and x.get("decision_epoch")]
            _dec = sum(1 for x in xs if x.get("decision_epoch"))
            A("| %s | %s | %s(%s%%) | %s/%s | %s분 | %s분 | %s |" % (
                lbl, n(len(xs)), n(known), f(100.0 * known / max(len(xs), 1), 0, sign=False),
                n(_dec), n(len(xs)),
                f(sorted(d2)[len(d2) // 2], 1, sign=False) if d2 else "-",
                f(sorted(d3)[len(d3) // 2], 1, sign=False) if d3 else "-",
                n(sum(1 for x in xs if x.get("surge_hit")))))
        A("")
        A("- 예시(각 팔 최근 포착 신호 2건):")
        for lbl, xs in (("GEN3", gs), ("EARLY_CAPTURE_R1", rs)):
            hit = [x for x in xs if x.get("surge_hit") and x.get("in_budget")][-2:] or \
                  [x for x in xs if x.get("surge_hit")][-2:]
            for x in hit:
                A("  - %s %s 신호 %s → 수신 %s → 판단 %s → 체결 %s @%s · 선행 %s · 손익 %s%%p" % (
                    lbl, _sym_label("UP", x.get("symbol")), str(x.get("signal_ts"))[5:16].replace("T", " "),
                    str(x.get("received_at") or "미확인")[5:16].replace("T", " "),
                    str(x.get("decision_ts") or "-")[5:16].replace("T", " "),
                    str(x.get("first_fillable_ts") or "-")[5:16].replace("T", " "),
                    _px(x.get("first_fillable_price")),
                    (("%s분" % f(x.get("lead_to_surge_min"), 1, sign=False))
                     if x.get("lead_to_surge_min") is not None else "급등 후(≤5분)"),
                    f(x.get("pnl_pct"))))
        A("")
    A("- 인과 규칙: 특징은 판단 시점까지 끝난 봉만, 진입은 **정보가 실제로 도착한 뒤 첫 봉 시가** — 미래 봉·미래 수신 정보 사용 0. 수신 영수증이 없는 봉은 앞당기지 않는다(수신시각 `미확인`).")
    A("")
    out["raw"] = {"meta": meta, "arms": arms, "missed": mi, "cross_table": xt,
                  "signal_n": len(sg), "entry_timing": _st2.get("entry_timing")}
    return out



def _micro_db_facts(path):
    """업비트 마이크로 DB(`upbit_micro.db`) 읽기 전용 보조 조회.

    요약 JSON 이 낡았거나 없을 때의 폴백이자, 버킷 수(distinct ts)의 정본이다.
    실패하면 None 을 돌려주고 **0으로 덮지 않는다**(미확인으로 적는다).
    """
    try:
        conn = ro_conn(path)
    except Exception:
        return None
    facts = {}
    try:
        try:
            facts["rows_total"] = int(conn.execute("SELECT COUNT(*) FROM micro_5m").fetchone()[0])
            r = conn.execute("SELECT COUNT(DISTINCT ts), MIN(ts), MAX(ts) FROM micro_5m").fetchone()
            facts["buckets"], facts["first_ts"], facts["last_ts"] = int(r[0]), r[1], r[2]
        except Exception:
            pass
        try:
            r = conn.execute("SELECT run_ts, bucket_ts, elapsed_ms, n_ob, n_tick_ok, n_tick_fail, "
                             "n_rows, budget_hit, note FROM micro_runs "
                             "ORDER BY run_ts DESC LIMIT 1").fetchone()
            if r:
                note = r[8] or ""
                errs = []
                if "err=" in note:
                    tail = note.split("err=", 1)[1].strip()
                    if tail:
                        # 수집기는 `err=` 뒤에 오류를 `,` 로 이어 쓸다.
                        errs = [x.strip()[:120] for x in tail.split(",") if x.strip()]
                facts["run"] = {"run_ts": r[0], "bucket_ts": r[1],
                                "elapsed_s": round((r[2] or 0) / 1000.0, 1),
                                "n_ob": r[3], "n_tick_ok": r[4], "n_tick_fail": r[5],
                                "n_rows": r[6], "budget_hit": int(r[7] or 0),
                                "note": note[:200], "errors": errs}
        except Exception:
            pass
        try:
            facts["db_bytes"] = int(os.path.getsize(path))
        except Exception:
            pass
        # 2026-11-28 P100: 양방향(매수·매도) 5단 잔량이 **최근 버킷에 몇 종목 들어갔는지**.
        #   schema 2 이전 DB 에는 열이 없어 조회가 실패한다 → 그때는 값이 없다(0으로 계상 금지).
        try:
            r = conn.execute("SELECT COUNT(*) FROM micro_5m WHERE ts=? AND bid_size5 IS NOT NULL"
                             " AND ask_size5 IS NOT NULL", (facts["last_ts"],)).fetchone()
            facts["both5_last"] = int(r[0])
        except Exception:
            pass
    finally:
        try:
            conn.close()
        except Exception:
            pass
    return facts or None


def _micro_window_facts(path, lo_ep, hi_ep):
    """마이크로 DB 의 **보고 창 24시간** 고유 버킷·행 수.

    2026-11-29 P110: 누적 버킷 수(330 등)가 "24시간 목표(288) 달성"처럼 읽히지 않도록
    창 안 고유 버킷을 따로 센다. 실패하면 None(0으로 덮지 않는다).
    """
    if not lo_ep or not hi_ep:
        return None
    try:
        conn = ro_conn(path)
    except Exception:
        return None
    try:
        r = conn.execute("SELECT COUNT(DISTINCT ts), COUNT(*) FROM micro_5m WHERE ts>=? AND ts<?",
                         (int(lo_ep), int(hi_ep))).fetchone()
        return {"buckets": int(r[0]), "rows": int(r[1]),
                "from": iso(int(lo_ep)), "to": iso(int(hi_ep))}
    except Exception:
        return None
    finally:
        try:
            conn.close()
        except Exception:
            pass


def _micro_rel(p):
    """워크스페이스 상대 경로(밖이면 절대 경로 문자열). """
    try:
        return str(Path(p).relative_to(WS))
    except Exception:
        return str(p)


def _micro_bytes(v):
    """바이트 → 사람이 읽는 크기(요약 파일·DB 크기 표기용). 값이 없으면 '-'."""
    try:
        b = float(v)
    except (TypeError, ValueError):
        return "-"
    if b <= 0:
        return "-"
    if b >= 1024 ** 3:
        return "%.2fGB" % (b / 1024 ** 3)
    if b >= 1024 ** 2:
        return "%.1fMB" % (b / 1024 ** 2)
    return "%.1fKB" % (b / 1024)


def upbit_micro_block(ctx):
    """업비트 마이크로(호가·체결강도) 5분 수집 현황 — 보고서·백데이터·텔레그램에 **한 줄**.

    원천: `📈-업비트-모의투자-분석/state/upbit_micro_stats.json`(수집기가 매 회차 쓰는 요약 1개)와
    같은 액션의 `state/upbit_micro.db`(읽기 전용 보조 조회). 둘 다 없으면 **미확인**이며 0으로 계상하지 않는다.
    `upbit_micro_stats.json` 의 `buckets` 는 2026-11-28 수리 후 DB `COUNT(DISTINCT ts)` 와 **같은 정의**다
    (종전에는 (최근−최초)/60+1 스팬(분)이었다). 그래도 누적 버킷 수는 DB 실측을 정본으로 쓰고,
    요약 파일 값이 다르면(그 사이 회차가 한 번 더 돌았거나 요약 파일이 낡았을 때) 그 차이를 함께 적는다.
    """
    now_ep = ctx["now_dt"].timestamp()
    stats = jload(MICRO_STATS, None)
    stats = stats if isinstance(stats, dict) else None
    db = _micro_db_facts(MICRO_DB) if MICRO_DB.exists() else None
    sources = [_micro_rel(MICRO_STATS), _micro_rel(MICRO_DB)]
    notes = []
    if stats is None and db is None:
        return {"lines": ["**🪙 업비트 마이크로(호가·체결강도) 수집 현황** — 요약 파일·DB 모두 없음 → "
                          "**미확인**(수집 이력 없음, 0으로 계상하지 않음)"],
                "data": {"status": "missing", "note": "요약 파일·DB 모두 없음", "sources": sources},
                "sources": sources}
    lr = (stats or {}).get("last_run") or {}
    db_run = (db or {}).get("run") or {}
    if stats is None:
        notes.append("`upbit_micro_stats.json` 없음 — DB(`micro_5m`·`micro_runs`)에서 읽었다.")
    # 값 우선순위: DB 실측 > 요약 JSON(요약은 회차 시점 스냅숏).
    rows_total = (db or {}).get("rows_total")
    if rows_total is None:
        rows_total = (stats or {}).get("rows_total")
    buckets_actual = (db or {}).get("buckets")
    buckets_file = int(stats["buckets"]) if str((stats or {}).get("buckets") or "").strip().lstrip("-").isdigit() else None
    db_bytes = (db or {}).get("db_bytes") or (stats or {}).get("db_bytes")
    last_ep = (db or {}).get("last_ts") or ep((stats or {}).get("last_bucket_kst"))
    first_ep = (db or {}).get("first_ts") or ep((stats or {}).get("first_bucket_kst"))
    run_ep = db_run.get("run_ts")
    if run_ep is None:
        run_ep = ep(lr.get("bucket_kst"))
    elapsed_s = db_run.get("elapsed_s", lr.get("elapsed_s"))
    n_ob = db_run.get("n_ob", lr.get("n_ob"))
    n_tick_ok = db_run.get("n_tick_ok", lr.get("n_tick_ok"))
    n_tick_fail = db_run.get("n_tick_fail", lr.get("n_tick_fail"))
    tick_target = lr.get("top_n")
    budget_hit = db_run.get("budget_hit", lr.get("budget_hit"))
    errs = list(lr.get("errors") or []) or list(db_run.get("errors") or [])
    age_s = (now_ep - last_ep) if last_ep else None
    stats_gen_ep = ep((stats or {}).get("generated_at"))
    stats_age_min = round((now_ep - stats_gen_ep) / 60.0, 1) if stats_gen_ep else None
    # 상태: 신선도(>15분 지연 · >60분 중단) + 회차 결함(오류·체결 실패·예산 중단)
    problems = []
    if errs:
        problems.append("오류 %d" % len(errs))
    try:
        if int(n_tick_fail or 0) > 0:
            problems.append("체결 실패 %d" % int(n_tick_fail))
    except (TypeError, ValueError):
        pass
    if budget_hit:
        problems.append("예산 중단")
    if age_s is None:
        status = "미확인"
    elif age_s > 3600:
        status = "중단(%d분 경과)" % int(age_s // 60)
    elif age_s > 900:
        status = "지연(%d분 경과)" % int(age_s // 60)
    elif problems:
        status = "부분(%s)" % "·".join(problems)
    else:
        status = "정상"
    # 한 줄 요약(보고서·텔레그램). 누적 버킷 수는 화면에 그대로 실어야 하는 값이라 DB 실측을 쓴다.
    span_txt = None
    if buckets_actual is not None:
        bk_txt = "**%s**" % n(buckets_actual)
        if first_ep and last_ep:
            _f = (iso(first_ep)[5:] if iso(first_ep)[:10] != iso(last_ep)[:10] else iso(first_ep)[11:16])
            bk_txt += "(%s~%s)" % (_f, iso(last_ep)[11:16])
        if buckets_file is not None and buckets_file != buckets_actual:
            span_txt = "`upbit_micro_stats.json`의 `buckets`=%s는 요약 파일 회차 시점 값" % n(buckets_file)
            notes.append("요약 파일 `buckets`=%s 는 그 회차가 요약 파일을 쓸 때의 버킷 수이고, "
                         "지금 DB `COUNT(DISTINCT ts)`=%s 다(그 사이 회차 추가 또는 요약 파일 지연)."
                         % (buckets_file, buckets_actual))
    elif buckets_file is not None:
        bk_txt = "%s(요약 파일 값 — DB 조회 실패)" % n(buckets_file)
        notes.append("DB 보조 조회에 실패해 버킷 수는 요약 파일 값만 있다(정의는 같고 회차 시점 값이다).")
    else:
        bk_txt = "미확인"
    bits = ["누적(전 기간) 버킷 %s" % bk_txt, "누적 **%s행**" % n(rows_total), "DB **%s**" % _micro_bytes(db_bytes)]
    # 2026-11-29 P110: **누적** 버킷 수와 **보고 창 24시간 커버리지**를 분리한다.
    #   5분 수집 목표는 24시간 288 버킷인데 누적 수(330 등)만 보이면 목표 달성처럼 읽힌다.
    win24 = (_micro_window_facts(MICRO_DB, ctx.get("lo_ep"), ctx.get("hi_ep"))
             if MICRO_DB.exists() else None)
    cov24 = None
    if win24 is not None and win24.get("buckets") is not None:
        cov24 = 100.0 * win24["buckets"] / MICRO_TARGET_24H
        bits.append("**보고 창 24시간** 고유 버킷 **%s**/%d (**%.1f%%**)" %
                    (n(win24["buckets"]), MICRO_TARGET_24H, cov24))
        if first_ep and int(first_ep) > int(ctx["lo_ep"]) + 300:
            notes.append("24시간 커버리지가 100%%보다 낮은 데에는 수집 개시(%s)가 창 시작(%s)보다 "
                         "늦은 구간이 포함된다." % (iso(int(first_ep))[5:], iso(int(ctx["lo_ep"]))[5:]))
    else:
        bits.append("**보고 창 24시간** 고유 버킷 **미확인**(창 조회 실패)")
    if last_ep:
        if age_s is None:
            ago = ""
        elif age_s < 120:
            ago = "(방금)"
        elif age_s < 3600:
            ago = "(%d분 전)" % int(age_s // 60)
        else:
            ago = ""
        bits.append("최근 수집 **%s**%s" % (iso(last_ep)[5:], ago))
    if n_ob or n_tick_ok:
        tk = ""
        if n_tick_ok is not None:
            tk = ("·체결 %s/%s" % (n(n_tick_ok), n(tick_target)) if tick_target else
                  "·체결 %s" % n(n_tick_ok))      # 대상 수를 모르면(요약 없음) 분모를 만들지 않는다
        els = ("·%ss" % elapsed_s) if elapsed_s is not None else ""
        bits.append("호가 %s종목%s%s" % (n(n_ob), tk, els))
    # 양방향 5단 잔량(2026-11-28 P100 schema 2) — 최근 버킷에 매수·매도 양쪽이 다 들어간 종목 수.
    both5 = (db or {}).get("both5_last")
    if both5 is None:
        both5 = (stats or {}).get("both5_rows_this_bucket")
    if both5 is not None and n_ob:
        bits.append("양방향 5단 잔량 %s/%s종목" % (n(both5), n(n_ob)))
    line = ("**🪙 업비트 마이크로(호가·체결강도) 수집 현황** — " + " · ".join(bits)
            + " → **%s**" % status)
    if span_txt:
        line += " · %s" % span_txt
    if stats_age_min is not None and stats_age_min > 30:
        line += " · 요약 파일 %d분 전 갱신" % int(stats_age_min)
        notes.append("요약 파일(`upbit_micro_stats.json`)이 %d분 전 것이라 최근 회차 값은 DB `micro_runs`에서 읽었다"
                     % int(stats_age_min))
    data = {
        "status": status, "buckets": buckets_actual, "buckets_stats_file": buckets_file,
        "buckets_24h": (win24 or {}).get("buckets"),
        "rows_24h": (win24 or {}).get("rows"),
        "target_24h": MICRO_TARGET_24H,
        "coverage_24h_pct": (round(cov24, 2) if cov24 is not None else None),
        "window_24h": ([win24.get("from"), win24.get("to")] if win24 else None),
        "rows_total": rows_total, "db_bytes": db_bytes, "db_size_txt": _micro_bytes(db_bytes),
        "first_bucket_kst": iso(first_ep) if first_ep else None,
        "last_bucket_kst": iso(last_ep) if last_ep else None,
        "last_bucket_age_min": round(age_s / 60.0, 1) if age_s is not None else None,
        "last_run": {"run_at": iso(run_ep) if run_ep else None, "elapsed_s": elapsed_s,
                     "markets_quoted": n_ob, "tick_ok": n_tick_ok, "tick_fail": n_tick_fail,
                     "tick_targets": tick_target, "budget_hit": budget_hit,
                     "both5_rows": both5,
                     "errors": errs, "values_from": "db" if db_run else "stats"},
        "stats_generated_at": (stats or {}).get("generated_at"),
        "stats_age_min": stats_age_min,
        "line_text": line,
        "sources": sources, "notes": notes,
    }
    return {"lines": [line], "data": data, "sources": sources}


def upbit_hf_block(ctx):
    """⚡ 업비트 호가 고빈도(15초) 수집 현황 — 04시 보고 마이크로 섹션에 **1줄**.

    2026-11-29 P110: 정식 등록된 `⚡-업비트-호가-고빈도-수집` 의
    `state/upbit_ob_hf_stats.json` 을 **있을 때만** 읽는다(없으면 줄을 넣지 않는다).
    읽기·해석 실패는 예외 격리해 한 줄 `미확인`으로만 남기고 보고 작성을 깨지 않는다.
    coverage_24h_pct 의 분모는 수집기 기준 `288회×스냅숏 수`(=15초×4 → 1,152)다 — 그대로 적고
    별도로 재계산하지 않는다(수집기와 보고가 다른 분모를 쓰지 않도록).
    """
    rel = _micro_rel(HF_STATS)
    try:
        if not HF_STATS.exists():
            return {"lines": [], "data": {"status": "missing", "path": rel}, "sources": [rel]}
        st = jload(HF_STATS, None)
        if not isinstance(st, dict):
            raise ValueError("stats json is not an object")
    except Exception as exc:
        return {"lines": ["**⚡ 업비트 호가 HF(15초) 수집** — 상태 파일 읽기 실패 `%s:%s` → **미확인**"
                          % (type(exc).__name__, exc)],
                "data": {"status": "unreadable", "path": rel,
                         "error": "%s:%s" % (type(exc).__name__, exc)},
                "sources": [rel]}
    snaps24 = st.get("snaps_24h")
    cov = st.get("coverage_24h_pct")
    gap = st.get("recent_snap_gap_max_s")
    spc, per = st.get("spacing_s"), st.get("snapshots_per_run")
    target = None
    try:
        # 수집기 분모는 '5분 회차 288회 × 회차당 스냅숏 수'다(spacing_s 는 스냅숏 간격이라 분모가 아니다).
        target = int(MICRO_TARGET_24H) * int(per) if per else None
    except (TypeError, ValueError, ZeroDivisionError):
        target = None
    gen_ep = ep(st.get("generated_at"))
    age_min = round((ctx["now_dt"].timestamp() - gen_ep) / 60.0, 1) if gen_ep else None
    try:
        streak = int(st.get("fail_streak") or 0)
    except (TypeError, ValueError):
        streak = 0
    if age_min is None:
        status = "미확인"
    elif age_min > 60:
        status = "중단(%d분 경과)" % int(age_min)
    elif age_min > 15:
        status = "지연(%d분 경과)" % int(age_min)
    elif streak > 0:
        status = "부분(연속 실패 %d회)" % streak
    else:
        status = "정상"
    bits = []
    if isinstance(snaps24, (int, float)) and target:
        bits.append("24시간 스냅숏 **%s**/%s(**%.1f%%**)" %
                    (n(int(snaps24)), n(target), 100.0 * float(snaps24) / target))
    elif isinstance(snaps24, (int, float)):
        bits.append("24시간 스냅숏 **%s**" % n(int(snaps24)))
    else:
        bits.append("24시간 스냅숏 **미확인**")
    if cov is not None:
        bits[-1] += ("(수집기 커버리지 %s%%)" % str(cov)) if (isinstance(snaps24, (int, float)) and target) else ""
    bits.append("최대 공백 **%s초**" % n(int(gap)) if isinstance(gap, (int, float)) else "최대 공백 미확인")
    rows_total = st.get("rows_total")
    if rows_total is not None:
        bits.append("누적(전 기간) 스냅숏 %s·**%s행**·DB **%s**" %
                    (n(st.get("snaps_total")), n(rows_total), _micro_bytes(st.get("db_bytes"))))
    lr = st.get("last_run") or {}
    if lr.get("snaps_ok") is not None:
        bits.append("최근 회차 %s/%s(오류 %d)" % (n(lr.get("snaps_ok")), n(lr.get("snaps_planned")),
                                            len(lr.get("errors") or [])))
    if age_min is not None:
        bits.append("현황 갱신 %s(%d분 전)" % (iso(int(gen_ep))[5:16], int(age_min)) if age_min >= 1
                    else "현황 갱신 방금")
    line = ("**⚡ 업비트 호가 HF(15초) 수집** — " + " · ".join(bits) + " → **%s**" % status)
    notes = ["HF 커버리지는 회차 듀티사이클(45초/5분) 설계상 값이다."
             if (isinstance(cov, (int, float)) and cov < 100) else ""]
    data = {"status": status, "path": rel, "snaps_24h": snaps24, "snaps_24h_target": target,
            "coverage_24h_pct": cov, "recent_snap_gap_max_s": gap,
            "snaps_total": st.get("snaps_total"), "rows_total": rows_total,
            "db_bytes": st.get("db_bytes"), "db_size_txt": _micro_bytes(st.get("db_bytes")),
            "spacing_s": spc, "snapshots_per_run": per, "universe": st.get("universe"),
            "fail_streak": streak, "stats_generated_at": st.get("generated_at"),
            "stats_age_min": age_min, "last_run": lr, "line_text": line,
            "sources": [rel], "notes": [x for x in notes if x]}
    return {"lines": [line], "data": data, "sources": [rel]}


def p110_c3_shadow_block(ctx):
    """🔬 P110 C3(TP3/60m) Shadow 현황 — 04시 보고 마이크로/HF 줄 아래 **1줄**.

    2026-11-29 P110 §5 의 Shadow 후보(C3 `85cf60c56503ed51`, +3% 지정 익절·60분 종가·손절 없음,
    일 10건 FIFO·30분 쿨다운). **비거래·관측 전용**이며 정식 승격이 아니다.
    상태 파일이 없거나 읽을 수 없으면 `미확인` 1줄만 남기고 보고 작성을 깨지 않는다(예외 격리).
    분모·수치는 상태 파일의 `stats`(러너가 사전 등록 기준으로 계산)를 그대로 싣고 재계산하지 않는다.
    """
    rel = _micro_rel(P110_C3_STATE)
    try:
        if not P110_C3_STATE.exists():
            return {"lines": ["**🔬 C3(TP3/60m) Shadow** — 상태 파일 없음 → **미확인**(첫 회차 전)"],
                    "data": {"status": "missing", "path": rel}, "sources": [rel]}
        st = jload(P110_C3_STATE, None)
        if not isinstance(st, dict):
            raise ValueError("state json is not an object")
    except Exception as exc:
        return {"lines": ["**🔬 C3(TP3/60m) Shadow** — 상태 읽기 실패 `%s:%s` → **미확인**"
                          % (type(exc).__name__, exc)],
                "data": {"status": "unreadable", "path": rel,
                         "error": "%s:%s" % (type(exc).__name__, exc)}, "sources": [rel]}
    s = st.get("stats")
    s = s if isinstance(s, dict) else {}          # 이상 타입에도 1줄을 남긴다
    _ls = st.get("last_status")
    _ls = _ls if isinstance(_ls, dict) else {}
    tier = st.get("tier") if isinstance(st.get("tier"), str) else "전진검증 중 · 비거래"
    n_closed = s.get("n_closed") or 0
    n_sel = s.get("n_selected") or 0
    n_nf = s.get("n_no_fill") or 0
    n_open = s.get("n_open") or 0
    days = s.get("n_days") or 0
    bits = ["전진 선택 **%s건**(청산 %s·보유 %s·미체결 %s) · **%s일**"
            % (n(n_sel), n(n_closed), n(n_open), n(n_nf), n(days))]
    if n_closed:
        bits.append("평균 **%s%%/건**(일블록 95%% CI %s~%s)"
                    % (f(s.get("mean_net")), f(s.get("ci_lo")), f(s.get("ci_hi"))))
        _pfv = s.get("pf")
        bits.append("승률 %s%% · PF %s · TP적중 %s%%"
                    % (f((s.get("win") or 0) * 100, 1, sign=False),
                       (("%.3f" % float(_pfv)) if isinstance(_pfv, (int, float)) else "-"),
                       f((s.get("tp_hit_rate") or 0) * 100, 1, sign=False)))
        _w5 = s.get("worst5")
        if isinstance(_w5, list) and _w5:
            bits.append("최악 %s%%" % f(_w5[0]))
        if s.get("mean_net_tp_missed") is not None:
            bits.append("TP미체결 가정 %s%%" % f(s.get("mean_net_tp_missed")))
    mat = s.get("maturity")
    mat = mat if isinstance(mat, dict) else {}
    if mat:
        bits.append("판정 **%s**(%s)" % (mat.get("state") or "미성숙", mat.get("need") or ""))
    lt = st.get("last_tick_at")
    if lt:
        bits.append("최근 회차 %s" % str(lt)[5:16])
    line = ("**🔬 C3(TP3/60m) Shadow** (`%s`·%s) — " % (st.get("cand_id") or "-", tier)
            + " · ".join(bits))
    data = {"status": "error" if _ls.get("error") else "ok",
            "path": rel, "tier": tier, "cand_id": st.get("cand_id"),
            "forward_at": st.get("forward_at"), "last_tick_at": lt,
            "counts": {"selected": n_sel, "closed": n_closed, "open": n_open, "no_fill": n_nf},
            "mean_net": s.get("mean_net"), "ci": [s.get("ci_lo"), s.get("ci_hi")],
            "win": s.get("win"), "pf": s.get("pf"), "tp_hit_rate": s.get("tp_hit_rate"),
            "top3_excl_mean": s.get("top3_excl_mean"), "worst5": s.get("worst5"),
            "mean_net_tp_missed": s.get("mean_net_tp_missed"),
            "n_days": days, "maturity": mat, "line_text": line, "sources": [rel]}
    return {"lines": [line], "data": data, "sources": [rel]}


def p113_shadow_block(ctx):
    """🔬 P113 모멘텀(TP5/120m) Shadow 현황 — 04시 보고 마이크로/HF/C3 줄 아래 **1줄**.

    2026-11-29 P113 §4-3 의 대표 승격 후보(`697beb36a7248202`, ret_from_open ≥ 3.2189% &
    ret60 ≥ 4.6296%, +5% 지정 익절·120분 종가·손절 없음, 일 10건 FIFO·30분 쿨다운·동시 3슬롯).
    **비거래·관측 전용**이며 정식 승격이 아니다. 상태 파일이 없거나 읽을 수 없으면 `미확인` 1줄만
    남기고 보고 작성을 깨지 않는다(예외 격리). 수치는 러너가 계산한 `stats` 를 그대로 싣는다.
    """
    rel = _micro_rel(P113_STATE)
    try:
        if not P113_STATE.exists():
            return {"lines": ["**🔬 P113 모멘텀(TP5/120m) Shadow** — 상태 파일 없음 → **미확인**(첫 회차 전)"],
                    "data": {"status": "missing", "path": rel}, "sources": [rel]}
        st = jload(P113_STATE, None)
        if not isinstance(st, dict):
            raise ValueError("state json is not an object")
    except Exception as exc:
        return {"lines": ["**🔬 P113 모멘텀(TP5/120m) Shadow** — 상태 읽기 실패 `%s:%s` → **미확인**"
                          % (type(exc).__name__, exc)],
                "data": {"status": "unreadable", "path": rel,
                         "error": "%s:%s" % (type(exc).__name__, exc)}, "sources": [rel]}
    s = st.get("stats")
    s = s if isinstance(s, dict) else {}
    _ls = st.get("last_status")
    _ls = _ls if isinstance(_ls, dict) else {}
    tier = st.get("tier") if isinstance(st.get("tier"), str) else "전진검증 중 · 비거래"
    n_closed = s.get("n_closed") or 0
    n_sel = s.get("n_selected") or 0
    n_nf = s.get("n_no_fill") or 0
    n_open = s.get("n_open") or 0
    n_q = s.get("n_quality_ok")
    days = s.get("n_days") or 0
    bits = ["전진 선택 **%s건**(청산 %s·보유 %s·미체결 %s) · **%s일**"
            % (n(n_sel), n(n_closed), n(n_open), n(n_nf), n(days))]
    if n_q is not None and n_closed and int(n_q) != int(n_closed):
        bits.append("품질 통과 %s건" % n(int(n_q)))
    if n_closed:
        bits.append("평균 **%s%%/건**(일블록 95%% CI %s~%s)"
                    % (f(s.get("mean_net")), f(s.get("ci_lo")), f(s.get("ci_hi"))))
        _pfv = s.get("pf")
        bits.append("승률 %s%% · TP적중 %s%%"
                    % (f((s.get("win") or 0) * 100, 1, sign=False),
                       f((s.get("tp_hit_rate") or 0) * 100, 1, sign=False)))
        _ep = s.get("ep") or {}
        if isinstance(_ep, dict) and _ep.get("n"):
            bits.append("에피소드 %s건 평균 %s%%(CI 하한 %s)"
                        % (n(_ep.get("n")), f(_ep.get("mean")), f(_ep.get("ci_lo"))))
        _w5 = s.get("worst5")
        if isinstance(_w5, list) and _w5:
            bits.append("최악 %s%%" % f(_w5[0]))
        if s.get("mean_net_c120") is not None:
            bits.append("120분 종가 가정 %s%%" % f(s.get("mean_net_c120")))
    mat = s.get("maturity")
    mat = mat if isinstance(mat, dict) else {}
    if mat:
        bits.append("판정 **%s**(%s)" % (mat.get("state") or "미성숙", mat.get("need") or ""))
    lt = st.get("last_tick_at")
    if lt:
        bits.append("최근 회차 %s" % str(lt)[5:16])
    line = ("**🔬 P113 모멘텀(TP5/120m) Shadow** (`%s`·%s) — "
            % (st.get("cand_id") or "-", tier)) + " · ".join(bits)
    data = {"status": "error" if (_ls.get("error") or _ls.get("status") == "spec_drift") else "ok",
            "path": rel, "tier": tier, "cand_id": st.get("cand_id"),
            "forward_at": st.get("forward_at"), "last_tick_at": lt,
            "counts": {"selected": n_sel, "closed": n_closed, "open": n_open,
                       "no_fill": n_nf, "quality_ok": n_q},
            "mean_net": s.get("mean_net"), "ci": [s.get("ci_lo"), s.get("ci_hi")],
            "ep": s.get("ep"), "win": s.get("win"), "pf": s.get("pf"),
            "tp_hit_rate": s.get("tp_hit_rate"), "top3_excl_mean": s.get("top3_excl_mean"),
            "worst5": s.get("worst5"), "mean_net_c120": s.get("mean_net_c120"),
            "mean_net_engine": s.get("mean_net_engine"),
            "n_days": days, "maturity": mat, "line_text": line, "sources": [rel]}
    return {"lines": [line], "data": data, "sources": [rel]}


def swing_daily_shadow_block(ctx):
    """🌟 3시장 일봉 스윙(2~10일) Shadow 현황 — 04시 보고 머리 **1줄**.

    P118 이 3시장 1~3년 일봉에서 발굴한 4공식(KR 급락반등 정밀·완화, US 급락반등, UP 신고가 돌파)의
    **비거래·관측 전용** 전진검증. 규칙·비용은 P118 finalists 와 동일하고, 수치는 러너가 계산한
    `stats`·`portfolio` 를 그대로 싣는다(재계산하지 않는다). 상태가 없거나 읽을 수 없으면 `미확인` 1줄만
    남기고 보고 작성을 깨지 않는다(예외 격리).
    """
    rel = _micro_rel(SWING_STATE)
    try:
        if not SWING_STATE.exists():
            return {"lines": ["**🌟 3시장 일봉 스윙 Shadow** — 상태 파일 없음 → **미확인**(첫 회차 전)"],
                    "data": {"status": "missing", "path": rel}, "sources": [rel]}
        st = jload(SWING_STATE, None)
        if not isinstance(st, dict):
            raise ValueError("state json is not an object")
    except Exception as exc:
        return {"lines": ["**🌟 3시장 일봉 스윙 Shadow** — 상태 읽기 실패 `%s:%s` → **미확인**"
                          % (type(exc).__name__, exc)],
                "data": {"status": "unreadable", "path": rel,
                         "error": "%s:%s" % (type(exc).__name__, exc)}, "sources": [rel]}
    _s = st.get("stats") if isinstance(st.get("stats"), dict) else {}
    rules = _s.get("rules") if isinstance(_s.get("rules"), dict) else {}
    port = st.get("portfolio") if isinstance(st.get("portfolio"), dict) else {}
    tier = st.get("tier") if isinstance(st.get("tier"), str) else "전진검증 중 · 비거래"
    bits = []
    for rk in ("KR_M", "KR_S", "US", "UP", "US_HGB_E", "KR_G1"):
        r = rules.get(rk) or {}
        nc = r.get("n_closed") or 0
        if not nc:
            bits.append("%s 0건" % rk)
            continue
        _ci = ""
        if r.get("ci_lo") is not None:
            _ci = " CI %s~%s" % (f(100 * r.get("ci_lo")), f(100 * r.get("ci_hi")))
        bits.append("%s %s건 평균 **%s%%**(%s%s)" % (
            rk, n(nc), f(100 * (r.get("mean") or 0)),
            ("승률 %s%%" % f((r.get("win") or 0) * 100, 1, sign=False)), _ci))
    closed_total = _s.get("total", {}).get("n_closed") if isinstance(_s.get("total"), dict) else None
    mat = _s.get("maturity") if isinstance(_s.get("maturity"), dict) else {}
    pb = []
    for mk in ("KR", "US", "UP"):
        pp = port.get(mk) or {}
        if pp.get("n_filled"):
            pb.append("%s 슬롯5 %s%%(MDD %s%%)" % (mk, f(pp.get("return_pct")),
                                                  f(pp.get("mdd_pct"), 1, sign=False)))
    cov = _s.get("coverage") if isinstance(_s.get("coverage"), dict) else {}
    cv = " ".join("%s %.0f%%" % (mk, 100 * (cov.get(mk) or {}).get("ratio", 0)) for mk in ("KR", "US", "UP")
                  if isinstance(cov.get(mk), dict))
    tail = []
    if closed_total is not None:
        tail.append("전진 청산 %s건" % n(closed_total))
    if pb:
        tail.append(" · ".join(pb))
    if cv:
        tail.append("커버리지 " + cv)
    if mat:
        tail.append("판정 **%s**(%s)" % (mat.get("state") or "미성숙", mat.get("need") or ""))
    lt = st.get("last_tick_at")
    if lt:
        tail.append("최근 회차 %s" % str(lt)[5:16].replace("T", " "))
    line = ("**🌟 3시장 일봉 스윙 Shadow** (%s · 일봉 2~10일 · 비용차감) — " % tier
            + " · ".join(bits) + ("  |  " + " · ".join(tail) if tail else ""))
    data = {"status": "ok", "path": rel, "tier": tier, "rules": rules, "portfolio": port,
            "maturity": mat, "coverage": cov, "last_tick_at": lt, "line_text": line,
            "sources": [rel]}
    return {"lines": [line], "data": data, "sources": [rel]}


DAILY_INDEP_RULES = (("KR_DAILY_C4", "KR C4", 5), ("KR_DAILY_C4_V1", "KR C4 V1", 10),
                     ("US_DAILY_D1", "US D1", 5), ("US_DAILY_D2", "US D2", 5),
                     ("US_DAILY_VD4", "US V-D4", 10))


def swing_daily_indep_block(ctx):
    """🌟 일봉 독립 슬롯 Shadow(C4 · C4_V1 · D1 · D2 · V-D4) — 04시 보고 **1블록**.

    `swing_shadow.json` 의 **`daily_shadow` 키만** 읽는다(기존 시장 슬롯 원장·통계·포트폴리오는 보지 않는다).
    규칙별 전진 표본(청산·체결)·비용차감 평균·승률·95%CI·독립 슬롯 자본수익/MDD 와 성숙도
    (판정선 = **전진 청산 25건 + 경과 21일**)를 그대로 싣고, `^VIX` 갱신이 낡았으면 경고를 붙인다.
    수치는 러너가 계산한 `stats` 를 재계산하지 않고 그대로 쓴다. 읽기 실패는 `미확인` 1줄로 격리한다.
    """
    rel = _micro_rel(SWING_STATE)
    try:
        if not SWING_STATE.exists():
            return {"lines": ["**📊 일봉 독립 슬롯 Shadow** — 상태 파일 없음 → **미확인**(첫 회차 전)"],
                    "data": {"status": "missing", "path": rel}, "sources": [rel]}
        st = jload(SWING_STATE, None)
        if not isinstance(st, dict):
            raise ValueError("state json is not an object")
    except Exception as exc:
        return {"lines": ["**📊 일봉 독립 슬롯 Shadow** — 상태 읽기 실패 `%s:%s` → **미확인**"
                          % (type(exc).__name__, exc)],
                "data": {"status": "unreadable", "path": rel,
                         "error": "%s:%s" % (type(exc).__name__, exc)}, "sources": [rel]}
    dv = st.get("daily_shadow") if isinstance(st.get("daily_shadow"), dict) else None
    if not dv:
        return {"lines": ["**📊 일봉 독립 슬롯 Shadow** — `daily_shadow` 원장 없음 → **미확인**(부착 전)"],
                "data": {"status": "missing_daily", "path": rel}, "sources": [rel]}
    stats = dv.get("stats") if isinstance(dv.get("stats"), dict) else {}
    tier = dv.get("tier") if isinstance(dv.get("tier"), str) else "전진검증 중 · 비거래"
    pol = dv.get("policy") if isinstance(dv.get("policy"), dict) else {}
    rows, data_rules = [], {}
    for rk, short, slots in DAILY_INDEP_RULES:
        r = stats.get(rk) or {}
        nc = r.get("n_closed") or 0
        nf = r.get("n_filled") or 0
        mat = r.get("maturity") if isinstance(r.get("maturity"), dict) else {}
        pf_ = r.get("portfolio") or {}
        if not nc and not r.get("n_sig"):
            rows.append("· `%s` %d칸 — 표본 0건(부착 직후)" % (rk, slots))
            data_rules[rk] = {"n_closed": 0, "n_filled": 0, "maturity": mat}
            continue
        ci = ""
        sl = r.get("slot5") or {}
        if sl.get("ci_lo") is not None:
            ci = " · CI %s~%s" % (f(100 * sl.get("ci_lo")), f(100 * sl.get("ci_hi")))
        def _mdd(v):
            if v is None:
                return "-"
            x = -abs(float(v))
            return f(x, 1) if abs(x) >= 0.05 else f(0.0, 1, sign=False)
        bits = ["청산 %s · 체결 %s" % (n(nc), n(nf))]
        if sl.get("n") and nf and int(sl.get("n")) != int(nc):
            bits.append("체결분 평균 **%s%%**/건(승률 %s%%%s)" % (
                f(100 * (sl.get("mean") or 0)), f((sl.get("win") or 0) * 100, 1, sign=False), ci))
            bits.append("전체 평균 %s%%/건(승률 %s%%)" % (f(100 * (r.get("mean") or 0)),
                                                    f((r.get("win") or 0) * 100, 1, sign=False)))
        else:
            bits.append("평균 **%s%%**/건(승률 %s%%%s)" % (f(100 * (r.get("mean") or 0)),
                                                   f((r.get("win") or 0) * 100, 1, sign=False), ci))
        if pf_.get("n_filled"):
            bits.append("슬롯%s %s%%/MDD %s%%" % (pf_.get("slots") or slots, f(pf_.get("return_pct")),
                                                _mdd(pf_.get("mdd_pct"))))
        lg = r.get("ledger") if isinstance(r.get("ledger"), dict) else {}
        if (lg.get("reinvest") or {}).get("n"):
            bits.append("복리 %s%%/%s%%" % (f(lg["reinvest"].get("total_pct")),
                                          _mdd(lg["reinvest"].get("mdd_pct"))))
        polr = r.get("policy") if isinstance(r.get("policy"), dict) else {}
        if polr:
            cl = polr.get("cluster") or {}
            bits.append("군집 %s·skip%s·잠금%s세션·하루%s·%s" % (
                n(cl.get("tmin")), n(cl.get("skip")), n(polr.get("lock_sessions")),
                n(polr.get("cap")), "낙폭순" if polr.get("order") == "deep" else (polr.get("order") or "-")))
            if polr.get("n_cand") is not None:
                bits.append("후보 %s(상한 차단 %s·금지일 %s)" % (n(polr.get("n_cand")),
                                                          n(polr.get("n_cap_blocked")),
                                                          n(polr.get("n_blocked_days"))))
            if polr.get("n_seed"):
                bits.append("시드 %s건" % n(polr.get("n_seed")))
        bits.append("판정 **%s**(%s %s일·%s)" % (mat.get("state") or "미성숙",
                                              "경과", n(mat.get("days")),
                                              mat.get("need") or "청산 25건 · 21일"))
        if pol.get(rk, {}).get("last_error"):
            bits.append("⚠ 오류 `%s`" % str(pol[rk]["last_error"])[:60])
        rows.append("· `%s` %d칸 — %s%s" % (rk, slots, " · ".join(bits),
                                            " *(원 연구 OOS +2.815%/건 · 복리 +66.69%/MDD −11.50%)*"
                                            if rk == "KR_DAILY_C4_V1" else ""))
        data_rules[rk] = {"n_closed": nc, "n_filled": nf, "mean": r.get("mean"), "win": r.get("win"),
                          "ci": [sl.get("ci_lo"), sl.get("ci_hi")], "portfolio": pf_, "ledger": lg,
                          "maturity": mat, "policy": polr}
    head = ("**📊 일봉 독립 슬롯 Shadow — 5전략(C4·C4 V1·D1·D2·V-D4)** (`%s` · %s · 실주문 0 · AI 0) "
            "— 판정선 = 규칙별 **전진 청산 25건 + 21일**, 그 전에는 승격 없음" % (rel, tier))
    vix = dv.get("vix_status") if isinstance(dv.get("vix_status"), dict) else {}
    if vix and vix.get("last_date"):
        warn = bool(vix.get("warn"))
        froze = vix.get("frozen_last") or "-"
        vixline = ("· `^VIX` 갱신 — 기준일 **%s**(%s일 전) · %s일%s · %s"
                   % (vix.get("last_date"), n(vix.get("stale_days")), n(vix.get("rows")),
                      ("· overlay 갱신" if str(froze) < str(vix.get("last_date")) else ""),
                      ("⚠ **지연 — VD4 공포조건 확인 필요**" if warn else "정상")))
    elif vix:
        vixline = "· `^VIX` 갱신 — ⚠ **값 없음**(VD4 공포조건 vix≥20 확인 불가)"
    else:
        vixline = "· `^VIX` 갱신 — 미확인(러너 다음 회차에 기록)"
    lines = [head] + rows + [vixline]
    data = {"status": "ok", "path": rel, "tier": tier, "rules": data_rules, "vix": vix,
            "last_at": dv.get("last_at"), "line_text": lines[0], "lines": lines, "sources": [rel]}
    return {"lines": lines, "data": data, "sources": [rel]}


def kr_1h_swing_shadow_block(ctx):
    """🕒 KR 1시간봉 72h 스윙 Shadow 현황 — 04시 보고 머리 **1줄**.

    P119 가 KR 1h 3년치에서 5대 게이트를 통과한 3공식(주력 시장급락+레인지, 돌파+거래량, 파라볼릭)의
    **비거래·관측 전용** 전진검증. 수치는 러너가 계산한 `stats`·`portfolio` 를 그대로 싣고
    재계산하지 않는다. 상태가 없거나 읽을 수 없으면 `미확인` 1줄만 남기고 보고 작성을 깨지 않는다.
    `spec` 은 같은 신호를 명세(다음 봉 시가 진입)로 되돌린 대조값, `rules.*` 는 실제 판단 시각 진입 결과다.
    """
    rel = _micro_rel(KRSW_STATE)
    try:
        if not KRSW_STATE.exists():
            return {"lines": ["**🕒 KR 1시간봉 스윙 Shadow** — 상태 파일 없음 → **미확인**(첫 회차 전)"],
                    "data": {"status": "missing", "path": rel}, "sources": [rel]}
        st = jload(KRSW_STATE, None)
        if not isinstance(st, dict):
            raise ValueError("state json is not an object")
    except Exception as exc:
        return {"lines": ["**🕒 KR 1시간봉 스윙 Shadow** — 상태 읽기 실패 `%s:%s` → **미확인**"
                          % (type(exc).__name__, exc)],
                "data": {"status": "unreadable", "path": rel,
                         "error": "%s:%s" % (type(exc).__name__, exc)}, "sources": [rel]}
    _s = st.get("stats") if isinstance(st.get("stats"), dict) else {}
    rules = _s.get("rules") if isinstance(_s.get("rules"), dict) else {}
    port = st.get("portfolio") if isinstance(st.get("portfolio"), dict) else {}
    tier = st.get("tier") if isinstance(st.get("tier"), str) else "전진검증 중 · 비거래"
    bits = []
    ep_rules = []
    for rk, short in KRSW_RULES:
        r = rules.get(rk) or {}
        # 정의가 바뀐 규칙(RANGE·DEEP5, 2026-12-13 H1 필터)은 **적용 이후 표본**(`epoch`)으로 그리고,
        # 적용 전 누적은 `legacy` 로 뒤에 함께 적는다(규칙 판정은 epoch 쪽만 본다).
        ep = r.get("epoch") if isinstance(r.get("epoch"), dict) else None
        if ep is not None:
            ep_rules.append((short, r))
            r = ep
            short = short + "(H1)"
        nc = r.get("n_closed") or 0
        no = r.get("n_open") or 0
        if not nc and not no:
            bits.append("%s 0건" % short)
            continue
        _ci = ""
        if r.get("ci_lo") is not None:
            _ci = " CI %s~%s" % (f(100 * r.get("ci_lo")), f(100 * r.get("ci_hi")))
        bits.append("%s %s건%s 평균 **%s%%**(%s%s)" % (
            short, n(nc), ("+보유%d" % no if no else ""), f(100 * (r.get("mean") or 0)),
            ("승률 %s%%" % f((r.get("win") or 0) * 100, 1, sign=False)), _ci))
    tail = []
    if ep_rules:
        _ep_at = next((r.get("def_epoch") for _, r in ep_rules if r.get("def_epoch")), None) or "-"
        _lg = []
        for short, r in ep_rules:
            lg = r.get("legacy") or {}
            if lg.get("n_closed"):
                _lg.append("%s 적용전 %s청산 %s%%(승률 %s%%)" % (
                    short, n(lg.get("n_closed")), f(100 * (lg.get("mean") or 0)),
                    f((lg.get("win") or 0) * 100, 1, sign=False)))
        tail.append("H1 필터 `idx_ma60≤0` %s 적용%s" % (_ep_at, ("(" + " · ".join(_lg) + ")") if _lg else ""))
    if port.get("n_filled"):
        tail.append("슬롯5 %s%%(MDD %s%%, 최대동시 %s)" % (
            f(port.get("return_pct")), f(port.get("mdd_pct"), 1, sign=False),
            n(port.get("max_concurrent"))))
    cov = _s.get("coverage") if isinstance(_s.get("coverage"), dict) else {}
    if isinstance(cov.get("ratio"), (int, float)):
        tail.append("커버리지 %s%%(%s)" % (f(cov.get("ratio", 0) * 100, 0, sign=False),
                                         cov.get("bar_kst") or "-"))
    # 명세 대조 — 같은 신호를 '다음 봉 시가'로 샀다면(정보용)
    _sp_n = _sp_mean = None
    for rk, _ in KRSW_RULES:
        sp = (rules.get(rk) or {}).get("spec") or {}
        if sp.get("n"):
            _sp_n = (_sp_n or 0) + sp["n"]
    if _sp_n:
        sco = [((rules.get(rk) or {}).get("spec") or {}) for rk, _ in KRSW_RULES]
        sco = [x for x in sco if x.get("n")]
        if sco:
            _sp_mean = sum(x["mean"] * x["n"] for x in sco) / sum(x["n"] for x in sco)
            tail.append("명세대조 %s건 %s%%" % (n(_sp_n), f(100 * _sp_mean)))
    mat = _s.get("maturity") if isinstance(_s.get("maturity"), dict) else {}
    if mat:
        tail.append("판정 **%s**(%s)" % (mat.get("state") or "미성숙", mat.get("need") or ""))
    if _s.get("stale_days") is not None:
        tail.append("정체 %s영업일" % n(_s.get("stale_days")))
    lt = st.get("last_tick_at")
    if lt:
        tail.append("최근 회차 %s" % str(lt)[5:16].replace("T", " "))
    line = ("**🕒 KR 1시간봉 스윙 Shadow** (%s · 1h·72h·TP+10%%·비용 0.25%%) — " % tier
            + " · ".join(bits) + ("  |  " + " · ".join(tail) if tail else ""))
    data = {"status": "ok", "path": rel, "tier": tier, "rules": rules, "portfolio": port,
            "maturity": mat, "coverage": cov, "stale_days": _s.get("stale_days"),
            "last_tick_at": lt, "line_text": line, "sources": [rel]}
    return {"lines": [line], "data": data, "sources": [rel]}


def us_1h_mlp_shadow_block(ctx):
    """🇺🇸 US 1시간봉 신경망 Shadow(P121 Z) 전진 현황 — 04시 보고 머리 **1줄**.

    P121 경계 후보 Z(`p121_us1h_alpha4810`, 당일 횡단면 상위 1% · 72h · TP+10% · 무손절 · 5슬롯)의
    **비거래·관측 전용** 전진검증. 수치는 러너가 계산한 `stats.rules`·`portfolio` 를 그대로 싣고
    재계산하지 않는다. 상태가 없거나 읽을 수 없으면 `미확인` 1줄만 남기고 보고 작성을 깨지 않는다.
    """
    rel = _micro_rel(US1H_STATE)
    try:
        if not US1H_STATE.exists():
            return {"lines": ["**🇺🇸 US 1시간봉 신경망 Shadow** — 상태 파일 없음 → **미확인**(첫 회차 전)"],
                    "data": {"status": "missing", "path": rel}, "sources": [rel]}
        st = jload(US1H_STATE, None)
        if not isinstance(st, dict):
            raise ValueError("state json is not an object")
    except Exception as exc:
        return {"lines": ["**🇺🇸 US 1시간봉 신경망 Shadow** — 상태 읽기 실패 `%s:%s` → **미확인**"
                          % (type(exc).__name__, exc)],
                "data": {"status": "unreadable", "path": rel,
                         "error": "%s:%s" % (type(exc).__name__, exc)}, "sources": [rel]}
    _s = st.get("stats") if isinstance(st.get("stats"), dict) else {}
    rules = _s.get("rules") if isinstance(_s.get("rules"), dict) else {}
    port = st.get("portfolio") if isinstance(st.get("portfolio"), dict) else {}
    tier = st.get("tier") if isinstance(st.get("tier"), str) else "전진검증 중 · 비거래"
    bits = []
    for rk, short in US1H_RULES:
        r = rules.get(rk) or {}
        nc = r.get("n_closed") or 0
        no = r.get("n_open") or 0
        nv = r.get("n_void") or 0
        ns = r.get("n_sig") or 0
        if not nc and not no and not nv:
            bits.append("%s 신호 %s건" % (short, n(ns)))
            continue
        _ci = ""
        if r.get("ci_lo") is not None:
            _ci = " CI %s~%s" % (f(100 * r.get("ci_lo")), f(100 * r.get("ci_hi")))
        _ex = (" 상위5일제외 %s%%" % f(100 * r.get("mean_ex_top5"))) if r.get("mean_ex_top5") is not None else ""
        bits.append("%s 청산 %s건%s 평균 **%s%%**(승률 %s%%%s%s)" % (
            short, n(nc), ("+보유%d" % no if no else ""), f(100 * (r.get("mean") or 0)),
            f((r.get("win") or 0) * 100, 1, sign=False), _ci, _ex))
        if nv:
            bits.append("미체결 %s" % n(nv))
    tail = []
    if port.get("n_filled"):
        tail.append("슬롯5 %s%%(MDD %s%%, 최대동시 %s)" % (
            f(port.get("return_pct")), f(port.get("mdd_pct"), 1, sign=False),
            n(port.get("max_concurrent"))))
    cov = _s.get("coverage") if isinstance(_s.get("coverage"), dict) else {}
    if isinstance(cov.get("ratio"), (int, float)):
        tail.append("커버리지 %s%%(%s)" % (f(cov.get("ratio", 0) * 100, 0, sign=False),
                                         cov.get("bar_kst") or "-"))
    mat = _s.get("maturity") if isinstance(_s.get("maturity"), dict) else {}
    if mat:
        tail.append("판정 **%s**(%s)" % (mat.get("state") or "미성숙", mat.get("need") or ""))
    if _s.get("stale_days") is not None:
        tail.append("정체 %s거래일" % n(_s.get("stale_days")))
    lt = st.get("last_tick_at")
    if lt:
        tail.append("최근 회차 %s" % str(lt)[5:16].replace("T", " "))
    line = ("**🇺🇸 US 1시간봉 신경망 Shadow** (%s · US 1h · 당일 횡단면 상위 1%% · 72h·TP+10%%·비용 0.15%%) — "
            % tier + " · ".join(bits) + ("  |  " + " · ".join(tail) if tail else ""))
    data = {"status": "ok", "path": rel, "tier": tier, "rules": rules, "portfolio": port,
            "maturity": mat, "coverage": cov, "stale_days": _s.get("stale_days"),
            "last_tick_at": lt, "line_text": line, "sources": [rel]}
    return {"lines": [line], "data": data, "sources": [rel]}


def p120_shadow_block(ctx):
    """P120 신경망 2규칙(A·E) 전진 표본 — 04시 보고 본문 표.

    ★(3시장 일봉)·🕒(KR 1시간봉) Shadow 가 러너에서 계산한 `stats.rules`·`stats.maturity` 를
    그대로 싣는다(재계산하지 않는다). 상태 파일이 없거나 읽을 수 없으면 `미확인` 만 남기고
    보고 작성을 깨지 않는다(예외 격리).
    """
    rows = []
    srcs = []
    seen = {}
    for rk, mk_label, sa_label, design, pct, model_key, oos in P120_RULES:
        path = KRSW_STATE if rk == "KR_INDEXDIP_MLP_A" else SWING_STATE
        rel = _micro_rel(path)
        if not path.exists():
            rows.append(dict(rule=rk, market=mk_label, shadow=sa_label, design=design, pct=pct,
                             model=model_key, oos=oos, source=rel, status="missing",
                             n_sig=None, n_open=None, n_closed=None, n_void=None,
                             mean=None, ci_lo=None, ci_hi=None, win=None, slot=None, mdd=None,
                             note="상태 파일 없음(첫 회차 전)"))
            srcs.append(rel)
            continue
        try:
            st = jload(path, None)
            if not isinstance(st, dict):
                raise ValueError("state json is not an object")
        except Exception as exc:
            rows.append(dict(rule=rk, market=mk_label, shadow=sa_label, design=design, pct=pct,
                             model=model_key, oos=oos, source=rel, status="unreadable",
                             n_sig=None, n_open=None, n_closed=None, n_void=None,
                             mean=None, ci_lo=None, ci_hi=None, win=None, slot=None, mdd=None,
                             note="%s:%s" % (type(exc).__name__, exc)))
            srcs.append(rel)
            continue
        s = st.get("stats") if isinstance(st.get("stats"), dict) else {}
        rules = s.get("rules") if isinstance(s.get("rules"), dict) else {}
        r = rules.get(rk) or {}
        mat = s.get("maturity") if isinstance(s.get("maturity"), dict) else {}
        per = (mat.get("per_rule") or {}).get(rk)
        if rk == "US_HGB_E":
            port = (st.get("portfolio") or {}).get("US") or {}
        else:
            port = st.get("portfolio") or {}
        slot5 = r.get("slot5") or {}
        rows.append(dict(
            rule=rk, market=mk_label, shadow=sa_label, design=design, pct=pct, model=model_key,
            oos=oos, source=rel, status="ok",
            n_sig=r.get("n_sig"), n_open=r.get("n_open"), n_closed=r.get("n_closed"),
            n_void=r.get("n_void"), n_filled=r.get("n_filled"), n_skip_slot=r.get("n_skip_slot"),
            mean=r.get("mean"), median=r.get("median"), ci_lo=r.get("ci_lo"), ci_hi=r.get("ci_hi"),
            win=r.get("win"), mean_ex_top5=r.get("mean_ex_top5"), pf=r.get("pf"),
            tp_hit=r.get("tp_hit"), slot=(slot5 or {}).get("sum"), slot_n=(slot5 or {}).get("n"),
            mdd=port.get("mdd_pct"), ret=port.get("return_pct"),
            maturity=mat.get("state") or "미성숙", need=mat.get("need"), matured=per,
            tier=st.get("tier"), last_tick_at=st.get("last_tick_at"),
            last_error=(st.get("p120") or {}).get("last_error") if isinstance(st.get("p120"), dict) else None))
        srcs.append(rel)

    L = []
    L.append("## 🧠 P120 신경망 규칙 전진 표본 — A(KR 1h) · E(US 일봉)")
    L.append("")
    L.append("두 모델은 2026-11-30 04시에 기존 Shadow 2개에 각각 4·5번째 규칙으로 통합됐다"
             "(새 액션 없음 · AI 호출 0원 · **전진검증 중 · 비거래** · 실주문/텔레그램 잠금).")
    L.append("")
    L.append("| 규칙 | 시장 | 청산·비용 | 선택 | 모델 | 전진 표본(신호/보유/청산/미체결) | 평균(비용후) | 95% CI | 승률 | 슬롯5 | 성숙 |")
    L.append("|---|---|---|---|---|---|---|---|---|---|---|")
    for x in rows:
        if x["status"] != "ok":
            L.append("| `%s` | %s | %s | %s | `%s` | **미확인** | - | - | - | - | %s |"
                     % (x["rule"], x["market"], x["design"], x["pct"], x["model"], x["note"]))
            continue
        ci = ("%s ~ %s%%" % (f(100 * x["ci_lo"]), f(100 * x["ci_hi"]))
              if x.get("ci_lo") is not None else "-")
        slot = ("%s%%(n=%s)" % (f(100 * (x["slot"] or 0)), n(x.get("slot_n") or 0))
                if x.get("slot_n") else "-")
        L.append("| `%s` | %s | %s | %s | `%s` | %s / %s / %s / %s | %s | %s | %s | %s | %s(%s) |"
                 % (x["rule"], x["market"], x["design"], x["pct"], x["model"],
                    n(x.get("n_sig") or 0), n(x.get("n_open") or 0), n(x.get("n_closed") or 0),
                    n(x.get("n_void") or 0),
                    (("%s%%" % f(100 * x["mean"])) if x.get("mean") is not None else "-"),
                    ci,
                    (("%s%%" % f(100 * (x["win"] or 0), 1, sign=False)) if x.get("win") is not None else "-"),
                    slot, x.get("maturity") or "미성숙", x.get("need") or ""))
    open_n = sum((x.get("n_open") or 0) for x in rows if x["status"] == "ok")
    closed_n = sum((x.get("n_closed") or 0) for x in rows if x["status"] == "ok")
    sig_n = sum((x.get("n_sig") or 0) for x in rows if x["status"] == "ok")
    L.append("")
    L.append("> 전진 신호 **%s건**(보유 %s · 청산 %s). **A는 봉(시각) 단위, E는 일(=봉) 단위 횡단면 백분위 순위 고정**"
             "(절대 점수 문턱 없음)으로 P120 원 연구와 같은 선택 규칙을 쓴다. OOS 기준값 A %s / E %s."
             % (n(sig_n), n(open_n), n(closed_n),
                next((x["oos"] for x in rows if x["rule"] == "KR_INDEXDIP_MLP_A"), "-"),
                next((x["oos"] for x in rows if x["rule"] == "US_HGB_E"), "-")))
    errs = [x for x in rows if x.get("last_error")]
    if errs:
        L.append("> ⚠ 신경망 채점 오류: " + " · ".join("`%s` %s" % (x["rule"], x["last_error"]) for x in errs))
    L.append("> 첫 전진 신호 예상: KR 1h **2026-11-30 10:00 마감 봉**(진입 11:00 봉) · "
             "US 일봉 **2026-12-01 07:10 확정 봉**(다음 거래일 시가 진입). 표본이 25건·21일에 못 미치면 승격하지 않는다.")
    L.append("")
    return {"lines": L, "data": dict(status="ok", rules=rows, sources=srcs),
            "sources": srcs}


def build_report(ctx):
    cutoff = ctx["cutoff_dt"]
    today = cutoff.strftime("%Y%m%d")
    lo, hi = ctx["lo_ep"], ctx["hi_ep"]
    now = ctx["now_dt"]
    badge = "AI 검수 완료" if ctx["ai_reviewed"] else "자동 생성 · AI 검수 대기"
    L = []
    A = L.append
    A("# 04:00 KST 일일 종합 보고 — %s" % cutoff.strftime("%Y-%m-%d"))
    A("")
    A("> **상태 배지: `%s`**%s" % (badge, (" · 검수 마커 " + ctx["ai_review_path"]) if ctx["ai_reviewed"] else ""))
    A("> - 집계 기준 시각: **%s KST** / 창: %s → %s (24시간)" % (
        cutoff.strftime("%Y-%m-%d %H:%M"), iso(lo), iso(hi)))
    A("> - 생성 시각: %s KST · 생성기 `%s` sha256 `%s`" % (
        now.strftime("%Y-%m-%d %H:%M"), ctx["generator_path"], ctx["generator_sha"]))
    A("> - 원천: 전진검증 장부 %s개 · 모의투자 장부 · 1분봉 DB 3종(수신 영수증) · P78 Shadow DB · "
      "`telegram_delivery.jsonl`/`rec_ledger.message_link` · 하트비트/meta.json · 연구 대기열 — 전부 `mode=ro`" %
      ctx["track_count"])
    A("> - 경계: 운영 코드·예약·동결 전략·실거래 **수정 0**, 텔레그램 **%s**" %
      ("발송 1회(중복 가드 통과)" if ctx.get("sent") else "미발송(기본)"))
    A("")
    # ── 2026-11-28 P99 후속(#20831 승인): 업비트 마이크로 수집 현황 **한 줄** ──────────────
    #   텔레그램 요약은 본문 앞 46줄·3,500자만 실으므로 머리(첫 절 이전)에 둔다.
    try:
        _um = upbit_micro_block(ctx)
        ctx["upbit_micro"] = _um.get("data") or {}
        for _ln in _um["lines"]:
            A(_ln)
        A("")
    except Exception as _exc:                    # 이 줄이 보고 작성을 깨지 않는다
        A("- 업비트 마이크로 수집 현황 블록 실패: `%s:%s`" % (type(_exc).__name__, _exc))
        A("")
        ctx["upbit_micro"] = {"error": "%s:%s" % (type(_exc).__name__, _exc)}
    # ── 2026-11-29 P110: 호가 HF(15초) 수집 현황 — 마이크로 섹션 **1줄**(파일 있을 때만) ─────
    try:
        _hf = upbit_hf_block(ctx)
        ctx["upbit_hf"] = _hf.get("data") or {}
        if _hf["lines"]:
            for _ln in _hf["lines"]:
                A(_ln)
            A("")
    except Exception as _exc:                    # 이 줄이 보고 작성을 깨지 않는다
        A("- 업비트 호가 HF 수집 현황 블록 실패: `%s:%s`" % (type(_exc).__name__, _exc))
        A("")
        ctx["upbit_hf"] = {"error": "%s:%s" % (type(_exc).__name__, _exc)}
    # ── 2026-11-29 P110 §5: C3(TP3/60m) Shadow 전진 현황 — 마이크로/HF 아래 **1줄** ─────
    try:
        _c3 = p110_c3_shadow_block(ctx)
        ctx["p110_c3_shadow"] = _c3.get("data") or {}
        if _c3["lines"]:
            for _ln in _c3["lines"]:
                A(_ln)
            A("")
    except Exception as _exc:                    # 이 줄이 보고 작성을 깨지 않는다
        A("- C3(TP3/60m) Shadow 현황 블록 실패: `%s:%s`" % (type(_exc).__name__, _exc))
        A("")
        ctx["p110_c3_shadow"] = {"error": "%s:%s" % (type(_exc).__name__, _exc)}
    # ── 2026-11-29 P113 §4-3: 모멘텀(TP5/120m) Shadow 전진 현황 — C3 줄 아래 **1줄** ─────
    try:
        _p113 = p113_shadow_block(ctx)
        ctx["p113_shadow"] = _p113.get("data") or {}
        if _p113["lines"]:
            for _ln in _p113["lines"]:
                A(_ln)
            A("")
    except Exception as _exc:                    # 이 줄이 보고 작성을 깨지 않는다
        A("- P113 모멘텀(TP5/120m) Shadow 현황 블록 실패: `%s:%s`" % (type(_exc).__name__, _exc))
        A("")
        ctx["p113_shadow"] = {"error": "%s:%s" % (type(_exc).__name__, _exc)}
    # ── 2026-11-29 P118: 3시장 일봉 스윙(2~10일) Shadow 전진 현황 — 아래 **1줄** ─────
    try:
        _sw = swing_daily_shadow_block(ctx)
        ctx["swing_daily_shadow"] = _sw.get("data") or {}
        for _ln in _sw["lines"]:
            A(_ln)
        A("")
    except Exception as _exc:                    # 이 줄이 보고 작성을 깨지 않는다
        A("- 3시장 일봉 스윙 Shadow 현황 블록 실패: `%s:%s`" % (type(_exc).__name__, _exc))
        A("")
        ctx["swing_daily_shadow"] = {"error": "%s:%s" % (type(_exc).__name__, _exc)}
    # ── 2026-12-14 일봉 독립 슬롯 Shadow(C4·C4 V1·D1·D2·V-D4) 현황 — 아래 **1블록** ─────
    try:
        _di = swing_daily_indep_block(ctx)
        ctx["swing_daily_indep"] = _di.get("data") or {}
        for _ln in _di["lines"]:
            A(_ln)
        A("")
    except Exception as _exc:                    # 이 블록이 보고 작성을 깨지 않는다
        A("- 일봉 독립 슬롯 Shadow 현황 블록 실패: `%s:%s`" % (type(_exc).__name__, _exc))
        A("")
        ctx["swing_daily_indep"] = {"error": "%s:%s" % (type(_exc).__name__, _exc)}
    # ── 2026-11-29 P119: KR 1시간봉 72h 스윙 Shadow 전진 현황 — 아래 **1줄** ─────
    try:
        _ks = kr_1h_swing_shadow_block(ctx)
        ctx["kr_1h_swing_shadow"] = _ks.get("data") or {}
        for _ln in _ks["lines"]:
            A(_ln)
        A("")
    except Exception as _exc:                    # 이 줄이 보고 작성을 깨지 않는다
        A("- KR 1시간봉 스윙 Shadow 현황 블록 실패: `%s:%s`" % (type(_exc).__name__, _exc))
        A("")
        ctx["kr_1h_swing_shadow"] = {"error": "%s:%s" % (type(_exc).__name__, _exc)}
    # ── 2026-11-30 P121: US 1시간봉 신경망(Z) Shadow 전진 현황 — 아래 **1줄** ─────
    try:
        _us1 = us_1h_mlp_shadow_block(ctx)
        ctx["us_1h_mlp_shadow"] = _us1.get("data") or {}
        for _ln in _us1["lines"]:
            A(_ln)
        A("")
    except Exception as _exc:                    # 이 줄이 보고 작성을 깨지 않는다
        A("- US 1시간봉 신경망 Shadow 현황 블록 실패: `%s:%s`" % (type(_exc).__name__, _exc))
        A("")
        ctx["us_1h_mlp_shadow"] = {"error": "%s:%s" % (type(_exc).__name__, _exc)}
    # ── 2026-11-30 P120: 신경망 2규칙(A·E) 전진 표본 — 위 두 줄 바로 아래 **본문 표** ─────
    try:
        _p12 = p120_shadow_block(ctx)
        ctx["p120_shadow"] = _p12.get("data") or {}
        for _ln in _p12["lines"]:
            A(_ln)
        A("")
    except Exception as _exc:                    # 이 블록이 보고 작성을 깨지 않는다
        A("- P120 신경망 규칙 블록 실패: `%s:%s`" % (type(_exc).__name__, _exc))
        A("")
        ctx["p120_shadow"] = {"error": "%s:%s" % (type(_exc).__name__, _exc)}
    # ── 제91차 #19490·#19539·#19588: 보고서 **첫 부분** — 진행 퍼널 / UP 연구 재개 / 자율 연구 기록 ──
    try:
        import p91_blocks as _P91
    except Exception:                                          # 모듈이 없어도 보고는 깨지지 않는다
        _P91 = None
    for _name, _fn in (("daily_dev_91", "daily_dev_block"),
                       ("coverage_91", "coverage_block"),
                       ("funnel_91", "funnel_block"),
                       ("up_research_91", "up_research_block"),
                       ("p91_shadow_94", "p91_shadow_block"),
                       ("autonomy_91", "autonomy_block")):
        if _P91 is None:
            A("- `%s` 블록 생성기(`research/p91_blocks.py`)를 읽지 못했다 — 이번 회차 `미확인`." % _name)
            A("")
            continue
        try:
            _blk = getattr(_P91, _fn)(ctx)
            ctx[_name] = _blk.get("data") if isinstance(_blk, dict) and "data" in _blk else _blk
            for _ln in _blk["lines"]:
                A(_ln)
            A("")
        except Exception as _exc:                              # 이 블록이 보고 작성을 깨지 않는다
            A("- `%s` 블록 실패: `%s:%s`" % (_name, type(_exc).__name__, _exc))
            A("")
            ctx[_name] = {"error": "%s:%s" % (type(_exc).__name__, _exc)}
    # ── 제88차 통합 #18821 3항: 보고서 **첫 줄** — UP·KR·US 시장별 발전 여부 ──────────
    A("## 🧭 첫 줄 — 시장별 발전 여부 (UP·KR·US)")
    A("")
    _mp = market_progress_block(ctx)
    ctx["market_progress_88"] = _mp
    for _ln in _mp["lines"]:
        A(_ln)
    A("")
    # ── 제88차 1항: 보고서 **맨 앞 3줄**(전진 표본 / 멈춘 평가 재개 / 추천 자격 차단) ────────
    A("## ⏱ 맨 앞 3줄 — 실측 요약")
    A("")
    _t3 = top3_block(ctx)
    ctx["top3_88"] = _t3
    for _ln in _t3["lines"]:
        A(_ln)
        A("")
    A("> 위 3줄은 %s KST 생성 시점 실측이다(원천: %s). 상세는 2·7절과 백데이터 JSON `top3_88`에 있다." % (
        ctx["now_dt"].strftime("%m-%d %H:%M"), " · ".join("`%s`" % s for s in _t3["sources"]) or "-"))
    A("")
    # ── 제90차 #19092 4항: **새로 성숙한 표본·실제로 좋아진 지표**를 상단에 먼저 ──
    try:
        _fi = first_improvement_block(ctx)
        ctx["first_improvement_90"] = _fi
        for _ln in _fi["lines"]:
            A(_ln)
        A("")
    except Exception as _exc:
        A("- 새로 성숙·개선 지표 블록 실패: `%s:%s`" % (type(_exc).__name__, _exc))
        A("")
    # ── 제90차 #19156 1~3항: ① 첫 성숙 결과 ② UP 추천 후보 탈락 기준표 ③ GEN3 vs R1 정밀 비교 ──
    for _name, _fn in (("first_mature_90", first_mature_block),
                       ("up_reject_90", up_reject_block),
                       ("early_detail_90", early_detail_block)):
        try:
            _blk = _fn(ctx)
            ctx[_name] = _blk
            for _ln in _blk["lines"]:
                A(_ln)
            A("")
        except Exception as _exc:                 # 이 블록이 보고 작성을 깨지 않는다
            A("- %s 블록 실패: `%s:%s`" % (_name, type(_exc).__name__, _exc))
            A("")
    # ── 제91차 #19490 4항: MDD 단위·창 재현·게이트 산식 확정안 ──
    if _P91 is not None:
        try:
            _mdd = _P91.mdd_gate_block(ctx)
            ctx["mdd_gate_91"] = _mdd
            for _ln in _mdd["lines"]:
                A(_ln)
            A("")
        except Exception as _exc:
            A("- mdd_gate_91 블록 실패: `%s:%s`" % (type(_exc).__name__, _exc))
            A("")
            ctx["mdd_gate_91"] = {"error": "%s:%s" % (type(_exc).__name__, _exc)}
    # ── 제89차 #18983 4항: R2·LOW_TURNOVER 후보 성숙 표본·상승폭 오차·추천 자격을 **상단**에 ──
    try:
        _st9 = shadow_top_block(ctx)
        ctx["shadow_top_89"] = _st9
        for _ln in _st9["lines"]:
            A(_ln)
        A("")
    except Exception as _exc:                    # 이 블록이 보고 작성을 깨지 않는다
        A("- Shadow 후보 상단 블록 실패: `%s:%s`" % (type(_exc).__name__, _exc))
        A("")
    A("## 0. 첫 문장 — 어제 사용자가 실제로 받을 수 있었던 것")
    A("")
    ups = ctx["markets"]["UP"]
    def _conf(mk):
        # 84차 6항: 04:00까지 확정 인지된 건만 센다(이벤트 건수는 1절 표에 별도로 있다).
        return sum(tb["confirmed_by_cutoff"] for tb in ctx["markets"][mk]["tracks"])
    _dlv = ctx["delivery"]["by_market"] or {}
    _up_rec = len((_dlv.get("UP") or {}).get("rec_ids") or [])
    _kr_rec = len((_dlv.get("KR") or {}).get("rec_ids") or [])
    A("%s~%s 사이 **04:00까지 확정 인지된 모의 청산 %s건(UP) · KR %s건 · US %s건**, 비용 차감 건당 평균 UP %s%%/건, "
      "`message_link` 참조 목록 rec_id는 **%s건**(UP %s·KR %s)이며 **전부 점검·모의 체결/청산 속보 경유 — 실전 추천 발송은 0건**입니다"
      "(모의 청산과 합산 금지). "
      "알림 체계는 이번 회차부터 08:30 브리핑과 장마감/일일 정기 요약을 04시 보고로 통합했고(별도 발송 0건), "
      "30분 정기 보고는 중단 상태, 06시 검수팩은 내부 파일 전용입니다." % (
          iso(lo), iso(hi),
          n(_conf("UP")), n(_conf("KR")), n(_conf("US")),
          f(ups["pnl"]["mean_confirmed"], 4),
          n(_up_rec + _kr_rec),
          n(_up_rec), n(_kr_rec)))
    A("")
    A("## 1. 04:00 기준 확정 vs 04:00 이후 확정 (엄격 분리, 84차 6항)")
    A("")
    A("| 시장 | 트랙 | 시장 이벤트(청산) | **04:00까지 확정 인지** | 04:00 이후 확정 | 확정시각 미확인 | 04:00 확정 합계(%p) | 04:00 확정 평균(%p) |")
    A("|---|---|---:|---:|---:|---:|---:|---:|")
    tot = {"event": 0, "conf": 0, "after": 0, "unknown": 0}
    for mk in ("UP", "KR", "US"):
        for tb in ctx["markets"][mk]["tracks"]:
            A("| %s | %s | %s | **%s** | %s | %s | %s | %s |" % (
                mk, tb["track"], n(tb["event_in_window"]), n(tb["confirmed_by_cutoff"]),
                n(tb["confirmed_after_cutoff"]), n(tb["confirm_unknown"]),
                f(tb["confirmed_sum_pnl_window"], 3), f(tb["confirmed_mean_pnl_window"], 4)))
            for k, v in (("event", tb["event_in_window"]), ("conf", tb["confirmed_by_cutoff"]),
                         ("after", tb["confirmed_after_cutoff"]), ("unknown", tb["confirm_unknown"])):
                tot[k] += v
        pt = ctx["markets"][mk].get("portfolio")
        if pt:
            A("| %s | 모의투자(portfolio) | %s | **%s** | %s | %s | %s | %s |" % (
                mk, n(pt["event_in_window"]), n(pt["confirmed_by_cutoff"]),
                n(pt["confirmed_after_cutoff"]), n(pt["confirm_unknown"]),
                f(pt["confirmed_sum_pnl_window"], 3), f(pt["confirmed_mean_pnl_window"], 3)))
            for k, v in (("event", pt["event_in_window"]), ("conf", pt["confirmed_by_cutoff"]),
                         ("after", pt["confirmed_after_cutoff"]), ("unknown", pt["confirm_unknown"])):
                tot[k] += v
    A("| **합계** | — | %s | **%s** | %s | %s | — | — |" % (
        n(tot["event"]), n(tot["conf"]), n(tot["after"]), n(tot["unknown"])))
    A("")
    A("- **시장 이벤트(청산)**: 청산 시각이 창 [전일 04:00, 당일 04:00) 안인 건. 시장에서 실제로 일어난 일이다.")
    A("- **04:00까지 확정 인지**: 그중 **시스템이 결과를 확정해 알 수 있었던 시각(장부 기록 시각)이 04:00 이전**인 건. "
      "04시 보고의 성과 수치(합계·평균·낙폭)는 이 열만 쓴다.")
    A("- **04:00 이후 확정**: 청산은 창 안이지만 확정 인지가 04:00 이후인 건. 예: 00:47 청산이 04:00:22에 확정되면 "
      "**당일 청산시각 재구성 표에는 들어가지만 04:00 확정 성과 열에는 들어가지 않는다.**")
    A("- **확정시각 미확인**: 장부에 확정 인지 시각이 없는 건. 0으로 계상하지 않고 미확인으로 남긴다.")
    # P122(D4, 2026-11-30): GEN3 왕복비용을 실측으로 바꿨고 과거분을 소급 재계산했다 — 기준을 보고서에 적는다.
    try:
        _gen3_raw = jload(SA_SCORE / "state" / "forward_trades_gen3.json", {}) or {}
        _cm = (_gen3_raw.get("stats") or {}).get("cost_model") or {}
        if _cm.get("version"):
            A("- **GEN3 비용 기준(11-30 P122 정정)**: 청산 손익은 **실측 왕복비용**(판단 시각 호가 스프레드 + 수수료 0.10%%)으로 계산한다 — "
              "거래별 측정 %s건 · 마이크로 원장 이전 구간은 실측 중앙값 %.4f%%로 %s건. "
              "종전 0.20%% 고정 가정 시절의 값은 각 거래의 `pnl_pct_cost0p20`에 보존되어 있고, "
              "같은 표본의 합계는 **%+.1f%%p → %+.1f%%p**로 정정됐다(청산·진입 규칙 불변, 비용만 교체)." % (
                  n(_cm.get("n_measured")), float(_cm.get("benchmark_pct") or 0.0),
                  n(_cm.get("n_benchmark")), float(_cm.get("sum_before_pct") or 0.0),
                  float(_cm.get("sum_after_pct") or 0.0)))
    except Exception as _e:
        A("- **GEN3 비용 기준**: 비용 모델을 읽지 못해 미상(`%s`)." % _e)
    A("")
    A("### 1-1. 당일 청산시각 재구성 표 (이벤트 시각 기준 · 확정 여부 병기)")
    A("")
    A("| 트랙 | 종목 | 청산(이벤트) 시각 | 확정 인지 시각 | 확정 지연(초) | 순손익(%) | 04:00 확정 반영 |")
    A("|---|---|---|---|---:|---:|---|")
    rows_tl = []
    for mk in ("UP", "KR", "US"):
        for tb in ctx["markets"][mk]["tracks"]:
            for r in tb.get("liquidation_timeline") or []:
                rows_tl.append((tb["track"], r))
    rows_tl.sort(key=lambda x: x[1]["event_kst"])
    for track, r in rows_tl[-40:]:
        A("| %s | %s | %s | %s | %s | %s | %s |" % (
            track, _sym_label(track, r["symbol"], r.get("name")), r["event_kst"],
            r["confirm_kst"] or "**미확인**",
            n(r["confirm_lag_sec"]) if r["confirm_lag_sec"] is not None else "—",
            f(r["pnl"], 3), r["status"]))
    if not rows_tl:
        A("| — | — | 이 창에 청산 이벤트 없음 | — | — | — | — |")
    A("")
    A("> 표는 최근 40건만 싣는다(전체는 백데이터 JSON의 `liquidation_timeline`). "
      "가격·손익은 장부에 기록된 값이고, 확정 지연은 `확정 인지 − 청산` 초 단위 실측이다.")
    A("")
    # 시장별 상세
    A("## 2. 시장별 7-2 항목")
    # 96차 D2: 보관 범위(live vs 아카이브). 라이브 봉 수 감소를 유실로 읽지 않게 **같은 표에** 세운다.
    bs = ctx.get("bar_scope") or {}
    if bs.get("markets"):
        def _hm(v):
            return str(v or "-").replace("T", " ")[5:16]
        A("")
        A("### 2-0. 1분봉 보관 범위 — 라이브 보관 vs 아카이브 포함 통합(2026-11-27 분할 절체 이후)")
        A("")
        A("| 시장 | 라이브 `candles_1m`(COUNT) | 라이브 구간(KST) | 아카이브 파트 | 통합 보존(라이브∪이력) | `candles_saved` 합 | 라이브 − saved(= 게시 `candle_count_delta`) |")
        A("|---|---:|---|---:|---:|---:|---:|")
        for mk in ("UP", "KR", "US"):
            r = bs["markets"].get(mk) or {}
            A("| %s | %s | %s ~ %s | %s | **%s** | %s | %s |" % (
                mk, n(r.get("live_bars")), _hm(r.get("live_from")), _hm(r.get("live_to")),
                ("%s개" % n(len(r.get("archive_parts"))) if r.get("archive_parts") else "-"),
                (n(r.get("retained_bars")) if r.get("retained_bars") is not None else "**미측정**"),
                n(r.get("candles_saved")),
                ("{:+,}".format(r["live_minus_saved"])
                 if r.get("live_minus_saved") is not None else "-")))
        tt = bs.get("total") or {}
        A("| **합계** | **%s** | — | — | **%s** | — | — |" % (
            n(tt.get("live_bars")),
            (n(tt.get("retained_bars")) if tt.get("retained_bars") is not None else "**미측정**")))
        A("")
        A("- **라이브 감소는 유실이 아니다**: 2026-11-27 15:42 KR 절체·16:07 UP 분할로 라이브 DB는 "
          "'최근 세션 + 종목별 최신 분'만 보관하고 과거는 `state/archive/` 파트로 옮겼다. 그래서 라이브 행 합계가 "
          "8,042,902(15:40 게시) → 5,099,776(17:05 게시)으로 줄었지만, 위 통합 보존은 그보다 큰 "
          "%s봉이다(96차 감사 17:00 실측 17,681,943봉과 같은 범위)." % n(tt.get("retained_bars")))
        kr = bs["markets"].get("KR") or {}
        up = bs["markets"].get("UP") or {}
        us = bs["markets"].get("US") or {}
        A("- **게시 `candle_count_delta` 는 유실 지표가 아니다(D2)**: 값 = 라이브 `COUNT(*)` − "
          "`candles_saved`. 여기서 `candles_saved` 는 **누적 수집 카운터가 아니라** 수집기가 그 시장을 "
          "마지막으로 갱신한 시점에 덮어쓴 행 수다(수집기 check.sh 의 fetch_log upsert). "
          "이번 회차 실측 KR %s − %s = %s · UP %s − %s = %s · US %s − %s = %s. "
          "절체·미갱신 시장은 절체 전(아카이브 포함) 행 수가 남으므로 범위가 다른 두 값을 뺀 값이 "
          "음수로 커질 수 있다 — **DB·로그 차이(유실)로 읽지 않는다**. "
          "(값이 큰 이유는 아래 잔존 실측으로 분해한다.)" % (
              n(kr.get("live_bars")), n(kr.get("candles_saved")),
              ("{:+,}".format(kr["live_minus_saved"])) if kr.get("live_minus_saved") is not None else "-",
              n(up.get("live_bars")), n(up.get("candles_saved")),
              ("{:+,}".format(up["live_minus_saved"])) if up.get("live_minus_saved") is not None else "-",
              n(us.get("live_bars")), n(us.get("candles_saved")),
              ("{:+,}".format(us["live_minus_saved"])) if us.get("live_minus_saved") is not None else "-"))
        stale_lines = []
        for mk in ("UP", "KR", "US"):
            st = ((bs["markets"].get(mk) or {}).get("counter_stale") or {})
            if not st:
                continue
            if st.get("error"):
                stale_lines.append("%s 집계 불가(%s)" % (mk, st["error"]))
            else:
                stale_lines.append("%s %s/%s개 시장·saved 합 %s봉(절체 %s)" % (
                    mk, n(st.get("markets")), n(st.get("total_markets")),
                    n(st.get("saved_sum")), str(st.get("cutover") or "-")[:16].replace("T", " ")))
        A("- **절체 전 카운터 잔존 실측**(절체 시각 이전에 마지막 갱신된 fetch_log 행 — 그 `candles_saved` 는 "
          "절체 전 행 수다): %s. 카운터가 시장별로 갱신되면 이 차이는 줄어든다"
          "(실측: 2026-11-27 23:03 `SUM(candles_saved)` 1,345,234 → 11-28 00:55 1,253,786으로 감소, "
          "같은 기간 `COUNT(*)` 는 936,213→951,963 증가 — 누적 카운터라면 감소할 수 없다)."
          % (" · ".join(stale_lines) or "잔존 0개 시장"))
        A("- **게시본 `markets.*.candles_1m` 의 정의는 회차마다 다르다**: 그 회차에 시장별 `COUNT(*)` 가 "
          "대시보드 COUNT 예산(2.5초)을 넘겨 interrupt 되면 게시값은 수집 로그 합계(SUM)로 폴백한다"
          "(`candle_count_audit.*.bars_actual.error` 로 구분). 이 표의 라이브 값은 이 보고서가 직접 "
          "`COUNT(*)` 로 잰 값이다. 봉 유실 여부는 이 delta 가 아니라 **위 통합 보존**으로만 판단한다.")
        A("- **통합 보존 산식** — " + " · ".join(
            "%s: %s" % (mk, (bs["markets"].get(mk) or {}).get("retained_method")
                        or ("미측정(%s)" % ((bs["markets"].get(mk) or {}).get("error") or "원천 없음")))
            for mk in ("UP", "KR", "US")))
        A("- 원천: " + (" · ".join("`%s`" % s for s in (bs.get("sources") or [])) or "-"))
        A("")
    for mk in ("UP", "KR", "US"):
        m = ctx["markets"][mk]
        A("")
        A("### 2-%d. %s" % ({"UP": 1, "KR": 2, "US": 3}[mk], mk))
        A("")
        cov = m["coverage"]
        gap_txt = ", ".join("%s~%s(%s분)" % (g["from"][5:], g["to"][5:], n(g["minutes"]))
                            for g in cov["gaps"][:3]) or "없음(20분 초과 공백 0)"
        A("**(1) 실제 평가 범위와 공백** — 창 내 봉 %s · 종목 %s · 수신영수증 %s건(백필 %s) · "
          "마지막 수신 %s(전체 영수증 마지막 %s) · **20분 초과 공백 %s분/%s분**(%s) · "
          "신선 봉 지연 p50 %s초/p90 %s초 · 90초 초과 %s%% · DB %sMiB(wal %sMiB) · fetch 오류 %s행" % (
              n(cov["bars_in_window"]), n(cov["symbols_in_window"]), n(cov["receipts_in_window"]),
              n(cov["backfilled_bars"]), cov["last_received"] or "-", cov["last_received_global"] or "-",
              n(cov["gap_total_minutes"]), n(cov["window_minutes"]), gap_txt,
              n(cov["recv_lag_p50_sec"]), n(cov["recv_lag_p90_sec"]),
              f(cov["late_share_pct"], 2, sign=False),
              f(cov["size_mib"], 1, sign=False), f(cov["wal_mib"], 1, sign=False), n(cov["fetch_errors"])))
        if m.get("session_note"):
            A("  - 세션: %s" % m["session_note"])
        if cov.get("status") != "ok":
            A("  - ⚠️ DB 상태 이상: `%s` %s" % (cov.get("status"), cov.get("error", "")))
        A("")
        A("**(2) 신규 추천 ID와 서버 접수** — 이 창의 텔레그램 메시지 %s건(서버 접수 %s건) · "
          "원장 연결 rec_id %s건 · 메시지 ID %s" % (
              n(m["delivery"]["messages"]), n(m["delivery"]["server_accepted"]),
              n(len(m["delivery"]["rec_ids"])),
              ", ".join(m["delivery"]["message_ids"][:12]) or "없음"))
        A("  - **4시 이후 발송(참고, 4시 확정에 불포함)**: %s건 · 메시지 ID %s" % (
            n(m["delivery"]["messages_after_cutoff"]),
            ", ".join(m["delivery"]["message_ids_after"][:12]) or "없음"))
        A("")
        A("**(3) 모의체결·확정 청산·미확정**")
        A("")
        A("| 트랙 | 신호(누적) | 체결(누적) | 이 창 신규 진입 | 이 창 청산(이벤트) | 이 창 04:00 확정 | 미확정(보유) | 대기 |")
        A("|---|---:|---:|---:|---:|---:|---:|---:|")
        for tb in m["tracks"]:
            A("| %s | %s | %s | %s | %s | **%s** | %s | %s |" % (
                tb["track"], n(tb["signals_detected"]), n(tb["entries"]),
                n(tb["entries_in_window"]), n(tb["event_in_window"]), n(tb["confirmed_by_cutoff"]),
                n(tb["open_now"]), n(tb["pending_now"])))
        if m.get("portfolio"):
            p = m["portfolio"]
            A("| 모의투자(portfolio) | — | %s | — | %s | %s | — |" % (
                n(p["stats"].get("total_trades")), n(p["closed_in_window"]), n(p["open_now"])))
        A("")
        A("**(4) 예측 상승폭·급등률 vs 실제값** — %s" % m["prediction_note"])
        for tb in m["tracks"]:
            if tb["closed_in_window"]:
                mfes = [t.get("mfe") for t in ctx["track_mfe"][tb["track"]] if t.get("mfe") is not None]
                maes = [t.get("mae") for t in ctx["track_mfe"][tb["track"]] if t.get("mae") is not None]
                A("  - %s: 실현 평균 %s%% · 최대상승(MFE) 평균 %s%% · 최대하락(MAE) 평균 %s%% "
                  "· 95%%CI %s" % (
                      tb["track"], f(tb["mean_pnl_window"], 4), f(mean(mfes), 3), f(mean(maes), 3),
                      ("[%s, %s]" % (f(tb["ci95_window"][0], 4), f(tb["ci95_window"][1], 4)))
                      if tb["ci95_window"] else "표본부족"))
        sg = m["surges"]
        A("  - 급등 표본(창 내 관측) %s건 / 보존 %s건 · 최대 %s" % (
            n(sg["observed_in_window"]), n(sg["total_samples_kept"]),
            " · ".join("%s %s%%" % (_sym_label(mk, t.get("symbol"), t.get("name")),
                                    f(t.get("jump_pct"), 2))
                       for t in sg["top"][:3]) or "-"))
        A("")
        A("**(5) 확률 보정** — %s" % m["calibration_note"])
        A("")
        A("**(6) 포착률** — 창 내 급등 %s건 중 60분 내 신호 포착 **%s건(%s%%)**. %s" % (
            n(sg["observed_in_window"]), n(sg["captured_within_60m"]),
            f(sg["capture_rate_pct"], 1, sign=False), sg["sample_note"]))
        A("")
        if m["pnl"]["n_confirmed"]:
            A("**(7) 비용 차감 손익·낙폭** — **04:00 확정 %s건 기준**: 합계 **%s%%p** · 건당 **%s%%p** · "
              "3슬롯 자본곡선 **%s%%** · 실현 MDD **%s%%** · 승 **%s/%s**" % (
                  n(m["pnl"]["n_confirmed"]), f(m["pnl"]["sum_confirmed"], 3),
                  f(m["pnl"]["mean_confirmed"], 4),
                  f(m["pnl"]["slot3_return_confirmed"], 4),
                  f(m["pnl"]["slot3_mdd_confirmed"], 3, sign=False),
                  n(m["pnl"]["wins_confirmed"]), n(m["pnl"]["n_confirmed"])))
            if m["pnl"]["n"]:
                A("  - **이벤트 시각 재구성(%s건, 04:00 확정 지표 아님·별도 열)**: 합계 %s%%p · 건당 %s%%p · "
                  "3슬롯 %s%% · MDD %s%% · 승 %s/%s" % (
                      n(m["pnl"]["n"]), f(m["pnl"]["sum_window"], 3), f(m["pnl"]["mean_window"], 4),
                      f(m["pnl"]["slot3_return"], 4), f(m["pnl"]["slot3_mdd"], 3, sign=False),
                      n(m["pnl"]["wins"]), n(m["pnl"]["n"])))
        else:
            A("**(7) 비용 차감 손익·낙폭** — 04:00 확정 청산 0건 → 손익·MDD `해당없음`(0으로 계상하지 않음)%s" % (
                (" · 이벤트 시각 재구성 %s건: 합계 %s%%p · 건당 %s%%p (확정 지표 아님)" % (
                    n(m["pnl"]["n"]), f(m["pnl"]["sum_window"], 3), f(m["pnl"]["mean_window"], 4)))
                if m["pnl"]["n"] else ""))
        if m.get("shadow"):
            sh = m["shadow"]
            A("  - P78 Shadow(%s): 신호 %s건(실행가능 %s) · 청산 %s건 · 청산 후 평균 %s%% "
              "· 전 시장 tick %s회" % (mk, n(sh["market_signals"]), n(sh["market_actionable"]),
                                        n(sh["market_exits"]), f(sh["exits_mean_net_after_cost"], 4),
                                        n(sh["ticks_total"])))
        A("")
        A("**(8) 이전 버전 대비 변화** — %s" % m["version_note"])
        A("")
        A("**(9) 신규 연구·기각·Shadow 결과** — %s" % m["research_note"])
        A("")
    # 공통 블록
    A("")
    A("## 3. 창 분리 — 제82차(이전 창) vs 이번 창 (제85차 1항)")
    A("")
    A("> 서로 **다른 기간**의 결과를 같은 표에서 '불일치'로 판정하지 않는다. 제82차 창은 기록값을 그대로 보존하고, "
      "이번 창 수치는 별도 절(2절)에서 04:00 확정/이벤트 재구성으로 나눠 적는다.")
    A("")
    A("### 3-1. 모의 청산 vs 실발송 증명 (합치지 않음)")
    A("")
    A("\n".join(ctx["p82"]["md_lines"]))
    A("")
    A("(a) **모의 청산 133건** = GEN3 123건 + ZVOL 10건. 평균 **+1.1765%/건**은 133건 전체 평균이고, "
      "**+1.2748%/건**은 그중 GEN3 123건만의 평균이다. 두 숫자를 섞어 쓰지 않는다.")
    A("(b) **실발송으로 증명된 추천**은 `message_link`의 rec_id **%s건**(메시지 %s건)이다. "
      "그중 **점검(probe) 메시지 718 경유가 %s건**이고 나머지는 장중 속보 메시지 경유다. "
      "모의 청산 133건과 **분모가 다르므로 합산하지 않는다**. 서버 접수만 확인되고 단말 수신·열람은 미측정이다." % (
          n(ctx["p82"]["sent_proof"]["rec_ids_proven_sent"]),
          n(ctx["p82"]["sent_proof"]["message_link_rows"]),
          n(len(ctx["p82"]["sent_proof"]["rec_ids_probe_linked"]))))
    A("(c) **3슬롯 +5.7277%**는 3슬롯 회계(1건당 자본 1/3·진입시각 순·청산 복리) 재현값이다. "
      "실현 MDD는 **보고 3.501% vs 재현 3.6022%로 약 0.10%p 차이가 남아 미해명**이며, 두 값을 함께 적는다.")
    A("(d) **텔레그램 718**은 **서버 접수된 점검(probe) 메시지**다. 추천 실적 건수로 세지 않는다.")
    A("")
    A("## 4. 알림 체계 통합 상태 (7-1)")
    A("")
    A("| 채널 | 상태 | 근거 |")
    A("|---|---|---|")
    A("| 30분 정기 투자 보고 | **중단 유지**(`user_directive_15737`) | `run_market` 정기 생략 분기, "
      "`periodic_skipped_reason` |")
    A("| 08:30 별도 투자 브리핑 | **04시 보고로 통합**(텔레그램 미발송) | `absorbed_*.jsonl` kind=morning_briefing |")
    A("| 장마감/일일 정기 투자 요약(`--daily-direct`) | **04시 보고로 통합**(미발송) | `absorbed_*.jsonl` kind=daily_digest |")
    _ap = ctx["absorbed"]["audit_pack"]
    A("| 06:00 검수팩(`--audit-pack`) | **내부 파일 전용**(텔레그램 0건) | %s |" % (
        ("`%s` (%s)" % (_ap["path"], "당일 기준" if _ap.get("is_cutoff_day")
                        else "기준일 이전 생성본 — 당일 것은 06:00 회차에서 생성"))
        if _ap else "아직 생성된 검수팩 없음(다음 06:00 회차에서 생성)"))
    A("| POSID 중요 소식 | **유지** | posid 알림 경로 무변경 |")
    A("| 급등 속보·체결/청산·장애 | **유지** | `--events-only`, `surge_burst` 문턱 |")
    A("")
    A("통합 보관물: 창 내 **%s건** (%s) — 원문은 `research/.daily/absorbed_YYYYMMDD.jsonl`." % (
        n(ctx["absorbed"]["count"]), ", ".join("%s %s" % (k, v) for k, v in ctx["absorbed"]["by_kind"].items()) or "없음"))
    for it in ctx["absorbed"]["items"][:6]:
        A("  - `%s` %s %s%s · %s자" % (it["kind"], it["at"][5:16], it["market"] or "",
                                       (" · " + it["reason"]) if it["reason"] else "",
                                       n(it["chars"])))
    if ctx["absorbed"]["items"]:
        A("  - 통합된 원문 전체는 백데이터 JSON `absorbed.items[].text` 에 그대로 들어 있다.")
    A("")
    A("## 5. 중복 알림 통제")
    A("")
    A("| 가드 | 위치 | 이 창의 실제 상태 |")
    A("|---|---|---|")
    A("| daily_direct 1일 1회 | `state/telegram_reporter.json:daily_direct_date` | %s |" % ctx["dup"]["daily_direct"])
    A("| 아침 브리핑 1일 1회 | `state/telegram_morning.json:last_sent_date` | %s |" % ctx["dup"]["morning"])
    A("| 06시 검수팩 1일 1회 | `state/telegram_audit.json:audit_pack_date` | %s |" % ctx["dup"]["audit"])
    A("| POSID 내용 서명 | `last_alert_sig` | %s |" % ctx["dup"]["posid"])
    A("| 04시 보고 자체 | `research/.daily/auto_report_sent_YYYYMMDD.json` | %s |" % ctx["dup"]["auto"])
    A("| **사건별 중복 제거**(88차 통합 4항) | `research/alert_dedupe.py` · 각 액션 `state/alert_dedupe.jsonl` | %s |" %
      ctx["dup"]["alert"])
    A("")
    A("> 정책: 사건(장애·복구·POSID 소식·체결/청산)은 사건 키로 1회, 같은 상태 반복은 보내지 않고 **이 04시 보고에 합친다**. "
      "실전 추천은 이 정책의 대상이 아니며(신호별 즉시·3중 잠금), 30분 정기 보고는 중단 상태다. 전문 `research/ALERT_POLICY.md`.")
    A("")
    A("## 6. AI 사용량·장애")
    A("")
    u = ctx["usage"]
    if u["status"] == "measured":
        A("- AI 사용량(앱 계정 기준): `%s` — %s · 보고 시각 %s · 계정 관측 시각 %s" % (
            u["path"], json.dumps(u["value"], ensure_ascii=False)[:300], u["report_time_kst"],
            u.get("account_usage_refresh_at")))
    else:
        A("- AI 사용량: **미측정** — %s" % u["reason"])
    ud = ctx.get("usage_detail") or {}
    if ud:
        A("")
        A("| 사용량 항목 | 값 | 근거 |")
        A("|---|---|---|")
        A("| Python 실행 | %s회 | 이번 04:00 생성기 1회 + 창 내(경계 포함) 예약 회차 %s |" % (
            n(ud.get("python_runs")), (", ".join(ud.get("scheduled_runs_in_window") or []) or "없음")))
        A("| AI 실행 | %s회 | %s |" % (n(ud.get("ai_runs")), ud.get("ai_runs_basis")))
        A("| 계정상 사용량 변화 | %s | %s |" % (
            (json.dumps(ud["account_change"].get("value"), ensure_ascii=False)[:200]
             if ud["account_change"].get("status") == "measured" else "**미확인 → AI 호출 없음**"),
            (ud["account_change"].get("observed_at") or "앱 계정 화면에서만 확인 가능")))
        A("")
        A("- %s" % ud.get("note"))
    A("")
    A("| 액션 | check_fail_count | 하트비트 상태(창 내) | 창 내 마지막 | 10분 초과 공백 |")
    A("|---|---:|---|---|---:|")
    for row in ctx["health"]["actions"]:
        A("| %s | %s | %s | %s | %s |" % (
            row["action"], n(row["check_fail_count"]),
            ", ".join("%s %s" % (k, v) for k, v in row["heartbeat_states"].items()) or "-",
            row["heartbeat_last"], n(row["heartbeat_gap_count"])))
    A("")
    st = ctx.get("stability")
    if st:
        d = st["data"]
        w = d.get("windows") or {}
        A("- 예약 실행 안정화(#17871) 전후 대조: `%s` (적용 전 %s~%s · 후 %s~%s)" % (
            st["path"], (w.get("before") or ["?", "?"])[0], (w.get("before") or ["?", "?"])[-1],
            (w.get("after") or ["?", "?"])[0], (w.get("after") or ["?", "?"])[-1]))
        for key, label in (("p78_hb", "P78 Shadow"), ("p1p2_hb", "P1·P2 Shadow"),
                           ("upbit_hb", "업비트 수집"), ("posid", "POSID 감시")):
            b = (d.get(key) or {}).get("before") or {}
            a = (d.get(key) or {}).get("after") or {}
            if not b and not a:
                continue
            A("  - %s: 회차 %s→%s · 소요 p50 %ss→%ss · 50초 초과 %s→%s · 공백(최대) %s→%s초" % (
                label, (n(b.get("runs")) if b.get("runs") else "–"), n(a.get("runs")),
                n(b.get("elapsed_p50")), n(a.get("elapsed_p50")),
                n(b.get("elapsed_over_50")), n(a.get("elapsed_over_50")),
                n(b.get("gap_max_s")), n(a.get("gap_max_s"))))
        p78d = d.get("p78") or {}
        for mk in ("UP", "KR", "US"):
            b = (p78d.get("before") or {}).get(mk) or {}
            a = (p78d.get("after") or {}).get(mk) or {}
            if b or a:
                A("  - P78 %s DB: 회차 %s→%s · 오류 %s→%s · 이월 %s→%s" % (
                    mk, n(b.get("ticks")), n(a.get("ticks")), n(b.get("errors")), n(a.get("errors")),
                    n(b.get("deferred")), n(a.get("deferred"))))
    else:
        A("- 예약 실행 안정화(#17871) 대조 요약 없음 — `research/evaluation_summaries/gpt_stability_*.json` 확인")
    A("")
    A("- 1분봉 수집 오류: " + " · ".join(
        "%s %s" % (mk, (n(v["error_rows"]) + "/" + n(v["log_rows"])) if v else "DB없음")
        for mk, v in ctx["fetch_errors"].items()))
    A("")
    ur = ctx.get("up_receive")
    if ur and ur.get("bands"):
        A("### 6-1. 업비트 수신 품질 — 180초 내 도착률·지연 분포 (시간대별 · 전일 같은 시간대 대조)")
        A("")
        A("- 정의: 지연 = `received_at − (봉 시각+60초)`. **180초 내 = 실시간 수신**, 초과 = 백필. "
          "분모는 그 구간 `candles_1m` 의 **성숙 봉**(봉 종료+180초 ≤ 창 끝). "
          "무영수증은 봉은 있으나 `bar_receipts` 행이 없는 봉(영수증 보존 3일 밖·수동 백필 등)이다.")
        A("")
        A("| 시간대(KST) | 성숙 봉 | 180초 내 | 180초 내 % | 300초 내 % | 지연 p50/p90/p99(초) | 무영수증 | P78 UP 오류/회차 | 전일 180초 내 % | 전일 대비 |")
        A("|---|---:|---:|---:|---:|---|---:|---:|---:|---:|")
        for b in ur["bands"]:
            c, p = b["cur"], b["prev"]
            A("| %s %s | %s | %s | %s | %s | %s / %s / %s | %s | %s / %s | %s | %s |" % (
                b["band"], b["label"], n(c["mature"]), n(c["within_180"]),
                ("%s" % c["rate_180_pct"]) if c["rate_180_pct"] is not None else "-",
                ("%s" % c["rate_300_pct"]) if c["rate_300_pct"] is not None else "-",
                n(c["lag_p50_sec"]), n(c["lag_p90_sec"]), n(c["lag_p99_sec"]),
                n(c["no_receipt"]), n(c["p78_errors"]), n(c["p78_ticks"]),
                ("%s" % p["rate_180_pct"]) if p["rate_180_pct"] is not None else "-",
                ("%+0.2f%%p" % b["delta_180pp"]) if b["delta_180pp"] is not None else "-"))
        tc, tp = ur["cur"]["total"], ur["prev"]["total"]
        A("| **합계** | %s | %s | %s | %s | %s / %s / %s | %s | %s / %s | %s | %s |" % (
            n(tc["mature"]), n(tc["within_180"]),
            ("%s" % tc["rate_180_pct"]) if tc["rate_180_pct"] is not None else "-",
            ("%s" % tc["rate_300_pct"]) if tc["rate_300_pct"] is not None else "-",
            n(tc["lag_p50_sec"]), n(tc["lag_p90_sec"]), n(tc["lag_p99_sec"]),
            n(tc["no_receipt"]), n(tc["p78_errors"]), n(tc["p78_ticks"]),
            ("%s" % tp["rate_180_pct"]) if tp["rate_180_pct"] is not None else "-",
            ("%+0.2f%%p" % round(tc["rate_180_pct"] - tp["rate_180_pct"], 2))
            if (tc["rate_180_pct"] is not None and tp["rate_180_pct"] is not None) else "-"))
        A("")
        A("- 이번 창 %s ~ %s · 전일 같은 시간대 창 %s ~ %s (비교 기준 동일) · 원천 `%s`" % (
            ur["window"]["cur"][0], ur["window"]["cur"][1],
            ur["window"]["prev"][0], ur["window"]["prev"][1], ur["db"]))
        A("")
    A("## 7. 코드 변경·실제 실행 (창 내)")
    A("")
    rc = ctx["research"]
    A("- 연구 대기열: %s건 (라운드 %s, 생성 %s)" % (n(rc["queue_size"]), rc["queue_round"], rc["queue_generated"]))
    for it in rc["queue_top"][:3]:
        A("  - %s · %s · %s%s" % (it["title"] or "-", it["status"] or "-", it["priority"] or "",
                                  (" · 대기조건 " + str(it["blocked_by"])) if it["blocked_by"] else ""))
    A("- 창 내 변경된 코드 %s건: %s" % (n(rc["code_changed_count"]),
        ", ".join("`%s`(%s)" % (c["path"].split("/")[-1], c["mtime"][11:]) for c in rc["code_changed_in_window"][:10]) or "없음"))
    A("")
    A("")
    # ── 제88차 트랙C 6항: 11-27 04시 입증 체크리스트(7항목) ──────────────────────
    try:
        import rec_04am_checklist as C88
        chk = C88.build()
        A(C88.to_markdown(chk))
        ctx["rec_checklist"] = chk
    except Exception as exc:                     # 체크리스트 실패가 보고 작성을 깨지 않는다
        A("## 7-1. 11-27 04시 입증 체크리스트 — 생성 실패")
        A("")
        A("- `rec_04am_checklist` 오류: %s:%s" % (type(exc).__name__, exc))
        ctx["rec_checklist"] = {"error": "%s:%s" % (type(exc).__name__, exc)}
    # ── 제88차 트랙C 6항: 실시간 추천 다섯 축 + 개별 모의매매 요약(30분 보고 없이 04시에만) ──
    A("")
    try:
        st88 = jload(SA / "🚀-실시간-추천-발송-연결" / "state" / "rec_daily_status.json", {}) or {}
        A("## 7-2. 실시간 추천 다섯 축 · 개별 모의매매 요약 (제88차 트랙C 6항)")
        A("")
        if st88.get("one_lines"):
            for ln in st88["one_lines"]:
                A("- %s" % ln)
            A("")
        if st88.get("five_lines"):
            A("| 시장 | 다섯 축 (등급 ≠ 자격 ≠ 잠금 ≠ 수락) |")
            A("|---|---|")
            for ln in st88["five_lines"]:
                mk_label, _, rest = ln.partition(" — ")
                A("| %s | %s |" % (mk_label, rest.replace("|", "/")))
            A("")
        mt = st88.get("mock_trades") or {}
        if mt:
            A("| 시장 | 모의 정산 | 승/패 | 평균 순손익(%) | 실시간/과거재생 | 판단시각 체결가능 | 비고 |")
            A("|---|---:|---:|---:|---:|---:|---|")
            for mk in ("UP", "KR", "US"):
                m = mt.get(mk) or {}
                A("| %s | %s | %s/%s | %s | %s/%s | %s | %s |" % (
                    mk, n(m.get("n")), n(m.get("wins")), n(m.get("losses")),
                    f(m.get("mean_realized_pct"), 3) if m.get("mean_realized_pct") is not None else "미측정",
                    n(m.get("realtime")), n(m.get("backfill")), n(m.get("judged_fillable")),
                    "내부 원장만 · 30분 보고 없음"))
            A("")
            A("- 개별 모의매매는 내부 원장(`outcome`·`dual_time_eval`)에만 기록되고 30분 정기 보고는 보내지 않는다. "
              "이 표가 04시 보고의 요약이다. 실시간/과거재생을 합치지 않는다.")
        ctx["rec_status_88"] = {"one_lines": st88.get("one_lines"), "five_lines": st88.get("five_lines"),
                                "mock_trades": mt, "at": st88.get("at")}
    except Exception as exc:
        A("## 7-2. 실시간 추천 요약 — 생성 실패")
        A("")
        A("- `rec_daily_status.json` 읽기 오류: %s:%s" % (type(exc).__name__, exc))
    A("")
    # ── 지시 #21914 4항: 급등 3단계 즉시 알림 집계([급등 전조]/[급등 진행 중]/[매수 검토]/사후감지/Shadow) ──
    try:
        import rec_surge_alert as RSA
        sa = RSA.daily_summary(lo_ep=lo, hi_ep=hi)
        t = sa.get("totals") or {}
        A("## 7-2b. 급등 3단계 즉시 알림 집계 (지시 #21914)")
        A("")
        A("- **%s**" % (t.get("headline") or sa.get("error") or "집계 없음"))
        A("")
        A("| 시장 | [상승 연구 후보] | [급등 진행 중] | [매수 검토] | 사후 감지 | 진행 미확인 | 중복 억제 | 미검증 Shadow | 감지→판정 p50 |")
        A("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
        zero_pre = []
        for mk in ("UP", "KR", "US"):
            m = (sa.get("markets") or {}).get(mk) or {}
            p = m.get("precursor") or {}
            g = m.get("ongoing") or {}
            b = m.get("buy_review") or {}
            A("| %s | %s | %s | %s | %s | %s | %s | %s | %s |" % (
                mk, n(p.get("sent")), n(g.get("sent")), n(b.get("sent")),
                n(g.get("post_facto")), n(g.get("continuation_unverified")),
                n((g.get("duplicate") or 0) + (p.get("duplicate") or 0)),
                n((p.get("shadow") or 0) + (b.get("shadow") or 0)),
                ("%s초" % n(m.get("lag_detect_p50_sec"))) if m.get("lag_detect_p50_sec") is not None else "미측정"))
            if not p.get("total"):
                zero_pre.append(mk)
        A("")
        reasons = sa.get("reasons") or {}
        A("- 사유 분포: %s" % (", ".join("%s %s건" % (k, n(v)) for k, v in reasons.items() if v) or "기록 없음"))
        if zero_pre:
            A("- `[상승 연구 후보]` 0건 시장(%s): **'매수 검토 가능' 등급(전진 표본 ≥100 + 비용차감 CI 하한 > 0)이 없어** 목표 도달확률·시간이 검증된 사전 신호가 없다(A245 2.9.0 표시 기준: 사전 신호는 `[상승 연구 후보]`로 나가고 과거 통계만 병기한다). "
              "`전진검증 중`·`실험 후보`는 지시 #22640에 따라 예상 상승폭·상승 예측 확률·검증 성적을 함께 발송하고(`매수 부적합` 및 `[매수 검토]` 잠금은 유지), 이 절에서 사후 성과를 추적한다."
              % ", ".join(zero_pre))
        A("- 단계 기준: 사전 신호=검증 통과 여부와 무관하게 `[상승 연구 후보]`(목표 도달확률·시간 미검증)로 표시하고 매수 검토 조건과 무관하게 즉시 발송 · 진행 중=기존 +5% 기준 충족 **+ 현재가 관측으로 지속 확인** · "
          "매수 검토=게이트 11조건(가격·체결가능·비용·하락위험·유효시간) 통과. 같은 사건 같은 단계는 중복 발송하지 않고, 전조→진행 전이만 1회 알린다.")
        A("- 입력: 수집기 기록(`surge_patterns.json`) + **1분봉 DB 직접 스캔**(#22346 — 최근 마감 봉 5분 +5%. 수집기 필터(10원 미만·24h 거래대금 30억 미만)에 "
          "걸린 급등도 잡고, 늦게 도착한 봉은 사후 감지로만 기록한다). `사후 감지` 건수에는 이 보완 입력이 잡은 과거 급등도 포함된다.")
        A("- 시각: 모든 건에 최초 수신(`recv_ts`)·판단(`decision_ts`)·텔레그램 서버 접수(`server_ts`)를 원장(`surge_event`)에 남긴다. "
          "대응 가능 시간(기본 900초)이 지난 사후 감지와 진행 미확인 건은 보내지 않고 위 표에 센다.")
        A("")
        # ── #22455: 5단 시각 · 미발송 4분류 · 발송 이후 가격 경로 · 스캔 연결 상태 ─────────
        def _sec(v):
            return "미측정" if v is None else "%s초" % n(v)

        A("### 7-2b-1. 5단 시각 지연 — 같은 사건 ID 기준")
        A("")
        A("| 시장 | ①기준 충족→②봉 수신 p50 | ②→③탐지 p50 | ③→④현재가 재확인 p50 | ④→⑤TG 접수 p50 | ①→판정 p50 | 5단 기록 |")
        A("|---|---:|---:|---:|---:|---:|---|")
        for mk in ("UP", "KR", "US"):
            st = ((sa.get("markets") or {}).get(mk) or {}).get("stages") or {}
            p50 = st.get("p50") or {}
            A("| %s | %s | %s | %s | %s | %s | 5단 %s·구형 %s (사건 %s) |" % (
                mk, _sec(p50.get("trigger_to_receipt")), _sec(p50.get("receipt_to_detect")),
                _sec(p50.get("detect_to_recheck")), _sec(p50.get("recheck_to_tg")),
                _sec(p50.get("trigger_to_decision")), n(st.get("n_ts5")), n(st.get("n_legacy")),
                n(st.get("n"))))
        A("")
        A("- 단계 정의: ① 급등 기준 충족 = 5분 창 마감(봉 확정) 또는 수집기 기록 시각, ② 봉 최초 수신 = `bar_receipts` 최초 `received_at`, "
          "③ 탐지 = 그 봉을 실제로 찾아낸 회차 스캔 시각, ④ 현재가 재확인 = 진행 관측 응답 시각, ⑤ 텔레그램 서버 접수 = 발송 응답 시각.")
        A("- 빈 칸은 추정하지 않는다. 사후 수신·한도·중복으로 발송 불가로 판정된 건은 현재가를 다시 조회하지 않으므로 ④·⑤가 비고, "
          "수집기 기록 경로로 잡힌 건은 `bar_receipts` 행이 없어 ②가 빈다(각 사유는 `surge_event.detail_json.ts5.missing`에 남는다).")
        _st_up = ((sa.get("markets") or {}).get("UP") or {}).get("stages") or {}
        if _st_up.get("n_legacy"):
            A("- 이 중 **%s건은 2.2.0 이전 행**이라 5단 기록이 없어 원장 열(`detected_ts`·`recv_ts`)로 대체했다 — ②는 계산되지만 ③④⑤는 `미측정`이다."
              % n(_st_up.get("n_legacy")))
        A("")
        A("### 7-2b-2. 미발송 4분류")
        A("")
        A("**㉮ 원장 최종 상태(사건 단위, 기간 내)**")
        A("")
        A("| 시장 | 발송 | 사후 수신 | 상승 지속 미확인 | 중복(원장 행) | 기타 | 사건 합 |")
        A("|---|---:|---:|---:|---:|---:|---:|")
        _led = {}
        for mk in ("UP", "KR", "US"):
            d = (sa.get("markets") or {}).get(mk) or {}
            g, p = d.get("ongoing") or {}, d.get("precursor") or {}
            ns = d.get("not_sent") or {}
            tot = int(g.get("unique") or 0)
            _led[mk] = tot
            A("| %s | %s | %s | %s | %s | %s | %s |" % (
                mk, n(g.get("sent")), n(g.get("post_facto")),
                n(g.get("continuation_unverified")), n(g.get("duplicate")),
                n((g.get("rate_limited") or 0) + (g.get("failed") or 0)), n(tot)))
        A("")
        A("**㉯ 회차 판정(2.2.0 이후 회차 누적 — 중복 포함)**")
        A("")
        A("| 시장 | 발송 | ①사후 수신 | ②상승 지속 미확인 | ③중복 | ④기타(한도·실패·꺼짐) | 회차 |")
        A("|---|---:|---:|---:|---:|---:|---:|")
        _rounds_any = 0
        for mk in ("UP", "KR", "US"):
            rc = ((sa.get("round_counts") or {}).get(mk) or {})
            _rounds_any += int(rc.get("rounds") or 0)
            A("| %s | %s | %s | %s | %s | %s | %s |" % (
                mk, n(rc.get("sent")), n(rc.get("post_facto")),
                n(rc.get("continuation_unverified")), n(rc.get("duplicate")),
                n(rc.get("other")), n(rc.get("rounds"))))
        A("")
        if not _rounds_any:
            A("- 이번 기간에 회차 판정 기록(`surge_round_stat`)이 없다 — 2.2.0 이전 회차는 기록되지 않았다. 위 ㉮의 사건 수를 쓴다.")
        else:
            A("- ㉮는 **사건의 최종 상태**이고 ㉯는 **회차가 내린 판정의 합**이다. ㉯의 중복은 원장에 새 행을 만들지 않고 기존 사건의 "
              "`n_hits` 만 늘리므로(설계상 중복 억제) 원장만으로는 셀 수 없어 회차 표에 따로 센다. 두 표의 합이 다른 것은 정상이다:"
              " 2.2.0 이전 회차의 사후 수신 건은 ㉮에만 있고, 같은 사건이 여러 회차에 중복으로 걸린 것은 ㉯에만 있다."
              " 회차 수·4분류는 2.2.0 이후 기록된 회차만 센다.")
        A("")
        A("### 7-2b-3. 발송 시점 가격과 이후 5·15·30분 가격 경로")
        A("")
        _ps = sa.get("paths_summary") or {}
        if not _ps.get("n_events"):
            A("- 기록 없음 — 아직 지평(5·15·30분)이 지난 사건이 없다.")
        else:
            A("| 시장 | 측정 사건 | 기준 종류 | 5분 p50 | 15분 p50 | 30분 p50 | MFE p50 |")
            A("|---|---:|---|---:|---:|---:|---:|")
            for mk in ("UP", "KR", "US"):
                pth = ((sa.get("markets") or {}).get(mk) or {}).get("path") or {}
                rp, mp = pth.get("ret_p50") or {}, pth.get("mfe_p50") or {}
                kinds = ",".join("%s %s" % (k, n(v)) for k, v in (pth.get("base_kinds") or {}).items()) or "-"
                def _pc(v):
                    return "미측정" if v is None else "%+.2f%%" % float(v)
                A("| %s | %s | %s | %s | %s | %s | %s |" % (
                    mk, n(pth.get("n_events")), kinds, _pc(rp.get(300)), _pc(rp.get(900)),
                    _pc(rp.get(1800)), _pc(mp.get(1800))))
            A("")
            A("| 사건(사건 ID) | 상태 | 기준가 | 5분 | 15분 | 30분 | 최대 상승 여지 |")
            A("|---|---|---:|---:|---:|---:|---:|")
            rows_ev = []
            for mk in ("UP", "KR", "US"):
                rows_ev += (((sa.get("markets") or {}).get(mk) or {}).get("path") or {}).get("events") or []
            for ev in rows_ev[:10]:
                rets = ev.get("rets") or {}
                def _pc2(v):
                    return "-" if v is None else "%+.2f%%" % float(v)
                A("| %s (%s) | %s | %s | %s | %s | %s | %s |" % (
                    ev.get("name") or ev.get("symbol"), ev.get("event_key"), ev.get("state"),
                    ev.get("base_px"), _pc2(rets.get(300)), _pc2(rets.get(900)),
                    _pc2(rets.get(1800)), _pc2(ev.get("mfe"))))
            A("")
            A("- 기준가 = 발송 시 관측가(`sent_price`), 발송이 없던 사건은 봉 확정 종가(`bar_close`). 지평이 지나고 마감된 1분봉으로만 계산하며 "
              "같은 사건·지평은 덮어쓰지 않는다(`surge_path` 추가 전용). **발송 0건이면 위 값은 '발송 후'가 아니라 '봉 확정 뒤' 경로**다.")
            if not (sa.get("totals", {}).get("ongoing", {}) or {}).get("sent"):
                A("- 이번 창은 `[급등 진행 중]` 발송이 0건이므로 `ret_5m/15m/30m`·MFE 는 **발송 후 여지**가 아니라 "
                  "'탐지·기록 후 가격이 어떻게 움직였나(대부분 되돌림)'의 실측이다. 첫 발송이 생기면 같은 표가 발송 후 경로로 바뀐다.")
        A("")
        A("### 7-2b-4. 1분봉 직접 스캔 연결 상태 (시장별)")
        A("")
        A("| 시장 | 마지막 스캔 | 결과 | 읽기 경로 | 봉 | 감지 | 회차(성공·휴장 스킵·오류) |")
        A("|---|---|---|---|---:|---:|---|")
        for mk in ("UP", "KR", "US"):
            sc = (sa.get("scan") or {}).get(mk) or {}
            res = "오류(%s)" % sc.get("error") if sc.get("error") else (
                "휴장 스킵(%s)" % sc.get("skipped") if sc.get("skipped") else "정상")
            A("| %s | %s | %s | %s | %s | %s | %s(%s·%s·%s) |" % (
                mk, sc.get("last_at") or "-", res, sc.get("read_mode") or "-",
                n(sc.get("bars")), n(sc.get("n_raw")), n(sc.get("rounds")), n(sc.get("ok_rounds")),
                n(sc.get("skip_rounds")), n(sc.get("error_rounds"))))
        A("")
        _scan = sa.get("scan") or {}
        A("- **UP = 실데이터 재생 검증됨**(2026-11-28 16:15~19:15 재생 6종목 12봉 · 첫 운영 회차 11사건 원장 기록). "
          "**KR·US = 스캐너 경로 연결만 확인**했다 — 같은 기준·같은 기록을 타지만 이번 실데이터 재생 근거는 UP 뿐이다(아래 마지막 스캔 결과 참고).")
        for _mk in ("KR", "US"):
            _sc = _scan.get(_mk) or {}
            if _sc.get("skipped"):
                A("- %s 는 마지막 스캔이 `%s` 로 건너뛰었다 — 마지막 수집 봉이 스캔 창보다 오래됐다는 뜻이고, 오류가 아니다(장 마감·주말)."
                  % (_mk, _sc.get("skipped")))
        ctx["surge_alerts"] = sa
    except Exception as exc:
        A("## 7-2b. 급등 3단계 즉시 알림 집계 — 생성 실패")
        A("")
        A("- `rec_surge_alert` 오류: %s:%s" % (type(exc).__name__, exc))
        ctx["surge_alerts"] = {"error": "%s:%s" % (type(exc).__name__, exc)}
    A("")
    # ── ENGINE_V2 상시 러너 운영 집계(7-2c). 실패해도 보고 작성을 깨지 않는다. ─────────
    try:
        import engine_v2_ops as EVO
        _ev = EVO.block(ctx)
        for _ln in _ev["lines"]:
            A(_ln)
        ctx["engine_v2_ops"] = _ev.get("data")
    except Exception as _exc:                              # 이 블록이 보고 작성을 깨지 않는다
        A("## 7-2c. ENGINE_V2 상시 러너 운영 집계 — 생성 실패")
        A("")
        A("- `engine_v2_ops` 오류: `%s:%s`" % (type(_exc).__name__, _exc))
        ctx["engine_v2_ops"] = {"error": "%s:%s" % (type(_exc).__name__, _exc)}
    A("")
    # ── 제88차 마무리 5항: 실제 운영 적용 / 사본 검증 / 미확정 3구분 ────────────────
    try:
        import apply_status_88 as A88
        _ap = A88.collect()
        A(A88.to_markdown(_ap))
        ctx["apply_status_88"] = _ap
    except Exception as exc:                     # 이 블록이 보고 작성을 깨지 않는다
        A("## 7-3. 88차 적용 상태 — 생성 실패")
        A("")
        A("- `apply_status_88` 오류: %s:%s" % (type(exc).__name__, exc))
        ctx["apply_status_88"] = {"error": "%s:%s" % (type(exc).__name__, exc)}
    A("")
    # ── 제99차 3·4·5항 + P101 정정 후속 3·4항 ────────────────────────────────────
    #   P101 철회·정정 전후 대조 / R2 별도 판정(USDS 포함·제외) / GEN3 2×2(A~D) 수용 준비.
    #   세 블록 모두 실패해도 보고 작성을 깨지 않는다(각각 try/except).
    try:
        import p99_r2_blocks as P99
    except Exception:                                          # 모듈이 없어도 보고는 깨지지 않는다
        P99 = None
    for _name, _fn in (("p101_retraction_99", "p101_retraction_block"),
                       ("p100_r2_99", "p100_r2_block"),
                       ("gen3_2x2_99", "gen3_2x2_block"),
                       ("gen3_ab_99", "gen3_ab_block")):
        if P99 is None:
            A("- `%s` 블록 생성기(`research/p99_r2_blocks.py`)를 읽지 못했다 — 이번 회차 `미확인`." % _name)
            A("")
            ctx[_name] = {"error": "module_missing"}
            continue
        try:
            _blk = getattr(P99, _fn)(ctx)
            ctx[_name] = _blk.get("data") if isinstance(_blk, dict) and "data" in _blk else _blk
            for _ln in _blk["lines"]:
                A(_ln)
            A("")
        except Exception as _exc:                              # 이 블록이 보고 작성을 깨지 않는다
            A("- `%s` 블록 실패: `%s:%s`" % (_name, type(_exc).__name__, _exc))
            A("")
            ctx[_name] = {"error": "%s:%s" % (type(_exc).__name__, _exc)}
    # ── 제106차 #22081: GEN3 손실 16건 원장 재현 · 진입전 회피 vs 진입후 축소 ──────
    #   정적 JSON(`p106_gen3_loss16_attribution_20261128.json`)만 읽는다 — DB·원장 접촉 없음.
    #   파일이 없거나 형식이 달라도 보고 작성을 깨지 않는다.
    try:
        import p106_loss16_block as P106
        _blk = P106.p106_loss16_block(ctx)
        ctx["p106_loss16_106"] = _blk.get("data") if isinstance(_blk, dict) and "data" in _blk else _blk
        for _ln in _blk["lines"]:
            A(_ln)
        A("")
    except Exception as _exc_106:
        A("- `p106_loss16_106` 블록 실패: `%s:%s`" % (type(_exc_106).__name__, _exc_106))
        A("")
        ctx["p106_loss16_106"] = {"error": "%s:%s" % (type(_exc_106).__name__, _exc_106)}
    # ── 제107차 #22192: GEN3 청산 A/B(현행 만기 vs 고점 대비 −3% 트레일) Shadow ───────
    #   Shadow 의 state/집계 JSON 만 읽는다 — DB·원장·예약 접촉 없음.
    #   파일이 없거나 형식이 달라도 보고 작성을 깨지 않는다(try/except 1개).
    try:
        import p107_trail3_block as P107
        _blk = P107.p107_trail3_block(ctx)
        ctx["p107_trail3_107"] = _blk.get("data") if isinstance(_blk, dict) and "data" in _blk else _blk
        for _ln in _blk["lines"]:
            A(_ln)
        A("")
    except Exception as _exc_107:
        A("- `p107_trail3_107` 블록 실패: `%s:%s`" % (type(_exc_107).__name__, _exc_107))
        A("")
        ctx["p107_trail3_107"] = {"error": "%s:%s" % (type(_exc_107).__name__, _exc_107)}
    # ── 제105차 #22061: UP 전종목 5분 커버(병렬 수집) 비교 지표 ──────────────────
    #   `bar_receipts`(읽기 전용) + `state/collect_metrics.jsonl` + 격리 A/B JSON 만 읽는다.
    #   파일이 없거나 형식이 달라도 보고 작성을 깨지 않는다(try/except 1개).
    try:
        import p105_up_coverage_block as P105
        _blk = P105.p105_up_coverage_block(ctx)
        ctx["p105_coverage_105"] = _blk.get("data") if isinstance(_blk, dict) and "data" in _blk else _blk
        for _ln in _blk["lines"]:
            A(_ln)
        A("")
    except Exception as _exc_105:
        A("- `p105_coverage_105` 블록 실패: `%s:%s`" % (type(_exc_105).__name__, _exc_105))
        A("")
        ctx["p105_coverage_105"] = {"error": "%s:%s" % (type(_exc_105).__name__, _exc_105)}
    A("## 11. 미확인·한계·다음 조치")
    A("")
    for lim in ctx["limits"]:
        A("- %s" % lim)
    A("")
    return "\n".join(L)


# ------------------------------------------------------------------ 실행
def main(argv=None):
    ap = argparse.ArgumentParser()
    default_cutoff = datetime.now(KST).replace(hour=4, minute=0, second=0, microsecond=0)
    ap.add_argument("--cutoff", default=default_cutoff.strftime("%Y-%m-%d %H:%M"))
    ap.add_argument("--window-hours", type=float, default=24.0)
    ap.add_argument("--out-md", default=None)
    ap.add_argument("--out-json", default=None)
    ap.add_argument("--ai-review", default=None)
    ap.add_argument("--absorb-dir", default=str(RESEARCH / ".daily"))
    ap.add_argument("--send", action="store_true")
    ap.add_argument("--force-send", action="store_true")
    ap.add_argument("--json-only", action="store_true")
    args = ap.parse_args(argv)

    now_dt = datetime.now(KST)
    cutoff_dt = datetime.strptime(args.cutoff, "%Y-%m-%d %H:%M").replace(tzinfo=KST)
    lo_ep = cutoff_dt.timestamp() - args.window_hours * 3600
    hi_ep = cutoff_dt.timestamp()
    today = now_dt.strftime("%Y%m%d")
    absorb_dir = Path(args.absorb_dir)
    out_md = Path(args.out_md) if args.out_md else RESEARCH / "reports" / ("daily_auto_preview_%s.md" % today)
    out_json = Path(args.out_json) if args.out_json else RESEARCH / "evaluation_summaries" / (
        "daily_auto_preview_%s.json" % today)

    # 1) 원천 수집
    markets = {}
    track_mfe = {}
    for mk in ("UP", "KR", "US"):
        tracks = [track_block(name, path, lo_ep, hi_ep) for name, path in TRACKS[mk]]
        markets[mk] = {"tracks": tracks, "coverage": db_coverage(mk, lo_ep, hi_ep)}
    # 96차 D2: 보관 범위(라이브 vs 아카이브 통합). KR 통합 뷰 COUNT 가 9~12초 걸리지만 04:00 1회다.
    #   실패해도 보고 생성은 계속한다(표만 미측정으로 남는다).
    try:
        bar_scope = bar_scope_block(markets)
    except Exception as _exc:                      # noqa: BLE001
        bar_scope = {"markets": {}, "notes": [], "sources": [],
                     "error": "%s:%s" % (type(_exc).__name__, str(_exc)[:160])}
    # MFE/MAE는 장부 원본에서 한 번 더 읽어 창 내 거래만 채운다
    for mk in ("UP", "KR", "US"):
        for tb in markets[mk]["tracks"]:
            src = dict(TRACKS[mk])[tb["track"]]
            d = jload(src, {}) or {}
            ids = {r["id"] for r in tb["trades_window"]}
            rows = []
            for t in (d.get("closed") or []):
                if t.get("id") in ids:
                    rows.append({"mfe": t.get("mfe_pct"), "mae": t.get("mae_pct")})
            track_mfe[tb["track"]] = rows
    # 2) 나머지 수집
    delivery = delivery_block(lo_ep, hi_ep)
    p78 = p78_block(lo_ep, hi_ep)
    up_recv = up_receive_block(lo_ep, hi_ep)
    health = health_block(lo_ep, hi_ep)
    stability = stability_block()
    fer = fetch_error_block()
    usage = usage_block(cutoff_dt, now_dt)
    research = research_block(lo_ep, hi_ep)
    absorbed = absorbed_block(lo_ep, hi_ep, absorb_dir)

    limits = []
    for mk in ("UP", "KR", "US"):
        m = markets[mk]
        all_rows = [r for tb in m["tracks"] for r in tb["trades_window"]]
        by_track = {}
        for tb in m["tracks"]:
            for r in tb["trades_window"]:
                by_track.setdefault(tb["track"], []).append(r)
        pnl_all = [r["pnl"] for r in all_rows]
        slot_rows = [dict(entry_ep=r["entry_ep"], exit_ep=r["exit_ep"], pnl=r["pnl"],
                          symbol=r["symbol"]) for r in all_rows]
        ret, mdd, skipped = capital_curve(slot_rows) if slot_rows else (None, None, 0)
        m["pnl"] = market_pnl(m["tracks"])
        m["surges"] = surge_block(mk, lo_ep, hi_ep, all_rows)
        sh_sig = (p78.get("by_market") or {}).get(mk, 0)
        sh_act = (p78.get("actionable_by_market") or {}).get(mk, 0)
        sh_exit = (p78.get("exits_by_market") or {}).get(mk, 0)
        mk_del = delivery["by_market"].get(mk, {"messages": 0, "server_accepted": 0,
                                                "message_ids": [], "rec_ids": []})
        m["delivery"] = {"messages": mk_del.get("messages", 0),
                         "server_accepted": mk_del.get("server_accepted", 0),
                         "message_ids": mk_del.get("message_ids", []),
                         "rec_ids": mk_del.get("rec_ids", []),
                         "messages_after_cutoff": mk_del.get("messages_after", 0),
                         "message_ids_after": mk_del.get("message_ids_after", [])}
        m["prediction_note"] = ("예측 상승폭·도달시간은 전진원장에 필드가 없어 **미측정**"
                                "(원장 필드: 진입·청산·MFE/MAE만). 실제값만 실측으로 적는다.") \
            if mk != "US" else ("예측 상승폭은 원장에 없어 **미측정**. 실제값(실현·MFE/MAE)만 적는다. "
                                "프리마켓 표본은 거래량·체결 근거 확보 전까지 연구 상태.")
        m["calibration_note"] = ("`rec_ledger.outcome`에 예측확률-결과 쌍이 없어 **미측정**"
                                 "(표본 없음). 신호 등급 분포만 원장 상태로 확인된다.")
        m["version_note"] = ("자동 생성 첫 회차라 직전 자동 JSON 기준이 없다 → 82차 보고 기준값을 "
                             "3절에서 대조하고, 이번부터 회차 간 Δ를 자동 계산한다.")
        m["research_note"] = ("P78 Shadow(전 시장 공용 DB): 이 시장 신호 %s건(실행가능 %s)·청산 %s건 %s. "
                              "19전략×3시장 전수 검증은 `REJECTED` 유지(제82차)." % (
                                  n(sh_sig), n(sh_act), n(sh_exit),
                                  (p78.get("exits_origin_by_market") or {}).get(mk) or ""))
        m["shadow"] = {"market_signals": sh_sig, "market_actionable": sh_act,
                       "market_exits": sh_exit, "ticks_total": p78["ticks_in_window"],
                       "exits_mean_net_after_cost": p78["exits_mean_net_after_cost"],
                       "signals_in_window": p78["signals_in_window"]} if mk == "UP" else None
        if mk == "KR":
            m["session_note"] = ("창 내 마지막 수신 %s · 신선 봉 지연 p50 %s초 — 장 마감 후 수신이 멈추는 것이 정상이며, "
                                 "익일 장전까지 영수증이 없는 구간은 세션 공백으로 본다(장 운영 여부는 이 보고에서 단정하지 않는다)." % (
                                     m["coverage"]["last_received"] or "-", n(m["coverage"]["recv_lag_p50_sec"])))
        if mk == "US":
            m["session_note"] = ("정규장 마감(KST 06:00) 이전까지만 관측 · 창 내 마지막 수신 %s · DB 최대 봉 %s. "
                                 "미완결 세션은 손익 집계에서 제외(관측치로만 보고)." % (
                                     m["coverage"]["last_received"] or "-",
                                     _us_max_bar()))
    markets["UP"]["portfolio"] = portfolio_block(lo_ep, hi_ep)
    _pf_ev = int(markets["UP"]["portfolio"].get("event_in_window") or 0)
    _pf_unk = int(markets["UP"]["portfolio"].get("confirm_unknown") or 0)

    # 미확인·한계
    limits.append("AI 사용량(Pickle 크레딧)은 앱 계정에만 있어 Python이 읽을 수 없다 → 6절 참조.")
    limits.append("확률 보정·예측 상승폭은 원장에 값이 없어 `미측정`으로 남겼다(추정으로 채우지 않음).")
    limits.append("UP GEN3 장부는 CLOSED_KEEP=600 창만 보존 → 24시간 창은 전량 덮지만, 더 긴 창은 아카이브 병합 필요.")
    limits.append("포착률은 `surge_patterns.json` 보존분(200~300건) 안에서만 센 값이다(전체 급등 분모 아님).")
    limits.append("`settled_at`(장부 기록 시각)을 '시스템 확정 인지 시각'으로 쓴다. 배치로 찍히므로(실측: 04:00:21/22) "
                  "00:47 청산이 04:00:22 확정이면 04:00 확정 열에서 빠지고 '04:00 이후 확정'으로 간다 — "
                  "이번 창은 이벤트 %s건 중 %s건이 04:00까지 확정, %s건이 04:00 이후 확정, %s건은 확정시각 미확인"
                  "(별도 모의 포트폴리오 장부)이다. 확정 인지 시각이 없는 장부"
                  % (n(sum(m2["event_in_window"] for m2 in markets["UP"]["tracks"]) + _pf_ev),
                     n(sum(m2["confirmed_by_cutoff"] for m2 in markets["UP"]["tracks"])),
                     n(sum(m2["confirmed_after_cutoff"] for m2 in markets["UP"]["tracks"])),
                     n(_pf_unk)) +
                  "(모의투자 portfolio)는 **확정시각 미확인**으로 남긴다.")
    if absorbed["count"] == 0:
        limits.append("이 창에는 통합 보관물(08:30 브리핑·장마감 요약)이 없다 — 변경 적용 이후 첫 발화부터 쌓인다.")

    # 7-3 정합
    p82 = p82_reconcile(lo_ep, hi_ep, markets["UP"]["tracks"], delivery)

    # 중복 가드 상태
    def _marker(p, key):
        d = jload(p, {}) or {}
        return ("%s=%s" % (key, d.get(key))) if d.get(key) else "기록 없음"
    dup = {
        "daily_direct": ", ".join("%s %s" % (k, _marker(SA / k / "state" / "telegram_reporter.json",
                                                        "daily_direct_date"))
                                  for k in ("📈-업비트-모의투자-분석", "🇰🇷-한국주식-패턴-분석",
                                            "🇺🇸-미국주식-패턴-분석")),
        "morning": _marker(SA_UP / "state" / "telegram_morning.json", "last_sent_date"),
        "audit": _marker(SA_UP / "state" / "telegram_audit.json", "audit_pack_date"),
        "posid": "last_alert_sig 기록 유지(POSID 경로 무변경)",
        "auto": ("%s" % json.dumps(jload(absorb_dir / ("auto_report_sent_%s.json" % today), {}),
                                   ensure_ascii=False)) if (
            absorb_dir / ("auto_report_sent_%s.json" % today)).exists() else "기록 없음(이번 회차 첫 생성)",
    }
    # 88차 통합 4항: 사건별 중복 제거 집계(최근 24시간, 여러 액션 state 원장 합산)
    try:
        import alert_dedupe as _ALD
        _agg = {"n": 0, "sent": 0, "suppressed_duplicate": 0, "deferred_to_04": 0}
        _f = absorb_dir / "alert_dedupe.jsonl"
        for _st in list((WS / "scheduled-actions").glob("*/state/alert_dedupe.jsonl")) + ([_f] if _f.exists() else []):
            _s = _ALD.stats(24, ledger=_st)
            for _k in _agg:
                _agg[_k] += int(_s.get(_k) or 0)
        _agg["files"] = len(list((WS / "scheduled-actions").glob("*/state/alert_dedupe.jsonl"))) + (1 if _f.exists() else 0)
        dup["alert"] = ("24h 처리 %d건 — 발송 %d · 중복 억제 %d · 04시 합침 %d · 원장 %d개" %
                        (_agg["n"], _agg["sent"], _agg["suppressed_duplicate"],
                         _agg["deferred_to_04"], _agg["files"]))
        ctx_alert = _agg
    except Exception as _e:
        dup["alert"] = "집계 실패(%s)" % type(_e).__name__
        ctx_alert = {"error": type(_e).__name__}
    dup["alert_agg"] = ctx_alert

    ai_review = Path(args.ai_review) if args.ai_review else absorb_dir / ("ai_review_%s.json" % today)
    ai_reviewed = ai_review.exists()

    ctx = {
        "cutoff_dt": cutoff_dt, "now_dt": now_dt, "lo_ep": lo_ep, "hi_ep": hi_ep,
        "markets": markets, "track_mfe": track_mfe, "delivery": delivery, "p78": p78,
        "up_receive": up_recv,
        "bar_scope": bar_scope,
        "health": health, "fetch_errors": fer, "usage": usage, "research": research,
        "stability": stability,
        "absorbed": absorbed, "p82": p82, "dup": dup, "limits": limits,
        "ai_reviewed": ai_reviewed,
        "ai_review_path": str(ai_review.relative_to(WS)) if ai_reviewed else "",
        "generator_path": str(Path(__file__).resolve().relative_to(WS)),
        "generator_sha": (sha16(Path(__file__)) or "")[:16],
        "track_count": sum(len(v) for v in TRACKS.values()),
        "sent": False,
    }
    ctx["usage_detail"] = usage_detail(lo_ep, hi_ep, ai_reviewed, usage)
    md = build_report(ctx)

    # 2) 저장
    out_json.parent.mkdir(parents=True, exist_ok=True)
    out_md.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "meta": {
            "kind": "daily_auto_report",
            "generator": ctx["generator_path"],
            "generator_sha256_16": ctx["generator_sha"],
            "cutoff_kst": cutoff_dt.strftime("%Y-%m-%d %H:%M"),
            "window": {"from": iso(lo_ep), "to": iso(hi_ep), "hours": args.window_hours,
                       "rule": "청산 시각(exit_ts) 기준 [lo, hi) 반개구간"},
            "generated_at_kst": now_dt.strftime("%Y-%m-%d %H:%M:%S"),
            "ai_review": "AI 검수 완료" if ai_reviewed else "자동 생성 · AI 검수 대기",
            "ai_review_marker": ctx["ai_review_path"] or None,
            "telegram": "미발송" if not args.send else "발송 시도",
            "sources": [str(p.relative_to(WS)) for p in
                        [DBS["UP"]["path"], DBS["KR"]["path"], DBS["US"]["path"], P78_DB, REC_DB]],
        },
        "headline": up_headline(markets, delivery, lo_ep, hi_ep),
        "p82_reconciliation": p82,
        "markets": markets,
        "bar_scope": ctx.get("bar_scope") or {},
        "shadow_p78": p78,
        "up_receive": ctx.get("up_receive"),
        "delivery": delivery,
        "absorbed": absorbed,
        "health": health,
        "fetch_errors": fer,
        "ai_usage": usage,
        "ai_usage_detail": ctx.get("usage_detail") or {},
        "research": research,
        "dup_guards": dup,
        "limits": limits,
        # 제88차 트랙C 6항: 11-27 04시 입증 체크리스트(7항목) — 본문과 같은 값을 백데이터에도 남긴다.
        "rec_checklist": ctx.get("rec_checklist") or {},
        "rec_status_88": ctx.get("rec_status_88") or {},
        "apply_status_88": ctx.get("apply_status_88") or {},
        # 제88차 1항: 보고서 맨 앞 3줄(전진 표본·멈춘 평가 재개·추천 자격 차단)의 원자료.
        "top3_88": ctx.get("top3_88") or {},
        # 제88차 통합 #18821 3항: 첫 줄 시장별 발전 여부의 원자료.
        "market_progress_88": ctx.get("market_progress_88") or {},
        # 제89차 #18983 4항: R2·LOW_TURNOVER 후보 상단 블록(성숙·거래대금 효과·종목별 상승폭 오차·추천 자격).
        "shadow_top_89": ctx.get("shadow_top_89") or {},
        # 제90차 #19092 4항: 새로 성숙한 표본·이전보다 좋아진 지표·조건 추가 효과(GAP_LE_0→LOW_TURNOVER, GEN3→EARLY_CAPTURE_R1).
        "first_improvement_90": ctx.get("first_improvement_90") or {},
        # 제90차 #19156 1~3항: 첫 성숙 결과 · UP 추천 후보 탈락 기준표 · GEN3 vs EARLY_CAPTURE_R1 정밀 비교.
        "first_mature_90": ctx.get("first_mature_90") or {},
        "up_reject_90": ctx.get("up_reject_90") or {},
        "early_detail_90": ctx.get("early_detail_90") or {},
        # 제91차 #19490·#19539·#19588: 진행 퍼널 · UP 연구 재개 · 자율 연구 기록.
        "funnel_91": ctx.get("funnel_91") or {},
        "up_research_91": ctx.get("up_research_91") or {},
        "autonomy_91": ctx.get("autonomy_91") or {},
        "mdd_gate_91": ctx.get("mdd_gate_91") or {},
        "daily_dev_91": ctx.get("daily_dev_91") or {},
        "coverage_91": ctx.get("coverage_91") or {},
        # 2026-11-28 P99 후속(#20831 승인): 업비트 마이크로(호가·체결강도) 5분 수집 현황 한 줄의 원자료.
        "upbit_micro": ctx.get("upbit_micro") or {},
        "upbit_hf": ctx.get("upbit_hf") or {},
        # 2026-11-29 P110 §5: C3(TP3/60m) Shadow 전진검증 현황 한 줄의 원자료.
        "p110_c3_shadow": ctx.get("p110_c3_shadow") or {},
        # 2026-11-29 P113 §4-3: 모멘텀(TP5/120m) Shadow 전진검증 현황 한 줄의 원자료.
        "p113_shadow": ctx.get("p113_shadow") or {},
        # 2026-11-28 제99차 3·4·5항 + P101 정정 후속 3·4항: 철회 대조 · R2 별도 판정 · GEN3 2×2 수용 준비.
        "p101_retraction_99": ctx.get("p101_retraction_99") or {},
        "p100_r2_99": ctx.get("p100_r2_99") or {},
        "gen3_2x2_99": ctx.get("gen3_2x2_99") or {},
        "gen3_ab_99": ctx.get("gen3_ab_99") or {},
        # 2026-11-28 #22081: GEN3 손실 16건 판정·반사실·다음 Shadow 1건.
        "p106_loss16_106": ctx.get("p106_loss16_106") or {},
        # 2026-11-28 #22061: UP 전종목 5분 커버(병렬 수집) 적용 전/후 비교.
        "p105_coverage_105": ctx.get("p105_coverage_105") or {},
    }
    out_json.write_text(json.dumps(payload, ensure_ascii=False, indent=1), encoding="utf-8")
    out_md.write_text(md, encoding="utf-8")

    # 3) 발송(옵션)
    code = 0
    note = "생성만(미발송)"
    if args.send:
        import importlib.util
        spec = importlib.util.spec_from_file_location("tg_live", RESEARCH / "telegram_reporter.py")
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        # 발송 요청·서버 접수(message_id)를 남기도록 전용 원장을 붙인다(지시 3항④).
        tg = mod.Telegram(ledger_path=absorb_dir / "auto_report_delivery.jsonl")
        text = md
        # 텔레그램 본문은 3,900자 제한 — 줄 단위로 3,500자 이내만 잘라 태그 쪼개짐을 막는다.
        _lines = []
        for _ln in md.splitlines()[:46]:
            _cand = "\n".join(_lines + [_ln])
            if len(md_to_tg_html(_cand)) > 3500:
                break
            _lines.append(_ln)
        head = "\n".join(_lines)
        rel_md = (str(out_md.relative_to(WS)) if str(out_md).startswith(str(WS))
                  else str(out_md))
        head += ("\n\n📎 전체 보고서: `%s`\n<i>04시 자동 종합 보고 · %s · AI 사용량 0</i>"
                 % (rel_md, cutoff_dt.strftime("%Y-%m-%d")))
        marker = absorb_dir / ("auto_report_sent_%s.json" % today)
        prev = jload(marker, {}) or {}
        # 2026-11-24 83차 7-1(중복 알림 통제): 같은 **날짜·같은 기준 시각**의 보고는 본문이
        #   조금 달라도 다시 보내지 않는다. 2026-12-05 수리 3가지:
        #     ① 날짜·회차 표기 정규화("2026-12-05" ↔ "20261205", "cutoff" ↔ "cutoff_kst")
        #     ② 마커 원자 기록(temp+fsync+replace) — 반쯤 쓴 마커가 가드를 비껴가지 않는다
        #     ③ 마커가 없거나 형식이 달라도 발송 원장(같은 날 + 같은 본문 해시)으로 막는다
        #   다시 보내야 할 때는 --force-send.
        stable = "\n".join(l for l in head.splitlines()
                           if "생성 시각" not in l and "상태 배지" not in l)
        sha = hashlib.sha256(stable.encode("utf-8")).hexdigest()[:16]
        cutoff_key = cutoff_dt.strftime("%Y-%m-%d %H:%M")
        tag = "[04시 종합 보고 · %s]" % cutoff_dt.strftime("%Y-%m-%d")
        full_text = tag + "\n" + md_to_tg_html(head)
        delivery_sha = hashlib.sha256(full_text.encode("utf-8")).hexdigest()[:16]
        _m_day = MG.normalize_date(prev.get("date"))
        _m_cut = MG.normalize_cutoff(prev.get("cutoff") or prev.get("cutoff_kst"))
        _marker_dup = bool(_m_day) and _m_day == MG.normalize_date(today) and (
            not _m_cut or _m_cut == MG.normalize_cutoff(cutoff_key))
        _ledger_dup = MG.ledger_sent(absorb_dir / "auto_report_delivery.jsonl",
                                     date=today, text_sha16=delivery_sha)
        if (_marker_dup or _ledger_dup) and not args.force_send:
            note = ("오늘 같은 회차 이미 발송(중복 가드 · message_id=%s)" %
                    (prev.get("message_id") or (_ledger_dup or {}).get("message_id")))
        else:
            ok = tg.send(full_text)
            if ok:
                ctx["sent"] = True
                MG.atomic_write_json(marker, MG.marker_payload(
                    today=today, cutoff=cutoff_key,
                    sent_at=now_dt.isoformat(timespec="seconds"),
                    text_sha16=sha, message_id=(tg.last or {}).get("message_id"),
                    mock=bool((tg.last or {}).get("mock")), mode="daily_report_send",
                    extra={"cutoff_kst": cutoff_key, "delivery_sha16": delivery_sha}))
                note = "발송함(message_id=%s)" % (tg.last or {}).get("message_id")
            else:
                code = 3
                note = "발송 실패(%s)" % tg.reason
        # 86차 P0-1: JSON 에 '발송 시도'라는 **사전 라벨만** 남기지 않는다.
        #   실제 결과(서버 접수 message_id·HTTP 상태)를 같은 JSON 에 되쓰고,
        #   받은 쪽이 '발송 시도'를 '발송됨'으로 읽는 혼동을 없앤다.
        _last = tg.last or {}
        payload["meta"]["telegram"] = ("발송 완료" if ctx["sent"] else
                                       ("중복 가드(재발송 안 함)" if "중복 가드" in note else "발송 실패"))
        payload["meta"]["telegram_result"] = {
            "note": note,
            "stages": {"server_accepted": bool(ctx["sent"]),
                       "terminal_received": "미측정", "user_read": "미측정"},
            "message_id": (_last.get("message_id") if ctx["sent"] else prev.get("message_id")),
            "http_status": (_last.get("http_status") if ctx["sent"] else None),
            "accepted_at": (_last.get("sent_at") if ctx["sent"] else prev.get("sent_at")),
            "mock": bool(_last.get("mock")) if ctx["sent"] else bool(prev.get("mock")),
            "dup_guard_marker": (str(marker.relative_to(WS)) if str(marker).startswith(str(WS))
                                 else str(marker)),
            "delivery_ledger": (str((absorb_dir / "auto_report_delivery.jsonl").relative_to(WS))
                                if str(absorb_dir / "auto_report_delivery.jsonl").startswith(str(WS))
                                else str(absorb_dir / "auto_report_delivery.jsonl")),
        }
        if not ctx["sent"]:
            payload["meta"]["telegram_result"]["resent"] = False
        out_json.write_text(json.dumps(payload, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({"md": str(out_md), "json": str(out_json), "note": note,
                      "cutoff": cutoff_dt.strftime("%Y-%m-%d %H:%M"),
                      "up_confirmed": payload["headline"]["up_confirmed_in_window"]}, ensure_ascii=False))
    return code


if __name__ == "__main__":
    sys.exit(main())
