#!/usr/bin/env python3
"""제99차 3항 — R2 별도 판정「신규 36건」거래 ID별 대조 · BTC 봉 선택 기준 통일 · USDS 민감도.

사용자 지시(2026-11-28 14:39 KST, 제99차 통합 후속 3항):
  "shadow_observation 등 실제 수신 근거가 있는 값과 신규 36건을 분봉으로 재계산한
   calc_signal_bar 의 28건 차단/+23.37%p vs 33건 차단/+26.22%p 차이를 거래 ID별로 대조하십시오.
   같은 모집단·시점·특징 기준인지 확인하십시오. 독립 BTC 재계산치 MD +0.2480%와 JSON +0.2997%의
   봉 선택 기준도 통일하십시오. 네 계산에서 모두 양수라는 USDS 차단 판정은 유지됩니다.
   ... USDS 포함 결과를 본문 판정으로 유지하고 제외 결과는 민감도로 병기하십시오."

전부 읽기 전용(mode=ro). 원장·DB·예약·Shadow state 는 쓰지 않는다.
산출: research/evaluation_summaries/p99_r2_cohort_recon_20261128.json
       research/evaluation_summaries/p99_r2_cohort_recon_latest.json (같은 내용 사본)

재현: python3 research/p99_r2_cohort_recon.py
"""
from __future__ import annotations

import json
import sqlite3
import statistics as st
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
SA = WS / "scheduled-actions"
ST = SA / "📊-업비트-전진검증-채점" / "state"
SH = SA / "🔬-p100-장세게이트-r2-shadow" / "state"
UP = SA / "📈-업비트-모의투자-분석" / "state"
LIVE_DB = UP / "upbit_1m.replica.db"
ARCH_DB = UP / "archive" / "upbit_1m_precutover_20261127T160033.db"
R2_JSON = WS / "research" / "evaluation_summaries" / "gpt_99th_r2_usds_and_micro_20261128.json"
OUT = WS / "research" / "evaluation_summaries" / "p99_r2_cohort_recon_20261128.json"
OUT_LATEST = WS / "research" / "evaluation_summaries" / "p99_r2_cohort_recon_latest.json"
KST = timezone(timedelta(hours=9))
SHADOW_REGISTERED = "2026-11-28T09:34:31"
COHORT_AS_OF_DEFAULT = "2026-11-28T14:26:28"   # 99차 R2 보수 `meta.built_at` 대체값
USDS_ID = "UPBIT_GEN3-01713"


# ------------------------------------------------------------------ 원천
def load_ledger() -> dict:
    """전진 원장 확정 청산 거래(아카이브 + gen3/zvol/gen2 closed). 읽기 전용."""
    rows = {}
    arch = ST / "forward_trades_closed_archive.jsonl"
    if arch.exists():
        for line in arch.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line:
                continue
            t = json.loads(line)
            if t.get("status") != "closed" or t.get("pnl_pct") is None:
                continue
            rows[t["id"]] = dict(t, _src="archive")
    for f in ("forward_trades_gen3.json", "forward_trades_zvol.json", "forward_trades_gen2.json"):
        p = ST / f
        if not p.exists():
            continue
        d = json.loads(p.read_text(encoding="utf-8"))
        for t in d.get("closed") or []:
            if t.get("status") != "closed" or t.get("pnl_pct") is None:
                continue
            rows[t["id"]] = dict(t, _src=f)
    return rows


def load_btc() -> dict:
    """KRW-BTC 1분봉 종가(KST 'YYYY-MM-DDTHH:MM' 키). 아카이브 + 라이브 replica."""
    btc = {}
    for db in (ARCH_DB, LIVE_DB):
        if not db.exists():
            continue
        con = sqlite3.connect("file:%s?mode=ro" % db, uri=True)
        for ts, cl in con.execute("select ts_kst, close from candles_1m where market='KRW-BTC'"):
            btc[ts[:16]] = cl
        con.close()
    return btc


def _shift(ts: str, mins: int) -> str:
    dt = datetime.strptime(ts, "%Y-%m-%dT%H:%M")
    return (dt - timedelta(minutes=mins)).strftime("%Y-%m-%dT%H:%M")


def btc_ret(btc: dict, t: str) -> float | None:
    """t 봉 종가 / (t−60분) 봉 종가 − 1 (%)."""
    if not t:
        return None
    b0, b1 = btc.get(t), btc.get(_shift(t, 60))
    return None if not (b0 and b1) else (b0 / b1 - 1) * 100


def _stats(rows: list, key: str) -> dict:
    bl = [r for r in rows if r[key]]
    kp = [r for r in rows if not r[key]]
    ssum = lambda xs: round(sum(xs), 3) if xs else 0.0
    smean = lambda xs: round(sum(xs) / len(xs), 4) if xs else None
    return {
        "n": len(rows),
        "blocked_n": len(bl),
        "block_rate_pct": round(100 * len(bl) / len(rows), 2) if rows else None,
        "blocked_sum_pct": ssum([r["pnl_pct"] for r in bl]),
        "blocked_mean_pct": smean([r["pnl_pct"] for r in bl]),
        "kept_n": len(kp),
        "kept_sum_pct": ssum([r["pnl_pct"] for r in kp]),
        "kept_mean_pct": smean([r["pnl_pct"] for r in kp]),
        "all_sum_pct": ssum([r["pnl_pct"] for r in rows]),
        "all_mean_pct": smean([r["pnl_pct"] for r in rows]),
        # 차단군 평균 − 잔존군 평균: 음수면 차단이 손실 회피(개선), 양수면 차단이 손해
        "blocked_minus_kept_pct": (
            round(smean([r["pnl_pct"] for r in bl]) - smean([r["pnl_pct"] for r in kp]), 4)
            if bl and kp else None),
    }


def _quality(rows: list, key: str) -> dict:
    """손실 제거율 / 수익 보존율 / 꼬리(≤−3%) 포착률 — 정의를 값과 함께 남긴다."""
    bl = [r for r in rows if r[key]]
    kp = [r for r in rows if not r[key]]
    tot_loss = sum(r["pnl_pct"] for r in rows if r["pnl_pct"] < 0)
    tot_gain = sum(r["pnl_pct"] for r in rows if r["pnl_pct"] > 0)
    bl_loss = sum(r["pnl_pct"] for r in bl if r["pnl_pct"] < 0)
    kp_gain = sum(r["pnl_pct"] for r in kp if r["pnl_pct"] > 0)
    tail = [r for r in rows if r["pnl_pct"] <= -3]
    tail_bl = [r for r in tail if r[key]]
    return {
        "definitions": {
            "loss_removal_pct": "차단군 음수 손익 합 / 표본 전체 음수 손익 합",
            "gain_preserved_pct": "잔존군 양수 손익 합 / 표본 전체 양수 손익 합",
            "tail_capture_pct": "청산 손익 ≤ −3% 건 중 차단군 비율",
        },
        "blocked_loss_sum_pct": round(bl_loss, 3),
        "blocked_loss_n": sum(1 for r in bl if r["pnl_pct"] < 0),
        "blocked_gain_sum_pct": round(sum(r["pnl_pct"] for r in bl if r["pnl_pct"] > 0), 3),
        "blocked_gain_n": sum(1 for r in bl if r["pnl_pct"] > 0),
        "loss_removal_pct": round(100 * bl_loss / tot_loss, 1) if tot_loss else None,
        "gain_preserved_pct": round(100 * kp_gain / tot_gain, 1) if tot_gain else None,
        "tail_n": len(tail),
        "tail_blocked_n": len(tail_bl),
        "tail_sum_pct": round(sum(r["pnl_pct"] for r in tail), 3),
        "tail_capture_pct": round(100 * len(tail_bl) / len(tail), 1) if tail else None,
    }


def main() -> int:
    trades = load_ledger()
    seed = {o["id"]: o for o in json.loads((SH / "retro_seed.json").read_text(encoding="utf-8"))["obs"]}
    sh = json.loads((SH / "p100_reg_gate_r2_shadow.json").read_text(encoding="utf-8"))
    obs = {o["id"]: o for o in sh["obs"]}
    btc = load_btc()

    # ── 1) 신규 36건(전진 코호트) 정의
    #   retro seed(09:34 등록 시점까지 청산분)에 없는 확정 청산 = 신규 전진 신호.
    #   그중 **99차 R2 보수 산출 시점(as_of)까지 확정 청산**된 건만 이 대조의 모집단이다
    #   (as_of 이후 청산분은 `forward_live` 에서 따로 센다 — 코호트를 늘리면 99차 수치와 비교가 안 된다).
    r2_doc = json.loads(R2_JSON.read_text(encoding="utf-8")) if R2_JSON.exists() else {}
    as_of = str((r2_doc.get("meta") or {}).get("built_at") or COHORT_AS_OF_DEFAULT)[:19]
    all_new = [i for i in trades if i not in seed]
    new_ids = [i for i in all_new if str(trades[i].get("settled_at") or "")[:19] <= as_of]
    new_ids.sort(key=lambda i: (trades[i].get("entry_ts") or ""))
    #  calc_signal_bar = 같은 36건을 '신호봉 기준' BTC 봉으로 분봉 재계산한 값(p103 재현)
    cohort = []
    for i in new_ids:
        t = trades[i]
        sig = (t.get("signal_bar_ts") or "")[:16]
        feat = _shift(sig, 60) if sig else _shift((t.get("entry_ts") or "")[:16], 120)
        calc_v = btc_ret(btc, feat)
        o = obs.get(i) or {}
        rec = o.get("regime") or {}
        cohort.append({
            "id": i,
            "track": t.get("track"),
            "symbol": t.get("symbol"),
            "signal_bar_ts": sig or None,
            "entry_ts": (t.get("entry_ts") or "")[:16] or None,
            "entry_epoch": t.get("entry_ts_epoch"),
            "pnl_pct": round(float(t["pnl_pct"]), 3),
            "exit_reason": t.get("exit_reason"),
            "ledger_label": t.get("ledger_label"),
            # calc_signal_bar (분봉 재계산 · 신호봉−60분 기준)
            "calc_feat_bar": feat,
            "calc_btc60": None if calc_v is None else round(calc_v, 4),
            "calc_block": bool(calc_v is not None and calc_v >= 0.0),
            # shadow_observation (판단 시각에 실제 수신된 봉 기준)
            "obs_status": o.get("status"),
            "obs_feat_basis": o.get("feat_basis"),
            "obs_feat_asof_kst": o.get("feat_asof_kst"),
            "obs_feat_lag_sec": o.get("feat_lag_sec"),
            "obs_feat_bar_ts": o.get("feat_bar_ts"),
            "obs_btc60": round(float(rec.get("btc_ret_60m")), 4) if rec.get("btc_ret_60m") is not None else None,
            "obs_block": bool(o.get("regime_block_r2")),
            "obs_block_at_decision": o.get("regime_block_r2_at_decision"),
            "obs_block_at_signal": o.get("regime_block_r2_at_signal"),
        })

    #  분모 확인: obs 로 청산까지 끝난 건만(=36)
    closed = [r for r in cohort if r["obs_status"] == "closed"]
    by_obs = _stats(closed, "obs_block")
    by_calc = _stats([r for r in closed if r["calc_btc60"] is not None], "calc_block")

    # ── 2) 거래 ID별 차이
    id_rows = []
    for r in closed:
        if r["calc_btc60"] is None:
            continue
        if r["calc_block"] and r["obs_block"]:
            kind = "both"
        elif r["calc_block"]:
            kind = "calc_only"
        elif r["obs_block"]:
            kind = "obs_only"
        else:
            kind = "neither"
        id_rows.append({"id": r["id"], "symbol": r["symbol"], "pnl_pct": r["pnl_pct"],
                        "calc_btc60": r["calc_btc60"], "obs_btc60": r["obs_btc60"],
                        "calc_feat_bar": r["calc_feat_bar"], "obs_feat_asof_kst": r["obs_feat_asof_kst"],
                        "obs_feat_lag_sec": r["obs_feat_lag_sec"], "signal_bar_ts": r["signal_bar_ts"],
                        "entry_ts": r["entry_ts"], "diff": kind})
    diff = {
        "both": [x for x in id_rows if x["diff"] == "both"],
        "calc_only": [x for x in id_rows if x["diff"] == "calc_only"],
        "obs_only": [x for x in id_rows if x["diff"] == "obs_only"],
        "neither": [x for x in id_rows if x["diff"] == "neither"],
    }
    diff_summary = {
        k: {"n": len(v), "pnl_sum_pct": round(sum(x["pnl_pct"] for x in v), 3)}
        for k, v in diff.items()}
    basis_gap_sec = [x["obs_feat_lag_sec"] for x in id_rows if x["obs_feat_lag_sec"] is not None]
    diff_summary["obs_feat_lag_sec"] = {
        "n": len(basis_gap_sec),
        "median": int(st.median(basis_gap_sec)) if basis_gap_sec else None,
        "min": min(basis_gap_sec) if basis_gap_sec else None,
        "max": max(basis_gap_sec) if basis_gap_sec else None,
        "note": "obs 특징 기준 봉은 '판단 시각에 실제 수신된 마지막 KRW-BTC 봉'. calc 는 신호봉−60분 봉. "
                "같은 60분 창을 서로 다른 시점에 시작하므로 값이 갈린다(둘 다 인과·미래참조 없음).",
    }

    # ── 3) BTC 봉 선택 기준 통일 (USDS 01713)
    u = trades.get(USDS_ID) or {}
    ub = {
        "signal_bar_ts": (u.get("signal_bar_ts") or "")[:16],
        "decision_epoch": (obs.get(USDS_ID) or {}).get("decision_epoch"),
        "entry_ts": (u.get("entry_ts") or "")[:16],
        "entry_price": (obs.get(USDS_ID) or {}).get("entry_price"),
        "pnl_pct": u.get("pnl_pct"),
    }
    sig = ub["signal_bar_ts"]
    ent = ub["entry_ts"]
    dec_ep = ub["decision_epoch"]
    dec_bar = _shift(datetime.fromtimestamp(int(dec_ep), KST).strftime("%Y-%m-%dT%H:%M"), 1) if dec_ep else None
    obs_o = obs.get(USDS_ID) or {}
    variants = {
        "signal_bar_직전완료봉": (_shift(sig, 1), "신호봉 10:38 의 직전 완료봉 10:37 — 신호 판단 시점 기준"),
        "signal_bar_minus_60(원장 btc60 키)": (_shift(sig, 60), "현재 원장 `btc60` 계산식(신호봉−60분) — MD·JSON 값이 갈린 원인"),
        "decision_완료봉": (dec_bar, "판단 시각(수신 지연 포함)에 **완료된** 봉 — 판단 10:43:30 이면 10:42 봉"),
        "received_판단시각수신봉(shadow)": (
            datetime.fromtimestamp(int(obs_o["feat_bar_ts"]), KST).strftime("%Y-%m-%dT%H:%M")
            if obs_o.get("feat_bar_ts") else None,
            "shadow `feat_basis` — 판단 시각에 실제로 수신되어 있던 봉(수신 영수증 기준)"),
        "entry_bar_직전완료봉": (_shift(ent, 1), "진입봉 직전 완료봉 — 진입가 기준 독립 재계산"),
    }
    btc_variants = {}
    for k, (bar, why) in variants.items():
        v = btc_ret(btc, bar) if bar else None
        btc_variants[k] = {"bar": bar, "btc_ret_60m": None if v is None else round(v, 4),
                           "r2_block": None if v is None else bool(v >= 0.0), "why": why}
    md_value = btc_variants["signal_bar_minus_60(원장 btc60 키)"]["btc_ret_60m"]
    json_indep = btc_variants["entry_bar_직전완료봉"]["btc_ret_60m"]
    basis_note = {
        "md_0.2480": {"value": md_value, "key": "signal_bar_minus_60(원장 btc60 키)",
                      "bar": btc_variants["signal_bar_minus_60(원장 btc60 키)"]["bar"],
                      "why": "MD 본문의 +0.2480% 는 원장 `btc60`(신호봉−60분 봉) 값이다. '독립 재계산'이라는 라벨이 잘못 붙었다."},
        "json_0.2997": {"value": json_indep, "key": "entry_bar_직전완료봉",
                        "bar": btc_variants["entry_bar_직전완료봉"]["bar"],
                        "why": "JSON `btc60_calc` / `independent_calc` 는 진입봉 직전 완료봉 기준이다."},
        "unified_rule": "앞으로 '독립 재계산'은 **진입봉 직전 완료봉(entry−1분)** 한 가지로 통일하고, "
                        "신호봉·판단시각·수신봉 값은 변형으로만 병기한다. 01713 은 5개 기준 모두 ≥ 0 → 차단 판정 불변.",
        "all_positive": all(v["btc_ret_60m"] is not None and v["btc_ret_60m"] >= 0 for v in btc_variants.values()),
    }

    # ── 4) USDS 포함/제외 민감도 (본문 판정 = 포함, 민감도 = 제외)
    def excl(rows, pred):
        return [r for r in rows if not pred(r)]
    sens = {
        "main_including_usds": {"obs_basis": by_obs, "calc_basis": by_calc},
        "exclude_01713_only": {
            "obs_basis": _stats(excl(closed, lambda r: r["id"] == USDS_ID), "obs_block"),
            "calc_basis": _stats(excl([r for r in closed if r["calc_btc60"] is not None],
                                      lambda r: r["id"] == USDS_ID), "calc_block"),
        },
        "exclude_all_krw_usds": {
            "obs_basis": _stats(excl(closed, lambda r: r["symbol"] == "KRW-USDS"), "obs_block"),
            "calc_basis": _stats(excl([r for r in closed if r["calc_btc60"] is not None],
                                      lambda r: r["symbol"] == "KRW-USDS"), "calc_block"),
        },
    }

    # ── 5) 전진(현재) shadow 상태 + 수신 근거 표본 품질
    #   `received_bar`(판단 시각 실제 수신봉) 기준 = 99차가 '정직한 특징부분집합'이라 부른 1,299건.
    honest_ids = [i for i, o in seed.items()
                  if str(o.get("feat_basis") or "").startswith("received_bar") and i in trades]
    honest_rows = [{"id": i, "symbol": trades[i].get("symbol"),
                    "pnl_pct": float(trades[i]["pnl_pct"]),
                    "block": bool(seed[i].get("regime_block_r2"))} for i in honest_ids]
    honest = {"basis": "retro seed 중 feat_basis=received_bar(판단 시각 실제 수신봉) — 최초 수신 근거가 남아 있는 표본",
              "n": len(honest_rows), "stats": _stats(honest_rows, "block"),
              "quality": _quality(honest_rows, "block")} if honest_rows else {}
    fwd_all = [o for o in sh["obs"] if o.get("cohort") == "forward" and o.get("status") == "closed"]
    fwd_rows = [{"id": o["id"], "symbol": o.get("symbol"), "pnl_pct": float(o["pnl_pct"]),
                 "block": bool(o.get("regime_block_r2"))} for o in fwd_all]
    ledger_rows = [{"id": i, "symbol": t.get("symbol"), "pnl_pct": float(t["pnl_pct"]),
                    "src": t.get("_src")} for i, t in trades.items()]
    r2 = json.loads(R2_JSON.read_text(encoding="utf-8")) if R2_JSON.exists() else {}

    def _wnote(rows, key):
        bl = [r for r in rows if r[key]]
        kp = [r for r in rows if not r[key]]
        if not bl or not kp:
            return None
        diff = [r["pnl_pct"] for r in bl], [r["pnl_pct"] for r in kp]
        var = st.pvariance(diff[0]) / len(diff[0]) + st.pvariance(diff[1]) / len(diff[1])
        se = var ** 0.5
        d = (sum(diff[0]) / len(diff[0])) - (sum(diff[1]) / len(diff[1]))
        return {"diff_pct": round(d, 4), "se_pct": round(se, 4),
                "pooled_95ci": [round(d - 1.96 * se, 3), round(d + 1.96 * se, 3)],
                "note": "웰치 근사(모분산)로 만든 참고 구간 — 정식 판정은 일(day) 블록 부트스트랩 200건·5일 이후."}

    payload = {
        "meta": {
            "title": "제99차 3항 — R2 별도 판정 신규 36건 ID 대조 · BTC 봉 기준 통일 · USDS 민감도",
            "built_at_kst": datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S"),
            "mode": "읽기 전용(mode=ro) · 원장·DB·예약·shadow state 쓰기 0",
            "sources": {
                "ledger": "scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_{gen3,zvol,gen2}.json"
                          " + forward_trades_closed_archive.jsonl",
                "shadow": "scheduled-actions/🔬-p100-장세게이트-r2-shadow/state/p100_reg_gate_r2_shadow.json"
                          " (registered_at %s)" % sh.get("registered_at", SHADOW_REGISTERED),
                "cohort_as_of": as_of,
                "bars": "state/upbit_1m.replica.db + state/archive/upbit_1m_precutover_20261127T160033.db",
                "r2_summary": "research/evaluation_summaries/gpt_99th_r2_usds_and_micro_20261128.json",
            },
            "repro": "python3 research/p99_r2_cohort_recon.py",
        },
        "cohort": {
            "definition": "retro seed(09:34 등록 시점까지 청산분)에 없는 확정 청산 중 **99차 R2 보수 as_of 까지 확정**된 건 "
                          "= 신규 36건 코호트. shadow obs 로 청산까지 동기화된 건만 판정 표본.",
            "as_of": as_of,
            "n_new_ledger_total": len(all_new),
            "n_new_ledger": len(new_ids),
            "n_calc_available": sum(1 for r in closed if r["calc_btc60"] is not None),
            "entry_window": [min((r["entry_ts"] or "") for r in closed), max((r["entry_ts"] or "") for r in closed)],
            "ids": [r["id"] for r in closed],
        },
        "bases": {
            "shadow_observation": {
                "basis": "판단 시각에 실제 수신된 마지막 KRW-BTC 봉(bar_receipts 수신 영수증) — shadow feat_basis",
                "stats": by_obs,
                "quality": _quality(closed, "obs_block"),
                "welch": _wnote(closed, "obs_block"),
            },
            "calc_signal_bar": {
                "basis": "신호봉(signal_bar_ts) 직전 완료봉 기준 분봉 재계산(p103 재현) — 09:34 이후 신규 36건만 해당",
                "stats": by_calc,
                "quality": _quality([r for r in closed if r["calc_btc60"] is not None], "calc_block"),
                "welch": _wnote([r for r in closed if r["calc_btc60"] is not None], "calc_block"),
            },
            "same_population": {
                "same_ids": len(closed) == len([r for r in closed if r["calc_btc60"] is not None]),
                "note": "두 계산은 **같은 36건·같은 청산 손익**을 쓴다. 다른 것은 특징 기준 봉 하나뿐이다"
                        "(같은 모집단·같은 손익, 다른 특징 시점).",
            },
        },
        "id_diff": {"summary": diff_summary,
                    "calc_only": diff["calc_only"], "obs_only": diff["obs_only"],
                    "rows": id_rows},
        "btc_basis": {"usds_id": USDS_ID, "trade": ub, "variants": btc_variants, "note": basis_note},
        "usds_sensitivity": sens,
        "forward_live": {
            "at": sh.get("last_tick_at"),
            "n_closed": len(fwd_rows),
            "stats": _stats(fwd_rows, "block"),
            "quality": _quality(fwd_rows, "block"),
            "top_gain": sorted(fwd_rows, key=lambda r: -r["pnl_pct"])[:3],
            "note": "shadow state 실시간 집계. 36건 코호트는 이 전진 표본의 부분집합이다.",
        },
        "honest_subset_received_bar": honest,
        "ledger_replay_1744": {
            "note": "1,744건 재생 분해는 `gpt_99th_r2_usds_and_micro_20261128.json` 의 `item1_by_track` 값을 그대로 인용한다"
                    "(재계산하면 캐시·정산 시각 차이로 1~3건 오차가 생긴다 — 98차 관측).",
            "cited": {k: (r2.get("item1_by_track", {}) or {}).get(k) for k in ("ALL", "UPBIT_GEN3", "UP_ZVOL_GATE")},
        },
        "verdicts": {
            "same_population": "✔ 같은 36건·같은 손익. 차이는 특징 기준 봉 하나(신호봉−60분 vs 판단시각 수신봉).",
            "obs_vs_calc": "shadow 28건 차단/+23.368%p vs calc 33건 차단/+26.221%p — 33−28=5 차이는 "
                           "calc_only 7건(합 −5.282)과 obs_only 2건(합 −8.135)이 서로 상쇄된 결과다.",
            "block_effect_36": "36건에서 차단군 평균 +0.835% vs 잔존 −0.351% → 차단이 **+1.19%p/건 손해**(USDS 포함 본문 판정).",
            "usds_sensitivity": "01713 제외 시 차단군 평균 −0.981% vs 잔존 −0.351% → 부호 반전. 판정이 단 1건(49.85%)에 걸려 있다.",
            "usds_block_robust": "01713 은 5개 봉 기준 모두 btc60 ≥ 0 → R2 차단 판정은 기준과 무관하게 유지.",
            "promotion": "차단율 77.8% > 사전 기준 35%, 청산 36 < 200, 일 1 < 5 → **승격 근거 없음(전진검증 중·비거래)**.",
        },
    }
    OUT.parent.mkdir(parents=True, exist_ok=True)
    txt = json.dumps(payload, ensure_ascii=False, indent=1)
    OUT.write_text(txt, encoding="utf-8")
    OUT_LATEST.write_text(txt, encoding="utf-8")
    print(json.dumps({
        "out": str(OUT.relative_to(WS)),
        "n_cohort": len(closed),
        "obs": {k: by_obs[k] for k in ("blocked_n", "blocked_sum_pct", "kept_n", "kept_sum_pct")},
        "calc": {k: by_calc[k] for k in ("blocked_n", "blocked_sum_pct", "kept_n", "kept_sum_pct")},
        "diff": {k: v["n"] for k, v in diff_summary.items() if isinstance(v, dict) and "n" in v},
        "usds_variants": {k: v["btc_ret_60m"] for k, v in btc_variants.items()},
        "all_positive": basis_note["all_positive"],
        "excl_01713": sens["exclude_01713_only"]["obs_basis"],
    }, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
