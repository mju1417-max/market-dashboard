#!/usr/bin/env python3
"""P101 정정 · R2 별도 판정 — GitHub 공개 경로 게시(요약) + 게시 상태 기록.

사용자 지시
  · P101 정정 후속 4항: "정정 전후 표본 수, 공통·제외·신규 신호 수, 비용 차감 손익과 95% CI를
    **04시 보고와 GitHub**에 남기십시오."
  · 제99차 4항: "GitHub에는 **기존 게시 경로**로 **스냅숏 시각·버전·집계 근거**를 남기고 …"

게시 원칙
  · 기존 경로만 쓴다: `collab_ledger.push` → 공개 저장소 `mju1417-max/market-dashboard` main.
  · **집계·상태·근거만** 올린다. 거래 ID·미발송 후보의 종목명·가격·원장 원본 행은 올리지 않는다
    (`github_audit_summary` 의 공개 적합성 규칙과 같은 경계).
  · 원본 산출물은 올리지 않고 **sha256(16) 으로 식별**만 한다(내부 정본 추적용).
  · 실패를 0으로 삼키지 않는다. 게시·검증이 실패하면 exit 2.

사용
  python3 research/publish_p101_r2_public.py            # 요약 빌드만(로컬 파일)
  python3 research/publish_p101_r2_public.py --push     # 빌드 + 게시 + 되읽어 검증
"""
from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
RESEARCH = WS / "research"
EVAL = RESEARCH / "evaluation_summaries"
SA = WS / "scheduled-actions"
KST = timezone(timedelta(hours=9))

AUDIT_JSON = EVAL / "gpt_99th_p101_audit_and_gen3_20261128.json"
RECON_JSON = EVAL / "p99_r2_cohort_recon_20261128.json"
R2_JSON = EVAL / "gpt_99th_r2_usds_and_micro_20261128.json"
SHADOW = SA / "🔬-p100-장세게이트-r2-shadow" / "state" / "p100_reg_gate_r2_shadow.json"

LOCAL_OUT = EVAL / "p101_r2_correction_summary_20261128.json"
REPO_PATH = "research/evaluation_summaries/p101_r2_correction_summary_20261128.json"
STATE_FILE = RESEARCH / ".p101_r2_publish_state.json"
SCHEMA_VERSION = "p101-r2-public-summary/1"

SOURCES = {
    "p101_audit": AUDIT_JSON,
    "p99_r2_cohort_recon": RECON_JSON,
    "r2_99th_report_backdata": R2_JSON,
    "p100_r2_shadow_state": SHADOW,
}


def _jload(p):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return {}


def _sha16(p):
    try:
        return hashlib.sha256(Path(p).read_bytes()).hexdigest()[:16], Path(p).stat().st_size
    except Exception:
        return None, None


def _r(x, nd=4):
    try:
        return round(float(x), nd)
    except Exception:
        return None


def build_summary() -> dict:
    audit = _jload(AUDIT_JSON)
    recon = _jload(RECON_JSON)
    shadow = _jload(SHADOW)
    rs = audit.get("retraction_summary") or {}
    inv = audit.get("causal_invariance_test") or {}

    src = {}
    for k, p in SOURCES.items():
        h, b = _sha16(p)
        src[k] = {"path": str(p.relative_to(WS)), "sha256_16": h, "bytes": b}

    markets = {}
    for mk, m in (rs.get("markets") or {}).items():
        b, a = m.get("before") or {}, m.get("after") or {}
        rm, cm, ad = m.get("removed") or {}, m.get("common") or {}, m.get("added") or {}
        markets[mk] = {
            "n_before": b.get("n"), "n_after": a.get("n"),
            "n_common": cm.get("n"),
            "n_removed": rm.get("n"),
            "n_removed_causal_fail": rm.get("n_fake"),
            "n_removed_cooldown_relocated": rm.get("n_condition_only"),
            "n_added": ad.get("n"),
            "oos_24h_before_pct": _r((b.get("h1440_oos") or {}).get("mean"), 4),
            "oos_24h_after_pct": _r((a.get("h1440_oos") or {}).get("mean"), 4),
            "oos_24h_after_ci95": [_r(x, 4) for x in ((a.get("h1440_oos") or {}).get("ci") or [])] or None,
            "oos_trail12_before_pct": _r((b.get("tr12_oos") or {}).get("mean"), 4),
            "oos_trail12_after_pct": _r((a.get("tr12_oos") or {}).get("mean"), 4),
            "common_h1440_before_pct": _r((cm.get("h1440_before") or {}).get("mean"), 4),
            "common_h1440_after_pct": _r((cm.get("h1440_after") or {}).get("mean"), 4),
            "removed_h1440_pct": _r((rm.get("h1440") or {}).get("mean"), 4),
        }

    bases = recon.get("bases") or {}
    sens = recon.get("usds_sensitivity") or {}
    obs = (bases.get("shadow_observation") or {}).get("stats") or {}
    calc = (bases.get("calc_signal_bar") or {}).get("stats") or {}
    live = [o for o in (shadow.get("obs") or [])
            if o.get("cohort") == "forward" and o.get("status") == "closed" and o.get("pnl_pct") is not None]
    blk = [o for o in live if o.get("regime_block_r2")]
    kp = [o for o in live if not o.get("regime_block_r2")]

    summary = {
        "schema": SCHEMA_VERSION,
        "snapshot_at_kst": datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
        "version": {
            "generator": "research/publish_p101_r2_public.py",
            "p101_audit_generated_kst": audit.get("generated_kst"),
            "r2_recon_built_at_kst": (recon.get("meta") or {}).get("built_at_kst"),
            "shadow_registered_at": shadow.get("registered_at"),
            "shadow_last_tick_at": shadow.get("last_tick_at"),
        },
        "p101_correction": {
            "status": "RETRACTED (원 수치 보존 · 철회 표시)",
            "cause": "research/.p101/p101_core2.py roll_max_end() 가 판단 시점에 최대 1,439분 뒤 고가를 참조(look-ahead)",
            "fix": "판단 시점까지 실제 수신된 봉만 쓰는 trailing 24h 로 신호부터 재생성",
            "markets": markets,
            "totals": rs.get("totals") or {},
            "causal_invariance_test": {
                "overall": inv.get("overall"),
                "buggy_control_detected": inv.get("buggy_control_detected"),
            },
            "scope_of_retraction": [
                {"target": t.get("report"), "verdict": t.get("verdict")}
                for t in (audit.get("contamination_trace") or [])
            ],
        },
        "r2_verdict": {
            "rule_unchanged": True,
            "tier": "전진검증 중 · 비거래 (승격 근거 없음)",
            "cohort_36": {
                "as_of": (recon.get("cohort") or {}).get("as_of"),
                "n": obs.get("n"),
                "shadow_observation": {
                    "blocked_n": obs.get("blocked_n"), "kept_n": obs.get("kept_n"),
                    "blocked_mean_pct": _r(obs.get("blocked_mean_pct")),
                    "kept_mean_pct": _r(obs.get("kept_mean_pct")),
                    "blocked_sum_pct": _r(obs.get("blocked_sum_pct"), 3),
                    "kept_sum_pct": _r(obs.get("kept_sum_pct"), 3),
                },
                "calc_signal_bar": {
                    "blocked_n": calc.get("blocked_n"), "kept_n": calc.get("kept_n"),
                    "blocked_mean_pct": _r(calc.get("blocked_mean_pct")),
                    "kept_mean_pct": _r(calc.get("kept_mean_pct")),
                    "blocked_sum_pct": _r(calc.get("blocked_sum_pct"), 3),
                    "kept_sum_pct": _r(calc.get("kept_sum_pct"), 3),
                },
                "id_diff": (recon.get("id_diff") or {}).get("summary"),
            },
            "largest_gain_trade_included": {
                "label": "모의 청산 +49.85% (지연 관측) — 본문 판정에 포함",
                "single_trade_excluded": (sens.get("exclude_01713_only") or {}).get("obs_basis"),
                "all_quote_currency_pair_excluded": (sens.get("exclude_all_krw_usds") or {}).get("obs_basis"),
            },
            "forward_live": {
                "at": shadow.get("last_tick_at"),
                "n_closed": len(live), "blocked_n": len(blk),
                "block_rate_pct": round(100 * len(blk) / len(live), 2) if live else None,
                "blocked_sum_pct": _r(sum(o["pnl_pct"] for o in blk), 3),
                "kept_sum_pct": _r(sum(o["pnl_pct"] for o in kp), 3),
                "promotion_minimum": {"closed": 200, "days": 5, "block_rate_max_pct": 35},
            },
            "not_computed": "슬롯 대체 진입을 반영한 개선치 — 대체 후보 큐가 원장에 없어 미산출(별도 재생 실험 필요)",
        },
        "aggregation_basis": [
            "표본 = 전진 원장 확정 청산(forward_trades_{gen3,zvol,gen2}.json + closed_archive.jsonl), 청산 시각 기준.",
            "P101 정정 전/후 = 같은 신호 정의·같은 청산 정의·같은 비용(왕복 0.1999%)에서 표본만 교체.",
            "95% CI = 일(day) 블록 부트스트랩(원 보고 정의) — 36건 코호트의 참고 구간은 웰치 근사로 병기.",
            "R2 = btc_ret_60m 게이트를 동결한 채 특징 기준 봉만 두 가지(판단시각 실제 수신봉 / 신호봉−60분)로 대조.",
            "USDS 포함 = 본문 판정, 제외 = 민감도(단일 거래·통화쌍 전체 두 가지).",
        ],
        "boundary": {
            "operational_changes": "0 — 동결 전략·예약·live_enabled·원장 무수정",
            "not_published": "거래 ID·미발송 후보 종목명/가격·원장 원본 행은 공개 경로에 올리지 않는다(내부 정본은 sha256 으로만 식별).",
            "sources": src,
        },
    }
    return _clean(summary)


def _clean(o):
    """NaN/Infinity 제거 — 공개 JSON 은 엄격 파서에서도 읽혀야 한다."""
    if isinstance(o, dict):
        return {k: _clean(v) for k, v in o.items()}
    if isinstance(o, list):
        return [_clean(v) for v in o]
    if isinstance(o, float) and (o != o or o in (float("inf"), float("-inf"))):
        return None
    return o


def _collab():
    spec = importlib.util.spec_from_file_location("cl", RESEARCH / "collab_ledger.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--push", action="store_true", help="공개 저장소에 게시하고 되읽어 검증한다")
    args = ap.parse_args(argv)
    summary = build_summary()
    txt = json.dumps(summary, ensure_ascii=False, indent=1) + "\n"
    LOCAL_OUT.write_text(txt, encoding="utf-8")
    out = {"local": str(LOCAL_OUT.relative_to(WS)), "bytes": len(txt.encode("utf-8")),
           "snapshot_at_kst": summary["snapshot_at_kst"], "pushed": False}
    if not args.push:
        print(json.dumps(out, ensure_ascii=False))
        return 0

    cl = _collab()
    res = cl.push(REPO_PATH, txt.encode("utf-8"),
                  "research: P101 correction + R2 verdict summary %s" % summary["snapshot_at_kst"][:16])
    out["push"] = res
    out["pushed"] = bool(res.get("pushed"))
    verified = None
    if res.get("pushed") or res.get("reason") == "unchanged":
        sha, body = cl.remote(REPO_PATH)
        verified = (body == txt.encode("utf-8"))
        out["verify"] = {"remote_sha": sha, "bytes_equal": bool(verified)}
    state = {
        "at_kst": datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
        "repo": cl.REPO, "repo_path": REPO_PATH,
        "commit": (res or {}).get("commit"),
        "pushed": bool((res or {}).get("pushed")),
        "reason": (res or {}).get("reason"),
        "bytes_equal": verified,
        "snapshot_at_kst": summary["snapshot_at_kst"],
        "local_sha256_16": hashlib.sha256(txt.encode("utf-8")).hexdigest()[:16],
    }
    STATE_FILE.write_text(json.dumps(state, ensure_ascii=False, indent=1), encoding="utf-8")
    out["state"] = str(STATE_FILE.relative_to(WS))
    print(json.dumps(out, ensure_ascii=False))
    if res.get("pushed") and verified is False:
        return 2
    if not res.get("pushed") and res.get("reason") not in ("unchanged",):
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
