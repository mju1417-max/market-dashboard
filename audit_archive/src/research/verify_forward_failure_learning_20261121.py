#!/usr/bin/env python3
"""모의투자 실패학습·전진원장 통합분석 — 회귀 테스트 (2026-11-21, P0/P1 정합판)

확인하는 것
  V1~V15   기존 정합성: 원장 1:1(부분집합+드리프트 허용)·16필드·손익 재계산·미래정보 누출·
           경로 대체안·KR 용량·놓친 기회·실패 매핑·가설·원천 불변·트랙 stats·스키마
  V16~V19  P0-A: JSON·Markdown 단일 스냅숏 동일성(해시·cutoff·시각·코드) + 숫자 manifest 1:1
  V20~V22  P0-B/C/D/E: 가설 근거 경로 매핑, MFE·TP·수익 청산 분리, F11 6종 분류·인과 고지,
           prospective/initialization/recovery 분리
  V23~V27  P1-A~F: F14 사건·거래 태그, 비순환 대조·교집합, 특징 스냅숏·동점 규칙,
           시각 6종·포착 단계, 가설 보완, ML 데이터셋

사용: python3 research/verify_forward_failure_learning_20261121.py
출력: research/test_results/verify_forward_failure_learning_20261121.json (전부 PASS 여야 함)
"""

from __future__ import annotations

import datetime as dt
import hashlib
import importlib.util
import json
import sqlite3
import sys
from pathlib import Path

KST = dt.timezone(dt.timedelta(hours=9))
UTC = dt.timezone.utc
ROOT = Path(__file__).resolve().parent
WS = ROOT.parent
MAIN = ROOT / "forward_failure_learning_20261121.py"
DOC = ROOT / "evaluation_summaries" / "gpt_forward_failure_learning_20261121.json"
FEATS = ROOT / "evaluation_summaries" / "gpt_forward_failure_learning_20261121_feature_snapshots.json"
MD = ROOT / "reports" / "gpt_forward_failure_learning_report_20261121.md"
OUT = ROOT / "test_results" / "verify_forward_failure_learning_20261121.json"

SIXTEEN = ["signal_id", "strategy_version", "symbol", "signal_at", "decision_at", "entry_at",
           "entry_price", "exit_at", "exit_price", "exit_reason", "fees",
           "slippage_assumption", "net_pnl", "MFE", "MAE", "feature_snapshot_id"]
EXTRA_ROW = ["origin", "position_status", "evaluation_eligibility", "duplicate_exposure_group_id",
             "exit_observation_status", "last_observed_close", "last_observed_at",
             "execution_price_estimated", "feature_def_version"]

TRACK_SRC = {
    "UPBIT_GEN3": ("UP", ROOT.parent / "scheduled-actions" / "📊-업비트-전진검증-채점" / "state" / "forward_trades_gen3.json"),
    "UP_ZVOL_GATE": ("UP", ROOT.parent / "scheduled-actions" / "📊-업비트-전진검증-채점" / "state" / "forward_trades_zvol.json"),
    "UPBIT_GEN2": ("UP", ROOT.parent / "scheduled-actions" / "📊-업비트-전진검증-채점" / "state" / "forward_trades_gen2.json"),
    "UPBIT_S1": ("UP", ROOT.parent / "scheduled-actions" / "📊-업비트-전진검증-채점" / "state" / "archive" / "forward_trades_upbit_s1_archived_20261119.json"),
    "US_GEN16": ("US", ROOT.parent / "scheduled-actions" / "🇺🇸-미국주식-패턴-분석" / "state" / "forward_trades_gen16.json"),
    "US_WAVE_RANK": ("US", ROOT.parent / "scheduled-actions" / "🇺🇸-미국주식-패턴-분석" / "state" / "forward_trades_wave.json"),
    "US_S3": ("US", ROOT.parent / "scheduled-actions" / "🇺🇸-미국주식-패턴-분석" / "state" / "archive" / "forward_trades_us_s3_archived_20261119.json"),
    "KR_S3": ("KR", ROOT.parent / "scheduled-actions" / "🇰🇷-한국주식-패턴-분석" / "state" / "archive" / "forward_trades_kr_s3_archived_20261119.json"),
    "KR_S16": ("KR", ROOT.parent / "scheduled-actions" / "🇰🇷-한국주식-패턴-분석" / "state" / "forward_trades_kr_s16.json"),
    "KR_VCP": ("KR", ROOT.parent / "scheduled-actions" / "🇰🇷-한국주식-패턴-분석" / "state" / "forward_trades_kr_vcp.json"),
}
DB = {
    "UP": ROOT.parent / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db",
    "US": ROOT.parent / "scheduled-actions" / "🇺🇸-미국주식-패턴-분석" / "state" / "us_1m.db",
    "KR": ROOT.parent / "scheduled-actions" / "🇰🇷-한국주식-패턴-분석" / "state" / "kr_1m.db",
}
STATE = {
    "UP": ROOT.parent / "scheduled-actions" / "📊-업비트-전진검증-채점" / "state",
    "KR": ROOT.parent / "scheduled-actions" / "🇰🇷-한국주식-패턴-분석" / "state",
    "US": ROOT.parent / "scheduled-actions" / "🇺🇸-미국주식-패턴-분석" / "state",
}

fails = []
checks = []


def check(name, ok, detail=None):
    checks.append({"check": name, "ok": bool(ok), "detail": detail})
    if not ok:
        fails.append({"check": name, "detail": detail})
    print(("PASS " if ok else "FAIL ") + name + ("" if ok else "  -> " + str(detail)[:400]))


def load_main():
    spec = importlib.util.spec_from_file_location("ffl_main", MAIN)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def ep_of(text):
    if not text:
        return None
    s = str(text).replace(" ", "T")
    d = dt.datetime.fromisoformat(s)
    if d.tzinfo is None:
        d = d.replace(tzinfo=KST)
    return int(d.timestamp())


def file_sha1(path: Path) -> str | None:
    try:
        h = hashlib.sha1()
        with open(path, "rb") as fh:
            for chunk in iter(lambda: fh.read(1 << 20), b""):
                h.update(chunk)
        return h.hexdigest()
    except OSError:
        return None


def main() -> int:
    m = load_main()
    doc = json.loads(DOC.read_text(encoding="utf-8"))
    rows = doc["ledger_16"]["rows"]
    by_id = {r["signal_id"]: r for r in rows}
    md = MD.read_text(encoding="utf-8")
    closed = [r for r in rows if r["position_status"] == "closed"]

    # ── V1 원장 정합(부분집합 + 드리프트 허용: 분석 후 새 신호·청산이 붙을 수 있다)
    drift_total = 0
    for track, (market, path) in TRACK_SRC.items():
        d = json.loads(path.read_text(encoding="utf-8"))
        src = {}
        src_by_ts = {}
        for key in ("closed", "open", "pending", "expired", "initialization_replay", "recovery_backfill"):
            for rec in d.get(key) or []:
                if rec.get("id"):
                    src[rec["id"]] = rec
                ts = rec.get("signal_bar_ts") or rec.get("signal_date")
                if rec.get("symbol") and ts:
                    src_by_ts[(rec["symbol"], str(ts)[:16])] = rec
        sub = [r for r in rows if r["meta"]["track"] == track]
        missing = []
        for r in sub:
            base = r["signal_id"].split("#")[0]
            if "|" in base:      # 장부에 id 가 없어 합성한 행 — 종목·봉시각으로 대조
                if (r["symbol"], str(r["signal_at"])[:16]) not in src_by_ts:
                    missing.append(base)
            elif base not in src:
                missing.append(base)
        check("V1 원장 행이 원천 장부에 존재 (%s)" % track, not missing,
              {"rows": len(sub), "src_ids": len(src), "missing": missing[:5]})
        drift_total += max(0, len(src) - len(sub))
        # 같은 ID 의 손익이 바뀌지 않았는가(원장 재기록·덮어쓰기 감지)
        changed = []
        for r in sub:
            raw = src.get(r["signal_id"].split("#")[0]) or {}
            pnl = raw.get("pnl_pct")
            if pnl is not None and r["net_pnl"] is not None and abs(float(pnl) - float(r["net_pnl"])) > 0.05:
                changed.append((r["signal_id"], pnl, r["net_pnl"]))
        check("V1b 같은 signal_id 손익 불변 (%s)" % track, not changed, changed[:5])
    check("V1c signal_id 유일", len(by_id) == len(rows), {"rows": len(rows), "unique": len(by_id)})
    check("V1d 스냅숏 이후 추가된 원천 행(드리프트)은 허용 — 기록만", True,
          {"drift_rows_since_snapshot": drift_total})

    # ── V2 필드 완전성(16 + P0/P1 확장 필드)
    allowed_null = {"closed": set(),
                    "no_fill": {"entry_at", "entry_price", "exit_at", "exit_price", "net_pnl", "MFE", "MAE"},
                    "pending": {"entry_at", "entry_price", "exit_at", "exit_price", "net_pnl", "MFE", "MAE", "exit_reason"},
                    "expired": {"entry_at", "entry_price", "exit_at", "exit_price", "net_pnl", "MFE", "MAE", "exit_reason"},
                    "open": {"exit_at", "exit_price", "net_pnl", "exit_reason", "MFE", "MAE"}}
    bad = []
    for r in rows:
        st = r["position_status"]
        for k in SIXTEEN:
            if k not in r:
                bad.append((r["signal_id"], k, "missing"))
            elif r[k] is None and k not in allowed_null.get(st, set()):
                bad.append((r["signal_id"], k, "null"))
    check("V2 16개 필수 필드(구조적 null 만 허용)", not bad, bad[:6])
    badx = []
    for r in rows:
        for k in EXTRA_ROW:
            if k not in r:
                badx.append((r["signal_id"], k, "missing"))
        if r["origin"] not in ("prospective_forward", "archived_legacy",
                              "initialization_replay", "recovery_backfill"):
            badx.append((r["signal_id"], "origin", r["origin"]))
        if r["position_status"] not in ("closed", "open", "no_fill", "pending", "expired"):
            badx.append((r["signal_id"], "position_status", r["position_status"]))
        if r["position_status"] in ("closed", "open") and not r["exit_observation_status"]:
            badx.append((r["signal_id"], "exit_observation_status", None))
    check("V2b P0/P1 확장 필드(origin·status·eligibility·관측상태)", not badx, badx[:6])

    # ── V3 손익 재계산
    worst = []
    for r in rows:
        if r["position_status"] != "closed" or not r["entry_price"] or not r["exit_price"]:
            continue
        fee = (r["fees"] or {}).get("entry_pct") or 0.0
        fee_out = (r["fees"] or {}).get("exit_pct") or 0.0
        tax = (r["fees"] or {}).get("tax_exit_pct") or 0.0
        slip = (r["slippage_assumption"] or {}).get("per_side_pct")
        if slip is None:
            net = (r["exit_price"] / r["entry_price"] - 1) * 100 - 0.41
        else:
            ne = r["entry_price"] * (1 + fee / 100) * (1 + slip / 100)
            nx = r["exit_price"] * (1 - fee_out / 100) * (1 - slip / 100) * (1 - tax / 100)
            net = (nx / ne - 1) * 100
        diff = abs(net - r["net_pnl"])
        if diff > 0.15:
            worst.append((r["signal_id"], round(net, 3), r["net_pnl"], round(diff, 3)))
    check("V3 net_pnl = 진입·청산가·비용 재계산 (오차 0.15% 이내)", not worst, worst[:6])

    # ── V4 미래정보 누출: 절단 재계산 + 민감도
    picks = [r for r in rows if r["meta"]["feature_status"] == "ok"
             and r["position_status"] in ("closed", "no_fill")][:40]
    same = 0; sensitive = 0; tested = 0; dep = []
    key_feat_ok = 0
    for r in picks:
        market = r["meta"]["market"]
        cfg = m.MARKET_CFG[market]
        conn = m.ro_conn(cfg["db"])
        dec = r["meta"]["decision_epoch"]
        sym_col = cfg["sym_col"]
        q = ("select ts_utc,open,high,low,close,volume from candles_1m where %s=? and ts_utc>=? "
             "and ts_utc<=? order by ts_utc" % sym_col)
        if cfg["ts_text"]:
            ra = conn.execute(q, (r["symbol"], m._utc_text(dec - 21600), m._utc_text(dec))).fetchall()
            rb = conn.execute(q, (r["symbol"], m._utc_text(dec - 21600), m._utc_text(dec - 60))).fetchall()
            conv = lambda x: m._text_epoch(x[0])
        else:
            ra = conn.execute(q, (r["symbol"], dec - 21600, dec)).fetchall()
            rb = conn.execute(q, (r["symbol"], dec - 21600, dec - 60)).fetchall()
            conv = lambda x: int(x[0])
        conn.close()

        def to_bars(rs):
            return {"ts": [conv(x) for x in rs], "o": [float(x[1]) for x in rs],
                    "h": [float(x[2]) for x in rs], "l": [float(x[3]) for x in rs],
                    "c": [float(x[4]) for x in rs], "v": [float(x[5]) for x in rs],
                    "tv": [float(x[4]) * float(x[5]) for x in rs]}

        fa = m.compute_features(to_bars(ra), dec, market)
        fb = m.compute_features(to_bars(rb), dec, market)
        fc = m.compute_features(to_bars(ra), dec + 3600, market)
        if not fa or not fb:
            continue
        tested += 1
        keys = [k for k in fa if isinstance(fa[k], (int, float)) and k != "last_bar_ts"]
        if all(abs((fa[k] or 0) - (fb[k] or 0)) < 1e-9 for k in keys):
            same += 1
        else:
            dep.append((r["signal_id"], "dec vs dec-60"))
        if fa.get("tv_share_day") is not None and fb.get("tv_share_day") is not None \
                and fa.get("intraday_pos") is not None and fb.get("intraday_pos") is not None:
            if abs(fa["tv_share_day"] - fb["tv_share_day"]) < 1e-9 \
                    and abs(fa["intraday_pos"] - fb["intraday_pos"]) < 1e-9:
                key_feat_ok += 1
        if fc:
            if sum(1 for k in keys if abs((fa[k] or 0) - (fc[k] or 0)) > 1e-9) > 0:
                sensitive += 1
    check("V4a 특징량은 decision 이전 봉만 사용(절단 재계산 일치)",
          tested > 0 and same == tested, {"tested": tested, "same": same, "diffs": dep[:5]})
    check("V4b 민감도(이후 봉을 넣으면 값이 달라짐)", tested > 0 and sensitive / tested >= 0.8,
          {"tested": tested, "changed": sensitive})
    check("V4c tv_share_day·intraday_pos 누적 경계(decision까지) 재계산 일치",
          tested > 0 and key_feat_ok == tested, {"tested": tested, "matched": key_feat_ok})

    # ── V5 진입 인과성
    viol = [r["signal_id"] for r in rows
            if r["meta"].get("entry_epoch") and r["meta"].get("decision_epoch")
            and r["meta"]["entry_epoch"] < r["meta"]["decision_epoch"]
            and r["meta"]["bucket"] == "prospective_forward"]
    check("V5 진입 시각 >= 의사결정 시각 (전진 버킷)", not viol, viol[:5])
    retro = [r["signal_id"] for r in rows
             if r["meta"].get("entry_epoch") and r["meta"].get("decision_epoch")
             and r["meta"]["entry_epoch"] < r["meta"]["decision_epoch"]
             and r["meta"]["bucket"] not in ("initialization_replay", "recovery_backfill")]
    check("V5b 소급 체결은 반드시 초기화·복구 버킷", not retro, retro[:5])

    # ── V6 MFE/MAE 불변식
    inv = []
    for r in closed:
        if r["MFE"] is None or r["net_pnl"] is None:
            continue
        cost = float((r["fees"] or {}).get("roundtrip_pct") or 0.2)
        if r["MFE"] < r["net_pnl"] - cost - 0.2 or r["MAE"] > r["net_pnl"] + cost + 0.2:
            inv.append((r["signal_id"], r["MFE"], r["net_pnl"], r["MAE"]))
    check("V6 MFE >= 순손익 >= MAE (비용 여유 포함)", not inv, inv[:6])

    # ── V7 효과크기·버킷
    feats = doc["features"]["all"]
    top = doc["features"]["top10"]
    ordered = sorted(feats, key=lambda f: -f["effect"])[:10]
    check("V7a 상위 10개 = 효과크기 순 상위", [f["feature"] for f in ordered] == [f["feature"] for f in top],
          {"expected": [f["feature"] for f in ordered]})
    check("V7b AUC 범위와 CI 포함",
          all(0 <= f["auc_track_normalized"] <= 1 and f["auc_ci95"]
              and f["auc_ci95"][0] <= f["auc_track_normalized"] <= f["auc_ci95"][1] for f in top),
          [f["feature"] for f in top if not f["auc_ci95"]])
    be = doc["features"]["bucket_ev"]
    check("V7c 버킷 집계 일관성", be["positive_buckets"] <= be["n_buckets"], be.get("n_buckets"))
    rt = next((f for f in feats if f["feature"] == "ret_15m"), None)
    ok_tie = bool(rt) and rt["bucket_rule"]["n_hi"] > rt["bucket_rule"]["target_n"] \
        and rt["bucket_rule"]["tie_count_at_q70"] > 0 \
        and abs(100 * rt["bucket_rule"]["n_hi"] / rt["bucket_rule"]["n_pool"]
                - (be.get("ret15m_top30_share_pct") or -1)) < 0.06
    check("V7d ret_15m 동점으로 목표(30%) 초과 — 원인·규칙이 기록됨", ok_tie,
          {"bucket_rule": (rt or {}).get("bucket_rule"), "reported_pct": be.get("ret15m_top30_share_pct")})
    check("V7e 플러스 버킷 날짜 집중도 제시",
          all(b.get("concentration") is not None for b in (doc["features"]["positive_buckets"] or []))
          and len(doc["features"]["positive_buckets"] or []) > 0,
          len(doc["features"]["positive_buckets"] or []))

    # ── V8 경로 대체안 정합
    rules = doc["paths"]["rules"]
    n_closed = len(closed)
    check("V8a 대체안 표본 = 청산 건수(±2)",
          all(abs(v["n"] - n_closed) <= 2 for v in rules.values()),
          {k: v["n"] for k, v in rules.items()})
    check("V8b 합계 = 평균×n", all(abs(v["sum_pnl"] - v["avg_pnl"] * v["n"]) < 0.5 for v in rules.values()),
          {k: (v["sum_pnl"], v["avg_pnl"] * v["n"]) for k, v in rules.items()})
    rep = doc["paths"]["replication_full_window"]
    check("V8c 실제 규칙 재생 오차 < 0.10% (보유시간 채운 표본)", rep["mean_abs_diff_pct"] < 0.10, rep)
    pe = doc["paths"]["paired_exit_timing"]
    diff_ok = (pe["n"] == 0
               or abs((pe["mean_hold_to_expiry_net"] - pe["mean_actual_exit_net"])
                      - pe["mean_diff_hold_minus_actual"]) < 0.02)
    check("V8d 대응 비교 내부 정합 + 인과 고지", diff_ok and bool(pe.get("caveat"))
          and pe["n"] <= doc["f11_exit_observation"]["shortfall_total"],
          {"n": pe["n"], "diff": pe.get("mean_diff_hold_minus_actual")})

    # ── V9 KR 용량
    kc = doc["kr_capacity"]
    b = kc["buckets"]
    check("V9a KR_S16 신호 버킷 합 = 전체",
          (b.get("entered", 0) + b.get("skipped_slots", 0) + b.get("skipped_duplicate", 0)
           + b.get("recovery_backfill", 0) + b.get("pending", 0)) == kc["signals_total"],
          {"buckets": b, "signals_total": kc["signals_total"]})
    check("V9b 측정 건수 = skipped+dup+entered+backfill",
          kc["measured"] == b.get("skipped_slots", 0) + b.get("skipped_duplicate", 0)
          + b.get("entered", 0) + b.get("recovery_backfill", 0), kc["measured"])

    # ── V10 놓친 기회 + P1-D 시각·단계
    for mk, v in doc["missed_opportunity"]["per_market"].items():
        tier_sum = sum((v.get("capture_tiers") or {}).values())
        ok = (v["captured"] <= v["events"] and v["events_in_universe"] <= v["events"]
              and v["captured_in_universe"] <= v["events_in_universe"]
              and all(not e["captured"] for e in v["top_missed"]))
        check("V10a 놓친 기회 정합 (%s)" % mk, ok,
              {"events": v["events"], "captured": v["captured"]})
        check("V10b 포착 단계 합 = 포착 건수 (%s)" % mk, tier_sum == v["captured"],
              {"tiers": v.get("capture_tiers"), "captured": v["captured"]})
        pre = (v.get("capture_tiers") or {}).get("사전(급등 시작 전)", 0)
        exp_rate = round(100 * pre / v["events"], 2) if v["events"] else None
        check("V10c 사전 포착률 = 사전 단계/사건 (%s)" % mk,
              (exp_rate is None and v.get("pre_onset_rate_pct") is None)
              or abs((v.get("pre_onset_rate_pct") or 0) - (exp_rate or 0)) < 0.02,
              {"reported": v.get("pre_onset_rate_pct"), "expected": exp_rate})
        tdef = v.get("time_field_definition") or {}
        check("V10d 시각 6종 정의 존재 (%s)" % mk,
              all(k in tdef for k in ("event_anchor_at", "surge_onset_at", "threshold_crossed_at",
                                      "signal_at", "decision_at", "first_received_at")),
              list(tdef))
        ev = v.get("sample_events") or []
        bad = [e for e in ev
               if e.get("onset_epoch") and e.get("cross_epoch") and e["cross_epoch"] < e["onset_epoch"]]
        check("V10e 급등 시작 <= 임계 돌파 (%s)" % mk, not bad, bad[:3])
        bad2 = [e for e in (v.get("captured_tier_detail") or [])
                if e["tier"] == "사전(급등 시작 전)" and e.get("surge_onset_at")
                and e.get("signal_at") and e["signal_at"] >= e["surge_onset_at"]]
        check("V10f 사전 단계 판정 일관성 (%s)" % mk, not bad2, bad2[:3])

    # ── V11 실패 매핑
    fm = doc["failure_map"]
    cnt = fm["trade_level_counts"]
    nofill_n = sum(1 for r in rows if r["position_status"] == "no_fill")
    skipped = (kc.get("skipped_slots") or {}).get("n")
    check("V11a F16 == 미체결 건수", cnt.get("F16") == nofill_n, {"F16": cnt.get("F16"), "no_fill": nofill_n})
    check("V11b F15 == KR 슬롯 절단 건수", cnt.get("F15") == skipped, {"F15": cnt.get("F15"), "skipped": skipped})
    check("V11c 모든 실패 코드가 원장에 있음",
          all(k in fm["taxonomy"] for k in cnt), [k for k in cnt if k not in fm["taxonomy"]])
    check("V11d 코드별 건수 >= 0", all(v is None or v >= 0 for v in cnt.values()), cnt)

    # ── V12 가설
    hyps = doc["hypotheses"]
    missing = []
    for h in hyps:
        vp = h.get("validation_plan") or {}
        for k in ("hypothesis_id", "source_failure", "mechanism", "structural_difference",
                  "evidence_now", "validation_plan"):
            if k not in h:
                missing.append((h.get("hypothesis_id"), k))
        for k in ("mode", "start", "metric", "baseline", "min_n", "adopt_if", "reject_if"):
            if k not in vp:
                missing.append((h.get("hypothesis_id"), "validation_plan." + k))
    check("V12a 가설 필수 항목", not missing, missing[:6])
    check("V12b 가설 ID 유일", len({h["hypothesis_id"] for h in hyps}) == len(hyps), len(hyps))
    check("V12c 모든 가설 future_only + 등록 시각 이후 시작",
          all(h["validation_plan"]["mode"] == "future_only"
              and ep_of(h["validation_plan"]["start"]) >= ep_of(doc["generated_at"]) - 2 for h in hyps),
          [(h["hypothesis_id"], h["validation_plan"]["start"]) for h in hyps])

    # ── V13 원천 프리픽스 불변(append-only 증명) — live 1분봉은 분석 이후 행이 붙을 수 있다
    drift = []
    for mk, path in DB.items():
        rec = doc["data_cutoff_detail"][mk]
        if "error" in rec:
            drift.append((mk, rec))
            continue
        cfg = m.MARKET_CFG[mk]
        conn = m.ro_conn(path)
        if cfg["ts_text"]:
            n, mx = conn.execute("select count(*), max(ts_utc) from candles_1m where ts_utc<=?",
                                 (rec["last_bar_utc"],)).fetchone()
        else:
            n, mx = conn.execute("select count(*), max(ts_utc) from candles_1m where ts_utc<=?",
                                 (int(rec["last_bar_utc"]),)).fetchone()
        conn.close()
        if int(n) < rec["bars"] or str(mx) != str(rec["last_bar_utc"]):
            drift.append((mk, {"now": [n, mx], "recorded": [rec["bars"], rec["last_bar_utc"]],
                               "note": "live 수집기가 cutoff 분의 봉을 추가 적재하는 것은 정상"}))
    check("V13 분석 구간(<=cutoff) 원천이 줄지 않았고 마지막 봉이 같다(append-only)", not drift, drift)

    # ── V14 트랙 기록 통계와 합계 일치
    diffs = []
    for track, (market, path) in TRACK_SRC.items():
        d = json.loads(path.read_text(encoding="utf-8"))
        st = d.get("stats") or {}
        rec = st.get("sum_pnl_pct")
        if rec is None:
            continue
        src = {x.get("id"): x.get("pnl_pct") for x in (d.get("closed") or []) if x.get("id")}
        used = {r["signal_id"].split("#")[0] for r in rows
                if r["meta"]["track"] == track and r["net_pnl"] is not None}
        # 스냅숏 이후 닫힌 거래(드리프트)의 손익은 빼고 비교한다 — live 장부는 계속 쓴다
        drift_pnl = sum(v for k, v in src.items() if k not in used and v is not None)
        sub = [r["net_pnl"] for r in rows if r["meta"]["track"] == track and r["net_pnl"] is not None]
        if abs(sum(sub) - (rec - drift_pnl)) > 0.05:
            diffs.append((track, round(sum(sub), 3), rec, round(drift_pnl, 3)))
    check("V14 트랙 합계 = 기록 stats.sum_pnl_pct (스냅숏 이후 드리프트 제외)", not diffs, diffs)

    # ── V15 최상위 스키마
    need = ["version", "meta", "generated_at", "input_snapshot_hash", "code_sha", "data_cutoff_detail",
            "inventory", "provenance", "performance_sets", "coverage", "ledger_16", "features",
            "paths", "exit_channel_split", "f11_exit_observation", "nofill", "kr_capacity",
            "missed_opportunity", "failure_map", "hypotheses", "ml_datasets", "report_manifest"]
    check("V15 산출물 최상위 키", all(k in doc for k in need), [k for k in need if k not in doc])

    # ══════════ P0-A 단일 스냅숏·동일성
    meta = doc["meta"]
    check("V16a JSON·MD 메타 4종 동일 (hash/cutoff/generated_at/code_sha)",
          doc["report_meta"]["input_snapshot_hash"] == meta["input_snapshot_hash"]
          and doc["report_meta"]["generated_at"] == doc["generated_at"]
          and doc["report_meta"]["code_sha"] == meta["code_sha"]
          and doc["report_meta"]["data_cutoff"] == doc["data_cutoff"], doc["report_meta"])
    md_hits = all([
        meta["input_snapshot_hash"] in md,
        meta["code_sha"] in md,
        doc["generated_at"] in md,
        all(str(v) in md for v in doc["data_cutoff"].values() if v),
    ])
    check("V16b MD 본문에 같은 메타 4종이 문자열로 존재", md_hits,
          {"hash": meta["input_snapshot_hash"], "code": meta["code_sha"]})
    check("V16c code_sha == 현재 스크립트 파일 해시", file_sha1(MAIN) == meta["code_sha"],
          {"file": file_sha1(MAIN), "recorded": meta["code_sha"]})
    snap_check = []
    for mk, rec in doc["data_cutoff_detail"].items():
        if rec.get("last_bar_at") and rec["last_bar_at"] != doc["data_cutoff"].get(mk):
            snap_check.append((mk, rec.get("last_bar_at"), doc["data_cutoff"].get(mk)))
    check("V16d data_cutoff = 원천 실제 마지막 봉 시각", not snap_check, snap_check)

    man = doc.get("report_manifest") or []
    bad_man = []
    for e in man:
        v = m._get_path(doc, e["key"])
        if m._fmt(v, e["nd"]) != e["text"]:
            bad_man.append((e["key"], e["text"], m._fmt(v, e["nd"])))
        elif e["text"] not in md:
            bad_man.append((e["key"], e["text"], "MD에 없음"))
    check("V17a MD 숫자 manifest: 경로 재조회 값 = 문자열 = MD 내 존재 (%d개)" % len(man),
          len(man) >= 100 and not bad_man, {"n": len(man), "bad": bad_man[:6]})
    check("V17b manifest 같은 키의 값이 서로 모순되지 않음",
          len({(e["key"], e["nd"], e["text"]) for e in man}) == len({(e["key"], e["nd"]) for e in man})
          or all(len({e["text"] for e in man if (e["key"], e["nd"]) == (k, nd)}) == 1
                 for k, nd in {(e["key"], e["nd"]) for e in man}), len(man))
    fdoc = json.loads(FEATS.read_text(encoding="utf-8"))
    check("V18 특징 스냅숏 파일 = 같은 스냅숏",
          fdoc["input_snapshot_hash"] == meta["input_snapshot_hash"]
          and fdoc["generated_at"] == doc["generated_at"]
          and fdoc["count"] == len(fdoc["snapshots"]), fdoc.get("count"))
    check("V19 AI 호출 0 · 읽기전용 선언 기록", meta.get("ai_calls") == 0
          and "mode=ro" in str(meta.get("read_only_sources")), meta.get("ai_calls"))

    # ══════════ P0-B 가설 근거 경로 1:1
    bad_ev = []
    for h in hyps:
        if not h.get("evidence_sources"):
            bad_ev.append((h["hypothesis_id"], "no sources"))
            continue
        for e in h["evidence_sources"]:
            v = m._get_path(doc, e["json_path"])
            if v != e["value"]:
                bad_ev.append((h["hypothesis_id"], e["name"], e["json_path"], e["value"], v))
            if e["snapshot_id"] != meta["input_snapshot_hash"]:
                bad_ev.append((h["hypothesis_id"], e["name"], "snapshot_id"))
            if not e.get("scope"):
                bad_ev.append((h["hypothesis_id"], e["name"], "no scope"))
        for k, v in (h.get("evidence_now") or {}).items():
            src = {e["name"]: e["value"] for e in h["evidence_sources"]}
            if k not in src or src[k] != v:
                bad_ev.append((h["hypothesis_id"], "evidence_now", k, v))
    check("V20a 가설 근거: 모든 숫자가 JSON 경로·값·범위·스냅숏 ID와 1:1", not bad_ev, bad_ev[:6])
    h15 = next((h for h in hyps if h["hypothesis_id"] == "H-F15-01"), {})
    ev15 = {e["name"]: e["value"] for e in h15.get("evidence_sources") or []}
    check("V20b H-F15-01 근거값 = entered(d+1_avg_net) 이고 recovery 값이 아님",
          ev15.get("entered_d1_avg_net") == kc["entered"]["d+1_avg_net"]
          and ev15.get("entered_d1_avg_net") != kc["recovery_backfill"]["d+1_avg_net"]
          and ev15.get("entered_d1_avg_net") == h15["evidence_now"]["entered_d1_avg_net"],
          {"evidence": ev15, "entered": kc["entered"]["d+1_avg_net"],
           "recovery": kc["recovery_backfill"]["d+1_avg_net"]})

    # ══════════ P0-C MFE/TP/수익 청산 분리
    g3 = doc["exit_channel_split"]["per_track"]["UPBIT_GEN3"]
    pos = sum(1 for t in closed if t["meta"]["track"] == "UPBIT_GEN3" and (t["MFE"] or 0) >= 5
              and (t["net_pnl"] or 0) > 0)
    check("V21a GEN3 MFE≥5% 건수·최종 수익 청산 재계산 일치",
          pos == g3["final_positive_exit_n"] and g3["mfe_ge5_n"] == len(g3["rows"]), 
          {"pos": pos, "reported": g3["final_positive_exit_n"]})
    check("V21b GEN3 MFE≥5% 는 전부 만기 청산 · 실제 TP 청산 0",
          g3["actual_tp_exit_n"] == 0 and all("만기" in str(k) for k in g3["exit_reason_counts"]),
          g3["exit_reason_counts"])
    check("V21c 보고서에 '최종 수익 청산' 정정 문구 존재",
          "최종 수익 청산" in md and "익절’이 아니라" in md, None)

    # ══════════ P0-D F11 관측 상태
    f11 = doc["f11_exit_observation"]
    cats = ("정상 만기", "실제 조기 청산", "무거래", "수집 공백", "세션 종료", "원인 미확정")
    check("V22a 보유시간 미달 6종 합 = 미달 건수",
          sum((f11["shortfall_categories"] or {}).get(c, 0) for c in cats) == f11["shortfall_total"],
          {"sum": sum((f11["shortfall_categories"] or {}).get(c, 0) for c in cats),
           "total": f11["shortfall_total"]})
    badcat = [r["signal_id"] for r in closed if r["meta"].get("exit_category") not in cats]
    check("V22b 모든 청산 행이 6종 중 하나로 분류", not badcat, badcat[:5])
    badfield = [r["signal_id"] for r in closed
                if r.get("exit_observation_status") is None
                or r.get("execution_price_estimated") is None
                or (r.get("execution_price_estimated") is False and r.get("last_observed_close") is None)]
    check("V22c 관측 상태·추정가 여부·마지막 관측가 필드 기록", not badfield, badfield[:5])
    check("V22d 인과 해석 금지 고지", "인과" in str(pe.get("caveat")) and "인과" in md, None)

    # ══════════ P0-E 성분 분리
    ps = doc["performance_sets"]
    check("V23a 정규 성과에서 초기화·복구 제외 (전체 = 정규 + 아카이브 + 제외분)",
          ps["closed_prospective_only"]["n"] + ps["closed_archived_legacy"]["n"]
          + ps["excluded_initialization_replay"]["n"] + ps["excluded_recovery_backfill"]["n"]
          == ps["closed_all"]["n"]
          and not [r for r in closed if r["origin"] in ("initialization_replay", "recovery_backfill")],
          {"prospective": ps["closed_prospective_only"]["n"],
           "archived": ps["closed_archived_legacy"]["n"], "all": ps["closed_all"]["n"]})
    opens = [r for r in rows if r["position_status"] == "open"]
    ok_open = (sum(1 for r in opens if r["origin"] == "prospective_forward")
               and sum(1 for r in opens if r["origin"] == "initialization_replay") == 3
               and sum(1 for r in opens if r["origin"] == "recovery_backfill") == 6)
    check("V23b 미청산 10건 = 정규·초기화3·복구6 분리", ok_open and len(opens) >= 10,
          {"open": len(opens), "by_origin": {o: sum(1 for r in opens if r["origin"] == o)
                                            for o in ("prospective_forward", "initialization_replay",
                                                      "recovery_backfill")}})

    # ══════════ P1-A F14 사건·거래 태그
    groups = fm.get("cross_track_duplicates") or []
    tag_ok = True
    detail = []
    for g in groups:
        for sid in g["trade_ids"]:
            r = by_id.get(sid)
            if not r or r["duplicate_exposure_group_id"] != g["group_id"] \
                    or "F14" not in (r["meta"].get("failure_codes") or []):
                tag_ok = False
                detail.append((g["group_id"], sid))
    check("V24a F14 그룹 ID·태그가 영향 거래 행 모두에 존재",
          tag_ok and len(groups) >= 1, {"groups": len(groups), "bad": detail[:5]})
    check("V24b 사건 수(F14) = 그룹 수, 영향 거래 수 별도 표기",
          cnt.get("F14") == len(groups)
          and fm["cross_track_duplicate_summary"]["trades_affected"] >= 2 * len(groups),
          {"F14": cnt.get("F14"), "groups": len(groups),
           "trades": fm["cross_track_duplicate_summary"]["trades_affected"]})

    # ══════════ P1-B 비순환 대조·교집합
    cons = fm.get("contrast_noncircular") or {}
    ok_c = all(k in cons for k in ("F03", "F07")) and all(
        cons[k]["condition"].get("n", 0) > 0 and cons[k]["complement"].get("n", 0) > 0 for k in cons)
    check("V25a F03·F07 조건이 손익과 독립(조건·보집단 모두 집계)", ok_c,
          {k: (cons[k]["condition"].get("n"), cons[k]["complement"].get("n")) for k in cons})
    check("V25b 정의문에서 손익 조건 제거 표기", 
          all("손익" in cons[k]["definition_without_pnl"] and "손익 조건 없음" in cons[k]["definition_without_pnl"]
              for k in cons), [cons[k]["definition_without_pnl"] for k in cons])
    inter = fm.get("intersections") or {}
    check("V25c F01~F16 교집합·고유 사건 수 제시",
          len(inter.get("unique_units") or {}) == len(fm["taxonomy"])
          and all(p["n"] <= min((inter["per_code_trades"] or {}).get(p["a"], 0),
                                (inter["per_code_trades"] or {}).get(p["b"], 0)) for p in inter.get("pairs") or []),
          {"units": len(inter.get("unique_units") or {}), "pairs": len(inter.get("pairs") or [])})

    # ══════════ P1-C 특징 스냅숏 원본·누적·동점
    snaps = fdoc["snapshots"]
    bad_snap = []
    for s in snaps[:200]:
        vals = s.get("values") or {}
        if len([k for k in vals if vals[k] is not None]) < 20:
            bad_snap.append((s["feature_snapshot_id"], "few values"))
        for f in ("bars_used", "first_received_at", "feature_def_version", "feature_snapshot_id"):
            if f not in s:
                bad_snap.append((s["feature_snapshot_id"], f))
        bu = s.get("bars_used") or {}
        if bu.get("mask_rule") is None or bu.get("last_closed_bar_epoch") is None:
            bad_snap.append((s["feature_snapshot_id"], "bars_used"))
        if ep_of(s["decision_at"]) is not None and bu.get("last_closed_bar_epoch") is not None \
                and bu["last_closed_bar_epoch"] + 60 > ep_of(s["decision_at"]):
            bad_snap.append((s["feature_snapshot_id"], "future bar"))
    check("V26a 특징 원본 스냅숏(값·봉 범위·수신시각·정의 버전) 완비", not bad_snap, bad_snap[:5])
    check("V26b 사용 봉은 모두 decision 이전(마지막 봉+60s <= decision)",
          all(s["bars_used"]["last_closed_bar_epoch"] + 60 <= ep_of(s["decision_at"])
              for s in snaps), None)
    check("V26c 동점 규칙·목표초과 원인·플러스 버킷 날짜집중 제시",
          "동점" in (doc["features"].get("bucket_rule") or "")
          and be.get("ret15m_top30_n") is not None, be.get("ret15m_top30_n"))

    # ══════════ P1-E 가설 보완
    need_e = {"H-F13-01": ("follow_through_check_at_sec", "entry_price_definition"),
              "H-F03-01": ("follow_through_check_at_sec", "entry_price_definition"),
              "H-F15-01": ("exclusion", "identical_signal_set"),
              "H-F16-01": ("shadow_first", "no_trade_vs_gap"),
              "H-F07-01": ("whole_signal_comparison", "regime_definition")}
    bad_e = []
    for h in hyps:
        vp = h["validation_plan"]
        for k in need_e.get(h["hypothesis_id"], ()):
            if k not in vp:
                bad_e.append((h["hypothesis_id"], k))
        for k in ("exclusion", "identical_signal_set", "independent_days", "independent_symbols", "cost_pct"):
            if k not in vp:
                bad_e.append((h["hypothesis_id"], k))
    check("V27a 가설 5건 P1-E 보완 항목(follow-through·제외·동일신호·독립일수)", not bad_e, bad_e[:8])

    # ══════════ P1-F ML 데이터셋
    ml = doc["ml_datasets"]
    b = ml["B"]
    csvp = WS / b["path"]
    lines = csvp.read_text(encoding="utf-8").splitlines()
    hdr = lines[0].split(",")
    check("V28a B 데이터셋 내보내기: 행·열 수 일치",
          csvp.exists() and len(lines) - 1 == b["rows"] and hdr == b["columns"],
          {"file_rows": len(lines) - 1, "meta_rows": b["rows"], "hdr": len(hdr)})
    check("V28b A 스키마 정의(라벨·대조군·누출 규칙) 존재",
          "label_definition" in ml["A"] and "leakage_rule" in ml["A"] and "sampling" in ml["A"],
          list(ml["A"].keys()))
    check("V28c ML 경고 문구(480건으로 성능 주장 금지)",
          "성능" in str(ml.get("B", {}).get("caveat")) and "성능" in md, None)

    passed = sum(1 for c in checks if c["ok"])
    out = {
        "version": "verify_forward_failure_learning/1.2.0",
        "generated_at": dt.datetime.now(KST).isoformat(timespec="seconds"),
        "target": str(DOC.relative_to(WS)),
        "target_snapshot_hash": doc.get("input_snapshot_hash"),
        "code_sha": doc.get("meta", {}).get("code_sha"),
        "total": len(checks), "passed": passed, "failed": len(checks) - passed,
        "result": "ALL PASS" if not fails else "FAIL",
        "checks": checks,
    }
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print("\n%s  (%d/%d)" % (out["result"], passed, len(checks)))
    return 0 if not fails else 2


if __name__ == "__main__":
    sys.exit(main())
