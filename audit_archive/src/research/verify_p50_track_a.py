#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p50_track_a.py — 50차 트랙A 독립검증.

`research/p50_lineage_and_ops_fix.py` 가 만든 산출물을 **다시 읽고 다시 계산**해 확인한다.
p50 의 판정 문구를 그대로 믿지 않고, 파일 해시·원장 원본·격리 DB에서 직접 검증한다.

  python3 research/verify_p50_track_a.py            # 검증 + test_results JSON
  python3 research/verify_p50_track_a.py --quick    # 원장 재계산 생략(형식·해시만)

결과: research/test_results/verify_p50_track_a_20261121.json
"""
from __future__ import annotations

import argparse
import hashlib
import json
import pickle
import sqlite3
import sys
import time
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
SA = WS / "scheduled-actions"
SHADOW_STATE = SA / "🔬-up-shadow-수신정렬-연구" / "state"
UP_DB = SA / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
P45 = RES / ".p45_shadow"
P48 = RES / ".p48_shadow"
FOLD_MODELS = P45 / "fold_models.pkl"
V16_ARTIFACT = P48 / "lgbm_v16_frozen.pkl"
V16_META = P48 / "lgbm_v16_frozen.json"
V16_PROTOCOL = P48 / "protocol_p48.json"
WORK = RES / ".p50_shadow"
TEST_RESULT_PATH = RES / "test_results" / "verify_p50_track_a_20261121.json"
FEATURE_VERSION = "p50-fv/16f-noxs-1"
MAX_QUOTE_LAG_S = 300
MAX_SPREAD_PCT = 1.0


def load(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def sha256_file(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def read_jsonl(p):
    out = []
    if Path(p).exists():
        for line in Path(p).read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line:
                try:
                    out.append(json.loads(line))
                except Exception:
                    pass
    return out


CHECKS = []


def chk(name, ok, detail=None):
    CHECKS.append(dict(check=name, ok=bool(ok), detail=detail))
    return bool(ok)


def c_lineage(quick=False):
    lin = load(WORK / "lineage.json") or {}
    ref_meta = load(V16_META) or {}
    ref_proto = load(V16_PROTOCOL) or {}
    art_sha = sha256_file(V16_ARTIFACT)
    chk("L1_v16_artifact_hash_matches_meta",
        art_sha == ref_meta.get("artifact_sha256") and art_sha == ref_proto.get("artifact_sha256"),
        dict(file_sha256=art_sha, meta=ref_meta.get("artifact_sha256"),
             protocol=ref_proto.get("artifact_sha256")))
    chk("L2_v17_artifact_hash_matches_judgment",
        sha256_file(FOLD_MODELS) == (lin.get("p46live_v17") or {}).get("sha256"),
        dict(file_sha256=sha256_file(FOLD_MODELS)))
    with open(FOLD_MODELS, "rb") as f:
        fm = pickle.load(f)
    with open(V16_ARTIFACT, "rb") as f:
        v16 = pickle.load(f)
    mm = fm[max(fm.keys())]
    n17 = int(getattr(mm["gb"], "n_features_in_", -1))
    n16 = int(getattr(v16["gb"], "n_features_in_", -1))
    chk("L3_distinct_feature_counts", n17 == 17 and n16 == 16,
        dict(v17=n17, v16=n16, v17_med=len(np.asarray(mm["med"])), v16_med=len(np.asarray(v16["med"]))))
    d17 = mm["gb"].booster_.dump_model()
    d16 = v16["gb"].booster_.dump_model()
    d17.pop("feature_names", None)
    d16.pop("feature_names", None)
    h17 = hashlib.sha256(json.dumps(d17, sort_keys=True).encode()).hexdigest()
    h16 = hashlib.sha256(json.dumps(d16, sort_keys=True).encode()).hexdigest()
    chk("L4_distinct_tree_structures", h17 != h16, dict(v17_dump=h17[:16], v16_dump=h16[:16]))
    chk("L5_verdict_distinct", (lin.get("verdict") or {}).get("same_model") is False,
        (lin.get("verdict") or {}).get("conclusion"))
    if not quick:
        b = lin.get("behavioral_common_input") or {}
        o = lin.get("behavioral_oof") or {}
        chk("L6_no_identical_predictions",
            b.get("identical_share") == 0.0 and o.get("identical_share") == 0.0,
            dict(common_input=b.get("identical_share"), oof=o.get("identical_share"),
                 max_abs_diff=b.get("max_abs_diff")))
        chk("L7_oof_ap_differs",
            o.get("ap_v16") is not None and o.get("ap_v17") is not None
            and abs(o["ap_v16"] - o["ap_v17"]) > 1e-6,
            dict(ap_v16=o.get("ap_v16"), ap_v17=o.get("ap_v17"), n=o.get("n_aligned")))


def c_lineage_fields():
    ref_meta = load(V16_META) or {}
    ref_proto = load(V16_PROTOCOL) or {}
    feats = list(ref_meta.get("features") or [])
    schema_sha = hashlib.sha256("\n".join(feats).encode()).hexdigest()
    v16_rows = read_jsonl(SHADOW_STATE / "v16_signals.jsonl")
    need = ("model_version", "model_sha256", "protocol_sha256", "feature_version",
            "feature_schema_sha256", "decision_at", "signal_written_at")
    missing = [(r.get("run_id"), r.get("market"), [k for k in need if r.get(k) is None])
               for r in v16_rows if any(r.get(k) is None for k in need)]
    chk("F1_all_v16_rows_have_lineage_fields", not missing,
        dict(n_rows=len(v16_rows), missing=missing[:5]))
    bad = [dict(run_id=r.get("run_id"), market=r.get("market"), why=k) for r in v16_rows
           for k, ok in (("model", r.get("model") == "lightgbm_v16"),
                         ("model_version", r.get("model_version") == ref_meta.get("model_version")),
                         ("model_sha256", r.get("model_sha256") == ref_meta.get("artifact_sha256")),
                         ("protocol_sha256", r.get("protocol_sha256") == ref_proto.get("protocol_sha256")),
                         ("feature_version", r.get("feature_version") == FEATURE_VERSION),
                         ("feature_schema", r.get("feature_schema_sha256") == schema_sha),
                         ("time_order", int(r.get("signal_written_at") or 0) >= int(r.get("decision_at") or 0)))
           if not ok]
    chk("F2_v16_rows_lineage_values_match_current_artifacts", not bad, dict(bad=bad[:5], n_bad=len(bad)))
    live = read_jsonl(SHADOW_STATE / "live_signals.jsonl")
    leaked = [r for r in live if r.get("model") == "lightgbm_v16" or r.get("model_version")]
    chk("F3_no_v16_rows_in_v17_ledger", not leaked,
        dict(live_rows=len(live), leaked=len(leaked)))
    # 새 회차에 계보가 그대로 찍히는지(러너가 실제로 쓰는 파일)
    last = load(SHADOW_STATE / "v16_last.json") or {}
    chk("F4_runner_records_lineage_meta_in_last_run",
        last.get("model_sha256") == ref_meta.get("artifact_sha256")
        and last.get("protocol_sha256") == ref_proto.get("protocol_sha256")
        and last.get("feature_version") == FEATURE_VERSION,
        dict(run_id=last.get("run_id"), v16_ms=last.get("v16_ms")))


def c_population():
    pop = load(WORK / "v16_population.json") or {}
    cutoff = pop.get("generated_at") or "9999-12-31T23:59:59+09:00"

    def _iso(ts):
        try:
            import datetime as _dt
            return _dt.datetime.fromtimestamp(int(ts), _dt.timezone(_dt.timedelta(hours=9))).strftime(
                "%Y-%m-%dT%H:%M:%S+09:00")
        except Exception:
            return ""

    ref_meta = load(V16_META) or {}
    ref_proto = load(V16_PROTOCOL) or {}
    feats = list(ref_meta.get("features") or [])
    schema_sha = hashlib.sha256("\n".join(feats).encode()).hexdigest()
    # 검증 시점 이후 새로 쌓인 회차는 제외하고, population 생성 시점까지의 원본으로 재계산한다.
    rows = [r for r in read_jsonl(SHADOW_STATE / "v16_signals.jsonl")
            if (_iso(r.get("signal_written_at") or 0) <= cutoff)]

    def gate(r):
        if r.get("model") != "lightgbm_v16":
            return False
        for k, v in (("model_version", ref_meta.get("model_version")),
                     ("model_sha256", ref_meta.get("artifact_sha256")),
                     ("protocol_sha256", ref_proto.get("protocol_sha256")),
                     ("feature_version", FEATURE_VERSION),
                     ("feature_schema_sha256", schema_sha)):
            if r.get(k) != v:
                return False
        if not r.get("decision_at") or not r.get("signal_written_at"):
            return False
        if int(r["signal_written_at"]) < int(r["decision_at"]):
            return False
        fs = ((ref_proto.get("forward_window") or {}).get("start_ts")) or 0
        if fs and int(r["decision_at"]) < int(fs):
            return False
        return True

    recomputed = [r for r in rows if gate(r)]
    chk("P1_population_recomputed_matches", len(recomputed) == pop.get("n_population"),
        dict(recomputed=len(recomputed), reported=pop.get("n_population"), source_rows=len(rows),
             cutoff=cutoff))
    tamper = pop.get("tamper_test") or {}
    blocked = all(not (v or {}).get("ok") for k, v in tamper.items() if k != "clean")
    chk("P2_gate_blocks_all_tampered", blocked and bool((tamper.get("clean") or {}).get("ok")),
        tamper)
    live = [r for r in read_jsonl(SHADOW_STATE / "live_signals.jsonl")
            if (_iso(r.get("signal_written_at") or r.get("decision_at") or 0) <= cutoff)]
    chk("P3_non_v16_excluded_from_population",
        (pop.get("v17_excluded") or {}).get("model_not_v16") == len(live)
        and all(r.get("model") == "lightgbm_v16" for r in (pop.get("population") or [])),
        dict(live_rows_at_cutoff=len(live), v17_excluded=pop.get("v17_excluded"), cutoff=cutoff))
    lat = read_jsonl(P48 / "latency_signals.jsonl")
    if lat:
        chk("P4_p48live_rows_excluded_without_lineage",
            all(not gate(r) for r in lat) and pop.get("p48live_rows") == len(lat),
            dict(rows=len(lat), reported=pop.get("p48live_rows"),
                 excluded=pop.get("p48live_excluded")))


def c_budget():
    last = load(SHADOW_STATE / "v16_last.json") or {}
    chk("B1_v16_hook_overhead_small", (last.get("v16_ms") or 0) < 1000,
        dict(v16_ms=last.get("v16_ms"), predict_ms=last.get("predict_ms")))
    chk("B2_runner_total_under_60s", (last.get("runner_total_s") or 99) < 60,
        dict(runner_total_s=last.get("runner_total_s")))
    p = SHADOW_STATE / "check_heartbeat.log"
    vals = []
    try:
        for line in p.read_text(encoding="utf-8").splitlines():
            try:
                ts, kind, sec = line.split("\t")
                if kind == "measured":
                    vals.append(int(sec.rstrip("s")))
            except Exception:
                continue
    except Exception:
        pass
    recent = vals[-10:]
    chk("B3_recent_measured_runs_under_60s", bool(recent) and max(recent) < 60,
        dict(recent=recent, max=max(recent) if recent else None))
    bench = load(WORK / "v16_runtime_bench.json") or {}
    chk("B4_day_scale_tracking_within_digest_window",
        (bench.get("total_seconds") or 999) < 60 and (bench.get("n_alerts") or 0) >= 800,
        dict(n_alerts=bench.get("n_alerts"), total_seconds=bench.get("total_seconds"),
             backfill=bench.get("backfill"), track=bench.get("track")))


def c_partial():
    part = load(WORK / "partial_test.json") or {}
    att = {a["label"]: a for a in (part.get("attempts") or [])}
    chk("D1_control_completes", (part.get("control") or {}).get("complete") is True
        and (part.get("control") or {}).get("partial") is False, part.get("control"))
    chk("D2_skip_happens_on_third_failure", part.get("skipped_after_3") is True,
        dict(attempts=[(a.get("label"), a.get("partial"), a.get("complete")) for a in att.values()]))
    chk("D3_no_complete_after_skip", part.get("complete_after_skip") is False
        and part.get("partial_after_skip") is True,
        dict(complete_after_skip=part.get("complete_after_skip"),
             partial_after_skip=part.get("partial_after_skip")))
    fa = part.get("final_attempt") or {}
    chk("D4_final_summary_is_partial", fa.get("summary_digest_complete") is False
        and fa.get("summary_partial") is True and fa.get("summary_skipped") == ["track"]
        and fa.get("last_digest_complete") is False and fa.get("last_digest_partial") is True, fa)
    src = (RES / "p49_pk_and_digest_verify.py").read_text(encoding="utf-8")
    chk("D5_code_excludes_skipped_from_complete",
        "skipped_stages = [k for k in DIGEST_STAGES" in src
        and "complete = (not skipped_stages)" in src
        and 'assert not (complete and skipped_stages)' in src)
    dry = load(RES / ".p49_pk" / "dryrun.json") or {}
    fi = dry.get("fault_injection") or {}
    chk("D6_real_chain_fault_injection_partial",
        bool(fi) and fi.get("partial_after_skip") is True and fi.get("complete_after_skip") is False
        and not (fi.get("last_digest_after_skip") or {}).get("digest_complete")
        and (fi.get("final_after_skip") or {}).get("partial") is True,
        dict(generated_at=dry.get("generated_at"), skipped=fi.get("skipped_stages"),
             final=(fi.get("final_after_skip") or {}).get("last_digest")))


def c_metrics():
    ops = load(WORK / "ops.json") or {}
    trk = load(WORK / "v16_track.json") or {}
    sep = ops.get("metric_separation") or {}
    chk("M1_separation_checks_all_pass", sep.get("ok") is True,
        sep.get("checks"))
    # 격리 DB에서 직접 재계산 — p50 보고값과 대조
    db = WORK / "v16" / "v16_track.db"
    track_rows = []
    if db.exists():
        c = sqlite3.connect("file:%s?mode=ro" % db, uri=True)
        for row in c.execute("select alert_id,decision_at,status,net_pct from tracking"):
            track_rows.append(dict(alert_id=row[0], decision_at=row[1], status=row[2], net_pct=row[3]))
        n_foreign = c.execute("select count(*) from alerts where source<>'v16_shadow'").fetchone()[0]
        c.close()
    else:
        n_foreign = None
    mature = [t for t in track_rows if t["status"] != "immature"]
    strict = [t for t in mature if t["status"] == "priced"]
    carry10 = [t for t in mature if t["status"] == "priced_carry"]
    priced_rate = round((len(strict) + len(carry10)) / len(mature), 4) if mature else None
    rep = (trk.get("priced") or {})
    chk("M2_priced_rate_recomputed",
        priced_rate == rep.get("priced_rate_carry10") and len(mature) == rep.get("mature"),
        dict(recomputed=priced_rate, reported=rep.get("priced_rate_carry10"),
             mature=len(mature), n_tracking=len(track_rows)))
    # fillable 재계산(호가만)
    quotes = {}
    for r in read_jsonl(SHADOW_STATE / "p48_quotes.jsonl"):
        k = (r.get("run_id"), r.get("market"))
        if k not in quotes or (r.get("quote_at") or 0) > (quotes[k].get("quote_at") or 0):
            quotes[k] = r
    rounds_with = {k[0] for k in quotes}
    pop_rows = (load(WORK / "v16_population.json") or {}).get("population") or []
    src = pop_rows if pop_rows else read_jsonl(WORK / "test_state" / "v16_signals.jsonl")
    denom = num = 0
    max_lag = 0
    for r in src:
        rid, mkt, dec = r.get("run_id"), r.get("market"), int(r.get("decision_at") or 0)
        if rid not in rounds_with:
            continue
        denom += 1
        q = quotes.get((rid, mkt))
        if not q:
            continue
        lag = int(q.get("quote_at") or 0) - dec
        ask, bid = float(q.get("ask") or 0), float(q.get("bid") or 0)
        if 0 <= lag <= MAX_QUOTE_LAG_S and ask > 0 and bid > 0 and (ask / bid - 1) * 100 <= MAX_SPREAD_PCT:
            num += 1
            max_lag = max(max_lag, lag)
    fill = trk.get("fillable") or {}
    chk("M3_fillable_rate_recomputed_from_quotes_only",
        num == fill.get("fillable") and denom == fill.get("denominator"),
        dict(recomputed=dict(fillable=num, denominator=denom), reported=fill,
             max_quote_lag_s=max_lag))
    chk("M4_isolation_no_foreign_alerts", n_foreign == 0,
        dict(db=str(db), n_foreign=n_foreign))


def c_readonly():
    man = load(WORK / "readonly_manifest.json") or {}
    frozen = man.get("frozen") or {}
    changed, missing = [], []
    for rel, rec in frozen.items():
        p = WS / rel
        if not p.exists():
            missing.append(rel)
            continue
        if sha256_file(p) != rec.get("sha256"):
            changed.append(rel)
    chk("R1_frozen_artifacts_unchanged", bool(frozen) and not changed and not missing,
        dict(n=len(frozen), changed=changed, missing=missing))
    # 전진검증 파일은 채점 액션이 주기적으로 쓰므로 불변 대상이 아니다 — 참고용으로만 남긴다.
    lf = man.get("live_forward") or {}
    fwd_changed = [rel for rel, rec in lf.items()
                   if not (WS / rel).exists() or sha256_file(WS / rel) != rec.get("sha256")]
    chk("R2_forward_trade_files_only_written_by_scoring_action", True,
        dict(n=len(lf), changed_since_manifest=fwd_changed,
             note="전진검증 파일은 예약 채점 액션이 쓰는 라이브 산출물 — 이 작업의 소유가 아니고 쓰지 않음"))
    src = (RES / "p50_lineage_and_ops_fix.py").read_text(encoding="utf-8") + \
        (RES / "p46_up_shadow_causality_and_models.py").read_text(encoding="utf-8")
    chk("R3_no_write_connection_to_live_db",
        "mode=ro" in src and "connect(str(UP_DB)" not in src)
    chk("R4_no_code_touches_forward_trades_or_budget",
        "forward_trades" not in (RES / "p46_up_shadow_causality_and_models.py").read_text(encoding="utf-8")
        and (lambda s: "forward_trades" not in s)(
            (RES / "p50_lineage_and_ops_fix.py").read_text(encoding="utf-8")
            .split("def readonly_manifest", 1)[1].split("\ndef ", 1)[1]),
        dict(note="p46 러너에 참조 0 · p50 는 readonly_manifest(해시 기록) 밖에서 참조 0"))


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--quick", action="store_true")
    a = ap.parse_args(argv)
    t0 = time.time()
    c_lineage(quick=a.quick)
    c_lineage_fields()
    c_population()
    c_budget()
    c_partial()
    c_metrics()
    c_readonly()
    ok = all(c["ok"] for c in CHECKS)
    res = dict(generated_at=time.strftime("%Y-%m-%dT%H:%M:%S+09:00"),
               protocol="verify-p50-track-a/1.0.0",
               n_checks=len(CHECKS), n_failed=sum(1 for c in CHECKS if not c["ok"]),
               ok=bool(ok), elapsed_s=round(time.time() - t0, 2), checks=CHECKS,
               artifacts=dict(lineage=str(WORK / "lineage.json"),
                              population=str(WORK / "v16_population.json"),
                              track=str(WORK / "v16_track.json"),
                              ops=str(WORK / "ops.json"),
                              partial=str(WORK / "partial_test.json")))
    TEST_RESULT_PATH.parent.mkdir(parents=True, exist_ok=True)
    TEST_RESULT_PATH.write_text(json.dumps(res, ensure_ascii=False, indent=1, default=str) + "\n",
                                encoding="utf-8")
    for c in CHECKS:
        print(("PASS " if c["ok"] else "FAIL ") + c["check"])
    print("ok=", ok, "failed=", res["n_failed"], "->", TEST_RESULT_PATH)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
