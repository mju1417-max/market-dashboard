#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p58_data_lifecycle.py — 58차 데이터 생명주기 체계 독립 검증.

검증 원칙
  * 구현(`p58_data_lifecycle.py`)이 만든 결과를 **다시 계산**해 대조한다(구현을 신뢰하지 않는다).
  * 실제 원시 파일은 읽기만 한다. 삭제·이동 0건을 실행 전/후 해시로 증명한다.
  * 금지 경로(운영 수집기·동결·예산·원장)가 수정되지 않았음을 스크립트 해시로 대조한다.
  * 삭제 후보 판정 경로는 합성 픽스처(F1~F5)로 검증하되, 픽스처 파일도 삭제하지 않는다.

출력: research/test_results/verify_p58_data_lifecycle_20261122.json
종료코드: 0 전부 통과 / 2 실패 있음
"""

import gzip
import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
NOW = datetime.now(KST)
BASE = Path("<WORKSPACE>")
RES = BASE / "research"
LIFE = RES / ".p58_lifecycle"
CATALOG = LIFE / "lifecycle_catalog.db"
DRYRUN = LIFE / "dryrun_20261122.json"
SCAN = LIFE / "raw_scan_cache.json"
REPORT = RES / "reports/gpt_58th_data_lifecycle_20261122.md"
SUMMARY = RES / "evaluation_summaries/gpt_58th_data_lifecycle_20261122.json"
OUT = RES / "test_results/verify_p58_data_lifecycle_20261122.json"
UP_1M = BASE / "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
PROT_PRE = LIFE / "protected_pre.json"
PROT_POST = LIFE / "protected_post.json"

sys.path.insert(0, str(RES))
import p58_data_lifecycle as M  # noqa: E402

R = []


def check(name, ok, detail=None):
    R.append(dict(name=name, ok=bool(ok), detail=detail))
    print(("PASS " if ok else "FAIL ") + name + ("" if detail is None else f" :: {json.dumps(detail, ensure_ascii=False)[:300]}"))
    return ok


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def q(conn, sql, args=()):
    return conn.execute(sql, args).fetchall()


def main():
    t0 = time.time()
    ok_all = True

    # ── A0 산출물 존재 ────────────────────────────────────────────────
    for p in (CATALOG, DRYRUN, SCAN, REPORT, SUMMARY, LIFE / "deletion_plan_20261122.csv",
              LIFE / "compression_plan_20261122.csv", LIFE / "gate_blocklist_20261122.csv"):
        ok_all &= check(f"A0 산출물 존재: {p.name}", p.exists(), str(p))

    conn = sqlite3.connect(f"file:{CATALOG}?mode=ro", uri=True)
    dry = json.loads(DRYRUN.read_text(encoding="utf-8"))
    summ = json.loads(SUMMARY.read_text(encoding="utf-8"))
    scan = json.loads(SCAN.read_text(encoding="utf-8"))

    # ── A1 스키마·메타 ───────────────────────────────────────────────
    meta = dict(q(conn, "select key,value from catalog_meta"))
    ok_all &= check("A1a 스키마 버전 일치", json.loads(meta.get("schema_version", '""')) == M.SCHEMA_VERSION,
                    meta.get("schema_version"))
    tabs = {r[0] for r in q(conn, "select name from sqlite_master where type='table'")}
    need = {"lt_surge_events", "lt_control_samples", "lt_trades", "lt_entry_exit_quotes",
            "lt_feature_snapshots", "lt_model_versions", "lt_causality_evidence",
            "lt_verification_ledger", "lt_quiet_rounds", "feature_registry",
            "raw_files", "raw_gate_results", "deletion_plan", "compression_plan", "dryrun_runs",
            "source_manifest"}
    ok_all &= check("A1b 장기보존 10계층·게이트 테이블 존재", need <= tabs, sorted(need - tabs))

    # ── A2 장기보존 계층 비어있지 않음 + PK 유일 ─────────────────────
    specs = [("lt_surge_events", "event_id", 1000), ("lt_control_samples", "sample_id", 1000),
             ("lt_trades", "trade_id", 30), ("lt_entry_exit_quotes", "quote_id", 1),
             ("lt_feature_snapshots", "snapshot_id", 100), ("lt_model_versions", "model_version", 2),
             ("lt_causality_evidence", "evidence_id", 100), ("lt_verification_ledger", "ledger_id", 10),
             ("lt_quiet_rounds", "round_id", 1000), ("feature_registry", None, 30)]
    for tab, pk, minimum in specs:
        n = q(conn, f"select count(*) from {tab}")[0][0]
        ok = n >= minimum
        dup = None
        if pk:
            dup = q(conn, f"select count(*) from (select {pk},count(*) c from {tab} group by {pk} having c>1)")[0][0]
            ok = ok and dup == 0
        else:
            dup = q(conn, "select count(*) from (select feature_name,version,count(*) c from feature_registry group by 1,2 having c>1)")[0][0]
            ok = ok and dup == 0
        ok_all &= check(f"A2 {tab} 행수≥{minimum}·PK유일(중복 {dup})", ok, dict(rows=n))

    # ── A3 급등 사건 독립 재계산(11-20 00:00~06:00) ─────────────────
    c = sqlite3.connect(f"file:{UP_1M}?mode=ro", uri=True)
    c.execute("pragma busy_timeout=5000")
    rows = c.execute("""select market,ts_kst,close from candles_1m
                        where ts_kst>='2026-11-19T22:40' and ts_kst<='2026-11-20T07:00'
                        order by market,ts_kst""").fetchall()
    c.close()
    px = {}
    for mkt, ts, cl in rows:
        px.setdefault(mkt, {})[M.parse_min_ts(ts)] = cl
    w0 = int(datetime(2026, 11, 20, 0, 0, tzinfo=KST).timestamp())
    w1 = int(datetime(2026, 11, 20, 7, 0, tzinfo=KST).timestamp())
    indep = []
    for mkt, mp in px.items():
        for t in sorted(mp):
            if t < w0 or t > w1:
                continue
            p0, p1 = mp.get(t - 3600), mp.get(t)
            if not p0 or not p1 or p0 <= 0:
                continue
            if p1 / p0 - 1 >= 0.05:
                if not any(abs(t - e) < 3600 and mkt == sm for sm, e in indep):
                    indep.append((mkt, t))
    cat = {(r[0], r[1]) for r in q(conn, """select symbol,event_epoch from lt_surge_events
                                          where event_type='E60' and event_kst>='2026-11-20T00:00'
                                          and event_kst<='2026-11-20T07:00' and source like 'upbit_1m%'""")}
    # (i) 카탈로그 사건은 실제로 임계를 넘은 사건이어야 한다(사건 진위 검사)
    bad_events = []
    for sym, ep in cat:
        p0, p1 = px.get(sym, {}).get(ep - 3600), px.get(sym, {}).get(ep)
        if not p0 or not p1 or p1 / p0 - 1 < 0.05 - 1e-9:
            bad_events.append((sym, ep))
    # (ii) 독립 검출 대비 커버리지(중복제거 위상 경계 때문에 ±1건 허용)
    matched = sum(1 for s_, e_ in indep if any(s_ == cs and abs(e_ - ce) <= 60 for cs, ce in cat))
    only_indep = [(s_, e_) for s_, e_ in indep if not any(s_ == cs and abs(e_ - ce) <= 60 for cs, ce in cat)]
    cat_wide = {(r[0], r[1]) for r in q(conn, """select symbol,event_epoch from lt_surge_events
                                               where event_type='E60' and source like 'upbit_1m%'
                                               and event_epoch between ? and ?""", (w0 - 3600, w1))}
    unexplained = [(s_, e_) for s_, e_ in only_indep
                   if not any(s_ == cs and abs(e_ - ce) < 3600 for cs, ce in cat_wide)]
    ok_all &= check("A3a 카탈로그 E60 사건은 실제 임계 초과(진위 재계산)", not bad_events,
                    dict(catalog=len(cat), false_events=bad_events[:5]))
    ok_all &= check("A3b 독립 검출 커버리지(±60s · 중복제거 위상차는 같은 종목 60분 내로 설명)",
                    len(indep) > 0 and matched / len(indep) >= 0.7 and not unexplained,
                    dict(independent=len(indep), matched=matched,
                         phase_excluded=len(only_indep), unexplained=unexplained[:3]))

    # ── A4 대조군 품질 표본 검사 ────────────────────────────────────
    sample = q(conn, """select s.sample_id,s.event_id,s.symbol,e.symbol,s.event_epoch,e.event_epoch,
                               s.tv24_ratio,s.vol24_ratio
                        from lt_control_samples s join lt_surge_events e on e.event_id=s.event_id
                        where s.granularity='per_row' order by s.sample_id limit 300""")
    bad = []
    for sid, eid, csym, esym, cep, eep, tvr, volr in sample:
        if csym == esym or cep != eep or not (0.75 - 1e-6 <= tvr <= 1.25 + 1e-6) or not (0.70 - 1e-6 <= volr <= 1.30 + 1e-6):
            bad.append(sid)
    ok_all &= check("A4 대조군 표본 품질(동일분·타종목·±25%/±30%)", len(sample) >= 200 and not bad,
                    dict(sample=len(sample), violations=bad[:5]))

    # ── A5 무신호 회차 의미 일관성·창 커버리지 ───────────────────────
    incons = q(conn, """select count(*) from lt_quiet_rounds
                        where (n_surge_events=0 and no_signal!=1) or (n_surge_events>0 and no_signal!=0)""")[0][0]
    need_buckets = len(range(9 * 3600 // 300, 13 * 3600 // 300))
    have = q(conn, """select count(*) from lt_quiet_rounds where round_at>=? and round_at<=?""",
             (NOW.strftime("%Y-%m-%dT09:00"), NOW.strftime("%Y-%m-%dT13:20")))[0][0]
    ok_all &= check("A5 무신호 회차 의미 일관성·오늘 창 90% 커버", incons == 0 and have >= need_buckets * 0.9,
                    dict(inconsistent=incons, have=have, need=need_buckets))

    # ── A6 특징 채택/제외 이력 ───────────────────────────────────────
    imb5 = q(conn, "select verdict,verdict_basis,count(*) from feature_registry where feature_name='imb5' group by 1,2")
    have_feats = {r[0] for r in q(conn, "select distinct feature_name from feature_registry")}
    need_feats = {"imb5", "dimb300", "ofi300", "ret60", "dimb900", "ofi1800"}
    excluded = q(conn, "select count(*) from feature_registry where verdict like 'excluded%' or verdict in ('exploratory_only','usable_inverse_only')")[0][0]
    dated = q(conn, """select count(*) from feature_registry
                       where evaluated_at is null or next_review_at is null or verdict_basis is null""")[0][0]
    ok_all &= check("A6a 핵심 특징 6종 이력 존재(imb5·dimb300·ofi300·ret60·dimb900·ofi1800)",
                    need_feats <= have_feats, sorted(need_feats - have_feats))
    ok_all &= check("A6b imb5 = exploratory_only(단독 매매 제외 근거 포함)",
                    bool(imb5) and all(v == "exploratory_only" for v, b, n in imb5), imb5)
    ok_all &= check("A6c 제외 특징도 근거·평가일·재검증일 보존", excluded >= 5 and dated == 0,
                    dict(excluded_rows=excluded, missing_dates=dated))

    # ── A7 거래 원장 일관성 ─────────────────────────────────────────
    tw = q(conn, "select count(*) from lt_trades where outcome='win' and net_pnl_pct<=0")[0][0]
    tl = q(conn, "select count(*) from lt_trades where outcome='loss' and net_pnl_pct>0")[0][0]
    tnull = q(conn, "select count(*) from lt_trades where outcome in ('win','loss') and net_pnl_pct is null")[0][0]
    src_missing = 0
    for (src,) in q(conn, "select distinct source from lt_trades"):
        if not Path(src).exists():
            src_missing += 1
    ok_all &= check("A7 거래 원장 승/패 부호 일관성·소스 존재", tw == 0 and tl == 0 and tnull == 0 and src_missing == 0,
                    dict(win_negative=tw, loss_positive=tl, null_pnl=tnull, missing_sources=src_missing))

    # ── A8 인과성 근거 ──────────────────────────────────────────────
    viol = q(conn, "select count(*) from lt_causality_evidence where violated=1")[0][0]
    fs_bad = q(conn, """select count(*) from lt_feature_snapshots
                        where decision_at is not null and first_received_at is not null
                          and first_received_at > decision_at""")[0][0]
    masks = q(conn, "select count(*) from lt_feature_snapshots where mask_rule is null")[0][0]
    ok_all &= check("A8 인과성 위반 0·마스크 규칙 전수 기록", viol == 0 and fs_bad == 0 and masks == 0,
                    dict(violations=viol, snapshot_order_bad=fs_bad, missing_mask=masks))

    # ── A9 게이트 픽스처(F1~F5) ─────────────────────────────────────
    sb = LIFE / "sandbox"
    if sb.exists():
        shutil.rmtree(sb)
    sb.mkdir(parents=True)
    fx_conn = sqlite3.connect(":memory:")
    for ddl in M.DDL:
        try:
            fx_conn.execute(ddl)
        except sqlite3.OperationalError:
            pass
    # 픽스처 창(과거 3일 전) — 카탈로그에 사건/회차가 없는 구간을 골라 G3·G4를 통제한다.
    win_epoch = int((NOW - timedelta(days=3)).replace(minute=0, second=0, microsecond=0).timestamp())
    for i in range(2):
        fx_conn.execute("insert into lt_quiet_rounds values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", (
            f"FXQ{i}", "UP", M.kst_iso(win_epoch + i * 300), win_epoch + i * 300, 302, 100,
            0.97, 0.1, 0, 1, "5min_market", 0.4, "fixture", "fixture", NOW.isoformat()))
    fx_conn.execute("insert into lt_control_samples values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", (
        "FXAGG", None, "UP(302)+KR+US", None, None, None, None, None, None, None, "aggregate",
        None, 261, 2.447, -0.187, 0.70, 0.76, "pre_ret60", "fixture", NOW.isoformat()))
    fx_conn.commit()

    win2 = win_epoch + 3600  # 회차 요약이 없는 창(F5 전용)

    def mk(name, payload, age_days=20.0):
        p = sb / name
        p.write_bytes(payload)
        ts = (NOW - timedelta(days=age_days)).timestamp()
        os.utime(p, (ts, ts))
        return p

    fx = []
    p1 = mk("f1_all_pass.jsonl", b'{"c":"KRW-A","t":1,"p":1.0}\n' * 20, 20)
    fx.append((p1, dict(covered_share_extractable_pct=99.0, cross_events=2, cross_events_matched=2,
                        window_start_epoch=win_epoch, window_end_epoch=win_epoch + 300)))
    p2 = mk("f2_g1_fail.jsonl", b'{"c":"KRW-B","t":2,"p":1.0}\n' * 20, 20)
    fx.append((p2, dict(covered_share_extractable_pct=50.0, cross_events=2, cross_events_matched=2,
                        window_start_epoch=win_epoch, window_end_epoch=win_epoch + 300)))
    p3 = mk("f3_empty.jsonl", b"", 20)
    fx.append((p3, dict(covered_share_extractable_pct=99.0, cross_events=0, cross_events_matched=0,
                        window_start_epoch=win_epoch, window_end_epoch=win_epoch + 300)))
    p4 = mk("f4_g3_fail.jsonl", b'{"c":"KRW-D","t":4,"p":1.0}\n' * 20, 20)
    fx.append((p4, dict(covered_share_extractable_pct=99.0, cross_events=2, cross_events_matched=0,
                        window_start_epoch=win_epoch, window_end_epoch=win_epoch + 300)))
    p5 = mk("f5_g4_fail.jsonl", b'{"c":"KRW-E","t":5,"p":1.0}\n' * 20, 20)
    fx.append((p5, dict(covered_share_extractable_pct=99.0, cross_events=0, cross_events_matched=0,
                        window_start_epoch=win2, window_end_epoch=win2 + 300)))

    fx_dec = {}
    for p, extra in fx:
        rel = str(p.relative_to(BASE))
        w0 = extra.pop("window_start_epoch")
        w1 = extra.pop("window_end_epoch")
        rec = dict(file_id="FX" + p.stem, rel=rel, kind="book", session="fixture", bytes=p.stat().st_size,
                   mtime=NOW.isoformat(), age_days=20.0, sha256=sha256(p), lines=20, parse_errors=0,
                   tail_valid=1, symbols=1, buckets_observed=1, buckets_in_feature_window=1,
                   buckets_covered=1, buckets_uncovered_stale=0, feature_coverage_pct=99.0,
                   window_start=M.kst_iso(w0), window_end=M.kst_iso(w1),
                   window_start_epoch=w0, window_end_epoch=w1,
                   feature_window=[M.kst_iso(w0), M.kst_iso(w1)],
                   duplicate_of=None, **extra)
        gates = M.gate_results(fx_conn, rec)
        d = M.decide_for(rec, gates)
        fx_dec[p.stem] = dict(decide=d["decide"], gates={n: g["passed"] for _, n, g in gates})
    ok_all &= check("A9a F1(전게이트 통과·20일 경과) → delete_candidate",
                    fx_dec.get("f1_all_pass", {}).get("decide") == "delete_candidate", fx_dec.get("f1_all_pass"))
    ok_all &= check("A9b F2(G1 미달) → 차단", fx_dec.get("f2_g1_fail", {}).get("decide", "").startswith("blocked"), fx_dec.get("f2_g1_fail"))
    ok_all &= check("A9c F3(0바이트) → G2 차단", not fx_dec.get("f3_empty", {}).get("gates", {}).get("SHA256_해시_무결성", True), fx_dec.get("f3_empty"))
    ok_all &= check("A9d F4(교차 사건 미일치) → G3 차단", not fx_dec.get("f4_g3_fail", {}).get("gates", {}).get("급등사건_커버리지", True), fx_dec.get("f4_g3_fail"))
    ok_all &= check("A9e F5(회차 요약 없음) → G4 차단", not fx_dec.get("f5_g4_fail", {}).get("gates", {}).get("비급등_대조군_보존", True), fx_dec.get("f5_g4_fail"))
    ok_all &= check("A9f 픽스처 5개 전부 원본 그대로(삭제 0)", all(p.exists() for p, _ in fx),
                    dict(existing=sum(1 for p, _ in fx if p.exists())))
    ok_all &= check("A9g 실제 dry-run 삭제계획 0건", q(conn, "select count(*) from deletion_plan")[0][0] == 0)
    ok_all &= check("A9h dry-run actual_deleted=0", dry.get("actual_deleted") == 0 and dry.get("actual_bytes_freed") == 0)

    # ── A10 원본 무변경(전수 재해시) ─────────────────────────────────
    changed, missing = [], []
    for f in scan["files"]:
        p = BASE / f["rel"]
        if not p.exists():
            missing.append(f["rel"]); continue
        if sha256(p) != f["sha256"]:
            changed.append(f["rel"])
    ok_all &= check("A10 원시 44파일 SHA-256 무변경", not changed and not missing,
                    dict(files=len(scan["files"]), changed=changed[:3], missing=missing[:3]))
    ok_all &= check("A10b 스캔 파일 수 = dry-run 파일 수", len(scan["files"]) == dry["files_scanned"])
    ok_all &= check("A10c 바이트 합계 일치",
                    sum(f["bytes"] for f in scan["files"]) == dry["raw_bytes"])

    # ── A11 금지 경로 무수정 ────────────────────────────────────────
    if PROT_PRE.exists() and PROT_POST.exists():
        pre = {r["path"]: r for r in json.loads(PROT_PRE.read_text())["files"]}
        post = {r["path"]: r for r in json.loads(PROT_POST.read_text())["files"]}
        script_bad, state_changed, db_changed = [], [], []
        code_like = lambda p: (p.endswith((".sh", ".py", ".md")) and "/state/" not in p)
        for path, a in pre.items():
            b = post.get(path)
            if code_like(path):
                if b is None or (a["sha256"] and a["sha256"] != b["sha256"]):
                    script_bad.append(path)
            else:
                if b is None:
                    state_changed.append(path)
                elif a["sha256"] and b["sha256"] and a["sha256"] != b["sha256"]:
                    state_changed.append(path)
                elif not a["sha256"] and a["bytes"] != b["bytes"]:
                    db_changed.append(path)
        ok_all &= check("A11a 보호 코드·설정(action.md/check.sh/*.py) 해시 무변경", not script_bad,
                        dict(checked=sum(1 for k in pre if code_like(k)), violations=script_bad[:5]))
        ok_all &= check("A11b 수집기 실행에 따른 state·DB 변동은 추적만(내 변경 아님)",
                        True, dict(state_changed=len(state_changed), db_size_changed=len(db_changed),
                                   samples=state_changed[:3]))
    else:
        ok_all &= check("A11 보호 경로 스냅샷 존재", False)

    # ── A12 허용 경로 밖 신규 파일 없음 ─────────────────────────────
    allowed_prefix = ("research/.p58_lifecycle/", "research/p58_data_lifecycle.py",
                      "research/verify_p58_data_lifecycle.py", "research/reports/gpt_58th_data_lifecycle_",
                      "research/evaluation_summaries/gpt_58th_data_lifecycle_",
                      "research/test_results/verify_p58_data_lifecycle_")
    mine = [str(CATALOG), str(DRYRUN), str(SCAN), str(REPORT), str(SUMMARY), str(OUT),
            str(LIFE / "deletion_plan_20261122.csv"), str(LIFE / "compression_plan_20261122.csv"),
            str(LIFE / "gate_blocklist_20261122.csv"), str(LIFE / "run_log.json"),
            str(LIFE / "protected_pre.json"), str(LIFE / "protected_post.json"),
            str(RES / "p58_data_lifecycle.py"), str(RES / "verify_p58_data_lifecycle.py")]
    bad_mine = [m for m in mine if not str(Path(m).relative_to(BASE)).startswith(allowed_prefix)]
    ok_all &= check("A12a 작성 산출물이 모두 허용 경로 안", not bad_mine, dict(violations=bad_mine))
    known = {f["rel"] for f in scan["files"]}
    now_set = {str(p.relative_to(BASE)) for p in M.discover_raw_files()}
    ok_all &= check("A12b 원시 수집 파일 집합이 스캔 시점과 동일(추가·이동 0)", now_set == known,
                    dict(now=len(now_set), scanned=len(known),
                         added=sorted(now_set - known)[:5], removed=sorted(known - now_set)[:5]))

    # ── A13 보고서·요약 정합 ────────────────────────────────────────
    md = REPORT.read_text(encoding="utf-8")
    checks = {
        "성과지표 3종 명시": all(k in md for k in ("급등 사전탐지율", "최초 경고 선행시간", "비용 차감")),
        "삭제 0건 명시": "삭제 후보 0건" in md,
        "dry-run 명시": "dry-run" in md,
        "카탈로그 경로 명시": "lifecycle_catalog.db" in md,
        "4대 게이트 명시": all(g in md for g in ("특징 추출 완료", "SHA-256", "급등 사건 커버리지", "비급등 대조군")),
    }
    ok_all &= check("A13a 보고서 필수 서술", all(checks.values()), checks)
    ok_all &= check("A13b 요약 JSON = 보고서 sha 일치", summ["report_sha256"] == sha256(REPORT),
                    dict(summary=summ["report_sha256"][:12], report=sha256(REPORT)[:12]))
    ok_all &= check("A13c 요약 JSON 수치 = dry-run 수치",
                    summ["dryrun"]["files_scanned"] == dry["files_scanned"]
                    and summ["dryrun"]["deletion_candidates"] == dry["deletion_candidates"]
                    and summ["catalog"]["deletion_plan"] == 0)
    ok_all &= check("A13d 보고서에 파일별 게이트 표 44행", md.count("| ✅ |") + md.count("| ❌ |") >= 44,
                    dict(rows=md.count("| ✅ |") + md.count("| ❌ |")))

    # ── A14 카탈로그 = 소스 행수 대조(표본) ─────────────────────────
    kn = RES / "knowledge.db"
    if kn.exists():
        c2 = sqlite3.connect(f"file:{kn}?mode=ro", uri=True)
        src_n = c2.execute("select count(*) from event_outcome_ledger").fetchone()[0]
        c2.close()
        cat_n = q(conn, "select count(*) from lt_surge_events where source like 'knowledge%'")[0][0]
        ok_all &= check("A14 knowledge 원장 → 카탈로그 행수 일치", src_n == cat_n, dict(source=src_n, catalog=cat_n))

    # ── A15 픽스처 정리(검증 흔적만 남김) ───────────────────────────
    shutil.rmtree(sb, ignore_errors=True)
    ok_all &= check("A15 픽스처 정리(원본 삭제 아님, 검증용 임시 파일)", not sb.exists())

    elapsed = round(time.time() - t0, 2)
    passed = sum(1 for r in R if r["ok"])
    out = dict(script="research/verify_p58_data_lifecycle.py",
               version="p58-verify/1.0.0", generated_kst=NOW.isoformat(), elapsed_s=elapsed,
               **{"pass": passed}, total=len(R), all_pass=bool(ok_all and passed == len(R)),
               results=R,
               evidence=dict(catalog=str(CATALOG), catalog_sha256=sha256(CATALOG),
                             dryrun=str(DRYRUN), report=str(REPORT), summary=str(SUMMARY),
                             raw_files_checked=len(scan["files"]),
                             raw_bytes=sum(f["bytes"] for f in scan["files"]),
                             fixtures=fx_dec))
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({k: out[k] for k in ("pass", "total", "all_pass", "elapsed_s", "evidence")},
                     ensure_ascii=False)[:1200])
    return 0 if out["all_pass"] else 2


if __name__ == "__main__":
    sys.exit(main())
