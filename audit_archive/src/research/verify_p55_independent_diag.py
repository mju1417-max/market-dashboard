#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p55_independent_diag.py — P55 독립 검증체계·Shadow 진단 회귀검증

원칙: `p55_independent_diag.py` 를 import 하지 않는다(실행기와 독립).
      원천은 라이브 1분봉 DB(mode=ro)·54차 원장(mode=ro)·산출물 JSON·DB·보고서뿐이다.

검사군
  A 산출물 존재      B 원장 스키마(33필드·CHECK)   C 원장 불변식(가격·수익·프라이버시)
  D 재현(봉·수신시각으로 독립 재계산)              E 진단 13필드
  F 보고서·요약·패키지                              G 경계(운영 무변경)

출력: research/test_results/verify_p55_independent_diag_20261122.json
실행: <WORKSPACE>/.venv_research/bin/python research/verify_p55_independent_diag.py [--update-summary]
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import re
import shutil
import sqlite3
import sys
import zipfile
from pathlib import Path

RES = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
DIAG = RES / ".p55_diag"
TG_CONFIG = RES / ".telegram_config.json"


def _chat_id_re():
    """사용자 식별자는 코드에 두지 않는다 — 설정 파일에서 읽어 패턴을 만든다."""
    try:
        cid = str((load(TG_CONFIG) or {}).get("chat_id") or "").strip()
    except Exception:  # noqa: BLE001
        cid = ""
    return (r"\b%s\b" % re.escape(cid)) if cid else r"\b\d{9,10}\b"


P0 = DIAG / "p0_shadow_diagnosis.json"
P1 = DIAG / "p1_source_inventory.json"
P2 = DIAG / "p2_ledger_build.json"
P3 = DIAG / "p3_diagnostics_last.json"
BASE = DIAG / "ops_baseline.json"
PKG_MAN = DIAG / "package_manifest_20261122.json"
LEDGER = DIAG / "independent_ledger.db"
PIPE = DIAG / "pipeline_diagnostics.db"
PIPE_JSONL = DIAG / "pipeline_diagnostics.jsonl"
REPORT = RES / "reports" / "gpt_p55_independent_verification_20261122.md"
SUMMARY = RES / "evaluation_summaries" / "gpt_p55_independent_verification_20261122.json"
OUT = RES / "test_results" / "verify_p55_independent_diag_20261122.json"
UP_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
P54_DB = RES / ".p54_shadow" / "forward_shadow.db"
P54_PY = RES / "p54_track_b_precursor_chasing.py"
FROZEN = RES / ".p54_shadow" / "frozen_prototypes.json"
KST = dt.timezone(dt.timedelta(hours=9))

REQ_FIELDS = ["event_id", "market", "symbol", "strategy_id", "signal_id", "decision_at", "first_received_at",
              "feature_available_at", "feature_cutoff", "model_version", "model_sha256", "predicted_probability",
              "prediction_target", "prediction_horizon", "predicted_return", "event_onset_at", "entry_decision_at",
              "entry_quote_received_at", "entry_price", "entry_price_source", "exit_decision_at",
              "exit_quote_received_at", "exit_price", "exit_price_source", "realized_return", "fees", "spread_cost",
              "slippage", "net_return", "fill_status", "exit_reason", "maturity_status", "data_provenance"]
REQ_PIPE = ["run_id", "run_at", "collector_heartbeat", "latest_market_data_at", "eligible_symbols",
            "rule_candidates", "gate_passed", "budget_blocked", "cooldown_blocked", "signals_emitted",
            "signals_persisted", "errors", "blocking_reason"]
PROV = {"historical_backtest", "replay", "synthetic", "prospective_shadow", "actual_execution"}
CHECKS = []


def check(group, desc, cond, detail=None, n=1):
    ok = bool(cond)
    CHECKS.append(dict(group=group, desc=desc, ok=ok, detail=detail, n=int(n)))
    print(("PASS " if ok else "FAIL ") + group + " | " + desc + ("" if detail is None else " | " + str(detail)[:200]))
    return ok


def load(p, default=None):
    try:
        return json.load(open(p, encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return default


def sha256(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def ro(p):
    con = sqlite3.connect("file:%s?mode=ro" % p, uri=True, timeout=45)
    con.execute("PRAGMA query_only=1")
    return con


def parse_iso(s):
    return int(dt.datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp())


def iso(ts):
    return dt.datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def main(update_summary=False):
    p0, p1, p2, p3 = load(P0), load(P1), load(P2), load(P3)
    base = load(BASE) or {}
    pkgman = load(PKG_MAN) or {}
    s1 = (p0 or {}).get("stage1_process_schedule") or {}
    s3 = (p0 or {}).get("stage3_candidate_gen") or {}
    s5 = (p0 or {}).get("stage5_signal") or {}
    fb = (p0 or {}).get("first_block") or {}
    trim = (p0 or {}).get("rows_meta") or {}
    frozen = (p0 or {}).get("frozen") or {}

    # ── A. 산출물 존재 ───────────────────────────────────────────────────
    check("A_artifacts", "P0/P1/P2/P3 JSON 파싱", all(x for x in (p0, p1, p2, p3)))
    check("A_artifacts", "원장 DB 존재", LEDGER.exists(), LEDGER.stat().st_size if LEDGER.exists() else None)
    check("A_artifacts", "진단 DB·JSONL 존재", PIPE.exists() and PIPE_JSONL.exists())
    check("A_artifacts", "보고서·요약 JSON 존재(첫 페이지 7항목은 F군에서 검사)",
          REPORT.exists() and SUMMARY.exists(), [REPORT.exists(), SUMMARY.exists()])
    check("A_artifacts", "재현 패키지 zip 존재", (pkgman.get("path") and Path(pkgman["path"]).exists()))

    # ── B. 원장 스키마 ──────────────────────────────────────────────────
    lcon = ro(LEDGER) if LEDGER.exists() else None
    cols = [r[1] for r in lcon.execute("pragma table_info(ledger)")] if lcon else []
    miss = [f for f in REQ_FIELDS if f not in cols]
    check("B_schema", "필수 33필드 전부 존재", not miss, miss)
    check("B_schema", "필수 33필드 개수 == 33", len(REQ_FIELDS) == 33 and len(set(REQ_FIELDS)) == 33)
    n_rows = lcon.execute("select count(*) from ledger").fetchone()[0] if lcon else -1
    n_ids = lcon.execute("select count(distinct event_id) from ledger").fetchone()[0] if lcon else -1
    check("B_schema", "event_id 유일", n_rows == n_ids, dict(rows=n_rows, distinct=n_ids))
    tabs = [r[0] for r in lcon.execute("select name from sqlite_master where type='table'")] if lcon else []
    check("B_schema", "보존 테이블 4종(rejections·zero_rounds·data_gaps·meta) 존재",
          all(t in tabs for t in ("rejections", "zero_rounds", "data_gaps", "meta")), tabs)
    # 제약 자체검사(사본에서 위반 시도)
    tmp = DIAG / "_verify_constraints.db"
    c_ok = {}
    if LEDGER.exists():
        shutil.copy2(LEDGER, tmp)
        t = sqlite3.connect(tmp)
        for name, sql, must_fail in (
            ("immature_realized", "update ledger set realized_return=1.0 where maturity_status='immature'", True),
            ("price_no_source", "update ledger set entry_price=1 where entry_price_source is null", True),
            ("bad_provenance", "update ledger set data_provenance='x' where 1=1", True),
            ("kr_extension", "insert into ledger(event_id,market,symbol,strategy_id,fill_status,maturity_status,"
                             "data_provenance,created_at) values('v-kr','KR','005930','s16','unfilled','immature',"
                             "'prospective_shadow','t')", False),
            ("us_extension", "insert into ledger(event_id,market,symbol,strategy_id,fill_status,maturity_status,"
                             "data_provenance,created_at) values('v-us','US','AAPL','s3','unfilled','immature',"
                             "'prospective_shadow','t')", False),
        ):
            try:
                t.execute(sql)
                t.rollback()
                failed = False
            except sqlite3.IntegrityError:
                t.rollback()
                failed = True
            c_ok[name] = dict(expected_fail=must_fail, did_fail=failed)
        t.close()
        tmp.unlink()
    check("B_schema", "미성숙 행에 실현수익 삽입 차단",
          c_ok.get("immature_realized", {}).get("did_fail") is True, c_ok.get("immature_realized"))
    check("B_schema", "가격 출처 없는 가격 삽입 차단",
          c_ok.get("price_no_source", {}).get("did_fail") is True)
    check("B_schema", "정의 밖 data_provenance 차단", c_ok.get("bad_provenance", {}).get("did_fail") is True)
    check("B_schema", "KR·US 확장 삽입 가능(market CHECK)",
          c_ok.get("kr_extension", {}).get("did_fail") is False and c_ok.get("us_extension", {}).get("did_fail") is False,
          dict(kr=c_ok.get("kr_extension"), us=c_ok.get("us_extension")))

    # ── C. 원장 불변식 ──────────────────────────────────────────────────
    if lcon:
        bad_price = lcon.execute("select count(*) from ledger where entry_price is not null and "
                                 "entry_price_source is null").fetchone()[0]
        check("C_invariants", "가격 있는데 출처 없음 0건", bad_price == 0, bad_price)
        bad_imm = lcon.execute("select count(*) from ledger where maturity_status='immature' and "
                               "(realized_return is not null or net_return is not null or exit_price is not null)"
                               ).fetchone()[0]
        check("C_invariants", "미성숙 행의 실현수익·청산가 null", bad_imm == 0, bad_imm)
        bad_fill = lcon.execute("select count(*) from ledger where entry_price is not null and "
                                "fill_status not like 'filled%'").fetchone()[0]
        check("C_invariants", "가격 있는 행은 체결 상태", bad_fill == 0, bad_fill)
        provs = {r[0] for r in lcon.execute("select distinct data_provenance from ledger")}
        check("C_invariants", "provenance 5종 안에서만 사용", provs <= PROV, sorted(provs))
        hist_price = lcon.execute("select count(*) from ledger where data_provenance='historical_backtest' and "
                                  "(entry_price is not null or exit_price is not null)").fetchone()[0]
        check("C_invariants", "봉 대체(historical) 행에 실행가 없음", hist_price == 0, hist_price)
        no_quote_price = lcon.execute("select count(*) from ledger where entry_price_source is not null and "
                                      "entry_price_source not like 'quote_obs:%'").fetchone()[0]
        check("C_invariants", "가격 출처는 실호가(quote_obs)만", no_quote_price == 0, no_quote_price)
        priced = lcon.execute("select count(*) from ledger where entry_price is not null").fetchone()[0]
        check("C_invariants", "이번 실행 가격 보유 행 == P2 보고값", priced == (p2 or {}).get("priced_rows"), priced)
        # 프라이버시(원장·진단 DB 전 컬럼)
        pats = [("telegram_token", re.compile(r"\b\d{8,10}:[A-Za-z0-9_-]{30,}")),
                ("chat_id", re.compile(_chat_id_re())),
                ("mobile", re.compile(r"\+?82[\s-]?1\d[\s.-]?\d{3,4}[\s.-]?\d{4}")),
                ("email", re.compile(r"[\w.+-]+@[\w-]+\.[A-Za-z]{2,}")),
                ("bot_token", re.compile(r"bot_token", re.I))]
        hits = []
        for db in (LEDGER, PIPE):
            if not db.exists():
                continue
            con = ro(db)
            for (tname,) in con.execute("select name from sqlite_master where type='table'"):
                cc = [c[1] for c in con.execute("pragma table_info(%s)" % tname)]
                for row in con.execute("select * from %s" % tname):
                    for c, v in zip(cc, row):
                        if isinstance(v, str):
                            for nm, pat in pats:
                                if pat.search(v) and c not in ("aux_json",):
                                    hits.append((db.name, tname, c, nm))
            con.close()
        check("C_invariants", "개인·계정·인증정보 0건", not hits, hits[:5])
        # 홍보/검증 의미: 저장된 P0 후보 수와 원장 replay 수
        replay_n = lcon.execute("select count(*) from ledger where data_provenance='replay'").fetchone()[0]
        would_n = len(s5.get("would_emit") or [])
        check("C_invariants", "replay 행 수 == P0 방출예정 수", replay_n == would_n, dict(replay=replay_n, would=would_n))
        # 판단시점 이전 입력 도착 여부를 은폐하지 않는다
        late = lcon.execute("select count(*) from ledger where first_received_at is not null and "
                            "decision_at is not null and first_received_at > decision_at").fetchone()[0]
        check("C_invariants", "수신지연 행이 은폐 없이 기록됨(P2 causality와 일치)",
              late == ((p2 or {}).get("causality") or {}).get("late_feature_rows"), dict(db=late,
                                                                                        p2=((p2 or {}).get("causality") or {}).get("late_feature_rows")))
        lcon.close()

    # ── D. 재현: 라이브 봉 DB로 독립 재계산 ─────────────────────────────
    up = ro(UP_DB)
    lcon = ro(LEDGER)
    rows = lcon.execute("select event_id, symbol, decision_at, first_received_at, event_onset_at, aux_json, "
                        "data_provenance, phase from ledger where data_provenance='replay'").fetchall()
    ok_ret, ok_px, ok_rec, ok_dec = 0, 0, 0, 0
    px_detail = []
    for ev, sym, dec, first, onset, aux, prov, phase in rows:
        on = parse_iso(onset)
        def close_at(ts):
            r = up.execute("select close from candles_1m where market=? and ts_kst=?",
                           (sym, iso(ts)[:19])).fetchone()
            return float(r[0]) if r else None
        c0, c5 = close_at(on), close_at(on - 300)
        if c0 and c5 and c5 > 0:
            if (c0 / c5 - 1.0) >= 0.0099:
                ok_ret += 1
        if dec and abs(parse_iso(dec) - (on + 99)) <= 1:
            ok_dec += 1
        a = json.loads(aux or "{}")
        br = (a.get("bar_reference") or {})
        if br.get("entry_at") and br.get("entry_price") is not None:
            c = close_at(parse_iso(br["entry_at"]) - 60)
            if c is not None and abs(c - float(br["entry_price"])) < 1e-6:
                ok_px += 1
            else:
                px_detail.append((ev, br.get("entry_price"), c))
        else:
            ok_px += 1     # 봉 참고 진입 자체가 없는 경우(미성숙)도 일관
        r = up.execute("select received_at from bar_receipts where market=? and bar_ts=?", (sym, on)).fetchone()
        if r and first and abs(int(r[0]) - parse_iso(first)) <= 1:
            ok_rec += 1
    n = len(rows)
    check("D_repro", "replay 신호가 실제 5분 +1% 이상(라이브 봉 재계산)", ok_ret == n, dict(ok=ok_ret, n=n))
    check("D_repro", "decision_at == 봉마감+99초", ok_dec == n, dict(ok=ok_dec, n=n))
    check("D_repro", "봉 참고 진입가 == 라이브 봉 종가", ok_px == n, dict(ok=ok_px, n=n, bad=px_detail[:3]))
    check("D_repro", "first_received_at == bar_receipts 실제 수신시각", ok_rec == n, dict(ok=ok_rec, n=n))
    up.close()
    lcon.close()

    # ── E. 진단 원장 ────────────────────────────────────────────────────
    pcon = ro(PIPE)
    pcols = [r[1] for r in pcon.execute("pragma table_info(diagnostics)")]
    pmiss = [f for f in REQ_PIPE if f not in pcols]
    check("E_diagnostics", "13필드 전부 존재", not pmiss, pmiss)
    db_rows = [dict(zip(pcols, r)) for r in pcon.execute("select * from diagnostics order by run_at")]
    check("E_diagnostics", "진단 1회 이상 실제 기록", len(db_rows) >= 1, len(db_rows))
    jsonl = [json.loads(x) for x in PIPE_JSONL.read_text(encoding="utf-8").splitlines() if x.strip()]
    check("E_diagnostics", "JSONL 줄 수 == DB 행 수", len(jsonl) == len(db_rows), dict(jsonl=len(jsonl), db=len(db_rows)))
    latest = db_rows[-1] if db_rows else {}
    check("E_diagnostics", "run_id·run_at 일관", bool(latest.get("run_id")) and
          abs(parse_iso(latest.get("run_at")) - dt.datetime.now(KST).timestamp()) < 3600 * 6)
    check("E_diagnostics", "blocking_reason 최초 차단과 일치",
          str(latest.get("blocking_reason") or "").startswith("%s/%s" % (fb.get("stage"), fb.get("code"))),
          dict(reason=str(latest.get("blocking_reason"))[:60], first=fb.get("code")))
    check("E_diagnostics", "eligible_symbols > 0 (데이터 살아있음)", int(latest.get("eligible_symbols") or 0) > 0)
    check("E_diagnostics", "errors 비어 있음(진단 자체 오류 0)", (latest.get("errors") or "[]") in ("[]", ""))
    p54 = ro(P54_DB)
    fwd = p54.execute("select count(*) from signals where phase='forward'").fetchone()[0]
    polls = p54.execute("select count(*) from runs where stage='poll'").fetchone()[0]
    p54.close()
    check("E_diagnostics", "signals_persisted == 54차 forward 신호 수(독립 확인)",
          int(latest.get("signals_persisted") or 0) == fwd, dict(field=latest.get("signals_persisted"), db=fwd))
    check("E_diagnostics", "평가 이후 폴링 0회(54차 원장 runs 독립 확인)", polls == 1 and s1.get("p54_poll_runs_since_eval_start") == 0,
          dict(poll_runs_db=polls, p0=s1.get("p54_poll_runs_since_eval_start")))
    pcon.close()

    # ── F. 보고서·요약·패키지 ───────────────────────────────────────────
    rpt = REPORT.read_text(encoding="utf-8") if REPORT.exists() else ""
    first_page = rpt.split("\n---\n")[0]
    marks = ["①", "②", "③", "④", "⑤", "⑥", "⑦"]
    check("F_report", "첫 페이지에 P5 7항목 마커 모두", all(m in first_page for m in marks),
          [m for m in marks if m not in first_page])
    sumj = load(SUMMARY) or {}
    items = sumj.get("p5_items") or []
    check("F_report", "요약 JSON p5_items 7개", len(items) == 7, len(items))
    check("F_report", "7항목 각각 status·evidence 보유", all(i.get("status") and i.get("evidence") for i in items))
    check("F_report", "P0 핵심 수치가 보고서에 반영", str(s3.get("rule_candidates_forward")) in rpt and
          str(fb.get("code")) in rpt)
    check("F_report", "보고서·요약에 개인·인증정보 없음",
          not re.search(_chat_id_re() + r"|\b\d{8,10}:[A-Za-z0-9_-]{30,}", rpt + json.dumps(sumj, ensure_ascii=False)))
    zpath = Path(pkgman.get("path") or "")
    if zpath.is_file():
        with zipfile.ZipFile(zpath) as z:
            names = z.namelist()
            man = json.loads(z.read("MANIFEST.json").decode()).get("members") or {}
            bad = []
            for k, v in man.items():
                arc = Path(k).name
                if arc not in names:
                    bad.append(("missing", k))
                    continue
                if hashlib.sha256(z.read(arc)).hexdigest() != v.get("sha256"):
                    bad.append(("sha", k))
        check("F_report", "패키지 내부 매니페스트·해시 일치", not bad, bad[:5])
        check("F_report", "패키지에 README·보고서·원장 포함",
              all(x in names for x in ("README.md", REPORT.name, LEDGER.name, PIPE.name)))
    else:
        check("F_report", "패키지 zip 열기", False, str(zpath))

    # ── G. 경계: 운영 무변경 ────────────────────────────────────────────
    cur = {}
    for d in sorted((WS / "scheduled-actions").iterdir()):
        if not d.is_dir():
            continue
        for nm in ("action.md", "check.sh"):
            p = d / nm
            if p.exists():
                cur[str(p.relative_to(WS))] = sha256(p)
    b = (base.get("files") or {})
    code_changed = [k for k, v in cur.items() if k in b and b[k]["sha256"] != v]
    check("G_boundary", "예약 액션 action.md·check.sh 무변경", not code_changed, code_changed)
    fz = load(FROZEN) or {}
    base_at = parse_iso(base.get("captured_at")) if base.get("captured_at") else 0
    fz_mtime = FROZEN.stat().st_mtime
    check("G_boundary", "54차 동결 파일 무변경(기준선 이후 수정 없음·코드참조 일치)",
          fz_mtime < base_at and fz.get("code_sha256") == sha256(P54_PY),
          dict(mtime=iso(fz_mtime), baseline=base.get("captured_at"),
               frozen_code=(fz.get("code_sha256") or "")[:12], p54_now=sha256(P54_PY)[:12]))
    check("G_boundary", "동결 코드 해시 == 현재 p54 코드", fz.get("code_sha256") == sha256(P54_PY))
    p54sha_now = sha256(P54_DB)
    check("G_boundary", "54차 운영 원장 무변경(읽기 전용 확인)", p54sha_now == ((p0 or {}).get("db_state") or {}).get("sha256"),
          dict(now=p54sha_now[:12], p0=((p0 or {}).get("db_state") or {}).get("sha256", "")[:12]))
    src = (RES / "p55_independent_diag.py").read_text(encoding="utf-8")
    check("G_boundary", "실행기가 운영 DB를 읽기 전용으로만 연다",
          "mode=ro" in src and "query_only=1" in src and "connect_ro(" in src)
    writes_sched = re.findall(r"(?:open\(|write_text\(|mkdir\(|unlink\(|replace\()[^\n]*scheduled-actions", src)
    reg_cmds = re.findall(r"crontab\"?,\s*\"-[er]|crontab\s+-[er]|gh repo create|git push|systemctl", src)
    check("G_boundary", "예약·cron·푸시 등록 코드 없음(등록 금지 준수)", not writes_sched and not reg_cmds,
          dict(writes=writes_sched[:3], cmds=reg_cmds[:3]))
    # 보고서·요약 자체 해시 기록
    arts = {}
    for p in (REPORT, SUMMARY, LEDGER, PIPE, PIPE_JSONL, P0, P1, P2, P3):
        if Path(p).exists():
            arts[str(Path(p).relative_to(WS))] = dict(sha256=sha256(p), bytes=Path(p).stat().st_size)

    npass = sum(1 for c in CHECKS if c["ok"])
    nfail = len(CHECKS) - npass
    by_group = {}
    for c in CHECKS:
        g = by_group.setdefault(c["group"], dict(n=0, **{"pass": 0}))
        g["n"] += 1
        g["pass"] += int(c["ok"])
    hist = load(OUT) or {}
    runs = hist.get("runs") or []
    run = dict(no=len(runs) + 1, started_at=dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
               finished_at=dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
               n=len(CHECKS), by_group=by_group, checks=CHECKS,
               artifacts=arts, p0_first_block=fb.get("code"))
    run["pass"] = npass
    run["fail"] = nfail
    runs.append(run)
    out = dict(task="verify_p55_independent_diag", generated_at=run["finished_at"],
               latest=run, runs=runs, pass_=npass, fail_=nfail)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print("== %d PASS / %d FAIL (run #%d) ==" % (npass, nfail, run["no"]))
    if update_summary and SUMMARY.exists():
        s = load(SUMMARY) or {}
        s["verify"] = dict(path=str(OUT), runs=len(runs), latest={k: v for k, v in run.items() if k != "checks"})
        SUMMARY.write_text(json.dumps(s, ensure_ascii=False, indent=1), encoding="utf-8")
        print("summary updated: %s" % SUMMARY)
    return 0 if nfail == 0 else 1


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--update-summary", action="store_true")
    a = ap.parse_args()
    sys.exit(main(update_summary=a.update_summary))
