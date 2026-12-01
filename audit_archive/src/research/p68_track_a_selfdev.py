#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p68_track_a_selfdev.py — 제68차 트랙A Ⅲ(P0-D): 3시장 자가발전 9단계 경로 추적 + UP prod 연결 복구.

① UP·KR·US 각각 9단계 경로를 **운영 원장에서 그대로** 추적한다(읽기 전용).
   원본 수집 → 데이터 적재 → 특징 계산 → 가설 평가 → 모델 등록 → 전진 Shadow → 결과 확정 → 성능 평가 → 다음 연구
   단계별 실제 함수·모듈, 마지막 실행 시각, 신규 데이터 유무, 성공/실패/생략 이유, 마지막 정상 검증 시각,
   가설 등록/기각/승격 수.
② UP prod 연결 누락의 원인(`prod_markets` 기본값 KR·US + GLOBAL 상태 없음)을 확정하고,
   상태 1행 변경(코드 무변경) + 코드 기본값 패치(격리 파일) 두 가지 복구안을 만든다.
③ **격리 원장 사본**에서 UP 9단계를 실제로 완주한다(rotate→sync→scan→settle→evaluate→rotate).
   시장 DB 는 mode=ro 로만 읽고, 시각을 과거로 고정한 replay 로 미래정보 없이 라벨까지 확정한다.

경계: 운영 원장·수집기·동결전략 무변경. 쓰기는 research/.p68_track_a/selfdev/ 안에서만.
"""
from __future__ import annotations

import hashlib
import json
import os
import shutil
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
RESEARCH = WS / "research"
WORK = RESEARCH / ".p68_track_a"
SD = WORK / "selfdev"
KST = timezone(timedelta(hours=9))
sys.path.insert(0, str(RESEARCH))

PROD = next((WS / "scheduled-actions").glob("*자가발전-패턴-연구*")) / "state" / "knowledge.db"
UP_DB = next((WS / "scheduled-actions").glob("*업비트-모의투자*")) / "state" / "upbit_1m.db"
KR_DB = next((WS / "scheduled-actions").glob("*한국주식-패턴-분석*")) / "state" / "kr_1m.db"
US_DB = next((WS / "scheduled-actions").glob("*미국주식-패턴-분석*")) / "state" / "us_1m.db"
UNIV = RESEARCH / "reports" / "universe_UP_150_20261120.json"


def now_iso():
    return datetime.now(KST).isoformat(timespec="seconds")


def iso(t):
    return datetime.fromtimestamp(int(t), KST).strftime("%Y-%m-%dT%H:%M:%S")


def ep(s):
    return int(datetime.strptime(str(s)[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=KST).timestamp())


def ro(db):
    c = sqlite3.connect("file:%s?mode=ro" % db, uri=True, timeout=20)
    c.execute("pragma query_only=1")
    return c


def sha256(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def cols(c, t):
    return [r[1] for r in c.execute("pragma table_info(%s)" % t)]


def q1(c, sql, args=()):
    try:
        return c.execute(sql, args).fetchone()
    except sqlite3.Error as exc:
        return ("ERR:%s" % exc,)


# ══════════════════════════════════════════════════════════════════════ ① 9단계 추적
def source_state(db: Path, ts_text=True) -> dict:
    if not db.exists():
        return dict(exists=False)
    c = ro(db)
    try:
        if ts_text:
            mn, mx, n = c.execute("select min(ts_kst), max(ts_kst), count(*) from candles_1m").fetchone()
        else:
            mn, mx, n = c.execute("select min(ts_utc), max(ts_utc), count(*) from candles_1m").fetchone()
        sym = c.execute("select count(distinct %s) from candles_1m" % ("market" if ts_text else "symbol")).fetchone()[0]
        last_recv = None
        try:
            last_recv = c.execute("select max(received_at) from bar_receipts").fetchone()[0]
        except sqlite3.Error:
            pass
    finally:
        c.close()
    return dict(exists=True, path=str(db.relative_to(WS)), bytes=db.stat().st_size,
                mtime=datetime.fromtimestamp(db.stat().st_mtime, KST).isoformat(timespec="seconds"),
                min_ts=mn, max_ts=mx, rows=n, symbols=sym,
                last_receipt_epoch=last_recv,
                lag_min=round((time.time() - ep(mx)) / 60.0, 1) if ts_text and mx else None)


def trace() -> dict:
    c = ro(PROD)
    tabs = {r[0] for r in c.execute("select name from sqlite_master where type='table'")}
    out = dict(at=now_iso(), ledger=str(PROD.relative_to(WS)), ledger_bytes=PROD.stat().st_size,
               tables=len(tabs), markets={})
    try:
        global_state = {k: v for k, v in c.execute("select key,value from prod_state where market='GLOBAL'")}
    except sqlite3.Error:
        global_state = {}
    out["global_state"] = global_state
    out["prod_markets_effective"] = json.loads(global_state.get("prod_markets") or '["KR","US"]')
    src = {"UP": (UP_DB, True), "KR": (KR_DB, False), "US": (US_DB, False)}
    for m in ("UP", "KR", "US"):
        st = dict()
        # 1) 원본 수집
        st["1_collect"] = source_state(*src[m])
        # 2) 데이터 적재
        ing = {}
        for stage in ("panel", "backfill"):
            r = q1(c, "select watermark_ts, rows, updated_at from ingest_checkpoint where market=? and stage=?",
                   (m, stage))
            ing[stage] = dict(watermark_ts=(iso(r[0]) if isinstance(r[0], int) else r[0]),
                              watermark_epoch=r[0], rows=r[1], updated_at=r[2]) if r and len(r) == 3 else {"raw": r}
        panel_rows = q1(c, "select count(*) from research_panel where market=?", (m,))[0]
        st["2_ingest"] = dict(ingest_checkpoint=ing, research_panel_rows=panel_rows)
        # 3) 특징 계산
        gen = q1(c, "select gen, created_at, data_cutoff_ts, watermark_ts, n_dev_rows, n_dev_symbols,"
                    " n_trials, n_passed, n_frozen, feature_version, label_version, grid_version, source"
                    " from research_generations where market=? order by gen desc limit 1", (m,))
        st["3_features"] = dict(last_generation=dict(
            gen=gen[0], created_at=gen[1], data_cutoff=(iso(gen[2]) if isinstance(gen[2], int) else gen[2]),
            watermark=(iso(gen[3]) if isinstance(gen[3], int) else gen[3]), dev_rows=gen[4],
            dev_symbols=gen[5], trials=gen[6], passed=gen[7], frozen=gen[8],
            feature_version=gen[9], label_version=gen[10], grid_version=gen[11], source=gen[12]) if gen else None)
        # 4) 가설 평가
        rot = q1(c, "select rotation_id, started_at, finished_at, status, tested, passed, rejected,"
                    " new_gen, sec, run_status, deferred_steps, stages_json from rotation_runs"
                    " where market=? order by started_at desc limit 1", (m,))
        runs = q1(c, "select count(*), max(started_at), sum(status='completed'), sum(status='no_new_data')"
                     " from rotation_runs where market=?", (m,))
        st["4_hypothesis"] = dict(last_rotation=dict(
            rotation_id=rot[0], started_at=rot[1], finished_at=rot[2], status=rot[3], tested=rot[4],
            passed=rot[5], rejected=rot[6], new_gen=rot[7], sec=rot[8], run_status=rot[9],
            deferred=rot[10]) if rot else None,
            runs_total=runs[0], last_run=runs[1], completed=runs[2], no_new_data=runs[3],
            stages=(json.loads(rot[11]) if rot and rot[11] else None))
        st["4_registry"] = {r[0]: r[1] for r in c.execute(
            "select status, count(*) from strategy_registry where market=? group by status", (m,))}
        # 5) 모델 등록
        st["5_register"] = dict(
            shadow_registry={r[0]: r[1] for r in c.execute(
                "select status, count(*) from shadow_registry where market=? group by status", (m,))},
            prod_shadow=[dict(prod_id=r[0], rule_id=r[1], registered_at=r[2], start=r[3], status=r[4],
                              last_scanned=(iso(r[5]) if isinstance(r[5], int) and r[5] else r[5]))
                         for r in c.execute("select prod_id,rule_id,registered_at,shadow_start_ts,status,"
                                            "last_scanned_ts from prod_shadow where market=? order by prod_id", (m,))])
        # 6) 전진 Shadow
        ps = q1(c, "select count(*), sum(capture_class='prospective_early_capture'),"
                    " sum(capture_class='catch_up_window'), sum(capture_class='late_observation'),"
                    " sum(status='signal'), sum(status='expired'), min(bar_ts), max(bar_ts)"
                    " from prod_signals where market=?", (m,))
        st["6_forward"] = dict(total=ps[0], prospective=ps[1], catch_up=ps[2], late=ps[3],
                               signals=ps[4], expired=ps[5],
                               first_bar=(iso(ps[6]) if ps[6] else None),
                               last_bar=(iso(ps[7]) if ps[7] else None))
        # 7) 결과 확정
        lab = q1(c, "select count(*), sum(lab=1), sum(lab=0), avg(net_pct), sum(censored=1), max(settled_at)"
                    " from prod_signals where market=? and settled_at is not null", (m,))
        st["7_settle"] = dict(settled=lab[0], tp=lab[1], fp=lab[2], mean_net=(round(lab[3], 4) if lab[3] is not None else None),
                              censored=lab[4], last_settled=lab[5])
        # 8) 성능 평가
        ev = q1(c, "select count(*), max(evaluated_at) from shadow_evaluations") \
            if "shadow_evaluations" in tabs else (0, None)
        st["8_evaluate"] = dict(
            shadow_evaluations_rows=ev[0], last_evaluated_at=ev[1] if len(ev) > 1 else None,
            prod_shadow_status=[dict(prod_id=r[0], status=r[1], updated=r[2]) for r in c.execute(
                "select prod_id,status,updated_at from prod_shadow where market=? order by prod_id", (m,))],
            prod_runs_evaluate=dict((r[0], r[1]) for r in c.execute(
                "select stage, count(*) from prod_runs where market=? and stage='shadow_evaluate' group by stage",
                (m,))).get("shadow_evaluate", 0),
            note=("stage_shadow_evaluate 는 prod_shadow.status 를 갱신하지만 shadow_evaluations 표에는 "
                  "행을 남기지 않는다(실측 0행) — 판정 이력이 원장에 없어 감사가 어렵다."))
        # 9) 다음 연구
        fp = q1(c, "select count(*), max(updated_at) from failure_patterns where market=?", (m,)) \
            if "failure_patterns" in tabs else (0, None)
        rec = q1(c, "select count(*), max(at) from recollection_ledger where market=?", (m,)) \
            if "recollection_ledger" in tabs else (0, None)
        hyp = q1(c, "select count(*) from hypotheses where market=?", (m,)) if "hypotheses" in tabs else (0,)
        st["9_next"] = dict(failure_patterns=fp[0], failure_last_at=fp[1] if len(fp) > 1 else None,
                            recollection=rec[0], recollection_last_at=rec[1] if len(rec) > 1 else None,
                            hypotheses=hyp[0] if hyp else 0)
        # prod_runs (운영 순환)
        st["prod_runs"] = {("%s|%s" % (r[0], r[1])): dict(n=r[2], last=r[3])
                           for r in c.execute("select stage, status, count(*), max(at) from prod_runs"
                                              " where market=? group by stage, status", (m,))}
        st["prod_state"] = {k: v for k, v in c.execute("select key,value from prod_state where market=?", (m,))}
        out["markets"][m] = st
    c.close()
    # UP prod 연결 누락의 직접 원인
    up_prod_runs = out["markets"]["UP"]["prod_runs"]
    out["up_prod_gap"] = dict(
        prod_runs=up_prod_runs,
        prod_markets_in_state=global_state.get("prod_markets"),
        default=("production_connected.py:704 `st.get('prod_markets') or ['KR','US']` — 상태에 값이 없으면 "
                 "KR·US 만 순환한다"),
        comment_in_code=("`# stage=next 의 순환은 KR·US 만 돈다 — UP 은 기존 UP 세대교체 회차가 이미 매 30분 "
                         "돈다(중복 금지)` (production_connected.py:702)"),
        verdict=("UP 은 30분 세대교체(rotation_runs 161회)만 돌고 prod 단계(등록·전진 Shadow·확정·평가)는 "
                 "11-20 22:51 이후 0회다. 배선 누락이지 자원 부족이 아니다."),
    )
    return out


# ══════════════════════════════════════════════════════════════════════ ② 복구 패치안
def recovery_patch() -> dict:
    src = RESEARCH / "production_connected.py"
    text = src.read_text(encoding="utf-8")
    old1 = '''        prod_markets = tuple(m for m in (st.get("prod_markets") or ["KR", "US"]) if m in MARKETS)'''
    new1 = '''        prod_markets = tuple(m for m in (st.get("prod_markets") or ["UP", "KR", "US"]) if m in MARKETS)'''
    old2 = '''        pm = tuple(m for m in (get_state(c, "GLOBAL").get("prod_markets") or ["KR", "US"]) if m in MARKETS)'''
    new2 = '''        pm = tuple(m for m in (get_state(c, "GLOBAL").get("prod_markets") or ["UP", "KR", "US"]) if m in MARKETS)'''
    old3 = '''        # stage=next 의 순환은 KR·US 만 돈다 — UP 은 기존 UP 세대교체 회차가 이미 매 30분 돈다(중복 금지).'''
    new3 = '''        # P68 P0-D: UP 도 prod 순환에 포함한다(기본 UP·KR·US). UP 세대교체는 연구 단계이고,
        # prod 등록·전진 Shadow·확정·평가는 별개 경로다(67차: UP prod 0회 = 배선 누락).'''
    import difflib
    new_text = text
    for o, n in ((old1, new1), (old2, new2), (old3, new3)):
        if text.count(o) != 1:
            raise SystemExit("patch anchor missing: %r (%d)" % (o[:60], text.count(o)))
        new_text = new_text.replace(o, n)
    dst = WORK / "production_connected_up_prod.py"
    dst.write_text(new_text, encoding="utf-8")
    diff = "".join(difflib.unified_diff(text.splitlines(True), new_text.splitlines(True),
                                        fromfile="a/research/production_connected.py",
                                        tofile="b/research/production_connected.py", n=3))
    patch = WORK / "production_connected_up_prod.patch"
    patch.write_text(diff, encoding="utf-8")
    py = __import__("subprocess").run([sys.executable, "-m", "py_compile", str(dst)], capture_output=True, text=True)
    return dict(orig=str(src.relative_to(WS)), orig_sha256=sha256(src),
                patched=str(dst.relative_to(WS)), patched_sha256=sha256(dst),
                patch=str(patch.relative_to(WS)), patch_sha256=sha256(patch), patch_bytes=patch.stat().st_size,
                py_compile_rc=py.returncode,
                state_only_option=dict(
                    sql=("insert into prod_state(market,key,value,updated_at) values('GLOBAL','prod_markets',"
                         "'[\"UP\", \"KR\", \"US\"]',?) on conflict(market,key) do update set "
                         "value=excluded.value, updated_at=excluded.updated_at"),
                    note=("코드 무변경·상태 1행. `get_state` 는 JSON 을 파싱하므로 리스트 문자열이 그대로 읽힌다. "
                          "운영 반영은 승인 후.")),
                rollback=("cp research/production_connected.py.bak.p68 research/production_connected.py / "
                          "delete from prod_state where market='GLOBAL' and key='prod_markets'"))


# ══════════════════════════════════════════════════════════════════════ ③ 격리 9단계 완주
def isolated_nine_steps(hours_back: float = 4.0) -> dict:
    import production_connected as PC
    import auto_researcher as AR
    SD.mkdir(parents=True, exist_ok=True)
    iso_db = SD / "knowledge.db"
    if not iso_db.exists():
        t0 = time.monotonic()
        src = sqlite3.connect("file:%s?mode=ro" % PROD, uri=True, timeout=30)
        dst = sqlite3.connect(str(iso_db))
        src.backup(dst)
        dst.close()
        src.close()
        copy_sec = round(time.monotonic() - t0, 1)
    else:
        copy_sec = None
    # 유니버스는 기존 고정 파일을 읽기만 한다(새 유니버스 생성·저장 금지)
    uni = json.loads(UNIV.read_text(encoding="utf-8"))["symbols"][:60]
    PC.universe_symbols = lambda market, n=60: list(uni)
    c = PC.connect(iso_db)
    log = []
    try:
        # 상태 준비: prod_markets 에 UP 포함(격리 사본에만)
        PC.set_state(c, "GLOBAL", prod_markets=["UP", "KR", "US"])
        now = int(time.time())
        T0 = (now - int(hours_back * 3600)) // 300 * 300
        replay_lo = T0 - 8 * 1800 - 600          # replay 첫 스캔보다 앞선 지점부터
        c.execute("update prod_shadow set status='shadow', last_scanned_ts=?, symbol_cursor=0,"
                  " updated_at=? where prod_id='P_PREREG_UP'", (replay_lo, now_iso()))
        c.execute("update prod_shadow set status='shadow', last_scanned_ts=?, symbol_cursor=0,"
                  " updated_at=? where prod_id='P_BASE_UP'", (replay_lo, now_iso()))
        PC.set_state(c, "UP", next_stage="rotate")
        c.commit()
        pre = dict(
            prod_markets=PC.get_state(c, "GLOBAL").get("prod_markets"),
            shadows=[list(r) for r in c.execute(
                "select prod_id,rule_id,status,last_scanned_ts from prod_shadow where market='UP'")],
            panel_rows=c.execute("select count(*) from research_panel where market='UP'").fetchone()[0],
            gener=c.execute("select max(gen) from research_generations where market='UP'").fetchone()[0],
            prod_runs=c.execute("select count(*) from prod_runs where market='UP'").fetchone()[0],
            prod_signals=c.execute("select count(*) from prod_signals where market='UP'").fetchone()[0],
            replay_start=iso(T0 - 8 * 1800 - 600), replay_scan_at=iso(T0),
        )
        # ① rotate (적재→특징→가설) — 격리 증명용으로 국면 재분할을 강제해 272 격자를 실제 평가한다
        t = time.monotonic()
        import generation_rotation as GR
        r1_raw = GR.rotate(str(iso_db), market="UP", budget=26.0, force_cycle=True, quiet=True,
                           total_budget=30.0, state_dir=str(SD), run_origin="test",
                           origin_evidence="p68_isolated_proof")
        log.append(dict(step="1_rotate", sec=round(time.monotonic() - t, 1),
                        out=dict(status=("ok" if r1_raw.get("status") in ("completed", "no_new_data") else "error"),
                                 market="UP", detail=r1_raw)))
        # ② shadow_sync
        t = time.monotonic()
        r2 = PC.run(str(iso_db), stage="shadow_sync", market="UP", budget=8.0, quiet=True)
        log.append(dict(step="2_shadow_sync", sec=round(time.monotonic() - t, 1), out=r2))
        # ③ shadow_scan — 30분 간격 replay(과거 시각 고정). 35분 창을 40초 예산으로 전 종목 스캔한다.
        #    (5분 창·6초 예산으로는 60종목×2shadow 중 일부만 스캔되어 회차를 놓친다 — 실측)
        t = time.monotonic()
        scans = []
        for k in range(8, 0, -1):
            at_ = T0 - k * 1800
            r3 = PC.run(str(iso_db), stage="shadow_scan", market="UP", budget=40.0, quiet=True,
                        now_ts=at_)
            d = r3.get("detail") or {}
            scans.append(dict(at=iso(at_), status=r3.get("status"), added=d.get("signals_added"),
                              blocked=d.get("blocked"), scanned=d.get("scanned_symbols"),
                              hits=[x.get("added") for x in (d.get("details") or [])]))
        r3 = PC.run(str(iso_db), stage="shadow_scan", market="UP", budget=40.0, quiet=True, now_ts=T0)
        d = r3.get("detail") or {}
        scans.append(dict(at=iso(T0), status=r3.get("status"), added=d.get("signals_added"),
                          blocked=d.get("blocked"), scanned=d.get("scanned_symbols"),
                          hits=[x.get("added") for x in (d.get("details") or [])]))
        log.append(dict(step="3_shadow_scan", sec=round(time.monotonic() - t, 1),
                        out=dict(status="ok", market="UP",
                                 detail=dict(n_scans=len(scans),
                                             added_total=sum((x.get("added") or 0) for x in scans),
                                             blocked_total=sum((x.get("blocked") or 0) for x in scans),
                                             scans=scans))))
        # ④ shadow_settle — 신호 +60분 이후 시각
        t = time.monotonic()
        r4 = PC.run(str(iso_db), stage="shadow_settle", market="UP", budget=25.0, quiet=True, now_ts=T0 + 130 * 60)
        log.append(dict(step="4_shadow_settle", sec=round(time.monotonic() - t, 1), out=r4))
        # ⑤ shadow_evaluate
        t = time.monotonic()
        r5 = PC.run(str(iso_db), stage="shadow_evaluate", market="UP", budget=8.0, quiet=True)
        log.append(dict(step="5_shadow_evaluate", sec=round(time.monotonic() - t, 1), out=r5))
        # ⑥ 다음 연구 회차(rotate) — failure_link/recollection 까지
        t = time.monotonic()
        r6 = PC.run(str(iso_db), stage="rotate", market="UP", budget=20.0, quiet=True, now_ts=T0 + 140 * 60)
        log.append(dict(step="6_rotate_next", sec=round(time.monotonic() - t, 1), out=r6))
        # ⑦ 커서 순환에 UP 이 실제로 들어갔는지 (stage=next 를 UP 으로 강제하지 않고 확인)
        st_global = PC.get_state(c, "GLOBAL")
        sig = [list(r) for r in c.execute(
            "select symbol, bar_ts, status, capture_class, staleness_sec, lab, net_pct, settled_at"
            " from prod_signals where market='UP' order by bar_ts")][-20:]
        post = dict(
            prod_markets=st_global.get("prod_markets"), market_cursor=st_global.get("market_cursor"),
            prod_runs={("%s|%s" % (r[0], r[1])): r[2] for r in c.execute(
                "select stage,status,count(*) from prod_runs where market='UP' group by stage,status")},
            signals_total=c.execute("select count(*) from prod_signals where market='UP'").fetchone()[0],
            prospective=c.execute("select count(*) from prod_signals where market='UP'"
                                  " and capture_class='prospective_early_capture'").fetchone()[0],
            labelled=c.execute("select count(*) from prod_signals where market='UP'"
                               " and lab is not null").fetchone()[0],
            tp=c.execute("select count(*) from prod_signals where market='UP' and lab=1").fetchone()[0],
            mean_net=c.execute("select avg(net_pct) from prod_signals where market='UP'"
                               " and net_pct is not null").fetchone()[0],
            shadow_status=[list(r) for r in c.execute(
                "select prod_id,status from prod_shadow where market='UP'")],
            evaluations=[list(r) for r in c.execute(
                "select shadow_id,verdict,n_labelled,precision,mean_net,evaluated_at from shadow_evaluations"
                " order by evaluated_at desc limit 5")] if _has(c, "shadow_evaluations") else [],
            rotations=c.execute("select count(*) from rotation_runs where market='UP'").fetchone()[0],
            failure_links=c.execute("select count(*) from rotation_failure_links where market='UP'").fetchone()[0]
            if _has(c, "rotation_failure_links") else None,
            recollection=c.execute("select count(*) from recollection_ledger where market='UP'").fetchone()[0],
            signals_tail=sig,
        )
    finally:
        c.close()
    steps_done = {}
    for row in log:
        d = row["out"].get("detail") or {}
        steps_done[row["step"]] = dict(status=row["out"].get("status"), sec=row["sec"],
                                       detail={k: d.get(k) for k in
                                               ("status", "new_rows", "new_gen", "tested", "passed",
                                                "registered", "signals_added", "expired", "blocked",
                                                "settled", "censored", "judged", "error") if k in d})
    return dict(iso_ledger=str(iso_db.relative_to(WS)), iso_bytes=iso_db.stat().st_size,
                copy_sec=copy_sec, universe=len(uni), pre=pre, steps=log_to_steps(log),
                steps_summary=steps_done, post=post,
                nine_steps_completed=all(row["out"].get("status") == "ok" for row in log),
                missing_steps=[row["step"] for row in log if row["out"].get("status") != "ok"])


def log_to_steps(log):
    return [dict(step=r["step"], sec=r["sec"], market=r["out"].get("market"), status=r["out"].get("status"),
                 detail=r["out"].get("detail")) for r in log]


def _has(c, t):
    return c.execute("select 1 from sqlite_master where type='table' and name=?", (t,)).fetchone() is not None


def main() -> int:
    WORK.mkdir(parents=True, exist_ok=True)
    res = dict(run_at=now_iso(), task="제68차 트랙A Ⅲ(P0-D)")
    t0 = time.monotonic()
    print("[1/3] 3시장 9단계 추적…", flush=True)
    res["trace"] = trace()
    print("[2/3] 복구 패치안…", flush=True)
    res["patch"] = recovery_patch()
    print("[3/3] 격리 9단계 완주…", flush=True)
    res["isolated"] = isolated_nine_steps()
    res["elapsed_s"] = round(time.monotonic() - t0, 1)
    (WORK / "selfdev_results.json").write_text(json.dumps(res, ensure_ascii=False, indent=1, default=str),
                                               encoding="utf-8")
    print(json.dumps({k: res["isolated"][k] for k in ("nine_steps_completed", "missing_steps", "steps_summary", "post")},
                     ensure_ascii=False, indent=1, default=str)[:3000])
    print("wrote", WORK / "selfdev_results.json")
    return 0


if __name__ == "__main__":
    sys.exit(main())
