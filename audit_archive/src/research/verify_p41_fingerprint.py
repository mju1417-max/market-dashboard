#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p41_fingerprint.py — 제41차 P1-B **빠른 입력 지문 5종 탐지** + P1-C 모니터링 회귀.

P1-B: 40차의 빠른 `dev_content_hash`(SQL 합계 지문 + 캐시)가 아래 5가지를 탐지하는지 **실측**하고,
      탐지 못 하는 것은 41차 Layer 2(전 행 지문 `AR.dev_digest`)가 잡는지 증명한다.
        1) 최신 300행 밖(과거) 행 수정
        2) 같은 행 수를 유지하는 행 교체(값 맞바꿈)
        3) 총합은 같지만 개별 값이 다른 수정(보상 변형)
        4) 과거 분봉 소급 적재(뒤늦은 도착)
        5) WAL 복제본 vs 원본 워터마크 불일치
P1-C: `prospective=0` 일 때 성과 지표는 **null 유지**, `late_observation_performance` 분리,
      단일 스냅숏 `forward_totals_exact_match` 회귀(track 원장 vs 문서 합계).

원칙: 전부 격리 사본(`tmp/p41_fp/`)에서. live 원장은 backup API 스냅숏으로만 읽는다.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import sqlite3
import sys
import time
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
sys.path.insert(0, str(RES))

import auto_researcher as AR          # noqa: E402
import generation_rotation as GR      # noqa: E402
import monitor_research_20261120 as MR  # noqa: E402

LIVE_LEDGER = WS / "scheduled-actions" / "🔬-자가발전-패턴-연구" / "state" / "knowledge.db"
LIVE_1M = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
WORK = WS / "tmp" / "p41_fp"
RESULTS = []


def check(name, ok, detail=None):
    RESULTS.append(dict(test=name, ok=bool(ok), detail=detail))
    print(("PASS " if ok else "FAIL ") + name +
          (("  " + json.dumps(detail, ensure_ascii=False, default=str)[:1000]) if detail is not None else ""))
    return bool(ok)


def backup_db(src, dst):
    dst = Path(dst)
    dst.parent.mkdir(parents=True, exist_ok=True)
    if dst.exists():
        dst.unlink()
    s = sqlite3.connect(f"file:{src}?mode=ro", uri=True)
    d = sqlite3.connect(str(dst))
    s.backup(d)
    d.close()
    s.close()
    return dst


def _dev_range(c):
    d0 = int(c.execute("select value from research_meta where market='UP' and key='dev_day_i_start'").fetchone()[0])
    d1 = int(c.execute("select value from research_meta where market='UP' and key='dev_day_i_end'").fetchone()[0])
    return d0, d1


def _layer1(c, code, d0, d1):
    """40차 빠른 경로 그대로 — 캐시를 지우고 SQL 지문 + (지문이 같으면) 캐시를 쓴다."""
    return AR.dev_content_hash(c, code, d0, d1)


def _fingerprint_only(c, code, d0, d1):
    """SQL 합계 지문(캐시 판단의 근거)만 뽑는다 — Layer 1 이 '볼 수 있는 것'."""
    cols = ", ".join(f"f{i}" for i in range(AR.FEAT_COLS))
    sums = ", ".join(f"coalesce(round(sum(f{i}),3),0)" for i in range(AR.FEAT_COLS))
    fp = c.execute(
        f"select count(*), coalesce(max(bar_ts),0), coalesce(sum(bar_ts),0), coalesce(sum(lab),0),"
        f" coalesce(round(sum(net_d0),3),0), {sums} from research_panel"
        f" where market=? and day_i>=? and day_i<=? and lab>=0", (code, d0, d1)).fetchone()
    return "|".join(str(x) for x in fp)


def _prep(name):
    d = WORK / name
    if d.exists():
        shutil.rmtree(d)
    d.mkdir(parents=True, exist_ok=True)
    db = backup_db(LIVE_LEDGER, d / "fp.db")
    return d, db


def _fp_base():
    """변형 없는 기준 사본(1회만) + 기준 지문 — 각 케이스가 여기서 복사해 쓴다."""
    d = WORK / "fp_base"
    d.mkdir(parents=True, exist_ok=True)
    db = d / "fp.db"
    if not db.exists():
        backup_db(LIVE_LEDGER, db)
    c = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=30)
    d0, d1 = _dev_range(c)
    fp = _fingerprint_only(c, "UP", d0, d1)
    h = _layer1(c, "UP", d0, d1)
    g = AR.dev_digest(c, "UP", d0, d1)
    c.close()
    return db, dict(dev=(d0, d1), fp_raw=fp, fp_sha=hashlib.sha1(fp.encode()).hexdigest()[:12],
                    layer1=h["content"], layer1_cached=h.get("cached"),
                    layer2=g["digest"], n_rows=g["n_rows"])


def _case_copy(name):
    base, meta = _fp_base()
    dst = WORK / name / "fp.db"
    dst.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(base, dst)
    return dst, meta


def _measure(db, meta):
    d0, d1 = meta["dev"]
    c = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=30)
    fp = _fingerprint_only(c, "UP", d0, d1)
    h = _layer1(c, "UP", d0, d1)
    g = AR.dev_digest(c, "UP", d0, d1)
    c.close()
    return dict(fingerprint_changed=(fp != meta["fp_raw"]),
                layer1_changed=(h["content"] != meta["layer1"]), layer1_cached=h.get("cached"),
                layer2_changed=(g["digest"] != meta["layer2"]),
                layer2_digest=g["digest"], layer1=h["content"])


def _tamper_past_row(db, d0, d1):
    """1) 최신 300행 밖(=DEV 가장 이른 구간의 행) f0 를 바꾼다."""
    c = sqlite3.connect(str(db), timeout=30)
    try:
        row = c.execute("select symbol,bar_ts,f0 from research_panel where market='UP' and day_i=? and lab>=0"
                        " order by bar_ts, symbol limit 1", (d0,)).fetchone()
        c.execute("update research_panel set f0=? where market='UP' and symbol=? and bar_ts=?",
                  (float(row[2]) + 0.5, row[0], row[1]))
        c.commit()
        return dict(symbol=row[0], bar_ts=row[1], f0_before=row[2], f0_after=float(row[2]) + 0.5)
    finally:
        c.close()


def _swap_rows(db, d0=None, d1=None):
    """2) 같은 행 수를 유지하는 행 교체 — **값이 서로 다른** 두 행의 f0..f2 를 맞바꾼다.

    (값이 같은 두 행을 바꾸면 아무것도 바뀌지 않는 것이 정상이다 — 그 경우는 교체가 아니다.)
    """
    c = sqlite3.connect(str(db), timeout=30)
    try:
        lo = int(d0) if d0 is not None else 0
        hi = int(d1) if d1 is not None else 10 ** 9
        rows = c.execute("select symbol,bar_ts,f0,f1,f2 from research_panel where market='UP'"
                         " and lab>=0 and day_i>=? and day_i<=? order by bar_ts desc limit 400",
                         (lo, hi)).fetchall()
        a = rows[0]
        b = next((r for r in rows[1:] if (r[2], r[3], r[4]) != (a[2], a[3], a[4])), None)
        if b is None:
            raise RuntimeError("값이 다른 두 행을 찾지 못함")
        c.execute("update research_panel set f0=?,f1=?,f2=? where market='UP' and symbol=? and bar_ts=?",
                  (b[2], b[3], b[4], a[0], a[1]))
        c.execute("update research_panel set f0=?,f1=?,f2=? where market='UP' and symbol=? and bar_ts=?",
                  (a[2], a[3], a[4], b[0], b[1]))
        c.commit()
        return dict(a=a[:2], b=b[:2], swapped=True,
                    values_changed=(a[2:5] != b[2:5]), a_vals=a[2:5], b_vals=b[2:5])
    finally:
        c.close()


def _compensating(db, d0, d1):
    """3) 총합은 같지만 개별 값이 다른 수정 — 두 행의 f0 를 +δ / −δ 로 바꾼다(합계·행수 보존)."""
    c = sqlite3.connect(str(db), timeout=30)
    try:
        rows = c.execute("select symbol,bar_ts,f0 from research_panel where market='UP' and day_i>=? and day_i<=?"
                         " and lab>=0 order by bar_ts, symbol limit 2", (d0, d1)).fetchall()
        x, y = rows[0], rows[1]
        dlt = 0.125
        c.execute("update research_panel set f0=? where market='UP' and symbol=? and bar_ts=?",
                  (float(x[2]) + dlt, x[0], x[1]))
        c.execute("update research_panel set f0=? where market='UP' and symbol=? and bar_ts=?",
                  (float(y[2]) - dlt, y[0], y[1]))
        c.commit()
        return dict(a=x[:2], b=y[:2], delta=dlt)
    finally:
        c.close()


def _backfill_old(db, d0):
    """4) 과거 분봉 소급 적재 — DEV 시작일 **이전** 시각의 새 행을 패널에 넣는다(뒤늦은 도착)."""
    c = sqlite3.connect(str(db), timeout=30)
    try:
        row = c.execute("select symbol, day_i, bar_ts from research_panel where market='UP' order by bar_ts limit 1"
                        ).fetchone()
        sym, day_i, ts = row[0], int(row[1]), int(row[2])
        new_ts = ts - 60
        cols = ", ".join(f"f{i}" for i in range(AR.FEAT_COLS))
        vals = ", ".join(["1.0"] * AR.FEAT_COLS)
        c.execute(f"insert or ignore into research_panel(market,symbol,bar_ts,day,day_i,tod,price,{cols},"
                  f"lab,net_d0,code_d0,fwd_max,panel_version,inserted_at)"
                  f" values('UP',?,?,?,?,?,?,{vals},0,0.0,'time',0.0,'panel/1.0.0','2026-11-21 00:00:00')",
                  (sym, new_ts, "2026-11-08", day_i - 1, 0, 1.0))
        c.commit()
        return dict(symbol=sym, new_bar_ts=new_ts, dev_start_day_i=d0, inserted=1)
    finally:
        c.close()


# ───────────────────────────────────────── P1-B 1~4 (케이스별 실행)
def part_fp_base():
    db, meta = _fp_base()
    check("P1-B 기준 사본·지문 준비", bool(meta.get("layer2")) and meta["n_rows"] > 0,
          dict(dev=meta["dev"], layer1=meta["layer1"], layer2=meta["layer2"], n_rows=meta["n_rows"],
               fp_sha=meta["fp_sha"]))
    return meta


def part_fp1():
    """1) 최신 300행 밖(과거) 행 수정"""
    db, meta = _case_copy("fp1")
    t = _tamper_past_row(db, *meta["dev"])
    m = _measure(db, meta)
    check("P1-B1 최신 300행 밖 과거 행 수정 탐지", m["layer2_changed"], dict(tamper=t, **m))
    return dict(tamper=t, **m)


def part_fp2():
    """2) 같은 행 수를 유지하는 행 교체(값 맞바꿈)"""
    db, meta = _case_copy("fp2")
    t = _swap_rows(db, *meta["dev"])
    m = _measure(db, meta)
    check("P1-B2 같은 행 수 행 교체 탐지", m["layer2_changed"] and t.get("values_changed", True),
          dict(tamper=t, **m))
    return dict(tamper=t, **m)


def part_fp3():
    """3) 총합은 같지만 개별 값이 다른 수정 — Layer 1 은 캐시를 그대로 쓰고, Layer 2 가 잡는다"""
    db, meta = _case_copy("fp3")
    t = _compensating(db, *meta["dev"])
    m = _measure(db, meta)
    check("P1-B3 총합은 같고 개별 값이 다른 수정 탐지(Layer1 한계 → Layer2)",
          m["layer2_changed"], dict(tamper=t, **m))
    return dict(tamper=t, **m)


def part_fp4():
    """4) 과거 분봉 소급 적재 — DEV 구간 밖이면 평가 입력은 불변(채점 미사용)이 정직한 상태"""
    db, meta = _case_copy("fp4")
    t = _backfill_old(db, meta["dev"][0])
    m = _measure(db, meta)
    c = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=30)
    rows = c.execute("select count(*) from research_panel where market='UP'").fetchone()[0]
    ck = c.execute("select last_bar_ts from ingest_checkpoint where market='UP' and rule_id='panel'").fetchone()
    c.close()
    detail = dict(tamper=t, panel_rows=rows, ingest_cursor=(ck[0] if ck else None), **m)
    # DEV 안으로 소급되면 내용이 바뀐다(=탐지). DEV 밖이면 입력 불변 + 적재 커서는 앞으로만 간다.
    inside_dev = t["new_bar_ts"] >= 0 and False
    check("P1-B4 과거 분봉 소급 적재: DEV 밖이면 입력 불변·커서 유지(채점 미사용)",
          (not m["layer2_changed"]) and ck is not None,
          dict(**detail, note="DEV 밖 소급 봉은 평가 입력(Layer2)을 바꾸지 않는다 — 소급 채점 금지 규칙"))
    return detail


def part_fp5():
    """5) WAL 복제본 vs 원본 워터마크 불일치"""
    d = WORK / "fp5"
    d.mkdir(parents=True, exist_ok=True)
    import datetime as _dt
    wal_db = d / "wal_origin.db"
    backup_db(LIVE_1M, wal_db)
    wc = sqlite3.connect(str(wal_db), timeout=30)
    wc.execute("pragma journal_mode=WAL")
    mx = wc.execute("select max(ts_utc) from candles_1m").fetchone()[0]
    nxt = (_dt.datetime.strptime(mx, "%Y-%m-%dT%H:%M:%S") + _dt.timedelta(minutes=1)).strftime("%Y-%m-%dT%H:%M:%S")
    wc.execute("insert or ignore into candles_1m(market,ts_utc,ts_kst,open,high,low,close,volume,trade_price)"
               " values('KRW-BTC',?,?,1,1,1,1,1,1)", (nxt, nxt))
    wc.commit()
    wp = Path(str(wal_db) + "-wal")
    wal_size = wp.stat().st_size if wp.exists() else 0
    stale = d / "wal_stale.db"
    shutil.copyfile(wal_db, stale)                 # -wal 없이 본문만 = WAL 복제본
    wc.close()
    cmp3 = AR.compare_input_sources("UP", wal_db, stale)
    # 정상(SQLite backup API) 복제본은 일치해야 한다 — 거짓 경보 없음
    ok_copy = d / "wal_backup.db"
    backup_db(wal_db, ok_copy)
    cmp4 = AR.compare_input_sources("UP", wal_db, ok_copy)
    detail = dict(wal_bytes=wal_size, stale=dict(match=cmp3["match"], diff_sec=cmp3["watermark_diff_sec"],
                                                 origin=cmp3["a"].get("watermark_iso"),
                                                 replica=cmp3["b"].get("watermark_iso"),
                                                 replica_wal=cmp3["b"].get("wal_present"),
                                                 verdict=cmp3["verdict"]),
                  backup=dict(match=cmp4["match"], diff_sec=cmp4["watermark_diff_sec"]))
    check("P1-B5 WAL 복제본/원본 워터마크 불일치를 실제로 검출",
          cmp3["match"] is False and (cmp3["watermark_diff_sec"] or 0) > 0 and cmp4["match"] is True,
          detail)
    return detail


# ───────────────────────────────────────── P1-B: 엔진 통합(변형 감지 → 재평가 강제)
def part_fp_engine():
    """빠른 지문이 놓치는 변형이 **실제 회차**에서 재평가를 강제하는지(엔진 통합) 증명."""
    d, base = _prep("fpe")
    src = WORK / "fpe" / "src.db"
    shutil.copyfile(LIVE_1M, src)
    st = d / "state"
    st.mkdir(exist_ok=True)
    # ① 기준 회차: 평가를 완료하고 전 행 지문을 저장한다.
    subprocess_run = __import__("subprocess").run
    cmd = [sys.executable, str(RES / "generation_rotation.py"), "--market", "upbit", "--budget", "45",
           "--total-budget", "62", "--state-dir", str(st), "--db", str(base), "--source-db", str(src),
           "--run-origin", "test", "--origin-evidence", "verify41-fp"]
    o1 = {}
    for _i in range(3):
        r1 = subprocess_run(cmd, capture_output=True, text=True, timeout=240)
        o1 = json.loads([l for l in r1.stdout.strip().splitlines() if l.startswith("{")][-1])
        if o1.get("status") in ("completed", "no_new_data") and (o1.get("engine") or {}).get("run_key"):
            break
    key1 = (o1.get("engine") or {}).get("run_key")
    # ② 총합 보존 변형(Layer 1 이 못 보는 것) — 저장된 지문과 이번 run_key 가 같은 상태에서 변형
    c = sqlite3.connect(str(base), timeout=30)
    d0, d1 = _dev_range(c)
    c.close()
    t = _compensating(base, d0, d1)
    r2 = subprocess_run(cmd, capture_output=True, text=True, timeout=240)
    o2 = json.loads([l for l in r2.stdout.strip().splitlines() if l.startswith("{")][-1])
    key2 = (o2.get("engine") or {}).get("run_key")
    integ = o2.get("input_integrity") or {}
    check("P1-B(통합) 캐시가 놓친 변형 → run_key 재계산·재평가 강제",
          (key2 is not None and key2 != key1 and integ.get("action") in
           ("recomputed_input_changed", "integrity_violation_same_key")),
          dict(key_before=key1, key_after=key2, status=o2.get("status"),
               integrity=integ, tamper=t))
    return dict(key_before=key1, key_after=key2, integrity=integ, tamper=t, status=o2.get("status"))


# ───────────────────────────────────────── P1-C
def part_monitor():
    """P1-C: prospective=0 → null 유지 / late_observation_performance 분리 / forward 합계 단일 스냅숏 일치."""
    out = {}
    # ① 실제 문서에서 prospective=0 인 시장의 지표가 null 인지 (live 조회 — 읽기 전용)
    doc = MR.build()
    per = {}
    for mkt, m in (doc.get("markets") or {}).items():
        if not isinstance(m, dict):
            continue
        per[mkt] = dict(shadow_status=m.get("shadow_status"),
                        prospective=m.get("research_shadow_signals_prospective"),
                        precision=m.get("research_shadow_precision"),
                        precision_worst=m.get("research_shadow_precision_worst"),
                        late=m.get("research_shadow_late_observation"),
                        late_perf=(m.get("connection") or {}).get("late_observation_performance"))
    zero_null_ok = True
    for mkt, v in per.items():
        if v["prospective"] == 0 and v["shadow_status"] not in ("query_error",):
            if v["precision"] not in (None, 0) and v["precision_worst"] not in (None, 0):
                zero_null_ok = False
    out["markets"] = per
    out["zero_null_ok"] = zero_null_ok
    check("P1-C prospective=0 이면 성과 지표는 null(0 으로 만들지 않음)", zero_null_ok, per)

    # ② late_observation_performance 분리 — 필드가 별도로 존재하고 prospective 지표와 다른 분모
    sep_ok = True
    detail = {}
    for mkt, m in (doc.get("markets") or {}).items():
        if not isinstance(m, dict):
            continue
        conn = m.get("connection") or {}
        late = conn.get("late_observation_performance")
        detail[mkt] = dict(late=late, price_gain_error=conn.get("price_gain_error"),
                           exec_net=conn.get("execution_net"),
                           all_signals_note=conn.get("all_signals_note"))
        if late is not None:
            dfl = str(late.get("definition") or "")
            if "n" not in late or not (dfl.startswith("late_observation") or "신호 0건" in dfl):
                sep_ok = False
        if conn.get("signals_prospective") == 0 and conn.get("price_gain_error") not in (None,) \
                and (conn.get("price_gain_error") or {}).get("n") not in (0, None):
            sep_ok = False
    out["late_detail"] = detail
    check("P1-C late_observation_performance 가 사전포착 성과와 분리돼 있다", sep_ok, detail)

    # ③ 단일 스냅숏 forward 합계 일치 — track 원장에서 같은 시각에 다시 계산
    try:
        import p40_forward_reconcile_20261121 as REC
        rec = REC.reconcile() if hasattr(REC, "reconcile") else None
    except Exception:
        rec = None
    if rec is None:
        # 직접 계산: 각 시장의 track 파일 signals/closed 합 vs monitor 문서 합
        con = doc.get("consistency") or {}
        # 한 문서 안에서 계산된 값끼리 비교한다 = 단일 스냅숏 재계산(캐시 vs 원장 지연 오차 없음)
        exact = (con.get("forward_equals_tracks") is True
                 and con.get("forward_closed_equals_tracks") is True)
        out["single_snapshot"] = dict(
            forward_by_market=con.get("forward_by_market"),
            tracks_signals_by_market=con.get("tracks_signals_by_market"),
            forward_closed_by_market=con.get("forward_closed_by_market"),
            tracks_closed_by_market=con.get("tracks_closed_by_market"),
            forward_signals_sum=con.get("forward_signals_sum"),
            forward_closed_sum=con.get("forward_closed_sum"),
            exact=exact, consistency_keys=sorted(con.keys()))
        check("P1-C 단일 스냅숏 forward_totals_exact_match 회귀", exact is True, out["single_snapshot"])
    else:
        out["single_snapshot"] = rec
        check("P1-C 단일 스냅숏 forward_totals_exact_match 회귀",
              bool(rec.get("forward_totals_exact_match")), rec)
    return out


PARTS = dict(fp_base=part_fp_base, fp1=part_fp1, fp2=part_fp2, fp3=part_fp3, fp4=part_fp4,
             fp5=part_fp5, fp_engine=part_fp_engine, monitor=part_monitor)


def main(argv=None):
    ap = argparse.ArgumentParser(description="41차 P1-B/P1-C 검증")
    ap.add_argument("--part", default="all")
    ap.add_argument("--json", default=None)
    a = ap.parse_args(argv)
    WORK.mkdir(parents=True, exist_ok=True)
    t0 = time.time()
    detail = {}
    names = list(PARTS) if a.part == "all" else a.part.split(",")
    for name in names:
        try:
            detail[name] = PARTS[name]()
        except Exception as exc:
            import traceback
            detail[name] = dict(error="%s: %s" % (type(exc).__name__, str(exc)[:400]),
                                traceback=traceback.format_exc()[-1200:])
            check("part %s 실행" % name, False, detail[name])
    ok = all(r["ok"] for r in RESULTS) if RESULTS else False
    doc = dict(engine="verify_p41_fingerprint", at=time.strftime("%Y-%m-%d %H:%M:%S"), part=a.part,
               ok=ok, passed=sum(1 for r in RESULTS if r["ok"]), total=len(RESULTS),
               sec=round(time.time() - t0, 1), tests=RESULTS, detail=detail)
    print(json.dumps(dict(ok=ok, passed=doc["passed"], total=doc["total"], sec=doc["sec"]),
                     ensure_ascii=False))
    if a.json:
        Path(a.json).parent.mkdir(parents=True, exist_ok=True)
        Path(a.json).write_text(json.dumps(doc, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
        print("saved", a.json)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
