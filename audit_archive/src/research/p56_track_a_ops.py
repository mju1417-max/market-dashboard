#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""p56_track_a_ops.py — 제56차 트랙A P4(장기 검증 운영 구조) + P5(7·8) 실측 정리

읽기 전용이다. 운영 원장(state/prospective_shadow.db)은 `mode=ro` 로만 열고, 수집기·동결 파라미터·
예약 check.sh 는 해시만 계산한다(쓰기 0). 산출은 research/.p56_track_a/p4_ops.json 하나다.

담는 것
  · P5-7: 신규 미래 Shadow 거래 수(프로스펙티브 시작 이후) · 실제 호가 완전 관측 수 · 신호/진입/청산 수
  · P4: 예약 분할 수집 vs 별도 상주 호스트 비교(비용·연속성·재시작 누락·보존) + 실측 근거
  · P4: 14일 아카이브 구축 완료 상태 vs 자동 적재 가동 여부 분리
  · P5-8: 데이터 손실(회차·tick 누락) · 429=0 · CPU(elapsed_ms·격리 tick 자원) · 저장량 · 운영 무변경 증명
  · P0-2: run_source '기록값' vs '예약 위상 추정값' 구분 표

실행: python3 research/p56_track_a_ops.py
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

RES = Path("<WORKSPACE>/research")
sys.path.insert(0, str(RES))
import p55_prospective_shadow_runner as R  # noqa: E402

ROOT = RES / ".p56_track_a"
OUT = ROOT / "p4_ops.json"
WS = Path("<WORKSPACE>")
LIVE = WS / "scheduled-actions" / "🔬-p1-p2-독립-shadow-전진" / "state" / "prospective_shadow.db"
ACTION = WS / "scheduled-actions" / "🔬-p1-p2-독립-shadow-전진"
UP = WS / "scheduled-actions" / "📈-업비트-모의투자-분석"
UP_DB = UP / "state" / "upbit_1m.db"
ARCHIVE = RES / ".p55_followup_a" / "archive_14d.db"
ARCHIVE_JSON = RES / ".p55_followup_a" / "p4_archive.json"
MIRROR = RES / ".p55_prospective" / "prospective_shadow.db"
FROZEN = RES / ".p54_shadow" / "frozen_prototypes.json"
P54 = RES / "p54_track_b_precursor_chasing.py"
TASK_START = time.mktime(time.strptime("2026-11-22 12:11:00", "%Y-%m-%d %H:%M:%S"))


def sha(p):
    try:
        return hashlib.sha256(Path(p).read_bytes()).hexdigest()
    except Exception:  # noqa: BLE001
        return None


def mtime(p):
    try:
        return time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(Path(p).stat().st_mtime))
    except Exception:  # noqa: BLE001
        return None


def ro(p):
    return sqlite3.connect("file:%s?mode=ro" % p, uri=True, timeout=10)


def cursor_429():
    """수집기 cursor 의 누적 429 와 Shadow tick 이 기록한 delta 합(둘 다 읽기 전용)."""
    out = dict(http_429_total=None, last_http_429_count=None, tick_delta_sum=None)
    try:
        c = json.loads((UP / "state" / "collector_cursor.json").read_text(encoding="utf-8"))
        out["http_429_total"] = c.get("http_429_total")
        out["last_http_429_count"] = c.get("last_http_429_count")
    except Exception as e:  # noqa: BLE001
        out["error"] = type(e).__name__
    try:
        con = ro(LIVE)
        out["tick_delta_sum"] = con.execute("select coalesce(sum(ops_429_delta),0) from ticks").fetchone()[0]
        out["tick_429_max"] = con.execute("select max(ops_429_total) from ticks").fetchone()[0]
        con.close()
    except Exception as e:  # noqa: BLE001
        out["tick_error"] = type(e).__name__
    return out


def shadow_state():
    con = ro(LIVE)
    q = lambda s, a=(): con.execute(s, a).fetchall()  # noqa: E731
    meta = dict(q("select key,value from meta"))
    start = meta.get("prospective_start_at")
    ticks = q("select tick_id,run_at,run_source,round_at,decision_at,elapsed_ms,signals_emitted,entries_filled,"
              "exits_filled,exits_filled_persisted,exit_count_match,ws_messages,ws_orderbooks,ws_candles,"
              "live_quote_symbols,rule_candidates,gate_pass_frozen,causality_violations,budget_blocked,"
              "cooldown_blocked,duplicate_blocked,tick_gap_min,errors,blocking_reason,partial_exits,exits_checked,"
              "exit_no_quote,exit_stale_quote,exit_insufficient_depth from ticks order by run_at")
    led = q("select count(*), sum(case when exit_price is not null then 1 else 0 end),"
            " sum(coalesce(exit_filled_krw,0)), sum(coalesce(cum_realized_pnl_krw,0)),"
            " sum(coalesce(partial_exit_krw,0)) from ledger where data_provenance=?", (R.PROV,))[0]
    rounds = q("select count(*),min(round_at),max(round_at) from rounds")[0]
    dup = q("select round_at,count(*) c from rounds group by 1 having c>1")
    rej = q("select count(*) from rejections")[0][0]
    ev = q("select count(*) from events")[0][0]
    fills = q("select count(*) from exit_fills")[0][0]
    sig_after_start = q("select count(*) from ledger where data_provenance=? and decision_at>=?",
                        (R.PROV, start))[0][0] if start else None
    gap_bad = [t for t in ticks if (t[21] or 0) > 12]
    err_ticks = [t for t in ticks if (t[22] or "[]") not in ("[]", "", None)]
    # 회차 커버리지: 시작 이후 5분 회차 수 대비 실제 평가된 회차
    exp_rounds = None
    if start:
        s0 = int(R.parse_iso(start) // 300 * 300)
        s1 = int(R.parse_iso(ticks[-1][1]) // 300 * 300) if ticks else s0
        exp_rounds = max(0, (s1 - s0) // 300 + 1)
    pipe = q("select coalesce(sum(rows_built),0),coalesce(sum(universe),0),coalesce(sum(bars_at_round),0),"
             "coalesce(sum(rule_candidates),0),coalesce(sum(gate_pass_frozen),0) from ticks")[0]
    ws_obs = sum((t[12] or 0) for t in ticks)          # ws_orderbooks
    ws_msgs = sum((t[11] or 0) for t in ticks)         # ws_messages
    live_q = sum((t[14] or 0) for t in ticks)          # live_quote_symbols
    el = sorted([t[5] for t in ticks if t[5] is not None])
    con.close()
    pct = lambda a, f: a[min(len(a) - 1, int(len(a) * f))] if a else None  # noqa: E731
    return dict(
        db=str(LIVE), db_bytes=Path(str(LIVE)).stat().st_size,
        wal_bytes=(Path(str(LIVE) + "-wal").stat().st_size if Path(str(LIVE) + "-wal").exists() else 0),
        prospective_start_at=start, ticks=len(ticks), first_tick=(ticks[0][1] if ticks else None),
        last_tick=(ticks[-1][1] if ticks else None), tick_span_min=(
            round((R.parse_iso(ticks[-1][1]) - R.parse_iso(ticks[0][1])) / 60.0, 1) if len(ticks) > 1 else 0),
        rounds=dict(evaluated=rounds[0], first=rounds[1], last=rounds[2], expected_since_start=exp_rounds,
                    missing=max(0, (exp_rounds or 0) - rounds[0]) if exp_rounds else None,
                    duplicates=len(dup)),
        p5_7=dict(new_shadow_trades=int(led[0] or 0), closed=int(led[1] or 0),
                  new_shadow_trades_after_start=int(sig_after_start or 0),
                  entries_filled=sum((t[7] or 0) for t in ticks),
                  signals_emitted=sum((t[6] or 0) for t in ticks),
                  exits_filled=sum((t[8] or 0) for t in ticks),
                  partial_exits=sum((t[24] or 0) for t in ticks),
                  full_quote_observations=dict(ws_orderbook_messages=ws_msgs, orderbook_snapshots=ws_obs,
                                               live_quote_symbols=live_q, exit_quote_checks=sum((t[25] or 0) for t in ticks),
                                               note="진입·청산 후보가 없어 5분 경로는 WS 호가를 구독하지 않았다(0건). "
                                                    "즉 '완전 호가 관측'은 이 경로에서 0건이며, 호가 관측은 별도 WS 2tier 연구 경로에서만 있다."),
                  realized_pnl_krw=float(led[3] or 0), partial_krw=float(led[4] or 0),
                  exit_fills_rows=fills, rejections=rej, events=ev,
                  pipeline=dict(rows_built=int(pipe[0]), universe=int(pipe[1]), bars_at_round=int(pipe[2]),
                                rule_candidates=int(pipe[3]), gate_pass_frozen=int(pipe[4]))),
        p5_8=dict(ops_429=cursor_429(),
                      data_loss=dict(tick_gap_over_12min=len(gap_bad), tick_gaps=[t[21] for t in ticks if t[21] is not None][:20],
                                 missing_rounds=(max(0, (exp_rounds or 0) - rounds[0]) if exp_rounds else None),
                                 error_ticks=len(err_ticks),
                                 error_examples=[(t[0], t[22]) for t in err_ticks[:3]]),
                    cpu=dict(elapsed_ms_n=len(el), p50=pct(el, 0.5), p90=pct(el, 0.9), p99=pct(el, 0.99),
                             max_=max(el) if el else None, mean=round(sum(el) / len(el), 1) if el else None,
                             note="ticks.elapsed_ms 실측(프로덕션 tick). 5분 주기 대비 사용률은 아래 duty_cycle.")),
        tick_rows=[dict(tick_id=t[0], run_at=t[1], run_source=t[2], round_at=t[3], elapsed_ms=t[5],
                    signals=t[6], entries=t[7], exits=t[8], exits_persisted=t[9], exit_count_match=t[10],
                    ws_orderbooks=t[12], rule_candidates=t[15], gate_pass_frozen=t[16],
                    gap_min=t[21], errors=t[22], blocking_reason=t[23]) for t in ticks],
    )


def run_source_split(st):
    """P0-2: '기록값'과 '예약 위상 추정값'을 분리한다.

    기록값 = runner 가 ticks.run_source 에 직접 남긴 값(제55차 후속 수정 이후).
    추정값 = 기록이 없는 이전 tick 을 meta.json 의 예약 위상(last_started_run_at, 5분 그리드)으로 분류한 것.
             같은 회차가 이미 평가됐으면 그 tick 은 수동/검증 실행일 확률이 높다(round_already_evaluated).
    """
    meta = {}
    try:
        meta = json.loads((ACTION / "meta.json").read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001
        pass
    anchor = meta.get("last_started_run_at") or meta.get("next_run_at")
    a = None
    if anchor:
        try:
            a = R.parse_iso(anchor.replace("Z", "+00:00"))
        except Exception:  # noqa: BLE001
            a = None
    rows = []
    for t in st["tick_rows"]:
        rec = t["run_source"]
        if rec:
            rows.append(dict(tick_id=t["tick_id"], run_at=t["run_at"], recorded=rec, estimated=None,
                             confidence="recorded", why="runner 가 ticks.run_source 에 기록"))
            continue
        est, why, conf = "unknown", "예약 위상 정보 없음", "low"
        if a is not None:
            off = (R.parse_iso(t["run_at"]) - a) % 300.0
            off = min(off, 300.0 - off)
            if off <= 120:
                est, why, conf = "scheduled", "예약 5분 그리드에서 %.0f초 이내" % off, "medium"
            else:
                est, why, conf = "manual_or_validation", "예약 그리드와 %.0f초 어긋남" % off, "medium"
        if t.get("blocking_reason") == "round_already_evaluated":
            why += " · 같은 회차 재평가(수동 check 가능성)"
            conf = "medium-low"
        rows.append(dict(tick_id=t["tick_id"], run_at=t["run_at"], recorded=None, estimated=est,
                         confidence=conf, why=why))
    counts = {}
    for r in rows:
        k = r["recorded"] or ("est:" + str(r["estimated"]))
        counts[k] = counts.get(k, 0) + 1
    return dict(anchor=anchor,
                recorded_rows=sum(1 for r in rows if r["recorded"]),
                estimated_rows=sum(1 for r in rows if not r["recorded"]),
                counts=counts,
                note=("기록값은 그대로 신뢰한다. 기록이 없는 구간의 추정은 '예약 위상 ±2분' 기준이며, "
                      "예약 실행 직후 손으로 돌린 check 도 scheduled 로 보일 수 있어 ±1~2건 오차가 가능하다. "
                      "runner 가 기록을 시작한 뒤로는 추정을 쓰지 않는다."),
                rows=rows)


def archive_state():
    built = dict(exists=ARCHIVE.exists(), path=str(ARCHIVE), bytes=(ARCHIVE.stat().st_size if ARCHIVE.exists() else None),
                 mtime=mtime(ARCHIVE), sha256=sha(ARCHIVE), last_ingest=(None), counts={}, auto_ingest=False,
                 auto_ingest_evidence=[])
    if ARCHIVE.exists():
        con = ro(ARCHIVE)
        for t in ("events", "event_identity", "event_features", "quote_snapshots", "fills", "rejections"):
            try:
                built["counts"][t] = con.execute("select count(*) from %s" % t).fetchone()[0]
            except Exception:  # noqa: BLE001
                built["counts"][t] = None
        try:
            built["last_ingest"] = con.execute("select max(at) from prune_log").fetchone()[0]
        except Exception:  # noqa: BLE001
            pass
        con.close()
    if ARCHIVE_JSON.exists():
        try:
            j = json.loads(ARCHIVE_JSON.read_text(encoding="utf-8"))
            built["last_manual_build_at"] = j.get("generated_at")
        except Exception:  # noqa: BLE001
            pass
    # 자동 적재 여부: 예약 액션 어디서도 아카이브를 쓰지 않는다(참조 0) + 파일 mtime 이 마지막 수동 구축 시각과 같다
    refs = []
    for p in (WS / "scheduled-actions").rglob("*"):
        if p.is_file() and not p.name.startswith("."):
            try:
                if "archive_14d" in p.read_text(encoding="utf-8", errors="ignore"):
                    refs.append(str(p))
            except Exception:  # noqa: BLE001
                continue
    built["auto_ingest_evidence"] = [dict(kind="scheduled_action_references", count=len(refs), files=refs[:5]),
                                     dict(kind="mtime_equals_manual_build", value=built["mtime"],
                                          last_manual_build_at=built.get("last_manual_build_at"))]
    built["auto_ingest"] = bool(refs)
    return built


def ops_unchanged():
    """운영 무변경 증명: 이 작업 시작(12:11) 이전 mtime = 이 작업이 건드리지 않았다는 증거."""
    files = {
        "collector_check.sh": UP / "check.sh",
        "collector_analyze_1m.py": UP / "analyze_1m.py",
        "frozen_prototypes.json": FROZEN,
        "p54_frozen_code.py": P54,
        "shadow_check.sh": ACTION / "check.sh",
        "shadow_action.md": ACTION / "action.md",
        "shadow_meta.json": ACTION / "meta.json",
    }
    out = {}
    for k, p in files.items():
        out[k] = dict(path=str(p), sha256=sha(p), mtime=mtime(p),
                      older_than_task_start=(Path(p).stat().st_mtime < TASK_START) if Path(p).exists() else None)
    # 동결 파라미터 해시를 원장 meta 와 대조(파라미터가 그대로인지)
    con = ro(LIVE)
    meta = dict(con.execute("select key,value from meta").fetchall())
    con.close()
    fz = R.frozen()
    try:
        meta_params = json.loads(meta.get("frozen_param_sha256") or "{}")
    except Exception:  # noqa: BLE001
        meta_params = {}
    out["frozen_param_match"] = dict(computed=fz.get("param_sha"), ledger_meta=meta_params,
                                     equal=bool(meta_params == fz.get("param_sha")))
    out["frozen_code_match"] = dict(computed=str(fz.get("code_sha256")), ledger_meta=meta.get("frozen_code_sha256"),
                                    equal=str(fz.get("code_sha256")) == str(meta.get("frozen_code_sha256")))
    # 수집기 DB 는 이번 작업에서 mode=ro 로만 읽었다: 마지막 봉·행 수·429 를 기록(값 자체는 수집기가 계속 늘린다)
    con = ro(UP_DB)
    out["collector_db"] = dict(
        rows=con.execute("select count(*) from candles_1m").fetchone()[0],
        markets=con.execute("select count(distinct market) from candles_1m").fetchone()[0],
        last_bar=con.execute("select max(ts_kst) from candles_1m").fetchone()[0],
        receipts=con.execute("select count(*) from bar_receipts").fetchone()[0])
    con.close()
    try:
        cur = json.loads((UP / "state" / "collector_cursor.json").read_text(encoding="utf-8"))
        out["collector_429"] = dict(http_429_total=cur.get("http_429_total"),
                                    last_http_429_count=cur.get("last_http_429_count"),
                                    last_success_at=cur.get("last_success_at"))
    except Exception as e:  # noqa: BLE001
        out["collector_429"] = dict(error=type(e).__name__)
    out["runner_modified_on_purpose"] = dict(path=str(RES / "p55_prospective_shadow_runner.py"),
                                            sha256=sha(RES / "p55_prospective_shadow_runner.py"),
                                            backup=str(RES / ".bak_p56_pre_p0_20261122.py"),
                                            backup_sha256=sha(RES / ".bak_p56_pre_p0_20261122.py"),
                                            note="P0-1 수정 대상(포지션별 SAVEPOINT). 그 외 운영 파일은 무변경.")
    return out


def storage_cpu(st):
    def du(p):
        tot = 0
        for f in Path(p).rglob("*"):
            if f.is_file():
                try:
                    tot += f.stat().st_size
                except Exception:  # noqa: BLE001
                    pass
        return tot
    el = [t["elapsed_ms"] for t in st["tick_rows"] if t["elapsed_ms"] is not None]
    duty = (sum(el) / 1000.0) / max(1.0, st["tick_span_min"] * 60.0) * 100 if el and st["tick_span_min"] else None
    # 격리 DB 에서 tick 1회 자원 측정(want_ws=False, 쓰기는 .p56_track_a 안에서만)
    import resource
    R.DIAG = ROOT
    d = ROOT / "cpu_probe"
    d.mkdir(parents=True, exist_ok=True)
    db = d / "probe.db"
    for suf in ("", "-wal", "-shm"):
        f = Path(str(db) + suf)
        if f.exists():
            f.unlink()
    r0 = resource.getrusage(resource.RUSAGE_SELF)
    t0 = time.time()
    try:
        out = R.tick(db, d, mode="test", max_sec=20, now=time.time(), want_ws=False, run_source="p56_cpu_probe")
        err = out.get("errors")
    except Exception as e:  # noqa: BLE001
        err = [type(e).__name__ + ":" + str(e)[:160]]
    wall = time.time() - t0
    r1 = resource.getrusage(resource.RUSAGE_SELF)
    cpu = (r1.ru_utime - r0.ru_utime) + (r1.ru_stime - r0.ru_stime)
    return dict(disk=dict(research_total_bytes=du(RES), p56_track_a_bytes=du(ROOT),
                          live_db_bytes=st["db_bytes"], live_db_wal_bytes=st["wal_bytes"],
                          mirror_db_bytes=(MIRROR.stat().st_size if MIRROR.exists() else None),
                          archive_bytes=(ARCHIVE.stat().st_size if ARCHIVE.exists() else None),
                          disk_usage={k: v for k, v in zip(("total", "used", "free"),
                                                           __import__("shutil").disk_usage("<WORKSPACE>"))},
                          disk_note="가상 FS 라 statvfs 값이 비현실적일 수 있다(컨테이너). 실제 증가량은 DB 바이트로 본다."),
                cpu=dict(production_tick_elapsed_ms=dict(n=len(el), p50=(sorted(el)[len(el) // 2] if el else None),
                                                         mean=round(sum(el) / len(el), 1) if el else None,
                                                         max_=max(el) if el else None),
                         duty_cycle_pct=round(duty, 3) if duty is not None else None,
                         isolated_tick=dict(wall_s=round(wall, 2), cpu_s=round(cpu, 3), maxrss_kb=r1.ru_maxrss,
                                            errors=err, note="want_ws=False · .p56_track_a 격리 DB")),
                mirror=dict(path=str(MIRROR), exists=MIRROR.exists(), bytes=(MIRROR.stat().st_size if MIRROR.exists() else None),
                            mtime=mtime(MIRROR)))


def resident_vs_scheduled():
    """P4: 예약 분할 수집 vs 별도 상주 호스트 — 실측 근거 위에서 비교."""
    return dict(
        facts=[
            "이 실행환경의 백그라운드 프로세스(&·setsid)는 셸 종료와 함께 약 4초 내 중단된다(제55차 실측).",
            "그래서 24시간 무중단 상주는 이 환경에서 불가능하고, 예약(5분) 분할 실행만이 0원으로 연속성을 만든다.",
            "예약 분할의 실제 공백은 ticks.tick_gap_min 으로 매 tick 검증된다(>12분이면 watchdog 경보).",
        ],
        options=[
            dict(name="예약 분할(현행)", cost="0원/일(AI 호출 0, 무과금 check.sh)", continuity="5분 tick, 실행 사이 프로세스 없음",
                 restart_loss="스케줄러가 멈추면 tick 이 비고, 다음 tick 이 gap_min 으로 즉시 드러난다(복구 후 watch dog 경보)",
                 retention="append-only SQLite(WAL) + 미러 + 14일 아카이브(수동 적재)", verdict="현행 유지 권고",
                 evidence="이 리포트 P5-8 의 tick gap·누락 회차·오류 tick 수치"),
            dict(name="별도 상주 호스트(외부 VPS/서버)", cost="월 과금(호스트비) — 무료 플랜 제약과 무관하게 돈이 나간다",
                 continuity="연속 WS 수신 가능(수급 5단 호가를 끊김 없이 적재)",
                 restart_loss="프로세스·호스트 재시작 시 그 구간 손실(체크포인트·재연결 필요)",
                 retention="호스트 디스크 관리 필요(백업·프루닝 책임)", verdict="필요성은 인정되나 이번 턴 범위 밖(사용자 승인·비용 필요)",
                 evidence="상주가 필요해지는 지점: 30단 호가·체결의 연속 수집(현재 5분 경로는 후보 없으면 WS 구독 0)"),
        ],
        recommendation=("단기: 예약 분할 유지 + flock/mktemp 래퍼로 중복·충돌 제거(승인 후 check.sh 교체). "
                        "중기: 호가 연속 수집이 필요해지는 시점에 별도 상주 호스트 비용을 사용자에게 제시."),
    )


def main():
    ROOT.mkdir(parents=True, exist_ok=True)
    st = shadow_state()
    out = dict(schema="p56-track-a/p4/1.0.0", at=R.now_iso(), live_db=str(LIVE),
               shadow_state=st, run_source=run_source_split(st), archive=archive_state(),
               ops_unchanged=ops_unchanged(), storage_cpu=storage_cpu(st),
               operating_structure=resident_vs_scheduled(), task_started_at="2026-11-22T12:11:00+09:00",
               writes=dict(live_db=False, collector=False, scheduled_check_sh=False, frozen=False,
                           isolated_only=[str(ROOT)]))
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    print(json.dumps(dict(p5_7=st["p5_7"], data_loss=st["p5_8"]["data_loss"],
                          run_source_counts=out["run_source"]["counts"],
                          archive=dict(built=out["archive"]["exists"], auto_ingest=out["archive"]["auto_ingest"],
                                       counts=out["archive"]["counts"]),
                          frozen_param_equal=out["ops_unchanged"]["frozen_param_match"]["equal"],
                          frozen_code_equal=out["ops_unchanged"]["frozen_code_match"]["equal"],
                          storage=out["storage_cpu"]["disk"], cpu=out["storage_cpu"]["cpu"]["production_tick_elapsed_ms"]),
                     ensure_ascii=False, indent=1)[:4000])
    return 0


if __name__ == "__main__":
    sys.exit(main())
