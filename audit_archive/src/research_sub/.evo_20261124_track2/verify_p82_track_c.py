#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""제82차 트랙C 독립검증 — 동결 규칙·경계·체결/청산·회계·구조 변화·Shadow 드라이런·check 통과.

산출: research/test_results/verify_p82_track_c_20261124.json
사용: python3 verify_p82_track_c.py
"""
from __future__ import annotations

import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
SH = os.path.join(HERE, "shadow")
WS = "<WORKSPACE>"
sys.path.insert(0, SH)
import tg_engine as E            # noqa: E402
import time_gate_shadow as S     # noqa: E402

SRC = f"{WS}/scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_gen3.json"
DB = f"{WS}/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
ACT = f"{WS}/scheduled-actions/🔬-up-시간대-shadow-전진"
OUTP = f"{HERE}/shadow/out"
OUTP2 = f"{HERE}/out"
T = []


def add(tid, name, ok, detail=None):
    T.append(dict(id=tid, test=name, result="PASS" if ok else "FAIL", detail=detail))
    return ok


def kst(y, mo, d, h, mi, s=0):
    import datetime
    return int(datetime.datetime(y, mo, d, h, mi, s,
                                 tzinfo=datetime.timezone(datetime.timedelta(hours=9))).timestamp())


def sha(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def main():
    # ── T1 동결 규칙 파일 == 코드 규칙 ─────────────────────────────────────
    rule_doc = json.load(open(f"{SH}/RULE_v1.json"))
    add("T1", "동결 규칙 파일(RULE_v1.json) == 코드 상수, 해시 일치",
        rule_doc.get("rule_hash") == E.rule_hash() and all(rule_doc.get(k) == E.RULE[k] for k in E.RULE),
        dict(hash=E.rule_hash(), version=E.RULE["version"]))

    # ── T2 경계 8사례 ────────────────────────────────────────────────────
    cases = [
        ("08:59:00 확정", kst(2026, 11, 23, 8, 59, 0), True),
        ("08:59:30 확정(→09:00 실행)", kst(2026, 11, 23, 8, 59, 30), False),
        ("09:00:00", kst(2026, 11, 23, 9, 0), False),
        ("09:00:01", kst(2026, 11, 23, 9, 0, 1), False),
        ("12:59:00", kst(2026, 11, 23, 12, 59), False),
        ("12:59:59 확정(→13:00 실행)", kst(2026, 11, 23, 12, 59, 59), True),
        ("13:00:00", kst(2026, 11, 23, 13, 0), True),
        ("13:00:30", kst(2026, 11, 23, 13, 0, 30), True),
    ]
    res = [(lab, E.gate_decision(E.entry_gate_ts(t))[0], want) for lab, t, want in cases]
    add("T2", "게이트 경계 8사례(09:00 이상 ~ 13:00 미만 차단)",
        all(got == want for _, got, want in res), {lab: dict(allow=got, want=want) for lab, got, want in res})

    # ── T3 게이트는 '진입 가능 시각' 기준(신호 시각 아님) ────────────────────
    #  12:48:25 신호 → 12:49:00 진입가능 → 차단 / 08:59:30 신호 → 09:00:00 진입가능 → 차단
    g1 = E.entry_gate_ts(kst(2026, 11, 23, 12, 48, 25))
    g2 = E.entry_gate_ts(kst(2026, 11, 23, 8, 59, 30))
    g3 = E.entry_gate_ts(kst(2026, 11, 23, 13, 10, 0))
    add("T3", "차단 판정은 실제 진입 가능 시각 기준(신호 시각 아님)",
        (not E.gate_decision(g1)[0]) and (not E.gate_decision(g2)[0]) and E.gate_decision(g3)[0],
        dict(sig_1248_gate=kst(2026, 11, 23, 12, 49), sig_0859_gate=kst(2026, 11, 23, 9, 0), sig_1310_gate=g3))

    # ── T4 예약 러너 = 연구 폴더 코드(같은 함수) ────────────────────────────
    same = (sha(f"{SH}/tg_engine.py") == sha(f"{ACT}/runner/tg_engine.py")
            and sha(f"{SH}/time_gate_shadow.py") == sha(f"{ACT}/runner/time_gate_shadow.py")
            and sha(f"{SH}/RULE_v1.json") == sha(f"{ACT}/runner/RULE_v1.json"))
    add("T4", "예약 러너가 연구 폴더와 바이트 동일(과거 재생·실시간 같은 함수)",
        same, dict(engine=sha(f"{SH}/tg_engine.py")[:12], runner=sha(f"{ACT}/runner/tg_engine.py")[:12]))

    # ── T5 체결 규칙: 진입봉은 decision 이후 시작, 300초 이내 ────────────────
    rep = json.load(open(f"{OUTP}/replay_up_gate.json"))
    rng = np.random.default_rng(82)
    con = S.ro_connect(DB)
    ok5, bad5, n5 = True, [], 0
    syms = [s for s in {r.split("-")[-1] for r in []}]
    # 재생 후보는 저장하지 않으므로, 라이브 스트림 재현 결과로 같은 규칙을 검사한다
    live = S.ro_connect(DB)
    for t in (json.load(open(f"{OUTP}/replay_live_stream.json")).get("sample_checks") or []):
        pass
    src = json.load(open(SRC))
    sigs = [t for t in (src["closed"] + src["open"] + src["pending"]) if t.get("decision_epoch")][:400]
    for t in sigs:
        rows = live.execute("SELECT CAST(strftime('%s', ts_utc) AS INTEGER), open, close FROM candles_1m "
                            "WHERE market=? AND ts_utc >= ? AND ts_utc <= ? ORDER BY ts_utc",
                            (t["symbol"], S.kst_to_utc_text(int(t["decision_epoch"]) - 120),
                             S.kst_to_utc_text(int(t["decision_epoch"]) + 600))).fetchall()
        if not rows:
            continue
        a = np.array([[r[0], r[1], r[2]] for r in rows], float)
        et, ep, why = E.fill_from_bars(a[:, 0], a[:, 1], a[:, 2], int(t["decision_epoch"]))
        if et is None:
            continue
        n5 += 1
        if not (et >= int(t["decision_epoch"]) and et <= int(t["decision_epoch"]) + E.RULE["expiry_sec"]):
            ok5 = False
            bad5.append((t["symbol"], t["decision_epoch"], et))
    add("T5", "체결봉은 decision 이후 시작·300초 이내", ok5, dict(checked=n5, violations=bad5[:5]))

    # ── T6 청산 규칙: 만기 시점 이전 마지막 관측봉 종가, 만기 연장 없음 ──────
    ok6, bad6, n6 = True, [], 0
    for t in sigs[:200]:
        if not t.get("entry_ts_epoch"):
            continue
        ent = int(t["entry_ts_epoch"])
        end = ent + E.RULE["hold_sec"]
        rows = live.execute("SELECT CAST(strftime('%s', ts_utc) AS INTEGER), close FROM candles_1m "
                            "WHERE market=? AND ts_utc >= ? AND ts_utc <= ? ORDER BY ts_utc",
                            (t["symbol"], S.kst_to_utc_text(ent), S.kst_to_utc_text(end + 1800))).fetchall()
        if not rows:
            continue
        a = np.array([[r[0], r[1]] for r in rows], float)
        ex_ts, ex_px, _ = E.exit_from_bars(a[:, 0], a[:, 1], ent)
        if ex_ts is None:
            continue
        n6 += 1
        between = [x for x in a[:, 0] if ex_ts < x <= end]
        if ex_ts > end or between:
            ok6 = False
            bad6.append((t["symbol"], ent, ex_ts, end))
    add("T6", "청산=만기 이전 마지막 관측봉(사후 연장·임의봉 없음)", ok6, dict(checked=n6, violations=bad6[:5]))
    live.close()

    # ── T7 비용 1회(왕복 0.20%) 재계산 ────────────────────────────────────
    ok7, n7, mx = True, 0, 0.0
    ls = json.load(open(f"{OUTP}/replay_live_stream.json"))
    for r in (json.load(open(f"{OUTP}/replay_live_stream.json")).get("rows_sample") or []):
        pass
    # 라이브 원장 634건으로 체결가·손익 독립 재계산
    src_sigs = [t for t in (src["closed"] + src["open"] + src["pending"])
                if t.get("decision_epoch") and t.get("status") == "closed" and t.get("pnl_pct") is not None]
    con2 = S.ro_connect(DB)
    for t in src_sigs[:150]:
        ent = int(t["entry_ts_epoch"]) if t.get("entry_ts_epoch") else None
        if not ent:
            continue
        rows = con2.execute("SELECT open, close FROM candles_1m WHERE market=? AND ts_utc=?",
                            (t["symbol"], S.kst_to_utc_text(ent))).fetchone()
        if not rows:
            continue
        exit_px = float(t["exit_price"])
        net = E.net_pnl_pct(float(rows[0]), exit_px)
        n7 += 1
        mx = max(mx, abs(net - float(t["pnl_pct"])))
        if abs(net - float(t["pnl_pct"])) > 0.02:
            ok7 = False
    con2.close()
    add("T7", "비용 왕복 0.20%만 1회 — 원장 손익 독립 재계산", ok7,
        dict(checked=n7, max_abs_diff=round(mx, 4)))

    # ── T8 포트폴리오 회계 불변식(라이브 스트림 재현) ───────────────────────
    src_sigs_all = [t for t in (src["closed"] + src["open"] + src["pending"]) if t.get("decision_epoch")]
    con3 = S.ro_connect(DB)
    rows = []
    for t in sorted(src_sigs_all, key=lambda x: x["decision_epoch"]):
        ent = int(t["decision_epoch"])
        b = con3.execute("SELECT CAST(strftime('%s', ts_utc) AS INTEGER), open, close FROM candles_1m "
                         "WHERE market=? AND ts_utc >= ? AND ts_utc <= ? ORDER BY ts_utc",
                         (t["symbol"], S.kst_to_utc_text(ent - 60),
                          S.kst_to_utc_text(ent + E.RULE["expiry_sec"] + 60))).fetchall()
        if not b:
            continue
        a = np.array([[r[0], r[1], r[2]] for r in b], float)
        et, ep, _ = E.fill_from_bars(a[:, 0], a[:, 1], a[:, 2], ent)
        if et is None:
            continue
        ex = con3.execute("SELECT CAST(strftime('%s', ts_utc) AS INTEGER), close FROM candles_1m "
                          "WHERE market=? AND ts_utc >= ? AND ts_utc <= ? ORDER BY ts_utc",
                          (t["symbol"], S.kst_to_utc_text(et), S.kst_to_utc_text(et + E.RULE["hold_sec"] + 1800))).fetchall()
        if not ex:
            continue
        e2 = np.array([[r[0], r[1]] for r in ex], float)
        ex_ts, ex_px, _ = E.exit_from_bars(e2[:, 0], e2[:, 1], et)
        if ex_px is None:
            continue
        rows.append((t["symbol"], et, ex_ts, ep, ex_px))
    con3.close()
    sim = E.ArmSim()
    maxopen, ok8 = 0, True
    for sym, et, ex_ts, ep, ex_px in rows:
        sim.consider(sym, et, ex_ts, ep, ex_px)
        maxopen = max(maxopen, len(sim.open))
    sim.finish()
    m = sim.metrics()
    tot = sum(p["notional"] * p["net"] / 100.0 for p in sim.closed)
    ok8 = (maxopen <= E.RULE["slots"]) and abs(tot - m["total_pnl"]) < 1e-3 and sim.cash >= -1e-9
    add("T8", "3슬롯 초과 없음·현금 음수 없음·손익 합계 일치", ok8,
        dict(n=len(rows), max_open=maxopen, total_pnl=m["total_pnl"], recomputed=round(tot, 6), cash=round(sim.cash, 4)))

    # ── T9 구조 변화(차단 → 슬롯 대체) 재현 ────────────────────────────────
    st = rep["windows"]["pre_discovery"]["structure"]
    add("T9", "차단이 슬롯을 비워 뒤 신호가 들어오는 구성 변화 재현",
        st["A_slot_skipped_but_B_entered"] > 0 and st["B_slot_skipped_but_A_entered"] > 0,
        st)

    # ── T10 플라시보: 09~13 창이 24개 4시간 창 중 어디인가 ──────────────────
    P = rep["placebo"]["pre_discovery"]
    add("T10", "플라시보 24창 산출·09~13 순위 기록", P["n_windows"] == 24 and P["target_0913"]["delta_vs_A"] is not None,
        dict(n_better=P["n_better"], n_windows=P["n_windows"], median=P["delta_median"],
             target=P["target_0913"]["delta_vs_A"]))

    # ── T11 라이브 원장 회귀(진입가 일치) ──────────────────────────────────
    rg = ls["regression"]
    add("T11", "실시간 원장과 진입가 회귀(완전 일치)",
        rg["n_entry_price_match"] >= 500 and rg["max_entry_price_abs_diff"] == 0.0,
        dict(match=rg["n_entry_price_match"], max_diff=rg["max_entry_price_abs_diff"], n_sig=ls["n_signals"]))

    # ── T12 Shadow 드라이런: A체결·B차단·중복 없음 ──────────────────────────
    st_dir = f"{HERE}/_verify_tmp"
    shutil.rmtree(st_dir, ignore_errors=True)
    os.makedirs(st_dir, exist_ok=True)
    subprocess.run(["python3", f"{SH}/time_gate_shadow.py", "tick", "--state", st_dir,
                    "--now", "1795400000", "--no-alert"], capture_output=True, text=True)
    con = sqlite3.connect(os.path.join(st_dir, "time_gate_shadow.db"))
    con.execute("INSERT OR REPLACE INTO meta(key,value) VALUES('cursor','1795405704')")
    con.commit()
    con.close()
    r1 = json.loads(subprocess.run(["python3", f"{SH}/time_gate_shadow.py", "tick", "--state", st_dir,
                                    "--now", "1795406005", "--no-alert"], capture_output=True, text=True).stdout)
    r2 = json.loads(subprocess.run(["python3", f"{SH}/time_gate_shadow.py", "tick", "--state", st_dir,
                                    "--now", "1795406105", "--no-alert"], capture_output=True, text=True).stdout)
    con = sqlite3.connect(os.path.join(st_dir, "time_gate_shadow.db"))
    n_open = con.execute("SELECT COUNT(*) FROM orders WHERE state='OPEN'").fetchone()[0]
    n_blk = con.execute("SELECT COUNT(*) FROM blocks").fetchone()[0]
    dup = con.execute("SELECT COUNT(*) FROM (SELECT arm, signal_id, COUNT(*) c FROM orders "
                      "GROUP BY arm, signal_id HAVING c>1)").fetchone()[0]
    arms = {x[0] for x in con.execute("SELECT DISTINCT arm FROM orders WHERE state='OPEN'").fetchall()}
    con.close()
    add("T12", "Shadow 드라이런 — A체결·B차단·중복 0",
        len(r1["fills"]) >= 1 and n_blk >= 1 and dup == 0 and arms <= {"A", "B"},
        dict(fills1=len(r1["fills"]), blocked1=r1["n_blocked"], open=n_open, blocks=n_blk, dup=dup,
             second_tick_fills=len(r2["fills"])))

    # ── T13 소급 체결 금지(관측 유예 초과 → EXPIRED) ────────────────────────
    con = sqlite3.connect(os.path.join(st_dir, "time_gate_shadow.db"))
    con.execute("INSERT OR REPLACE INTO meta(key,value) VALUES('cursor','1795405704')")
    con.execute("DELETE FROM orders")
    con.execute("DELETE FROM blocks")
    con.execute("DELETE FROM signals")
    con.commit()
    con.close()
    r3 = json.loads(subprocess.run(["python3", f"{SH}/time_gate_shadow.py", "tick", "--state", st_dir,
                                    "--now", "1795420000", "--no-alert"], capture_output=True, text=True).stdout)
    old_fill = [f for f in r3["fills"] if f["decision"] < 1795420000 - (E.RULE["expiry_sec"] + S.OBSERVE_GRACE)]
    add("T13", "늦게 도착한 신호 소급 체결 금지(관측 유예 초과는 EXPIRED)",
        len(old_fill) == 0 and r3["expired"] > 0,
        dict(fills=len(r3["fills"]), retro_fills=len(old_fill), expired=r3["expired"], pending=r3["pending"]))

    # ── T14 차단 대조 측정(놓친 이익/피한 손실) ─────────────────────────────
    con = sqlite3.connect(os.path.join(st_dir, "time_gate_shadow.db"))
    con.execute("INSERT OR REPLACE INTO meta(key,value) VALUES('cursor','1795405704')")
    con.execute("DELETE FROM orders")
    con.execute("DELETE FROM blocks")
    con.execute("DELETE FROM signals")
    con.commit()
    con.close()
    subprocess.run(["python3", f"{SH}/time_gate_shadow.py", "tick", "--state", st_dir,
                    "--now", "1795406005", "--no-alert"], capture_output=True, text=True)
    r4 = json.loads(subprocess.run(["python3", f"{SH}/time_gate_shadow.py", "tick", "--state", st_dir,
                                    "--now", "1795413400", "--no-alert"], capture_output=True, text=True).stdout)
    con = sqlite3.connect(os.path.join(st_dir, "time_gate_shadow.db"))
    measured = con.execute("SELECT COUNT(*) FROM blocks WHERE cf_net IS NOT NULL").fetchone()[0]
    con.close()
    add("T14", "차단 신호의 사후 대조 손익 측정", measured >= 1 and r4.get("blocks_measured", 0) >= 0,
        dict(measured=measured, blocks_measured=r4.get("blocks_measured")))

    # ── T15 원천 읽기 전용(정적) + 해시 기록 ───────────────────────────────
    code = open(f"{SH}/time_gate_shadow.py").read()
    eng = open(f"{SH}/tg_engine.py").read()
    static_ok = ('mode=ro' in code and 'query_only=ON' in code
                 and 'INSERT INTO candles_1m' not in code + eng
                 and 'json.load(open(source))' in code
                 and 'open(source, "w")' not in code and "open(source,'w')" not in code
                 and 'UPDATE candles_1m' not in code + eng)
    add("T15", "원천(1분봉 DB·GEN3 원장) 쓰기 없음 — 읽기 전용 연결만", static_ok,
        dict(db_sha=sha(DB)[:16], ledger_sha=sha(SRC)[:16],
             note="해시는 이번 검증 시점 기록(원천은 수집기가 계속 갱신한다)"))

    # ── T16 selftest 10/10 ────────────────────────────────────────────────
    p = subprocess.run(["python3", f"{SH}/time_gate_shadow.py", "selftest"], capture_output=True, text=True)
    st_json = json.loads(p.stdout)
    add("T16", "경계·체결·청산 단위시험", st_json["n_fail"] == 0,
        dict(n=st_json["n"], n_pass=st_json["n_pass"]))

    # ── T17 예약 check 통과 ───────────────────────────────────────────────
    try:
        cj = json.load(open(f"{OUTP}/check_result.json"))
    except Exception:
        cj = {}
    add("T17", "scheduled-action check 통과(quiet)", cj.get("ok") is True and cj.get("data", {}).get("exit_code") in (0, 1),
        dict(outcome=cj.get("data", {}).get("outcome"), exit_code=cj.get("data", {}).get("exit_code"),
             stdout=(cj.get("data", {}).get("stdout") or "")[:200]))

    # ── T18 재생 창·표본 수 기록 ──────────────────────────────────────────
    meta = rep["meta"]
    add("T18", "재생 창·거래일·후보 수 기록(발견 구간 분리)",
        meta["n_days_pre"] >= 80 and meta["n_days_disc"] >= 5 and meta["n_candidates_pre"] > 50000,
        dict(cutoff=meta.get("cutoff_kst"), pre_days=meta["n_days_pre"], disc_days=meta["n_days_disc"],
             cand_pre=meta["n_candidates_pre"], cand_disc=meta["n_candidates_disc"]))

    # ── T19 표기 고정('전진검증 중 · 비거래') ────────────────────────────────
    act = open(f"{ACT}/action.md").read()
    add("T19", "모든 산출물이 '전진검증 중 · 비거래'로만 표기",
        E.RULE["label"] == "전진검증 중 · 비거래" and E.RULE["label"] in act
        and "실전 매수 추천" not in act.split("## 원장과 경계")[0].replace("실전 매수 추천 아님", ""),
        dict(label=E.RULE["label"]))

    # ── T20 2부 산출물 내부 일치 ───────────────────────────────────────────
    p2 = json.load(open(f"{OUTP2}/p2_kr_us_missed.json"))
    ok20 = True
    for m in ("UP", "KR", "US"):
        bd = p2["missed_surge"][m]["breakdown"]
        tot = sum(v["n"] for v in bd.values())
        ok20 &= (tot == p2["missed_surge"][m]["n_events"])
    ok20 &= p2["kr_late_3way"]["n"] > 0 and p2["kr_close_1520_1530"]["symbol_days_in_session"] > 0
    add("T20", "2부(KR 3종·15:30·US 프리마켓·미포착 분해) 산출물 합계 일치", ok20,
        dict(events={m: p2["missed_surge"][m]["n_events"] for m in ("UP", "KR", "US")},
             kr_late_n=p2["kr_late_3way"]["n"], kr_close=p2["kr_close_1520_1530"]["has_1530_close_share_pct"]))

    shutil.rmtree(st_dir, ignore_errors=True)
    n_pass = sum(1 for x in T if x["result"] == "PASS")
    doc = dict(generated_at_kst="2026-11-24", track="p82_track_c",
               n_tests=len(T), n_pass=n_pass, n_fail=len(T) - n_pass,
               result=("PASS" if n_pass == len(T) else "FAIL"),
               rule=dict(version=E.RULE["version"], hash=E.rule_hash()),
               tests=T)
    os.makedirs(f"{WS}/research/test_results", exist_ok=True)
    path = f"{WS}/research/test_results/verify_p82_track_c_20261124.json"
    json.dump(doc, open(path, "w"), ensure_ascii=False, indent=1)
    print(json.dumps({k: doc[k] for k in ("n_tests", "n_pass", "n_fail", "result")}, ensure_ascii=False))
    for x in T:
        print(x["id"], x["result"], x["test"], json.dumps(x["detail"], ensure_ascii=False)[:180])
    return 0 if n_pass == len(T) else 1


if __name__ == "__main__":
    sys.exit(main())
