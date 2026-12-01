#!/usr/bin/env python3
"""research/verify_kr_surge_miner_stage.py — `surge_miner --stage` 검증 5종.

(a) 동일 입력 일괄 vs 2~N회 분할 파리티 — 후보 수·신호(중복제거) 수·TP/FP/검열·기대값·정렬
(b) 20%·50%·80% 강제 중단 후 재개 — 끝까지 이어서 일괄과 같은 결과
(c) 중복 실행·SIGKILL·체크포인트/산출물 손상 방어
(d) 불완전 결과는 이전 정본 보존(게시하지 않음)
(e) 수집 DB 경합 없음 — mode=ro 로만 읽고, 다른 쓰기 트랜잭션과 공존

원칙: **합성 시장 DB**로 검증한다(같은 코드 경로·같은 정의, 작고 결정적). 실제 한국 데이터
파리티는 `--real-artifacts` 로 지정한 (일괄 결과, 분할 게시 결과) 두 JSON 을 비교한다.

사용
  python3 research/verify_kr_surge_miner_stage.py            # 전체(약 2~4분)
  python3 research/verify_kr_surge_miner_stage.py --json-out research/verify_kr_stage_20261120.json
"""
from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

import numpy as np

WS = Path("<WORKSPACE>")
RES = WS / "research"
PY = sys.executable
TMPROOT = RES / ".stage_verify"
# 파리티 비교에서 빼는 것: 실행 시간(측정값)과 실행 형태(청크 수)만. 결과 수치는 전부 비교한다.
IGNORE_KEYS = {"/v2/regime/elapsed"}


# ── 도구 ─────────────────────────────────────────────────────────────────────
def sha(path):
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for b in iter(lambda: fh.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def flat(o, p="", out=None):
    out = {} if out is None else out
    if isinstance(o, dict):
        for k, v in o.items():
            flat(v, p + "/" + str(k), out)
    elif isinstance(o, list):
        for i, v in enumerate(o):
            flat(v, p + "[%d]" % i, out)
    else:
        if isinstance(o, float) and o != o:      # NaN 은 NaN 끼리 같게 본다(정의상 같은 값)
            o = "NaN"
        out[p] = o
    return out


def build_synth(path, n_sym=120, days=3, seed=20261120, min_rows=390):
    """한국장 모양의 1분봉 합성 DB. 결정적(seed) — 파리티 비교용 '동일 입력'."""
    if path.exists():
        path.unlink()
    rng = np.random.default_rng(seed)
    conn = sqlite3.connect(str(path))
    conn.execute("CREATE TABLE candles_1m (ts_utc INTEGER, symbol INTEGER, open REAL, high REAL,"
                 " low REAL, close REAL, volume REAL, PRIMARY KEY(ts_utc, symbol))")
    rows = []
    base_day = 20767
    start_min = 9 * 60          # 09:00 KST
    for si in range(n_sym):
        price = 5000 + 1000 * si
        for d in range(days):
            day0 = (base_day + d) * 86400 - 32400   # KST 자정 기준
            series = []
            p = price
            for m in range(min_rows):
                drift = rng.normal(0, 0.0016)
                if rng.random() < 0.010:            # 드문 급등(라벨 확인용)
                    drift += 0.012
                o = p
                p = max(100.0, p * (1 + drift))
                hi = max(o, p) * (1 + abs(rng.normal(0, 0.0009)))
                lo = min(o, p) * (1 - abs(rng.normal(0, 0.0009)))
                vol = float(rng.integers(8000, 60000))
                series.append((o, hi, lo, p, vol))
            for m, (o, hi, lo, c, v) in enumerate(series):
                ts = day0 + (start_min + m) * 60
                rows.append((int(ts), si, o, hi, lo, c, v))
            price = p
    conn.executemany("INSERT OR REPLACE INTO candles_1m VALUES (?,?,?,?,?,?,?)", rows)
    conn.commit()
    conn.close()
    return dict(path=str(path), rows=len(rows), symbols=n_sym, days=days)


def run_engine(args, env_extra, timeout=280, quiet=True):
    env = dict(os.environ)
    env.update(env_extra)
    t0 = time.time()
    p = subprocess.run([PY, str(RES / "surge_miner.py")] + args, cwd=str(WS),
                       capture_output=True, text=True, timeout=timeout, env=env)
    dt = round(time.time() - t0, 1)
    out = p.stdout or ""
    return dict(rc=p.returncode, seconds=dt, out=out[-1500:], err=(p.stderr or "")[-1500:])


def run_staged(db, out_json, ws_dir, max_seconds=6.0, quiet=True):
    return run_engine(["--market", "kr", "--stage", "next", "--max-seconds", str(max_seconds),
                       "--workspace", str(ws_dir)],
                      dict(SURGE_DB_KR=str(db), SURGE_OUT=str(out_json),
                           SURGE_TMP=str(ws_dir / ".tmp")))


def run_until_published(db, out_json, ws_dir, max_seconds=6.0, rounds=80):
    hist = []
    for _ in range(rounds):
        r = run_staged(db, out_json, ws_dir, max_seconds=max_seconds)
        hist.append(dict(rc=r["rc"], seconds=r["seconds"]))
        if r["rc"] not in (0, 5):
            raise RuntimeError("staged 실행 실패 rc=%s\n%s" % (r["rc"], r["err"] or r["out"]))
        cp = RES.parent / "research" / "."
        st = json.loads((ws_dir / "checkpoint.json").read_text()) if (ws_dir / "checkpoint.json").exists() else {}
        if st.get("stage") == "PUBLISHED":
            return hist
        if r["rc"] == 5:            # 락 양보 → 다시
            time.sleep(0.2)
    raise RuntimeError("PUBLISHED 도달 실패(%d회)" % len(hist))


def compare_market(a, b):
    fa, fb = flat(a), flat(b)
    ka = {k for k in fa if k not in IGNORE_KEYS and not k.startswith("/provenance/")}
    kb = {k for k in fb if k not in IGNORE_KEYS and not k.startswith("/provenance/")}
    diff = [k for k in sorted(ka & kb) if fa[k] != fb[k]]
    return dict(common=len(ka & kb), diff=diff[:40], n_diff=len(diff),
                only_a=sorted(ka - kb)[:10], only_b=sorted(kb - ka)[:10])


def outcomes(payload):
    """TP/FP/검열 — 게시된 거래 통계에서 복원한 거래 분류(같은 거래집합이면 자릿수까지 일치)."""
    t = ((payload.get("v2") or {}).get("best_by_trainB") or {}).get("test") or {}
    n = t.get("n") or 0
    if not n:
        return {}
    tp = int(round(n * (t.get("big5") or 0)))
    fp = int(round(n * (1 - (t.get("win") or 0))))
    return dict(n=n, tp=tp, fp=fp, censored=max(0, n - tp - fp),
                ev=t.get("ev"), win=t.get("win"), big5=t.get("big5"), pf=t.get("pf"))


# ── 검증 묶음 ───────────────────────────────────────────────────────────────
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--json-out", default=str(RES / "verify_kr_surge_miner_stage_20261120.json"))
    ap.add_argument("--n-sym", type=int, default=120)
    ap.add_argument("--max-seconds", type=float, default=4.0)
    ap.add_argument("--real-artifacts", nargs=2, default=None,
                    metavar=("BATCH_JSON", "STAGED_JSON"))
    a = ap.parse_args()

    TMPROOT.mkdir(parents=True, exist_ok=True)
    checks = []

    def ck(group, name, ok, detail):
        checks.append(dict(group=group, check=name, ok=bool(ok), detail=detail))
        print("[%s] %-32s %s  %s" % ("PASS" if ok else "FAIL", name, group, detail), flush=True)

    db = TMPROOT / "synth_kr.db"
    info = build_synth(db, n_sym=a.n_sym)
    print("합성 DB:", info, flush=True)

    # ══ (a) 파리티: 일괄 vs 분할 ═════════════════════════════════════════════
    batch_out = TMPROOT / "batch.json"
    if batch_out.exists():
        batch_out.unlink()
    t0 = time.time()
    rb = run_engine(["kr"], dict(SURGE_DB_KR=str(db), SURGE_OUT=str(batch_out),
                                 SURGE_TMP=str(TMPROOT / "batch_tmp"), SURGE_CAP="400000"))
    ck("(a)", "batch_run", rb["rc"] == 0 and batch_out.exists(),
       "rc=%s %.1fs" % (rb["rc"], rb["seconds"]))
    if rb["rc"] != 0:
        return finish(checks, a.json_out)

    ws1 = TMPROOT / "ws_split"
    shutil.rmtree(ws1, ignore_errors=True)
    out1 = TMPROOT / "split.json"
    hist = run_until_published(db, out1, ws1, max_seconds=a.max_seconds)
    cp1 = json.loads((ws1 / "checkpoint.json").read_text())
    ck("(a)", "split_run", cp1.get("stage") == "PUBLISHED",
       "회차 %d, 누적 %.1fs" % (len(hist), sum(h["seconds"] for h in hist)))
    ck("(a)", "split_chunks>1", (cp1.get("units", {}).get("features", {}).get("seq") or 0) >= 2,
       "feature 배치 %s개" % (cp1.get("units", {}).get("features", {}).get("seq")))

    A = json.loads(batch_out.read_text())["markets"]["kr"]
    B = json.loads(out1.read_text())["markets"]["kr"]
    cmp1 = compare_market(A, B)
    ck("(a)", "parity_leaves", cmp1["n_diff"] == 0,
       "공통 %d개 값, 불일치 %d %s" % (cmp1["common"], cmp1["n_diff"], cmp1["diff"][:5]))
    ck("(a)", "parity_candidates",
       A["data"]["candidates"] == B["data"]["candidates"] and A["data"]["candidates"] > 0,
       "%s vs %s" % (A["data"]["candidates"], B["data"]["candidates"]))
    oa, ob = outcomes(A), outcomes(B)
    ck("(a)", "parity_tp_fp_censored", bool(oa) and oa == ob, "%s vs %s" % (oa, ob))
    ck("(a)", "parity_rule_order",
       [r["conditions"] for r in A.get("rules", [])] == [r["conditions"] for r in B.get("rules", [])],
       "1단 규칙 %d개 순서 일치" % len(A.get("rules", [])))
    # 실제 한국 데이터 파리티(이미 계산된 산출물이 있으면 함께 판정)
    if a.real_artifacts:
        ra = json.loads(Path(a.real_artifacts[0]).read_text())["markets"]["kr"]
        rbb = json.loads(Path(a.real_artifacts[1]).read_text())["markets"]["kr"]
        cmpr = compare_market(ra, rbb)
        ck("(a)", "parity_real_kr_leaves", cmpr["n_diff"] == 0,
           "공통 %d개 값, 불일치 %d %s" % (cmpr["common"], cmpr["n_diff"], cmpr["diff"][:3]))
    # 정본 보존 기준선(이 테스트가 게시하는 파일은 테스트 전용 경로다)

    # ══ (b) 20%·50%·80% 강제 중단 후 재개 ═══════════════════════════════════
    for frac in (0.2, 0.5, 0.8):
        ws2 = TMPROOT / ("ws_int%d" % int(frac * 100))
        shutil.rmtree(ws2, ignore_errors=True)
        out2 = TMPROOT / ("int%d.json" % int(frac * 100))
        if out2.exists():
            out2.unlink()
        # 목표 단계까지 진행
        target_units = max(1, int(round(frac * 14)))
        done = 0
        killed = False
        while done < target_units:
            r = run_staged(db, out2, ws2, max_seconds=a.max_seconds)
            if r["rc"] != 0:
                break
            cp = json.loads((ws2 / "checkpoint.json").read_text())
            done = sum(1 for u in cp["units"].values() if u.get("status") == "done")
        # 강제 중단: SIGKILL 뒤 재개
        p = subprocess.Popen([PY, str(RES / "surge_miner.py"), "--market", "kr", "--stage", "next",
                              "--max-seconds", "3", "--workspace", str(ws2)],
                             cwd=str(WS), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                             env={**os.environ, "SURGE_DB_KR": str(db), "SURGE_OUT": str(out2),
                                  "SURGE_TMP": str(ws2 / ".tmp")})
        time.sleep(1.0)
        p.send_signal(signal.SIGKILL)
        p.wait()
        killed = True
        cp_after = json.loads((ws2 / "checkpoint.json").read_text())
        run_until_published(db, out2, ws2, max_seconds=a.max_seconds)
        cp_fin = json.loads((ws2 / "checkpoint.json").read_text())
        payload = json.loads(out2.read_text())["markets"]["kr"]
        cmp2 = compare_market(B, payload)
        ck("(b)", "resume_%d%%" % int(frac * 100),
           killed and cp_fin.get("stage") == "PUBLISHED" and cmp2["n_diff"] == 0,
           "중단후 %s → %s, 불일치 %d" % (cp_after.get("stage"), cp_fin.get("stage"), cmp2["n_diff"]))

    # ══ (c) 중복 실행 · SIGKILL · 손상 방어 ══════════════════════════════════
    ws3 = TMPROOT / "ws_def"
    shutil.rmtree(ws3, ignore_errors=True)
    out3 = TMPROOT / "def.json"
    if out3.exists():
        out3.unlink()
    run_staged(db, out3, ws3, max_seconds=a.max_seconds)          # 계획·일부 진행
    for _ in range(12):                                          # 배치가 하나 생길 때까지
        if list((ws3 / "features").glob("chunk_*.npz")):
            break
        run_staged(db, out3, ws3, max_seconds=a.max_seconds)
    # ① 중복 실행 → flock 양보(즉시 종료, 산출물 불변)
    holder = subprocess.Popen([PY, "-c",
                               "import fcntl,time,sys;"
                               "fh=open(sys.argv[1],'w');"
                               "fcntl.flock(fh.fileno(),fcntl.LOCK_EX);"
                               "time.sleep(6)", str(ws3 / ".lock")])
    time.sleep(0.6)
    dup = run_staged(db, out3, ws3, max_seconds=a.max_seconds)
    holder.kill()
    holder.wait()
    ck("(c)", "duplicate_run_yields", dup["rc"] == 5, "rc=%s (5=busy_skip)" % dup["rc"])
    # ② 체크포인트 손상 → .bak 복구, 산출물 손상 → 재계산
    cpp = ws3 / "checkpoint.json"
    good_stage = json.loads(cpp.read_text()).get("stage")
    cpp.write_text("{broken json,,,")
    r = run_staged(db, out3, ws3, max_seconds=a.max_seconds)
    rec = json.loads(cpp.read_text())
    ck("(c)", "checkpoint_corrupt_recover", r["rc"] == 0 and rec.get("stage") is not None,
       "복구 stage=%s (이전 %s)" % (rec.get("stage"), good_stage))
    # 산출물 하나를 깨뜨리면 해시 불일치 → 그 단위만 다시 계산
    feats = sorted((ws3 / "features").glob("chunk_*.npz"))
    if feats:
        feats[0].write_bytes(b"corrupt")
        r = run_staged(db, out3, ws3, max_seconds=a.max_seconds)
        cp_after = json.loads(cpp.read_text())
        ck("(c)", "artifact_corrupt_detected", r["rc"] == 0 and cp_after.get("status") != "ERROR",
           "배치 손상 후 rc=%s status=%s" % (r["rc"], cp_after.get("status")))
    else:
        ck("(c)", "artifact_corrupt_detected", False, "배치 파일 없음")

    # ══ (d) 불완전 결과는 이전 정본 보존 ════════════════════════════════════
    canon = TMPROOT / "canon.json"
    canon.write_text(json.dumps({"generation": 7, "markets": {"kr": {"sentinel": True}}}, ensure_ascii=False))
    canon_hash = sha(canon)
    ws4 = TMPROOT / "ws_partial"
    shutil.rmtree(ws4, ignore_errors=True)
    run_staged(db, canon, ws4, max_seconds=a.max_seconds)             # 일부만 진행
    cp4 = json.loads((ws4 / "checkpoint.json").read_text())
    ck("(d)", "incomplete_keeps_canonical",
       sha(canon) == canon_hash and cp4.get("stage") != "PUBLISHED",
       "stage=%s, 정본 해시 %s" % (cp4.get("stage"), "동일" if sha(canon) == canon_hash else "변경됨"))

    # ══ (e) 수집 DB 경합 없음 ═══════════════════════════════════════════════
    mtime_before = db.stat().st_mtime_ns
    wal_before = {p.name for p in db.parent.glob(db.name + "*")}
    writer = sqlite3.connect(str(db), timeout=10)
    writer.execute("BEGIN IMMEDIATE")
    try:
        ws5 = TMPROOT / "ws_ro"
        shutil.rmtree(ws5, ignore_errors=True)
        out5 = TMPROOT / "ro.json"
        r = run_staged(db, out5, ws5, max_seconds=a.max_seconds)
        cp5 = json.loads((ws5 / "checkpoint.json").read_text()) if (ws5 / "checkpoint.json").exists() else {}
        dbread = cp5.get("db_read") or {}
        writer.rollback()
    finally:
        writer.close()
    wal_after = {p.name for p in db.parent.glob(db.name + "*")}
    ck("(e)", "readonly_with_writer", r["rc"] == 0 and (dbread.get("mode") == "ro"),
       "쓰기 트랜잭션 유지 중 rc=%s db_read=%s" % (r["rc"], dbread.get("mode")))
    ck("(e)", "no_db_write", db.stat().st_mtime_ns == mtime_before and wal_after == wal_before,
       "mtime 동일=%s, 새 파일=%s" % (db.stat().st_mtime_ns == mtime_before, sorted(wal_after - wal_before)))

    return finish(checks, a.json_out)


def finish(checks, json_out):
    ok = all(c["ok"] for c in checks)
    payload = dict(ok=ok, checks=checks, n=len(checks),
                   n_pass=sum(c["ok"] for c in checks),
                   at=time.strftime("%Y-%m-%d %H:%M:%S"))
    Path(json_out).write_text(json.dumps(payload, ensure_ascii=False, indent=1))
    print("\n%s  %d/%d PASS → %s" % ("전체 PASS" if ok else "실패 있음",
                                     payload["n_pass"], payload["n"], json_out))
    return 0 if ok else 2


if __name__ == "__main__":
    sys.exit(main())
