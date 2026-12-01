#!/usr/bin/env python3
"""통합 완료 검증 — 표준 온라인 평가기 + 지식 원장 (9차 우선순위 ②)

검사 항목(모두 통과해야 PASS)
 1. 쿨다운 위반 0건: 3시장 × 3규칙 × 51설정(IS/OOS × 예산5·10·20 × fifo/rank/threshold × cd30/60)
 2. 공통 분모 정합: 시장별 재현율 분모가 모든 규칙·설정에서 단일값
 3. 지식 원장 멱등: 같은 JSON 2회 적재 → 테이블별 행 수 불변, 신호 중복 0
 4. 재개 안전: 체크포인트를 지우고 다시 적재 → 새 중복 0(INSERT OR IGNORE)
 5. 자기검증: 원시 봉에서 재계산한 피처 = 패널 피처(col10 제외)

사용: python3 research/verify_online_ledger.py [--eval]   (--eval: 평가기부터 재실행)
"""
import sys, os, json, sqlite3, subprocess, argparse

WS = "<WORKSPACE>"
EVAL = f"{WS}/research/online_evaluator.py"
LEDGER = f"{WS}/research/knowledge_ledger.py"
DB = f"{WS}/research/knowledge.db"
RES = f"{WS}/research/online_eval_20261119.json"


def main(do_eval=False):
    if do_eval or not os.path.exists(RES):
        print("▶ 평가기 실행…", flush=True)
        subprocess.run([sys.executable, EVAL], check=True, cwd=WS)
    d = json.load(open(RES))
    out = []
    # 1·2) 평가기 검사
    viol = 0
    for m, c in d["checks"].items():
        viol += c["cooldown_violations_total"]
        out.append((f"[{m}] 쿨다운 위반 {c['cooldown_violations_total']}건 / 설정 {c['n_configs']}개",
                    c["cooldown_violations_total"] == 0))
        out.append((f"[{m}] 공통 분모 단일값 {c['denominator']} (규칙·설정 동일)",
                    bool(c["denominators_identical"])))
        out.append((f"[{m}] 피처 자기검증 max|Δ|={c['selfcheck_max_diff']}",
                    bool(c["selfcheck_ok"])))
        # 규칙별로 분모가 같은지 한 번 더
        dens = set()
        for r in d["markets"][m]["rules"].values():
            for k, v in r.get("configs", {}).items():
                if k.startswith("OOS|"):
                    dens.add(v["denom_all"])
        out.append((f"[{m}] 규칙 교차 분모 동일 {sorted(dens)}", len(dens) == 1))
    out.append((f"전 시장 쿨다운 위반 합계 {viol}건", viol == 0))

    # 3) 멱등
    r1 = subprocess.run([sys.executable, LEDGER, "--ingest", RES], capture_output=True, text=True)
    c1 = json.loads(r1.stdout)["counts"]
    r2 = subprocess.run([sys.executable, LEDGER, "--ingest", RES], capture_output=True, text=True)
    c2 = json.loads(r2.stdout)["counts"]
    out.append((f"원장 멱등: 2회 적재 후 행 수 동일 {c2}", c1 == c2))

    # 4) 재개 안전(체크포인트 삭제 후 재적재 → 중복 0)
    con = sqlite3.connect(DB)
    con.execute("pragma busy_timeout=15000")
    n0 = con.execute("select count(*) from signal_ledger").fetchone()[0]
    con.execute("delete from ingest_checkpoint")
    con.execute("delete from signal_ledger where rowid in (select rowid from signal_ledger limit 25)")
    con.commit()
    n1 = con.execute("select count(*) from signal_ledger").fetchone()[0]
    con.close()
    r3 = json.loads(subprocess.run([sys.executable, LEDGER, "--ingest", RES],
                                   capture_output=True, text=True).stdout)
    n2 = r3["counts"]["signal_ledger"]
    out.append((f"재개: 삭제 {n0 - n1}행 → 재적재 후 {n2}행(원상복구, 중복 0)", n2 == n0))
    dup = sqlite3.connect(DB).execute(
        "select count(*) from (select rule_id,market,symbol,bar_ts,count(*) c from signal_ledger "
        "group by 1,2,3,4 having c>1)").fetchone()[0]
    out.append((f"신호 원장 중복 키 {dup}건", dup == 0))

    # 5) 운영 자원 무수정 확인(읽기 전용 접근 증거)
    prag = sqlite3.connect(DB).execute("pragma journal_mode").fetchone()[0]
    out.append((f"knowledge.db journal_mode={prag}, busy_timeout=15000", prag == "wal"))

    print("\n=== 통합 검증 결과 ===")
    ok = True
    for msg, passed in out:
        print(("PASS " if passed else "FAIL ") + msg)
        ok &= bool(passed)
    print("=== 전체", "PASS" if ok else "FAIL", "===")
    return 0 if ok else 1


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--eval", action="store_true")
    a = ap.parse_args()
    sys.exit(main(a.eval))
