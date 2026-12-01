#!/usr/bin/env python3
"""72차 P0-1 격리검증 오케스트레이터.

원본/패치 모듈을 저장소 밖 샌드박스(research/.p72_work/iso/)에서 실행해
  · 수정 전 Errno 30 재현 vs 수정 후 통과
  · 변경 전후 KR 150종목 순서·구성 SHA·컷오프 동일
  · 읽기전용/캐시 부재·손상·stale·시장불일치/SIGKILL/동시 writer/롤백 드라이런
을 확인하고 research/test_results/verify_p72_20261123.json 을 만든다.
운영 파일은 읽기만 한다(쓰기 0).
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

WORK = Path(__file__).resolve().parent
H_ROOT = WORK.parent.parent                     # <WORKSPACE>
WORKSPACE_WORK = WORK
ISO = WORK / "iso"
HARNESS = WORK / "harness"
ORIG = WORK / "orig"
PATCHED = WORK / "patched"
REAL_LEGACY = H_ROOT / "research" / "reports" / "universe_KR_150_20261120.json"
RESULT = H_ROOT / "research" / "test_results" / "verify_p72_20261123.json"
PY = sys.executable

checks: list[dict] = []


def check(cid: str, name: str, ok: bool, detail):
    checks.append(dict(id=cid, name=name, pass_=bool(ok), detail=detail))
    print(f"[{'PASS' if ok else 'FAIL'}] {cid} {name}", flush=True)


def run_kr(mode: str, sandbox: Path, state: Path, action: str, *, ro: list[Path] | None = None,
           extra: list[str] | None = None, env_extra: dict | None = None, timeout: int = 240) -> dict:
    sandbox.mkdir(parents=True, exist_ok=True)
    state.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ)
    if ro:
        env["RO_ROOTS"] = ":".join(str(p) for p in ro)
    else:
        env.pop("RO_ROOTS", None)
    env.update(env_extra or {})
    cmd = [PY, str(HARNESS / "kr_case.py"), "--mode", mode, "--sandbox", str(sandbox),
           "--state", str(state), "--action", action] + (extra or [])
    p = subprocess.run(cmd, capture_output=True, text=True, env=env, timeout=timeout)
    try:
        return json.loads(p.stdout.strip().splitlines()[-1])
    except Exception:
        return dict(ok=False, error="runner_crash", stdout=p.stdout[-800:], stderr=p.stderr[-800:])


def run_stage(mode: str, sandbox: Path, state: Path, ro: list[Path], timeout: int = 240) -> dict:
    sandbox.mkdir(parents=True, exist_ok=True)
    state.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ)
    env["RO_ROOTS"] = ":".join(str(p) for p in ro)
    p = subprocess.run([PY, str(HARNESS / "stage_case.py"), mode, str(sandbox), str(state)],
                       capture_output=True, text=True, env=env, timeout=timeout)
    try:
        return json.loads(p.stdout.strip().splitlines()[-1])
    except Exception:
        return dict(ok=False, error="runner_crash", stdout=p.stdout[-800:], stderr=p.stderr[-800:])


def sha_file(p: Path) -> str:
    return hashlib.sha256(p.read_bytes()).hexdigest()


def fresh(d: Path) -> Path:
    if d.exists():
        shutil.rmtree(d)
    d.mkdir(parents=True)
    return d


def doc_fp(doc: dict) -> dict:
    syms = list(doc["symbols"])
    return dict(n=len(syms), symbols=syms,
                symbols_sha256=hashlib.sha256("\n".join(syms).encode()).hexdigest(),
                universe_hash=doc.get("universe_hash"), cutoff_epoch=doc.get("cutoff_epoch"))


def eq(a: dict, b: dict) -> bool:
    return (a["symbols"] == b["symbols"] and a["symbols_sha256"] == b["symbols_sha256"]
            and a["universe_hash"] == b["universe_hash"] and a["cutoff_epoch"] == b["cutoff_epoch"])


def main() -> int:
    t_start = time.time()

    # ── C1 MANIFEST 대조 ─────────────────────────────────────────────
    inbox = H_ROOT / "research" / ".p72_inbox"
    man = json.loads((inbox / "MANIFEST_SHA256.json").read_text(encoding="utf-8"))
    man_detail = {}
    for f, meta in man["files"].items():
        b = (inbox / f).read_bytes()
        man_detail[f] = dict(ok=(len(b) == meta["bytes"] and hashlib.sha256(b).hexdigest() == meta["sha256"]),
                             bytes=len(b), sha256=hashlib.sha256(b).hexdigest())
    check("C1", "동봉 패키지 MANIFEST_SHA256 6/6 대조", all(v["ok"] for v in man_detail.values()), man_detail)

    # ── C2 GPT 12개 단위시험 ─────────────────────────────────────────
    p = subprocess.run([PY, "-m", "unittest", "discover", "-s", str(inbox / "tests"), "-v"],
                       capture_output=True, text=True,
                       env=dict(os.environ, PYTHONPATH=str(inbox)), cwd=str(H_ROOT))
    txt = p.stdout + p.stderr
    ok_lines = len(re.findall(r"\.\.\. ok$", txt, re.M))
    m = re.search(r"Ran (\d+) tests", txt)
    n_ran = int(m.group(1)) if m else 0
    check("C2", "동봉 12개 시험 실행 결과 12/12 PASS",
          (ok_lines == 12 and n_ran == 12 and p.returncode == 0),
          dict(ran=n_ran, ok=ok_lines, rc=p.returncode, tail=txt.strip().splitlines()[-3:]))

    # ── C3 기준(reference): 원본 코드 + 쓰기 가능한 reports 로 오늘 컷오프 빌드 ──
    ref = fresh(ISO / "ref")
    (ref / "reports").mkdir(exist_ok=True)
    r_ref = run_kr("orig", ref, ref / "state", "universe", extra=["--take", "60"])
    ref_doc = json.loads((ref / "reports" / "universe_KR_150_20261120.json").read_text())
    REF = doc_fp(ref_doc)
    check("C3", "기준 빌드: 원본 코드로 현재 컷오프 KR 150종목 산출(선정 규칙 불변 기준선)",
          r_ref.get("ok") and REF["n"] == 150,
          dict(fp={k: v for k, v in REF.items() if k != "symbols"}, ref_take60=r_ref.get("symbols"),
               sec=r_ref.get("sec"), created_at=ref_doc.get("created_at")))

    # ── C4 수정 전: 읽기전용 reports → Errno 30 재현 ────────────────
    before = fresh(ISO / "before")
    (before / "reports").mkdir()
    r_c4 = run_kr("orig", before, before / "state", "universe", ro=[before / "reports"])
    msg = str(r_c4.get("error") or "")
    check("C4", "수정 전: 읽기전용 research/reports 에서 Errno 30 재현(운영과 같은 실패 지점)",
          (r_c4.get("ok") is False and r_c4.get("errno") == 30 and msg.endswith(".tmp'")),
          dict(error=msg, errno=r_c4.get("errno"), tb=r_c4.get("tb"), sec=r_c4.get("sec"),
               production_message="OSError: [Errno 30] Read-only file system: "
                                  "'<WORKSPACE>/research/reports/universe_KR_150_20261120.tmp'"))

    # ── C5 수정 전: 실제 OS 권한으로도 같은 지점에서 실패(EACCES) ────
    eac = fresh(ISO / "eacces")
    (eac / "reports").mkdir()
    os.chmod(eac / "reports", 0o555)
    try:
        r_c5 = run_kr("orig", eac, eac / "state", "universe")
    finally:
        os.chmod(eac / "reports", 0o755)
    check("C5", "수정 전: 실제 쓰기 금지(chmod 555)에서도 동일 지점 실패(EACCES) — 경로 문제임을 교차확인",
          r_c5.get("ok") is False and r_c5.get("errno") in (13, 30),
          dict(error=r_c5.get("error"), errno=r_c5.get("errno")))

    # ── C6 수정 후: 읽기전용 reports + 쓰기 가능 state + 유효 기존 캐시 seed ──
    after = fresh(ISO / "after")
    (after / "reports").mkdir()
    shutil.copy2(ref / "reports" / "universe_KR_150_20261120.json",
                 after / "reports" / "universe_KR_150_20261120.json")
    r_c6 = run_kr("patched", after, after / "state", "universe", ro=[after / "reports"],
                  extra=["--take", "60"])
    seeded = json.loads((after / "state" / "universe_cache" / "universe_KR_150_20261120.json")
                        .read_text()) if (after / "state" / "universe_cache").exists() else None
    check("C6", "수정 후: 같은 읽기전용 조건에서 통과하고, 기존 캐시를 내용 변경 없이 state/ 로 옮겨 재사용",
          (r_c6.get("ok") is True and seeded is not None and seeded == ref_doc
           and r_c6.get("symbols") == REF["symbols"][:60]),
          dict(sec=r_c6.get("sec"), cache=str(after / "state" / "universe_cache"),
               seeded_doc_identical=(seeded == ref_doc), take60_equal=(r_c6.get("symbols") == REF["symbols"][:60])))

    # ── C7 수정 후: 캐시 부재 → state 에 새로 빌드(전후 동일성) ──────
    seedless = fresh(ISO / "seedless")
    (seedless / "reports").mkdir()
    r_c7 = run_kr("patched", seedless, seedless / "state", "universe", ro=[seedless / "reports"])
    built = json.loads((seedless / "state" / "universe_cache" / "universe_KR_150_20261120.json").read_text())
    BF = doc_fp(built)
    check("C7", "수정 후 캐시 부재: state/ 에 새로 빌드하며 순서·SHA·유니버스해시·컷오프가 기준과 100% 일치",
          r_c7.get("ok") and eq(BF, REF),
          dict(after=BF, before={k: v for k, v in REF.items() if k != "symbols"},
               order_equal=(BF["symbols"] == REF["symbols"]),
               sha_equal=(BF["symbols_sha256"] == REF["symbols_sha256"]),
               hash_equal=(BF["universe_hash"] == REF["universe_hash"]),
               cutoff_equal=(BF["cutoff_epoch"] == REF["cutoff_epoch"]), sec=r_c7.get("sec")))

    # ── C8 stale 기존 캐시(실제 11-20 파일) → seed 금지·재빌드 ────────
    stale = fresh(ISO / "stale")
    (stale / "reports").mkdir()
    shutil.copy2(REAL_LEGACY, stale / "reports" / "universe_KR_150_20261120.json")
    old_cut = json.loads(REAL_LEGACY.read_text())["cutoff_epoch"]
    r_c8 = run_kr("patched", stale, stale / "state", "universe", ro=[stale / "reports"])
    st_doc = json.loads((stale / "state" / "universe_cache" / "universe_KR_150_20261120.json").read_text()) \
        if (stale / "state" / "universe_cache").exists() else {}
    check("C8", "오래된(3일 전) 기존 캐시는 옮기지 않고 재빌드 — 가짜 성공 없음",
          r_c8.get("ok") and st_doc.get("cutoff_epoch") == REF["cutoff_epoch"]
          and st_doc.get("cutoff_epoch") != old_cut,
          dict(old_cutoff=old_cut, new_cutoff=st_doc.get("cutoff_epoch"),
               expected=REF["cutoff_epoch"], sec=r_c8.get("sec")))

    # ── C9 손상 캐시 → 재빌드(손상 문서 반환 금지) ────────────────────
    corrupt = fresh(ISO / "corrupt")
    (corrupt / "reports").mkdir()
    cdir = corrupt / "state" / "universe_cache"
    cdir.mkdir(parents=True)
    (cdir / "universe_KR_150_20261120.json").write_text('{"market":"KR","symbols":["005930.KS"')
    r_c9 = run_kr("patched", corrupt, corrupt / "state", "universe", ro=[corrupt / "reports"])
    cx = json.loads((cdir / "universe_KR_150_20261120.json").read_text())
    check("C9", "손상(잘린 JSON) 캐시는 재빌드로 교체 — 손상 문서를 유니버스로 쓰지 않음",
          r_c9.get("ok") and doc_fp(cx) == REF and r_c9.get("symbols") == REF["symbols"][:60],
          dict(rebuilt_n=cx.get("n_picked"), rebuilt_cutoff=cx.get("cutoff_epoch"), sec=r_c9.get("sec")))

    # ── C10 시장 불일치 캐시 → 재빌드 ───────────────────────────────
    mismatch = fresh(ISO / "mismatch")
    (mismatch / "reports").mkdir()
    mdir = mismatch / "state" / "universe_cache"
    mdir.mkdir(parents=True)
    us = json.loads((H_ROOT / "research" / "reports" / "universe_US_150_20261120.json").read_text())
    (mdir / "universe_KR_150_20261120.json").write_text(json.dumps(us))
    r_c10 = run_kr("patched", mismatch, mismatch / "state", "universe", ro=[mismatch / "reports"])
    mx = json.loads((mdir / "universe_KR_150_20261120.json").read_text())
    check("C10", "시장 불일치(US 문서가 KR 경로에 있음) 캐시는 재빌드 — 타시장 종목 혼입 차단",
          r_c10.get("ok") and mx.get("market") == "KR" and doc_fp(mx) == REF
          and not any(s.isalpha() and "." not in s for s in mx["symbols"]),
          dict(rebuilt_market=mx.get("market"), rebuilt_n=mx.get("n_picked"), sec=r_c10.get("sec")))

    # ── C11 둘 다 읽기전용 → fail closed ─────────────────────────────
    roall = fresh(ISO / "roall")
    (roall / "reports").mkdir()
    r_c11 = run_kr("patched", roall, roall / "state", "universe",
                   ro=[roall / "reports", roall / "state"])
    check("C11", "state/ 까지 쓰기 불가면 조용히 성공하지 않고 실패로 끝난다(fail-closed)",
          r_c11.get("ok") is False and r_c11.get("errno") == 30,
          dict(error=r_c11.get("error"), errno=r_c11.get("errno")))

    # ── C12 SIGKILL: 임시파일 fsync 후 replace 직전 kill → 목적지 무손상 ──
    killd = fresh(ISO / "kill")
    (killd / "reports").mkdir()
    dest = killd / "reports" / "universe_KR_150_20261120.json"
    old_txt = json.dumps(dict(market="KR", n_requested=150, cutoff_epoch=111,
                              symbols=[f"OLD{i}" for i in range(40)], universe_hash="oldhash"))
    dest.write_text(old_txt)
    pr = subprocess.run([PY, str(HARNESS / "kill_writer.py"), str(dest)],
                        capture_output=True, text=True, timeout=120)
    after_txt = dest.read_text()
    leftovers = sorted(x.name for x in (killd / "reports").iterdir() if x.name != dest.name)
    check("C12", "SIGKILL(임시파일 기록 후 교체 직전)에도 목적지 파일은 이전 정상본 그대로 — 반쪽 문서 없음",
          (pr.returncode != 0 and after_txt == old_txt
           and json.loads(after_txt)["universe_hash"] == "oldhash"),
          dict(child_rc=pr.returncode, dest_unchanged=(after_txt == old_txt),
               leftover_tmp=leftovers, note="남은 임시파일은 고유 이름이라 읽기 경로와 무관"))

    # ── C13 동시 writer 충돌: 원본(고정 .tmp) vs 패치(mkstemp) ─────────
    def collide(mode: str, tag: str) -> dict:
        d = fresh(ISO / f"collide_{tag}")
        dest = d / "u.json"
        procs = [subprocess.Popen([PY, str(HARNESS / "collide_writer.py"), mode, str(dest), str(i)],
                                  stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
                 for i in range(24)]
        outs = []
        for p in procs:
            o, e = p.communicate(timeout=180)
            try:
                outs.append(json.loads(o.strip().splitlines()[-1]))
            except Exception:
                outs.append(dict(ok=False, error="crash", stderr=e[-200:]))
        valid = True
        try:
            json.loads(dest.read_text())
        except Exception:
            valid = False
        return dict(mode=mode, writers=len(outs), failures=sum(1 for o in outs if not o.get("ok")),
                    error_kinds=sorted({str(o.get("error"))[:70] for o in outs if not o.get("ok")}),
                    dest_valid_json=valid, leftover_tmp=len(list(d.iterdir())) - 1)

    c_orig = collide("orig", "orig")
    c_patch = collide("patched", "patched")
    check("C13", "동시 writer 충돌: 원본은 고정 임시파일 공유로 실패가 나고, 패치는 실패 0·목적지 유효·잔여 tmp 0",
          c_orig["failures"] > 0 and c_patch["failures"] == 0 and c_patch["dest_valid_json"]
          and c_patch["leftover_tmp"] == 0,
          dict(original=c_orig, patched=c_patch))

    # ── C14 패치 적용/롤백 드라이런 ────────────────────────────────
    patch_file = WORK / "kr_rotate_state_path.patch"
    dry = fresh(ISO / "patchdry")
    (dry / "research").mkdir()
    for f in ("production_connected.py", "research_universe.py"):
        shutil.copy2((H_ROOT / "research" / f), dry / "research" / f)
    p_dry = subprocess.run(["git", "apply", "-p1", "--check", str(patch_file)],
                           cwd=str(dry), capture_output=True, text=True)
    p_app = subprocess.run(["git", "apply", "-p1", str(patch_file)],
                           cwd=str(dry), capture_output=True, text=True)
    applied = dry / "research"
    ok_applied = (applied / "production_connected.py").exists() and \
                 (applied / "research_universe.py").exists()
    sha_new = {f: sha_file(applied / f) for f in ("production_connected.py", "research_universe.py")} if ok_applied else {}
    p_rev = subprocess.run(["git", "apply", "-p1", "-R", str(patch_file)],
                           cwd=str(dry), capture_output=True, text=True)
    sha_back = {f: sha_file(applied / f) for f in ("production_connected.py", "research_universe.py")} if ok_applied else {}
    orig_sha = {f: sha_file(H_ROOT / "research" / f) for f in ("production_connected.py", "research_universe.py")}
    patched_sha = {f: sha_file(PATCHED / f) for f in ("production_connected.py", "research_universe.py")}
    check("C14", "패치 dry-run·적용·역적용(롤백) 드라이런: 적용 결과 = 패치본, 롤백 = 원본 바이트 일치",
          p_dry.returncode == 0 and p_app.returncode == 0 and p_rev.returncode == 0
          and sha_new == patched_sha and sha_back == orig_sha,
          dict(dry_rc=p_dry.returncode, apply_rc=p_app.returncode, revert_rc=p_rev.returncode,
               orig_sha256=orig_sha, patched_sha256=patched_sha,
               applied_sha256=sha_new, reverted_sha256=sha_back,
               reverted_equals_original=(sha_back == orig_sha)))

    # ── C15 stage_rotate 통합(GR.rotate 스텁): 수정 전 오류 vs 수정 후 통과 ──
    s_before = fresh(ISO / "stage_before")
    (s_before / "reports").mkdir()
    shutil.copy2(REAL_LEGACY, s_before / "reports" / "universe_KR_150_20261120.json")
    st_before = run_stage("orig", s_before, s_before / "state", [s_before / "reports"])

    s_after = fresh(ISO / "stage_after")
    (s_after / "reports").mkdir()
    shutil.copy2(ref / "reports" / "universe_KR_150_20261120.json",
                 s_after / "reports" / "universe_KR_150_20261120.json")
    st_after = run_stage("patched", s_after, s_after / "state", [s_after / "reports"])
    prod60 = json.loads((s_after / "state" / "prod_universe_KR.json").read_text())["KR"] \
        if (s_after / "state" / "prod_universe_KR.json").exists() else []
    check("C15", "stage_rotate 통합: 읽기전용 reports 에서 수정 전 error / 수정 후 정상(환경변수 복원·60종목 기록)",
          (st_before.get("ok") is False and st_before.get("errno") == 30
           and st_after.get("ok") is True and st_after.get("prod_universe_n") == 60
           and st_after.get("ar_env_restored") is True
           and st_after.get("set_universe_first60") == REF["symbols"][:5]),
          dict(before=dict(ok=st_before.get("ok"), error=st_before.get("error"),
                           errno=st_before.get("errno")),
               after=dict(ok=st_after.get("ok"), status=(st_after.get("result") or {}).get("status"),
                          prod_universe_n=st_after.get("prod_universe_n"),
                          ar_universe_file=st_after.get("ar_universe_file"),
                          ar_env_restored=st_after.get("ar_env_restored"),
                          rotate_args=st_after.get("rotate_calls")),
               prod60_head=prod60[:5]))

    # ── C16 prod_universe_KR.json(60) = 150 캐시 상위 60 ─────────────
    check("C16", "prod_universe_KR.json(60종목)이 150 캐시 상위 60과 일치(순서 포함)",
          prod60 == REF["symbols"][:60],
          dict(prod60_n=len(prod60), equal=(prod60 == REF["symbols"][:60])))

    # ── C17 GPT 캐시 헬퍼 vs 실제 스키마 ────────────────────────────
    sys.path.insert(0, str(inbox))
    import p72_kr_universe_cache as H  # noqa: E402
    from datetime import datetime, timezone, timedelta
    KST = timezone(timedelta(hours=9))
    helper = {}
    try:
        H.normalize_symbols(json.loads((H_ROOT / "scheduled-actions" / "🔬-자가발전-패턴-연구" / "state"
                                        / "prod_universe_KR.json").read_text()))
        helper["prod_universe_KR_json"] = "accepted"
    except Exception as exc:
        helper["prod_universe_KR_json"] = f"rejected: {type(exc).__name__}: {exc}"
    try:
        real = H.read_verified_kr_cache(REAL_LEGACY, expected_count=150, max_age_s=None)
        helper["150_doc_cache"] = f"accepted n={real['n']} sha={real['symbols_sha256'][:12]}"
    except Exception as exc:
        helper["150_doc_cache"] = f"rejected: {type(exc).__name__}: {exc}"
    try:
        H.read_verified_kr_cache(REAL_LEGACY, expected_count=150, max_age_s=24 * 3600)
        helper["150_doc_stale_gate"] = "accepted(stale!)"
    except Exception as exc:
        helper["150_doc_stale_gate"] = f"rejected: {exc}"
    check("C17", "GPT 헬퍼 스키마 적합성: 실제 150 캐시 문서 형식은 검증 통과, prod_universe_KR.json({market:[...]}) 형식은 미지원",
          helper["150_doc_cache"].startswith("accepted")
          and helper["150_doc_stale_gate"].startswith("rejected")
          and helper["prod_universe_KR_json"].startswith("rejected"),
          dict(helper_results=helper,
               real_150_schema={k: type(v).__name__ for k, v in list(ref_doc.items())[:12]},
               real_prod60_schema={"KR": "list[str] (dict key = market)"}))

    # ── 저장 ────────────────────────────────────────────────────────
    n = len(checks)
    n_pass = sum(1 for c in checks if c["pass_"])
    payload = {
        "generated_at": datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
        "task": "P72 P0-1 KR rotate state-path cap patch — isolated verification",
        "n": n, "n_pass": n_pass, "pass": n_pass == n,
        "elapsed_sec": round(time.time() - t_start, 1),
        "reference_fingerprint": {k: v for k, v in REF.items() if k != "symbols"},
        "reference_symbols": REF["symbols"],
        "checks": [{("pass" if k == "pass_" else k): v for k, v in c.items()} for c in checks],
        "boundary": dict(production_files_modified=[], note="운영 파일 쓰기 0 — 모든 시험은 research/.p72_work/iso 샌드박스"),
    }
    RESULT.parent.mkdir(parents=True, exist_ok=True)
    RESULT.write_text(json.dumps(payload, ensure_ascii=False, indent=1), encoding="utf-8")
    print(f"\n{n_pass}/{n} PASS → {RESULT}")
    return 0 if n_pass == n else 1


if __name__ == "__main__":
    raise SystemExit(main())
