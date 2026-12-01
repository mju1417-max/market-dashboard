#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p70_track_b_state.py — 제70차 트랙B: 증분 상태 캐시(원시 5분 격자) + 특징 계산.

설계(5항)
  · 원본 1분봉 전체를 매 회차 다시 적재·재계산하지 않는다.
    - 부트스트랩 1회: build_from~현재 1분봉을 종목별 5분 격자로 1회 적재(state/).
    - 증분 회차: 최근 `backfill_bins`(기본 24봉=2시간) 구간만 다시 읽어 해당 봉을 덮어쓴다.
  · 특징은 **예측 대상 행(종목별 최신 완결봉)만** 계산한다. 시장 집계(등락·breadth·변동성·regime z)는
    원시 격자에서 벡터화 1패스로 계산해 p69 정의와 동일하게 유지한다.
  · 모델·특징 정의는 p69 purged v1 로 고정(학습/예측 분리). 이 파일은 학습을 하지 않는다.
  · `full_reference()`는 p69 build와 같은 전격자 재계산 경로로, ①증분 특징 동등성 검증 ②고부하
    부하원 ③콜드스타트 비교 기준으로만 쓴다(원장에 쓰지 않는다).

정의는 `p69_track_b_build.py`와 동일(비교 가능성). p69 파일은 임포트·읽기만 한다.
"""
from __future__ import annotations

import hashlib
import io
import json
import os
import shutil
import signal
import sys
import time
import uuid
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import p70_track_b_common as C   # noqa: E402
import p68_track_b_multimarket as M68   # noqa: E402

TICK = C.TICK
FEATS = C.FEATS
NF = C.NF
SESSION = {}


# ─────────────────────────────────────────────────────────────── 기본 도우미
def _agg5(ts, o, h, l, c, v):
    """1분봉 → 5분봉(벡터화). p68 `_agg5`와 같은 의미(첫 시가/마지막 종가/max/min/합/개수).

    tv = Σ(1분 종가 × 1분 거래량) — p68과 동일(5분 종가×5분 합이 아니다).
    """
    ts = np.asarray(ts, np.int64)
    bb = (ts // TICK) * TICK
    u, inv = np.unique(bb, return_inverse=True)
    n = u.size
    k = ts.size
    ar = np.arange(k)
    first = np.full(n, k, np.int64)
    last = np.full(n, -1, np.int64)
    np.minimum.at(first, inv, ar)
    np.maximum.at(last, inv, ar)
    oo = np.full(n, np.nan); cc = np.full(n, np.nan)
    oo = np.asarray(o, float)[np.minimum(first, k - 1)]
    cc = np.asarray(c, float)[np.maximum(last, 0)]
    hh = np.full(n, -np.inf); ll = np.full(n, np.inf)
    np.maximum.at(hh, inv, np.asarray(h, float))
    np.minimum.at(ll, inv, np.asarray(l, float))
    vv = np.zeros(n); nn = np.zeros(n); tvv = np.zeros(n)
    np.add.at(vv, inv, np.asarray(v, float))
    np.add.at(nn, inv, 1.0)
    np.add.at(tvv, inv, np.asarray(c, float) * np.asarray(v, float))
    hh[~np.isfinite(hh)] = np.nan
    ll[~np.isfinite(ll)] = np.nan
    return {"bin": u, "o": oo, "h": hh, "l": ll, "c": cc, "v": vv, "n": nn, "tv": tvv}


def _session_mask(mk, ts_close: np.ndarray) -> np.ndarray:
    """M68.in_session 과 동일한 세션 판정(벡터화, KST 고정 +9h)."""
    sec = ((ts_close.astype(np.int64) + 9 * 3600) % 86400)
    s = C.MARKETS[mk]["session"]
    if s is None:
        return np.ones(ts_close.size, bool)
    a, b = s
    if b <= 86400:
        return (sec >= a) & (sec < b)
    return (sec >= a) | (sec < (b - 86400))


def _ffill2d(a: np.ndarray) -> np.ndarray:
    idx = np.where(np.isfinite(a), np.arange(a.shape[1])[None, :], -1)
    last = np.maximum.accumulate(idx, axis=1)
    out = np.where(last >= 0, np.take_along_axis(a, np.maximum(last, 0), axis=1), np.nan)
    return out


def _shift(a: np.ndarray, k: int) -> np.ndarray:
    out = np.full(a.size, np.nan)
    if k < a.size:
        out[k:] = a[:-k]
    return out


def _trailing_std(x: np.ndarray, w: int) -> np.ndarray:
    n = x.size
    cs = np.concatenate([[0.0], np.cumsum(x)])
    cs2 = np.concatenate([[0.0], np.cumsum(x * x)])
    out = np.full(n, np.nan)
    out[w - 1:] = np.sqrt(np.maximum((cs2[w:] - cs2[:n - w + 1]) / w
                                     - ((cs[w:] - cs[:n - w + 1]) / w) ** 2, 0.0))
    return out


def _roll_sum_w(a: np.ndarray, w: int) -> np.ndarray:
    n = a.size
    cs = np.concatenate([[0.0], np.cumsum(np.nan_to_num(a, nan=0.0))])
    out = np.full(n, np.nan)
    if n >= w:
        out[w - 1:] = cs[w:] - cs[:n - w + 1]
    return out


# ─────────────────────────────────────────────────────────────── 상태 캐시(세대별 원자 저장)
# 제71차 P1-B: c/o/h/l/tv/n.npy 순차 덮어쓰기를 없앤다.
#   ① 세대 임시 디렉터리(`.building-<gen>`)에 6배열 + meta.json 전체를 쓰고 fsync
#   ② 배열별 SHA-256·형상·dtype·봉 컷오프를 meta 에 기록하고 **파일을 다시 읽어 검증**
#   ③ 검증 통과분만 `gen-<gen>` 으로 원자적 rename(디렉터리 교체)
#   ④ `manifest.json` 을 tmp+os.replace 로 원자 교체(이 시점에만 새 세대가 '현재'가 된다)
#   ⑤ 로드 시 매니페스트 세대 → 최신 세대 순으로 SHA 검증, 불완전 세대면 이전 정상 세대로 자동 복구
STATE_KEYS = ("c", "o", "h", "l", "tv", "n")
MANIFEST = "manifest.json"


def _dir(mk):
    return C.STATE70 / mk


def state_meta_path(mk):
    return _dir(mk) / "meta.json"


def manifest_path(mk):
    return _dir(mk) / MANIFEST


def _sha256_bytes(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def _fsync_dir(d: Path):
    try:
        fd = os.open(str(d), os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except Exception:                                  # noqa: BLE001
        pass


def _atomic_json(path: Path, obj) -> None:
    tmp = path.with_name(f".{path.name}.tmp-{os.getpid()}-{uuid.uuid4().hex[:6]}")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1, default=str)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)
    _fsync_dir(path.parent)


def _gen_name() -> str:
    return f"{int(time.time() * 1000)}-{os.getpid()}-{uuid.uuid4().hex[:6]}"


def _list_gens(d: Path):
    """완성된 세대 디렉터리 이름(최신순). `.building-*` 은 절대 후보가 아니다."""
    out = []
    if not d.exists():
        return out
    for p in d.iterdir():
        if not p.is_dir() or not p.name.startswith("gen-"):
            continue
        gen = p.name[4:]
        try:
            ts = int(gen.split("-")[0])
        except Exception:                              # noqa: BLE001
            ts = int(p.stat().st_mtime * 1000)
        try:
            mt = int(p.stat().st_mtime_ns)
        except Exception:                              # noqa: BLE001
            mt = 0
        out.append((ts, mt, gen))
    out.sort(key=lambda x: (x[0], x[1], x[2]), reverse=True)
    return [g for _t, _m, g in out]


def _read_manifest(mk):
    p = manifest_path(mk)
    if not p.exists():
        return None
    try:
        return C.jload(p)
    except Exception:                                  # noqa: BLE001
        return None


def _read_gen(d: Path, gen: str, verify: bool = True):
    """세대 디렉터리 → (state dict, full meta) 또는 (None, 사유)."""
    gd = d / f"gen-{gen}"
    mp = gd / "meta.json"
    if not gd.is_dir() or not mp.exists():
        return None, {"gen": gen, "reason": "MISSING_DIR_OR_META"}
    try:
        meta = json.loads(mp.read_text(encoding="utf-8"))
    except Exception as e:                             # noqa: BLE001
        return None, {"gen": gen, "reason": f"META_UNREADABLE:{e}"}
    arrays = meta.get("arrays") or {}
    st = {"meta": {k: v for k, v in meta.items() if k != "arrays"}}
    for k in STATE_KEYS:
        p = gd / f"{k}.npy"
        info = arrays.get(k) or {}
        if not p.exists():
            return None, {"gen": gen, "reason": f"MISSING_ARRAY:{k}"}
        try:
            raw = p.read_bytes()
        except Exception as e:                         # noqa: BLE001
            return None, {"gen": gen, "reason": f"ARRAY_UNREADABLE:{k}:{e}"}
        if verify and info.get("sha256") and _sha256_bytes(raw) != info["sha256"]:
            return None, {"gen": gen, "reason": f"SHA_MISMATCH:{k}"}
        try:
            arr = np.load(io.BytesIO(raw), allow_pickle=False)
        except Exception as e:                         # noqa: BLE001
            return None, {"gen": gen, "reason": f"NPY_CORRUPT:{k}:{e}"}
        if info.get("shape") and list(arr.shape) != [int(x) for x in info["shape"]]:
            return None, {"gen": gen, "reason": f"SHAPE_MISMATCH:{k}"}
        st[k] = arr
    if verify:
        bc = st["meta"].get("bar_cutoff") or {}
        want_B = int(bc.get("B") or st["meta"].get("B") or 0)
        if want_B and int(st["c"].shape[1]) != want_B:
            return None, {"gen": gen, "reason": "B_MISMATCH"}
        if int(st["c"].shape[0]) != int(st["o"].shape[0]) or st["c"].shape != st["h"].shape:
            return None, {"gen": gen, "reason": "ARRAY_ROW_MISMATCH"}
    return st, meta


def _load_legacy(mk):
    """제70차 레이아웃(state/<mk>/{k}.npy + meta.json) — 세대 저장 이관 전 호환."""
    d = _dir(mk)
    mpath = state_meta_path(mk)
    if not mpath.exists():
        return None
    meta = C.jload(mpath) or {}
    st = {"meta": meta}
    for k in STATE_KEYS:
        p = d / f"{k}.npy"
        if not p.exists():
            return None
        st[k] = np.load(p, allow_pickle=False)
    st["meta"]["_legacy_layout"] = True
    return st


def load_state(mk, mmap=False, verify=True):
    """최신 정상 세대를 읽는다. 불완전 세대는 건너뛰고 이전 정상 세대로 자동 복구한다."""
    d = _dir(mk)
    man = _read_manifest(mk)
    cands = []
    if man and man.get("generation"):
        cands.append(str(man["generation"]))
    for g in _list_gens(d):
        if g not in cands:
            cands.append(g)
    problems = []
    for gen in cands:
        st, meta = _read_gen(d, gen, verify=verify)
        if st is None:
            problems.append(meta)
            continue
        st["meta"]["_generation"] = gen
        st["meta"]["_load"] = {"requested": (man or {}).get("generation"), "problems": problems}
        if problems:                                    # 자동 복구: 매니페스트를 정상 세대로 되돌린다
            _write_manifest(mk, gen, st["meta"], meta,
                            recovered_from=(man or {}).get("generation"), problems=problems)
            st["meta"]["_recovered"] = {"from": (man or {}).get("generation"), "to": gen,
                                         "problems": problems}
            C.log_stage(f"state[{mk}] recover gen={gen} (manifest={(man or {}).get('generation')}, "
                        f"problems={problems})")
        return st
    legacy = _load_legacy(mk)
    if legacy is not None:
        C.log_stage(f"state[{mk}] legacy layout load (gens={len(cands)} problems={problems})")
    return legacy


def _write_manifest(mk, gen, meta_min, full_meta=None, recovered_from=None, problems=None):
    full_meta = full_meta or {}
    man = {"market": mk, "generation": gen, "format": "p71-gen-v1", "saved_at": C.now_kst(),
           "arrays": full_meta.get("arrays") or (meta_min.get("arrays") or {}),
           "bar_cutoff": full_meta.get("bar_cutoff") or meta_min.get("bar_cutoff"),
           "b0": full_meta.get("b0", meta_min.get("b0")), "B": full_meta.get("B", meta_min.get("B")),
           "n_symbols": full_meta.get("n_symbols") or meta_min.get("n_symbols"),
           "history": [{"generation": g, "saved_at": C.now_kst()} for g in _list_gens(_dir(mk))[:3]]}
    if recovered_from:
        man["recovered_from"] = recovered_from
        man["recovery_problems"] = problems or []
    _atomic_json(manifest_path(mk), man)


def verify_generation(mk, gen=None) -> dict:
    """세대 무결성 검사(시험·감사용). gen 미지정 시 매니페스트 세대."""
    d = _dir(mk)
    gen = gen or (_read_manifest(mk) or {}).get("generation")
    if not gen:
        return {"ok": False, "reason": "NO_MANIFEST"}
    st, meta = _read_gen(d, gen, verify=True)
    if st is None:
        return {"ok": False, **(meta if isinstance(meta, dict) else {"reason": str(meta)})}
    return {"ok": True, "generation": gen,
            "arrays": {k: {"shape": list(st[k].shape), "dtype": str(st[k].dtype),
                            "sha256": meta["arrays"][k]["sha256"]} for k in STATE_KEYS},
            "bar_cutoff": meta.get("bar_cutoff")}


def _prune(d: Path, keep_gen: str, keep: int = 2):
    gens = _list_gens(d)
    keep_set = {keep_gen} | set(gens[:max(keep, 1)])
    for g in gens:
        if g in keep_set:
            continue
        shutil.rmtree(d / f"gen-{g}", ignore_errors=True)
    for p in d.iterdir():                              # 장애로 남은 임시 빌드 디렉터리(1시간 경과) 정리
        if p.is_dir() and p.name.startswith(".building-"):
            try:
                if time.time() - p.stat().st_mtime > 3600:
                    shutil.rmtree(p, ignore_errors=True)
            except Exception:                          # noqa: BLE001
                pass


def save_state(mk, st, verify=True, fault_stage=None, fault_after=None, keep=2):
    """세대별 원자 저장. fault_stage/fault_after 는 SIGKILL 장애주입 시험 전용 훅이다."""
    d = _dir(mk)
    d.mkdir(parents=True, exist_ok=True)
    gen = _gen_name()
    build = d / f".building-{gen}"
    build.mkdir(parents=True, exist_ok=True)
    arrays = {}
    try:
        for n, k in enumerate(STATE_KEYS):
            p = build / f"{k}.npy"
            with open(p, "wb") as f:
                np.save(f, st[k])
                f.flush()
                os.fsync(f.fileno())
            raw = p.read_bytes()
            arrays[k] = {"file": f"{k}.npy", "shape": [int(x) for x in np.shape(st[k])],
                         "dtype": str(np.asarray(st[k]).dtype), "bytes": len(raw),
                         "sha256": _sha256_bytes(raw)}
            if fault_stage == "array" and fault_after is not None and n + 1 >= int(fault_after):
                os.kill(os.getpid(), signal.SIGKILL)     # 시험: 부분 저장 상태에서 강제 종료
        meta = dict(st["meta"])
        meta.pop("arrays", None)
        meta.pop("bar_cutoff", None)
        meta = {k: v for k, v in meta.items() if not str(k).startswith("_")}
        B = int(np.shape(st["c"])[1])
        meta.update({"generation": gen, "format": "p71-gen-v1", "saved_at": C.now_kst(),
                     "B": B,                      # 배열이 _extend 로 늘어난 실제 폭과 일치시킨다
                     "arrays": arrays,
                     "bar_cutoff": {"b0": int(meta["b0"]), "B": B,
                                    "last_data_bin": (int(meta["last_data_bin"])
                                                      if meta.get("last_data_bin") is not None else None),
                                    "first_bar_ts": int(meta["b0"]) * TICK,
                                    "last_grid_bar_ts": (int(meta["b0"]) + B - 1) * TICK}})
        _atomic_json(build / "meta.json", meta)
        if verify:                                        # 저장 직후 파일을 다시 읽어 검증
            for k in STATE_KEYS:
                raw = (build / f"{k}.npy").read_bytes()
                if _sha256_bytes(raw) != arrays[k]["sha256"]:
                    raise IOError(f"post-write sha mismatch: {k}")
        os.replace(build, d / f"gen-{gen}")               # ③ 완성 세대만 공개
        _fsync_dir(d)
        if fault_stage == "rename":
            os.kill(os.getpid(), signal.SIGKILL)          # 시험: 세대 공개 직후(매니페스트 교체 전) 종료
        prev = _read_manifest(mk) or {}
        hist = [h for h in (prev.get("history") or [])][:keep]
        man = {"market": mk, "generation": gen, "format": "p71-gen-v1",
               "saved_at": C.now_kst(), "arrays": arrays, "bar_cutoff": meta["bar_cutoff"],
               "b0": meta.get("b0"), "B": meta.get("B"),
               "n_symbols": meta.get("n_symbols") or int(np.shape(st["c"])[0]),
               "previous": prev.get("generation"),
               "history": ([{"generation": prev.get("generation"), "saved_at": prev.get("saved_at")}]
                           + hist) if prev.get("generation") else hist}
        _atomic_json(manifest_path(mk), man)              # ④ 원자적 매니페스트 교체
        if fault_stage == "manifest":
            os.kill(os.getpid(), signal.SIGKILL)          # 시험: 매니페스트 교체 직후 종료
        _atomic_json(state_meta_path(mk), {k: v for k, v in meta.items() if k != "arrays"})
        _prune(d, gen, keep=keep)
        return {"generation": gen, "arrays": arrays, "manifest": str(manifest_path(mk))}
    except BaseException:
        shutil.rmtree(build, ignore_errors=True)
        raise


def _grid(mk, t_from, t_to):
    b0 = int(t_from) // TICK
    b1 = int(t_to) // TICK + 1
    return b0, max(1, b1 - b0)


def _sym_rows(mk):
    """종목 순서 — p69 build의 bars dict 순서(=정렬)와 일치시킨다."""
    return C.universe(mk)


def _new_arrays(S, B):
    return {k: np.full((S, B), np.nan, np.float32) for k in ("c", "o", "h", "l", "tv", "n")}


def _extend(st, Bnew):
    B = st["c"].shape[1]
    if Bnew <= B:
        return
    add = Bnew - B
    for k in ("c", "o", "h", "l", "tv", "n"):
        st[k] = np.concatenate([st[k], np.full((st[k].shape[0], add), np.nan, np.float32)], axis=1)


def _write_bins(st, si, grid_arrays, ev):
    """종목 si 의 특정 5분봉들만 원시 격자에 덮어쓴다."""
    i0 = ev["bin"] // TICK - st["meta"]["b0"]
    ok = (i0 >= 0) & (i0 < st["c"].shape[1])
    if not ok.any():
        return 0
    i0 = i0[ok]
    st["c"][si, i0] = ev["c"][ok]
    st["o"][si, i0] = ev["o"][ok]
    st["h"][si, i0] = ev["h"][ok]
    st["l"][si, i0] = ev["l"][ok]
    st["tv"][si, i0] = ev["tv"][ok]
    st["n"][si, i0] = ev["n"][ok]
    return int(ok.sum())


def bootstrap(mk, verbose=True, t_to=None):
    """전체 원시 격자 1회 적재(콜드 스타트). 이후 회차는 update()만 쓴다."""
    t0 = time.monotonic()
    W = C.WINDOWS[mk]
    t_from = C.ts_iso(W["build_from"])
    t_to = int(t_to or (max(int(time.time()), C.data_end(mk)) + 600))
    b0, B = _grid(mk, t_from, t_to)
    syms = _sym_rows(mk)
    S = len(syms)
    st = {"meta": {"market": mk, "b0": b0, "B": int(B), "symbols": syms, "built_at": C.now_kst(),
                   "build_from": C.kst(t_from), "n_backfills": 0}}
    st.update(_new_arrays(S, B))
    t_read = time.monotonic()
    bars = C.candles_1m(mk, syms, t_from, t_to)
    t_read = time.monotonic() - t_read
    t_agg = 0.0
    for si, sym in enumerate(syms):
        d = bars.get(sym)
        if not d or d["ts"].size == 0:
            continue
        ta = time.monotonic()
        ev = _agg5(d["ts"], d["open"], d["high"], d["low"], d["close"], d["volume"])
        t_agg += time.monotonic() - ta
        _write_bins(st, si, None, ev)
    st["meta"].update({"n_symbols": S, "t_read_s": round(t_read, 2), "t_agg_s": round(t_agg, 2),
                       "bootstrap_s": round(time.monotonic() - t0, 2)})
    save_state(mk, st)
    if verbose:
        print(f"[{mk}] bootstrap S={S} B={B} read={round(t_read,2)}s agg={round(t_agg,2)}s "
              f"total={round(time.monotonic()-t0,2)}s", flush=True)
    return st


def update(mk, st, backfill_bins=24, verbose=True, t_to=None):
    """증분 갱신: 최근 backfill_bins 구간만 재조회해 해당 봉을 덮어쓴다."""
    t0 = time.monotonic()
    meta = st["meta"]
    b0 = meta["b0"]
    syms = meta["symbols"]
    S = st["c"].shape[0]
    now_bin = (int(t_to or time.time()) // TICK) - b0
    _extend(st, int(max(now_bin + 2, 1)))
    last_used = int(meta.get("last_data_bin", 0))
    lo_bin = max(0, min(last_used, now_bin) - int(backfill_bins))
    t_from = (b0 + lo_bin) * TICK
    t_till = (b0 + st["c"].shape[1]) * TICK
    t_rd = time.monotonic()
    bars = C.candles_1m(mk, syms, t_from, t_till)
    t_read = time.monotonic() - t_rd
    t_upd = time.monotonic()
    n_bars = 0
    max_bin = last_used
    for si, sym in enumerate(syms):
        d = bars.get(sym)
        if not d or d["ts"].size == 0:
            continue
        ev = _agg5(d["ts"], d["open"], d["high"], d["low"], d["close"], d["volume"])
        n_bars += _write_bins(st, si, None, ev)
        if ev["bin"].size:
            max_bin = max(max_bin, int(ev["bin"][-1] // TICK - b0))
    t_upd = time.monotonic() - t_upd
    meta.update({"last_update_at": C.now_kst(), "last_data_bin": int(max_bin),
                 "n_backfills": int(meta.get("n_backfills", 0)) + 1,
                 "last_backfill_bins": int(backfill_bins),
                 "last_t_read_s": round(t_read, 3), "last_t_update_s": round(t_upd, 3),
                 "last_bars_written": int(n_bars)})
    save_state(mk, st)
    out = {"market": mk, "read_s": round(t_read, 3), "update_s": round(t_upd, 3),
           "bars_written": int(n_bars), "backfill_bins": int(backfill_bins),
           "total_s": round(time.monotonic() - t0, 3)}
    if verbose:
        print(f"[{mk}] update backfill={backfill_bins} bins read={out['read_s']}s "
              f"write={out['update_s']}s bars={n_bars}", flush=True)
    return out


# ─────────────────────────────────────────────────────────────── 시장 집계(벡터화)
def market_series(st, mk):
    """mkt60/mkt1440/breadth/mvol/regime_z 시계열 — p69 build 정의 그대로."""
    c = st["c"]
    S, B = c.shape
    b0 = st["meta"]["b0"]
    ts_close = (np.arange(B, dtype=np.int64) + b0) * TICK + TICK
    sess = _session_mask(mk, ts_close)
    has = np.isfinite(c)
    has_s = has & sess[None, :]
    cff = _ffill2d(c)
    sh12 = np.full_like(cff, np.nan)
    sh12[:, 12:] = cff[:, :-12]
    sh288 = np.full_like(cff, np.nan)
    sh288[:, 288:] = cff[:, :-288]
    with np.errstate(all="ignore"):
        r60 = cff / np.maximum(sh12, 1e-12) - 1.0
        r1440 = cff / np.maximum(sh288, 1e-12) - 1.0
    pos60 = np.isfinite(r60); pos1440 = np.isfinite(r1440)
    thr = max(3, S * 0.05)
    cnt60 = pos60.sum(0).astype(float)
    cnt1440 = pos1440.sum(0).astype(float)
    s60 = np.nansum(np.where(pos60, r60, 0.0), axis=0)
    s1440 = np.nansum(np.where(pos1440, r1440, 0.0), axis=0)
    mkt60 = np.where(cnt60 >= thr, s60 / np.maximum(cnt60, 1), np.nan)
    mkt1440 = np.where(cnt1440 >= thr, s1440 / np.maximum(cnt1440, 1), np.nan)
    prev = np.full_like(cff, np.nan)
    prev[:, 1:] = cff[:, :-1]
    with np.errstate(all="ignore"):
        r5 = np.log(np.maximum(cff, 1e-12) / np.maximum(prev, 1e-12))
    ok5 = np.isfinite(r5)
    bn = ok5.sum(0).astype(float)
    bp = (ok5 & (r5 > 0)).sum(0).astype(float)
    breadth = np.where(bn > 0, bp / np.maximum(bn, 1), np.nan)
    mvol = _trailing_std(np.nan_to_num(mkt60, nan=0.0), 288)
    # regime_z: 최대 8640봉 창의 (x - mean)/std, 유효 표본 ≥288 & std>1e-9
    w = 8640
    x = mkt1440
    fin = np.isfinite(x)
    xz = np.where(fin, x, 0.0)
    cs = np.concatenate([[0.0], np.cumsum(xz)])
    cs2 = np.concatenate([[0.0], np.cumsum(xz * xz)])
    cf = np.concatenate([[0.0], np.cumsum(fin.astype(float))])
    rz = np.full(B, np.nan)
    for i in range(B):
        lo = max(0, i - w + 1)
        cnt = cf[i + 1] - cf[lo]
        if cnt < 288:
            continue
        s1 = cs[i + 1] - cs[lo]
        s2 = cs2[i + 1] - cs2[lo]
        mu = s1 / cnt
        var = max(s2 / cnt - mu * mu, 0.0)
        if var <= 1e-18:
            continue
        rz[i] = (x[i] - mu) / np.sqrt(var)
    return {"sess": sess, "mkt60": mkt60, "mkt1440": mkt1440, "breadth": breadth,
            "mvol": mvol, "rz": rz, "cff": cff, "has": has, "has_s": has_s}


# ─────────────────────────────────────────────────────────────── 특징(예측 대상 행만)
def _sym_feat(st, mk, si, i, ser, price_floor):
    """한 (종목, 봉)의 특징 벡터 — p69 build 정의와 동일.

    종가 대체(cff)는 시장 시계열의 **전역 ffill** 값을 그대로 쓴다(꼬리 창만으로 다시 채우면
    장기 무거래 종목에서 p69와 달라진다). 롤링 창은 꼬리 289봉만 쓴다.
    """
    c = st["c"]; h = st["h"]; l = st["l"]; tv = st["tv"]; n = st["n"]
    b0 = st["meta"]["b0"]
    lo = max(0, i - 289)
    cff = ser["cff"][si, lo:i + 1].astype(np.float64)
    m = cff.size
    j = m - 1
    if not np.isfinite(cff[j]):
        return None
    cs = c[si, lo:i + 1].astype(np.float64)
    hs = np.isfinite(cs)
    h_s = h[si, lo:i + 1].astype(np.float64)
    l_s = l[si, lo:i + 1].astype(np.float64)
    tv_s = tv[si, lo:i + 1].astype(np.float64)
    n_s = n[si, lo:i + 1].astype(np.float64)
    sess = ser["sess"][lo:i + 1]
    has_s = hs & sess
    hf = np.where(has_s, h_s, -np.inf)
    lf = np.where(has_s, l_s, np.inf)

    def r(k):
        if i - k < 0 or not np.isfinite(ser["cff"][si, i - k]):
            return np.nan
        return float(ser["cff"][si, i] / ser["cff"][si, i - k] - 1.0)

    def rng(w):
        a = max(0, j - w + 1)
        return (np.nanmax(hf[a:j + 1]) - np.nanmin(lf[a:j + 1])) / cff[j]

    def rsum(arr, w):
        a = max(0, j - w + 1)
        if j + 1 < w:
            return np.nan
        return float(np.nansum(arr[a:j + 1]))

    F = {}
    F["ret5"], F["ret15"], F["ret30"], F["ret60"] = r(1), r(3), r(6), r(12)
    F["ret120"], F["ret1440"] = r(24), r(288)
    F["rng15"], F["rng30"], F["rng60"], F["rng1440"] = rng(3), rng(6), rng(12), rng(288)
    tv3, tv12, tv288 = rsum(tv_s, 3), rsum(tv_s, 12), rsum(tv_s, 288)
    F["ltv60"] = np.log10(1 + max(tv12, 1)) if np.isfinite(tv12) else np.nan
    F["ltv1440"] = np.log10(1 + max(tv288, 1)) if np.isfinite(tv288) else np.nan
    F["tvz24"] = (F["ltv60"] - np.log10(1 + tv288 / 24.0)) if np.isfinite(F["ltv60"]) else np.nan
    F["accel"] = tv3 / max(tv12 / 4.0, 1e-9) if np.isfinite(tv12) else np.nan
    F["fill60"] = rsum(n_s, 12) / 60.0
    F["fill1440"] = rsum(n_s, 288) / 288.0
    mx = np.nanmax(hf[max(0, j - 287):j + 1]); mn = np.nanmin(lf[max(0, j - 287):j + 1])
    F["disthi1440"] = cff[j] / mx - 1.0 if np.isfinite(mx) else np.nan
    F["boxpos1440"] = (cff[j] - mn) / max(mx - mn, 1e-12) if np.isfinite(mx) else np.nan
    ma3 = rsum(np.where(hs, cs, 0.0), 3) / max(rsum(hs.astype(float), 3), 1)
    ma288 = rsum(np.where(hs, cs, 0.0), 288) / max(rsum(hs.astype(float), 288), 1)
    F["ma15"] = cff[j] / max(ma3, 1e-12) - 1.0
    F["ma1440"] = cff[j] / max(ma288, 1e-12) - 1.0
    r5s = np.full(m, 0.0)
    full_cff = ser["cff"][si]
    if i >= 288:
        segc = full_cff[i - 288:i + 1].astype(np.float64)
        with np.errstate(all="ignore"):
            rr = np.log(np.maximum(segc[1:], 1e-12) / np.maximum(segc[:-1], 1e-12))
        rr = np.nan_to_num(rr, nan=0.0, posinf=0.0, neginf=0.0)
        F["vol1440"] = float(np.std(rr))
    else:
        F["vol1440"] = np.nan
    F["mkt_ret60"] = ser["mkt60"][i]
    F["mkt_ret1440"] = ser["mkt1440"][i]
    F["mkt_vol1440"] = ser["mvol"][i]
    F["breadth5"] = ser["breadth"][i]
    F["regime_z"] = ser["rz"][i]
    F["excess60"] = F["ret60"] - ser["mkt60"][i]
    F["logprice"] = np.log10(max(cff[j], 1e-9))
    hod = (((int(i) + b0) * TICK + TICK + 9 * 3600) % 86400) / 86400.0
    F["hour_sin"] = np.sin(2 * np.pi * hod)
    F["hour_cos"] = np.cos(2 * np.pi * hod)
    F["rs_pct60"] = np.nan      # 횡단면 순위는 호출자가 채운다
    return F


def cross_section(st, mk, ser, i, price_floor):
    """봉 i 의 유효 행 횡단면 → (sym_idx -> rs_pct60). p69와 같은 오름차순 순위/행수."""
    c = st["c"]
    cff = ser["cff"]
    has_s = ser["has_s"]
    with np.errstate(all="ignore"):
        ret60 = np.where(i - 12 >= 0, cff[:, i] / cff[:, i - 12] - 1.0, np.nan)
    valid = has_s[:, i] & (np.isfinite(cff[:, i])) & (cff[:, i] >= price_floor) & np.isfinite(ret60)
    idx = np.flatnonzero(valid)
    out = {}
    if idx.size == 0:
        return out
    order = np.argsort(ret60[idx], kind="stable")
    ranks = np.arange(1, idx.size + 1, dtype=np.float64) / idx.size
    for pos, oi in zip(order, ranks):
        out[int(idx[pos])] = float(oi)
    return out


def features_rows(st, mk, rows, ser=None):
    """rows = [(sym_idx, bin_idx)] → (X, diag). 특징 정의는 p69 build와 동일."""
    price_floor = C.MARKETS[mk]["price_floor"]
    ser = ser or market_series(st, mk)
    b0 = st["meta"]["b0"]
    X = np.full((len(rows), NF), np.nan, np.float32)
    diag = []
    xs = {}
    for n, (si, i) in enumerate(rows):
        F = _sym_feat(st, mk, si, i, ser, price_floor)
        if F is None:
            diag.append({"sym_idx": si, "bin": int(i), "ok": False})
            continue
        if i not in xs:
            xs[i] = cross_section(st, mk, ser, i, price_floor)
        F["rs_pct60"] = xs[i].get(si, np.nan)
        for j, f in enumerate(FEATS):
            X[n, j] = F[f]
        diag.append({"sym_idx": si, "bin": int(i), "ok": True})
    return X, diag


def valid_mask(st, mk, ser, rows):
    """p69 build 의 행 유효조건: 세션 내 & 종가 ≥ price_floor & ret60 유한."""
    price_floor = C.MARKETS[mk]["price_floor"]
    out = []
    cff = ser["cff"]
    for si, i in rows:
        ok = (ser["has_s"][si, i] and np.isfinite(cff[si, i]) and cff[si, i] >= price_floor
              and i - 12 >= 0 and np.isfinite(cff[si, i - 12]))
        out.append(bool(ok))
    return np.array(out, bool)


# ─────────────────────────────────────────────────────────────── 전격자 재계산(검증·부하·기준)
def full_reference(mk, t_to=None, verbose=False, feat_limit=None, feat_indices=None):
    """p69 build와 동일한 전격자 특징 행렬을 DB에서 직접 재계산한다(쓰기 없음).

    반환: dict(b0, B, syms, sym_rows, bin, X, t_read, t_calc, t_total)
    5항 ①증분 특징 동등성 ②고부하 부하원 ③콜드스타트 비교용.
    """
    t0 = time.monotonic()
    W = C.WINDOWS[mk]
    t_from = C.ts_iso(W["build_from"])
    t_to = int(t_to or (max(int(time.time()), C.data_end(mk)) + 600))
    b0, B = _grid(mk, t_from, t_to)
    syms = _sym_rows(mk)
    S = len(syms)
    bars = C.candles_1m(mk, syms, t_from, t_to)
    t_read = time.monotonic() - t0
    t1 = time.monotonic()
    Cm = np.full((S, B), np.nan, np.float32)
    Om = np.full((S, B), np.nan, np.float32)
    Hm = np.full((S, B), np.nan, np.float32)
    Lm = np.full((S, B), np.nan, np.float32)
    TV = np.full((S, B), np.nan, np.float32)
    NN = np.full((S, B), np.nan, np.float32)
    for si, sym in enumerate(syms):
        d = bars.get(sym)
        if not d or d["ts"].size == 0:
            continue
        ev = _agg5(d["ts"], d["open"], d["high"], d["low"], d["close"], d["volume"])
        i0 = ev["bin"] // TICK - b0
        ok = (i0 >= 0) & (i0 < B)
        Cm[si, i0[ok]] = ev["c"][ok]; Om[si, i0[ok]] = ev["o"][ok]
        Hm[si, i0[ok]] = ev["h"][ok]; Lm[si, i0[ok]] = ev["l"][ok]
        NN[si, i0[ok]] = ev["n"][ok]; TV[si, i0[ok]] = ev["tv"][ok]
    st = {"meta": {"b0": b0, "B": B, "symbols": syms},
          "c": Cm, "o": Om, "h": Hm, "l": Lm, "tv": TV, "n": NN}
    ser = market_series(st, mk)
    # p69 build 처럼 전 종목 전 봉을 유효조건으로 모은다.
    price_floor = C.MARKETS[mk]["price_floor"]
    cff = ser["cff"]
    rows = []
    sym_rows = []
    for si in range(S):
        has_s = ser["has_s"][si]
        fin = np.isfinite(cff[si])
        with np.errstate(all="ignore"):
            ret60 = np.full(B, np.nan)
            ret60[12:] = cff[si, 12:] / cff[si, :-12] - 1.0
        valid = has_s & fin & (np.nan_to_num(cff[si], nan=-1) >= price_floor) & np.isfinite(ret60)
        ii = np.flatnonzero(valid)
        for i in ii:
            rows.append((si, int(i)))
        sym_rows.append(ii)
    # 횡단면 순위를 봉 단위로 한 번에(표본 제한 시에도 해당 봉 전체 종목으로 계산)
    rs = np.full(len(rows), np.nan, np.float32)
    by_bin = {}
    for k, (si, i) in enumerate(rows):
        by_bin.setdefault(i, []).append(k)
    if feat_indices is not None:
        calc_ks = set(int(x) for x in feat_indices)
    elif not feat_limit:
        calc_ks = set(range(len(rows)))
    else:
        calc_ks = set(range(max(0, len(rows) - feat_limit), len(rows)))
    for i, ks in by_bin.items():
        xsr = cross_section(st, mk, ser, i, price_floor)
        for k in ks:
            rs[k] = xsr.get(rows[k][0], np.nan)
    X = np.full((len(rows), NF), np.nan, np.float32)
    for k, (si, i) in enumerate(rows):
        if k not in calc_ks:
            continue
        F = _sym_feat(st, mk, si, i, ser, price_floor)
        if F is None:
            continue
        F["rs_pct60"] = float(rs[k])
        for j, f in enumerate(FEATS):
            X[k, j] = F[f]
    t_calc = time.monotonic() - t1
    out = {"market": mk, "b0": b0, "B": B, "syms": syms, "rows": rows, "X": X,
           "feat_limit": feat_limit, "n_rows_feat": len(calc_ks),
           "feat_indices": sorted(calc_ks) if len(calc_ks) < 5000 else None,
           "t_read_s": round(t_read, 2), "t_calc_s": round(t_calc, 2),
           "t_total_s": round(time.monotonic() - t0, 2), "n_rows": len(rows)}
    if verbose:
        print(f"[{mk}] full_reference rows={len(rows)} read={out['t_read_s']}s "
              f"calc={out['t_calc_s']}s total={out['t_total_s']}s", flush=True)
    return out


def data_last_bin(st, mk):
    """격자에서 봉이 존재하는 마지막 bin(전종목 최대)."""
    has = np.isfinite(st["c"])
    if not has.any():
        return 0
    return int(np.where(has.any(axis=0))[0].max())


def symbol_last_bin(st):
    has = np.isfinite(st["c"])
    return np.where(has.any(axis=1), has.shape[1] - 1 - np.argmax(has[:, ::-1], axis=1), -1)
