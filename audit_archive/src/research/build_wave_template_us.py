#!/usr/bin/env python3
"""US_WAVE_RANK 동결 템플릿 생성 — `ACCEL×WAVE` 규칙을 라이브 트랙이 쓸 수 있게 고정.

배경
  `research/online_evaluator.py`의 `ACCELxWAVE`는 평가할 때마다 IS 사건 파형(템플릿)과
  IS 기준 z-정규화(mu/sd)를 후보 테이블에서 **다시 계산**한다(연구용). 전진검증 트랙은
  시간이 흐르며 새 봉을 보므로 그때마다 템플릿을 다시 만들면 규칙이 조용히 바뀐다.
  그래서 2026-11-19 06:53 평가와 **완전히 같은** 템플릿·mu/sd를 그대로 얼려 저장한다.
  (pattern_discovery_20261119.md: "템플릿을 11-19 이후로 동결하고 재학습 금지")

  핵심: 온라인 평가기의 후보 테이블은 패널(.npz) + 패널 꼬리 60봉(DB 재계산)이라,
  패널만으로 다시 만들면 거래가 끊긴 종목의 IS 꼬리봉이 빠져 템플릿·mu/sd가 조금 달라진다
  (2026-11-19 실측: 점수 최대 0.136 오차). 그래서 여기서는 `online_evaluator.run_market`을
  실제로 한 번 돌려 `WAVE_DEBUG`에 남은 **그 실행의 내부값**을 그대로 복사한다.

산출(버전별)
  v1  research/wave_template_us_v1.json / .npz  — 수정 전(오염) 패널로 2026-11-19 06:53 동결,
      `wave_template_us.json`/`.npz`에 그대로 보존(삭제 금지)
  v2  research/wave_template_us_v2.json / .npz  — `pd_build.py` chunk_min 수리 후 재생성한
      패널(.pd19/US.npz)로 다시 동결. 라이브 트랙(US_WAVE_RANK)이 쓰는 판.

사용
  python3 research/build_wave_template_us.py --version v2
  python3 research/build_wave_template_us.py --version v1 --panel-dir .pd19/v1   # 재현(감사용)

검증(같은 파일에 기록)
  1) 동결 템플릿으로 다시 계산한 점수가 이 실행의 점수와 일치(최대 절대오차)
  2) IS 문턱 = IS 상위 B×3건의 점수(online_evaluator.thr_from_is와 같은 값)
  3) OOS threshold 선택 재현: B5 → 14건/2적중, B10 → 38건/7적중

읽기 전용: 운영 DB mode=ro, 쓰기는 `research/wave_template_us.*` 뿐.
사용: python3 research/build_wave_template_us.py
"""
import argparse
import hashlib
import json
import sys
from datetime import datetime, timezone

import numpy as np

sys.path.insert(0, "<WORKSPACE>/research")
import online_evaluator as OE  # noqa: E402

OUT = {
    # v1: 수정 전(오염) 패널 시절 동결본. 비교·재현용으로 이름만 고정해 보존한다.
    "v1": ("<WORKSPACE>/research/wave_template_us_v1.npz",
           "<WORKSPACE>/research/wave_template_us_v1.json"),
    "v2": ("<WORKSPACE>/research/wave_template_us_v2.npz",
           "<WORKSPACE>/research/wave_template_us_v2.json"),
}
K = 5
CD_SEC = 1800


def zf(X, mu, sd):
    return np.clip((X - mu) / sd, -5, 5)


def wave_scores(Tf, Ts, Xf, Xs, k=K):
    """online_evaluator.wave_scores와 같은 식(독립 재계산용)."""
    Tf = Tf / np.maximum(np.linalg.norm(Tf, axis=1, keepdims=True), 1e-9)
    Ts = Ts / np.maximum(np.linalg.norm(Ts, axis=1, keepdims=True), 1e-9)
    out = np.zeros(len(Xf), dtype=np.float64)
    kk = min(k, len(Tf))
    for a in range(0, len(Xf), 20000):
        b = min(a + 20000, len(Xf))
        Xn = Xf[a:b] / np.maximum(np.linalg.norm(Xf[a:b], axis=1, keepdims=True), 1e-9)
        Sn = Xs[a:b] / np.maximum(np.linalg.norm(Xs[a:b], axis=1, keepdims=True), 1e-9)
        comb = 0.5 * (Xn @ Tf.T) + 0.5 * (Sn @ Ts.T)
        if kk > 1:
            idx = np.argpartition(-comb, kk - 1, axis=1)[:, :kk]
            out[a:b] = np.take_along_axis(comb, idx, 1).mean(1)
        else:
            out[a:b] = comb.max(1)
    return out


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--version", default="v2", choices=sorted(OUT))
    ap.add_argument("--panel-dir", default=None,
                    help="패널 .npz 디렉터리(기본 online_evaluator.PD19)")
    ap.add_argument("--expect", default=None,
                    help="쉼표구분 기대값 sel_b5/sel_b10 (예: 14x2,38x7) — 없으면 self-consistent만")
    args = ap.parse_args(argv)
    if args.panel_dir:
        OE.PD19 = args.panel_dir
    out_npz, out_json = OUT[args.version]
    legacy = (args.version == "v1")
    out = OE.run_market("US", ["ACCELxWAVE"])
    dbg = OE.WAVE_DEBUG
    if not dbg:
        print(json.dumps({"ok": False, "error": "online_evaluator did not expose WAVE_DEBUG"}))
        return 1
    Tf = dbg["Tf"].astype(np.float32)
    Ts = dbg["Ts"].astype(np.float32)
    mu = dbg["mu"]
    sd = dbg["sd"]
    score = dbg["score"]
    mask = dbg["mask"]
    is_per = dbg["is_per"]
    labels = dbg["labels"]
    ts_arr = dbg["ts"]
    sym_all = dbg["sym"]
    cfg = OE.CFG["US"]

    # 1) 동결 템플릿으로 점수 재계산 → 이 실행 점수와 일치해야 한다
    #    (후보 테이블은 패널 + 꼬리 60봉이라 패널에 없는 행은 비교에서 제외)
    z = np.load(f"{OE.PD19}/US.npz")
    p_sym = z["sym"].astype(np.int64)
    p_ts = z["ts"].astype(np.int64)
    lookup = {(int(p_sym[r]), int(p_ts[r])): r for r in range(len(p_ts))}
    rows, row_score = [], []
    for i in range(len(ts_arr)):
        r = lookup.get((int(sym_all[i]), int(ts_arr[i])))
        if r is None:
            continue
        rows.append(r)
        row_score.append(score[i])
    rows = np.array(rows, dtype=np.int64)
    rebuilt = wave_scores(Tf, Ts, zf(z["feats"][rows], mu, sd), z["shape"][rows])
    d = np.abs(rebuilt - np.array(row_score, dtype=np.float64))
    max_diff = float(np.max(d))
    n_bad = int((d > 1e-3).sum())

    # 2) IS 문턱
    sig_is = np.where(mask & is_per)[0]
    n_is_days = len(cfg["IS"])

    def thr_from(B):
        q = min(len(sig_is), max(B * n_is_days, 1))
        return float(np.sort(score[sig_is])[::-1][q - 1])

    thr_b5, thr_b10 = thr_from(5), thr_from(10)

    # 3) OOS threshold 선택 재현(쿨다운 1800초, 종목별 전수 이력)
    sym = dbg["sym"]
    sig_oos = np.where(mask & dbg["is_oos"])[0]

    def select(idx, thr):
        order = idx[np.argsort(ts_arr[idx], kind="mergesort")]
        last, out_ = {}, []
        for i in order:
            if score[i] < thr:
                continue
            s, t = int(sym[i]), int(ts_arr[i])
            if s in last and t - last[s] < CD_SEC:
                continue
            last[s] = t
            out_.append(int(i))
        return out_

    sel5, sel10 = select(sig_oos, thr_b5), select(sig_oos, thr_b10)
    lab = dbg["lab"]
    rep = {"sel_b5": [len(sel5), int(sum(1 for i in sel5 if lab[i] == 1))],
           "sel_b10": [len(sel10), int(sum(1 for i in sel10 if lab[i] == 1))]}
    if args.expect:
        e5, e10 = [x.strip() for x in args.expect.split(",")]
        rep["expect_b5"] = [int(x) for x in e5.lower().split("x")]
        rep["expect_b10"] = [int(x) for x in e10.lower().split("x")]
        expect_ok = (rep["sel_b5"] == rep["expect_b5"] and rep["sel_b10"] == rep["expect_b10"])
    else:
        expect_ok = True                    # v2는 새 기준이므로 기대값을 고정하지 않는다
    ok = expect_ok and max_diff <= 1e-3

    np.savez_compressed(out_npz, Tf=Tf, Ts=Ts)
    h = hashlib.sha256()
    for a in (Tf, Ts):
        h.update(np.ascontiguousarray(a).tobytes())
    for a in (mu, sd):
        h.update(np.ascontiguousarray(a, dtype=np.float64).tobytes())
    doc = {
        "name": "US_WAVE_RANK frozen template (ACCELxWAVE, %s)" % args.version,
        "template_version": args.version,
        "frozen_at": (("2026-11-19T06:53:31+09:00" if legacy
                       else datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds"))),
        "source": "online_evaluator.run_market('US', ['ACCELxWAVE']) 내부값 그대로(WAVE_DEBUG)",
        "k": K,
        # 라이브 채점기(forward_tracker, numpy 없이)가 그대로 쓰는 템플릿 행렬.
        #   float32 그대로의 값(float64로 승격) — JSON 왕복에서 손실 없음.
        "templates": {"f": np.asarray(Tf, dtype=np.float64).tolist(),
                      "s": np.asarray(Ts, dtype=np.float64).tolist()},
        "mu": [round(float(x), 8) for x in mu],
        "sd": [round(float(x), 8) for x in sd],
        "threshold_b5": round(thr_b5, 8),
        "threshold_b10": round(thr_b10, 8),
        "use_threshold": "threshold_b5",
        "n_templates": int(dbg["n_templates"]),
        "n_is_signals": int(len(sig_is)),
        "is_days": cfg["IS"],
        "oos_days": cfg["OOS"],
        "gate": {"r5_min": 0.02, "accel_ratio": 2.0, "tv_floor_usd": cfg["floor"],
                 "price_floor": cfg["noise"], "session": cfg["sess"]},
        "exit": {"tp_pct": 5.0, "sl_pct": 3.0, "hold_sec": 3600, "roundtrip_cost_pct": 0.20},
        # 피처 10(range_pos)의 60봉 저가창 정의 — 라이브 계산이 이 정의를 따라야 한다.
        "range_pos_definition": ("max" if legacy else "min"),
        "legacy_range_pos": bool(legacy),
        "panel": f"{OE.PD19}/US.npz",
        "feature_bug_note": (
            "v1: pd_build.py 수리(chunk_min, 2026-11-19) 이전 패널 값(range_pos=저가창 max() 오염) — "
            "라이브 트랙은 legacy_range_pos=True로 같은 정의를 재현했다. "
            "v2: 수리된 패널(chunk_min=min)로 다시 동결 — 라이브도 min() 정의를 쓴다."),
        "hash": h.hexdigest()[:16],
        "parity": {"score_max_abs_diff": max_diff, "n_rows_compared": int(len(rows)),
                   "n_rows_over_1e-3": n_bad, **rep, "ok": bool(ok)},
        "built_at": datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds"),
    }
    json.dump(doc, open(out_json, "w"), ensure_ascii=False, indent=1)
    print(json.dumps({"version": args.version, "ok": bool(ok), "n_templates": int(dbg["n_templates"]),
                      "threshold_b5": round(thr_b5, 6), "threshold_b10": round(thr_b10, 6),
                      "score_max_abs_diff": max_diff, "n_over_1e-3": n_bad, **rep},
                     ensure_ascii=False))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
