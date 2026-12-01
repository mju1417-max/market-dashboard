#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/common_ledger.py — 22차 P0-2 **신호·사건 공통 원장**.

왜 필요한가
  21차 보고에서 `sparse_grid` ACCEL 오탐을 "122.6건/일"로 적었는데, GPT 22차 검토는
  같은 자료에서 "155.4건/일"을 계산했다. 둘 다 틀린 값이 아니지만 **분모가 달랐다**:
    · 122.6 = 라벨이 확정된 신호(1,414) 중 lab==0 개수(1,226) / 10일
    · 155.4 = 정밀도(0.133, 분모 1,414)를 **전체 신호(1,792)** 에 외삽 → 1,792×(1−0.133)/10
  즉 "검열(라벨 미확정) 378건"을 어느 쪽에 넣느냐의 차이다. 한쪽은 분모에서 빼고,
  다른 쪽은 오탐 비율로 가정해 곱했다. 두 값이 동시에 리포트에 실리면 읽는 사람이
  어느 쪽을 믿어야 할지 알 수 없다.

  그래서 **모든 지표를 한 함수에서, 분모를 명시해** 산출한다. 정의는 아래 `DEFS` 에 있고,
  산출물 JSON 에도 분모(num/den)를 함께 남긴다. 새 지표를 추가할 때도 이 파일만 고친다.

정의(DEFS) — 반드시 분모와 함께 읽는다
  signals_raw       규칙 조건이 참인 **모든 행**(일일 예산·쿨다운 적용 전). 중복 제거 전.
  signals_selected  signals_raw 에 일일 10건 예산 + 종목별 30분 쿨다운(FIFO)을 적용한 뒤.
  labelled          selected 중 라벨 확정(lab∈{0,1}) — 앞 60분 안에 체결·가격이 확정된 것.
  tp / fp           labelled 중 lab==1 / lab==0.
  censored          selected 중 라벨 미확정(무거래 창·창 미완성·신호분 무체결 등).
  precision         tp / labelled           ← **정밀도의 분모는 라벨 확정 신호뿐**이다.
  precision_worst   tp / selected           ← 검열을 전부 오탐으로 가정한 하한(보수적).
  fp_per_day        fp / 일수                ← 실측 오탐(분모 labelled).
  fp_worst_per_day  (fp + censored) / 일수   ← 검열이 모두 오탐이면 이만큼.
  events_raw        lab==1 인 행 수(사건 중복 포함).
  events_dedup      같은 종목에서 60분 안에 겹친 lab==1 행을 1사건으로 묶은 **고유 사건**.
  captured          고유 사건 중 **직전 60분 안에 선택 신호가 하나라도 있던** 사건.
  capture_recall    captured / events_dedup  ← 사건 기준 재현율.
  first_capture     captured 중 가장 이른 신호가 사건 **이전 분**인 사건(= 진짜 사전 포착).
  pairs             (선택 신호, 포착 사건) 쌍의 총 개수 = 1:N 구조의 실제 크기.
  duplicate_matches pairs − captured  ← 한 사건에 달린 여분 신호 수(중복 매칭).
  multi_signal_events  신호가 2개 이상 붙은 사건 수.
  multi_event_signals  사건을 2개 이상 포착한 신호 수.
  signals_per_100_market_days / fp_per_100_market_days — 종목·일 단위 알림 부담(공정 비교용).

23차 P0-2 6지표(GPT 23차 4절 요구 — 서로 다른 분모를 절대 섞지 않는다)
  m1_signal_tp_precision      tp / labelled                       신호 하나가 +5%를 맞혔는가.
  m2_censored_precision       정밀도(검열 제외) + 보수적 하한 tp/selected + 검열/일.
  m3_event_capture            captured / events_dedup             고유 사건 기준 포착률.
  m4_decision_at_precapture   min(신호) + 60초 + 실측 결정지연 ≤ 사건 시작. 지연 0·중앙·p90 3가지를 병기.
  m5_lead_bucket_precapture   사건 시작 5·10·20분 이상 **전** 포착(lead 분 기준).
  m6_additional_capture       기존 전략이 놓친 사건 중 새 전략이 추가로 잡은 비율(별도 함수).

예산 단위(budget_unit) — 같은 "일 10건"이라도 코드가 다르다
  symbol  종목별 하루 10건(종목마다 카운터) + 종목별 30분 쿨다운.  ← common_ledger·sparse_grid
  market  전 종목 합계 하루 10건(전략 단위 전역 카운터) + 종목별 30분 쿨다운. ← online_evaluator.sel_fifo·전진 트랙

사용
  python3 research/common_ledger.py --window dev            # 두 방법 전체 원장(302종목)
  python3 research/common_ledger.py --window dev --populations   # A/B/C 모집단 분리(P0-3)
  python3 research/common_ledger.py --window hold --populations
  (결과: research/common_ledger_{window}_20261120.json)
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

WS = Path("<WORKSPACE>")
R = WS / "research"
sys.path.insert(0, str(R))
import auto_researcher as AR          # noqa: E402
import sparse_grid as SG              # noqa: E402
import sparse_shards as SH            # noqa: E402  (25차 P0-3: 활성+샤드 통합 리더)

KST = timezone(timedelta(hours=9))
OP_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
SG_DB = R / "sparse_grid.db"

TP, SL, HOLD = 0.05, 0.03, 60
FEE_PCT = 0.20
BUDGET_PER_DAY = 10
COOLDOWN_SEC = 1800
WINDOWS = SG.WINDOWS

RULES = {
    "ACCEL": lambda r5, p15, z: (r5 >= 0.02) & (r5 >= 2.0 * p15),
    "ZVOL2.5": lambda r5, p15, z: (z >= 2.5) & (r5 >= 0.01),
}

# ────────────────────────────── 24차 P0-2: 예산 규약 동결(버전 부여)
#  같은 "일 10건"이라도 단위가 다르면 다른 조건이다. 코드·출력에 항상 단위를 박는다.
#  25차 P0-2: v2 의 예산 단위 정의는 **그대로 두고**, 선택 순서 기준을 A(연구용) / B(실행 가능)로
#  분리해 v3 로 동결했다(v2 해시 64edfc2814988d37 은 v2 산출물에 그대로 남아 있다).
PROTOCOL_VERSION = "budget-proto-v3-20261120"
PROTOCOL_SUPERSEDES = dict(version="budget-proto-v2-20261120", hash="64edfc2814988d37",
                           unchanged="예산 단위(@symbol·@market·@global)·일 경계·쿨다운·타이브레이커")
LIVE_CHECK_SEC = 300          # forward_tracker 실행(체크) 주기 5분
FIFO_MODES = {
    "A": dict(code="A_chronological", label="A. 연구용 Chronological FIFO",
               order_key="bar_ts",
               use="전략 자체의 잠재 예측력 비교(연구 기준). 과거 데이터에서 봉 시각 순으로 예산·쿨다운 적용",
               claim="실측 아님 — 시간순 재생"),
    "B": dict(code="B_causal", label="B. 실행 가능 Causal FIFO",
               order_key="decision_epoch",
               use="승격 판단 기준. 각 시점까지 실제로 수신·확정 가능한 신호만을 대상으로 의사결정 가능 시각 순서로 예산·쿨다운 적용",
               claim="과거 데이터에는 신호별 실측 수신시각이 없다 → 지연 시뮬레이션/재생(measured=실측 지연분포 표본, check_grid=5분 체크 격자 가정)이며 실측값이 아니다"),
}
PROMOTION_FIFO = "B"          # 승격 판단은 실행 가능 Causal FIFO 성적을 우선한다
RESEARCH_FIFO = "A"           # 연구용 비교 자료
PROTOCOL = dict(
    version=PROTOCOL_VERSION,
    supersedes=PROTOCOL_SUPERSEDES,
    frozen_at="2026-11-20",
    fifo=dict(
        research=FIFO_MODES["A"],
        executable=FIFO_MODES["B"],
        promotion_metric="B_causal — 실측 수신시각이 없는 과거 구간에서는 재생·지연 시뮬레이션임을 표기",
        research_reference="A_chronological — 승격 기준 아님(비교 자료)",
        decision_epoch=("봉 마감(bar_ts+60) 이후 처음 도는 5분 체크(check_grid) 또는 "
                        "봉 마감 + 실측 지연분포 표본(measured=p10~p90/max 분위 보간) — 모두 재생"),
        day_boundary_B="의사결정 일(KST) — 확정 전에는 예산을 쓰지 않는다",
        cooldown_B="종목별 의사결정 시각 차이(라이브 코드는 봉 시각 차이 — 차이는 격리 테스트에 기록)",
        leakage_rule="decision_epoch ≤ T 인 선택은 T 시점 잘라내기 재생에서도 동일(접두 일치)",
    ),
    promotion_requires=("B_causal 정밀도·사건 추가포착·비용 반영 순손익을 함께 본다 — "
                        "현재 전 조합 평균 순손익 음수로 실거래 연결 금지 유지"),
    default_promotion_unit="market",
    units={
        "symbol": dict(label="@symbol", counter="종목별(종목마다 별 카운터)",
                       use="탐색·연구용 — 신호 밀도·탐지력 측정"),
        "market": dict(label="@market", counter="전략 하나 × 전 종목 합계",
                       use="**개별 전략 승격 평가 기본 예산** (@market 10/day)"),
        "global": dict(label="@global", counter="복수 전략 통합 합계",
                       use="운영 알림 피로도 제한(전략 여러 개 동시 가동 시)"),
    },
    per_day=10,
    cooldown_sec=COOLDOWN_SEC,
    cooldown_scope="종목별(전역 카운터와 별개)",
    day_boundary="KST 00:00 — day = (epoch + 9h) // 86400",
    fifo_order={"research": "A. 봉 시각(bar ts) 오름차순 — 기본값(key_ts 없음)",
                "executable": "B. 의사결정 가능 시각(decision_epoch) 오름차순 — select_* 의 key_ts",
                "live_parity": "decision_at(확정 시각) 오름차순 — forward_tracker 실측 장부"},
    tie_break="같은 시각 동률 → 종목 코드 오름차순(그다음 봉 시각)",
    apply_order="① 후보(규칙 참) ② 중복 이벤트 정리(같은 종목·같은 분 1건) ③ FIFO 예산·쿨다운",
    feature_version=SG.FEAT_VER,
)


def protocol_hash() -> str:
    import hashlib
    return hashlib.sha256(json.dumps(PROTOCOL, sort_keys=True, ensure_ascii=False)
                          .encode()).hexdigest()[:16]
DEFS = __doc__.split("정의(DEFS)")[1].split("사용\n")[0].strip() if "정의(DEFS)" in __doc__ else ""


def ep(s: str) -> int:
    return int(datetime.strptime(s, "%Y-%m-%d %H:%M").replace(tzinfo=KST).timestamp())


# ─────────────────────────────────────────────────────── 자료 적재
def load_market(method: str, window: str, m: str, lo: int, hi: int, sg: sqlite3.Connection,
                fix_zvol: bool = False, zcol: str = "x_zvol"):
    """한 종목의 공통 원장 입력 — ts·lab·net·체결여부·유동성.

    라벨은 **두 방법 모두 같은 보수적 정의**(손절 우선, 실제 경과 60분)로 통일한다.
    continuous 패널의 저장 라벨(lab)은 '+5% 도달 여부'만 봐서 정밀도가 부풀려지므로 쓰지 않는다.

    zcol: sparse 특징 버전 선택 — "x_zvol"(v2, 현재 창 정렬) 또는 "x_zvol_v1"(v1, 55분 전 창).
          v1/v2 비교는 같은 데이터·같은 예산에서 이 인자만 바꿔 한다.
    """
    if method == "continuous":
        A = SG.read_market(_op(), m, lo - 3600, hi + 3600)
        if A is None:
            return None
        rows = AR.panel_rows("UP", m, A, lo, hi, None)
        if not rows:
            return None
        tsA, hA, lA, cA, tvA = A["ts"], A["h"], A["l"], A["c"], A["tv"]
        pv = np.concatenate([[0.0], np.cumsum(tvA)])
        out = dict(ts=[], lab=[], net=[], traded=[], tv5=[], tv60=[], r5=[], p15=[], zvol=[], price=[])
        for r in rows:
            ts, r5, p15, zvol, lab_tp = int(r[2]), float(r[7]), float(r[23]), float(r[15]), int(r[25])
            k = int(np.searchsorted(tsA, ts))
            if k >= len(tsA) or tsA[k] != ts:
                continue
            if k + HOLD >= len(tsA):
                lab, net = None, None
            else:
                lab, _code, _amb, net = SG.label_forward_bars(
                    float(cA[k]), hA[k + 1:k + HOLD + 1], lA[k + 1:k + HOLD + 1], float(cA[k + HOLD]))
            out["ts"].append(ts)
            out["lab"].append(lab)
            out["net"].append(net)
            out["price"].append(float(r[6]))     # 당시 종가(라벨 기준가)
            out["traded"].append(True)          # continuous 패널은 실제 체결 봉만 들어 있다
            out["r5"].append(r5)
            out["p15"].append(p15)
            out["zvol"].append(zvol)
            a5 = max(0, k - 4)
            out["tv5"].append(float(pv[k + 1] - pv[a5]))
            a60 = max(0, k - 59)
            out["tv60"].append(float(pv[k + 1] - pv[a60]))
    else:
        mid_ = SG._mkey(sg, m, create=False)
        wid_ = SG._wkey(sg, window)
        pt = SH.panel_table(sg)
        cur = sg.execute(f"select minute_ts,x_r5,x_p15,x_zvol,x_zvol_v1,lab,net,turnover_5m,"
                         f"turnover_60m,observed_close from {pt}"
                         f" where market_id=? and window_id=? and observed_close is not null"
                         f" order by minute_ts", (mid_, wid_)) if mid_ is not None else []
        out = dict(ts=[], lab=[], net=[], traded=[], tv5=[], tv60=[], r5=[], p15=[], zvol=[], price=[])
        zi = 3 if zcol == "x_zvol" else 4
        for ts, r5, p15, zvol2, zvol1, lab, net, tv5, tv60, px in cur:
            out["ts"].append(int(ts))
            out["lab"].append(None if lab is None else int(lab))
            out["net"].append(net)
            out["price"].append(float(px))
            out["traded"].append(True)         # observed_close is not null = 그 분 실제 체결
            out["r5"].append(float("nan") if r5 is None else float(r5))
            out["p15"].append(float("nan") if p15 is None else float(p15))
            zz = zvol2 if zi == 3 else zvol1
            out["zvol"].append(float("nan") if zz is None else float(zz))
            out["tv5"].append(float("nan") if tv5 is None else float(tv5))
            out["tv60"].append(float("nan") if tv60 is None else float(tv60))
    if not out["ts"]:
        return None
    if fix_zvol and method == "sparse":
        # 주의: z 는 **전체 1분 격자**(무거래 분 포함) 위에서 계산해야 한다. 체결 분만 모은
        # 배열로 계산하면 창이 5분 간격이 아니게 되어 값이 틀어진다(실측 확인).
        fts, _zab, zfx = _sparse_zvol_series(m, window, sg)
        pos = {int(t): i for i, t in enumerate(fts)}
        out["zvol"] = [float(zfx[pos[int(t)]]) if int(t) in pos else float("nan") for t in out["ts"]]
    d = {k: (np.array(v) if k in ("ts", "lab", "traded") else np.array(v, dtype=float))
         for k, v in out.items()}
    d["ts"] = d["ts"].astype(np.int64)
    # 다음 분(ts+60)에도 실제 체결이 있었는가 — 신호 후보를 살 수 있었는지(유형 3)
    order = np.argsort(d["ts"])
    srt = d["ts"][order]
    pos = np.searchsorted(srt, d["ts"] + 60)
    pos = np.clip(pos, 0, max(0, len(srt) - 1))
    d["has_next"] = (srt[pos] == d["ts"] + 60) if len(srt) else np.zeros(len(d["ts"]), bool)
    return d


_OP = None


def _op():
    global _OP
    if _OP is None:
        _OP = sqlite3.connect(f"file:{OP_DB}?mode=ro", uri=True, timeout=30)
    return _OP


def _zvol_fixed(tv5: np.ndarray, W: int = 12) -> np.ndarray:
    """23차 A-4 발견: sparse_grid.sparse_feats 의 x_zvol 은 **55분 과거 창**의 z-score 다.

      win = tv5[i-55 : i+1 : 5]  → win[0] 이 가장 오래된 창(i-55)
      z    = (win[0] − mean(win[1:])) / std(win[1:])
    즉 x_zvol[i] 는 '현재' 5분 거래대금이 아니라 **55분 전** 5분 거래대금의 z-score다.
    (실측 확인: 저장값 == win[0] 기준 계산값, 100% 일치 / 현재 창 기준은 불일치)
    여기서는 올바른 정렬(현재 창 = 분자, 직전 11창 = 기준)로 다시 계산한 값을 준다.
    """
    n = len(tv5)
    z = np.full(n, np.nan)
    if n <= 5 * (W - 1):
        return z
    off = 5 * np.arange(-(W - 1), 1)
    idx = np.arange(-int(off[0]), n)
    M = tv5[idx[:, None] + off[None, :]]
    ok = ~np.isnan(M).any(1)
    num = M[:, -1]
    base = M[:, :-1]
    sd = base.std(1)
    z[idx[ok]] = (num[ok] - base.mean(1)[ok]) / np.maximum(sd[ok], 1e-9)
    return z


def markets():
    c = _op()
    return [r[0] for r in c.execute("select distinct market from candles_1m order by market")]


def load(method: str, window: str, only=None, fix_zvol: bool = False, zcol: str = "x_zvol"):
    """{market: dict} — 종목별 원장 입력. only 로 모집단을 제한할 수 있다."""
    lo, hi = WINDOWS[window]
    lo, hi = ep(lo), ep(hi)
    # 25차 P0-3: 활성 DB + 검증된 샤드를 하나로 읽는다(카탈로그가 차지한 구간은 활성에서 제외).
    sg = SH.open_panel(readonly=True)
    data, skipped = {}, []
    for m in markets():
        if only is not None and m not in only:
            continue
        d = load_market(method, window, m, lo, hi, sg, fix_zvol, zcol)
        if d is None:
            skipped.append(m)
        else:
            data[m] = d
    sg.close()
    return data, skipped


# ─────────────────────────────────────────────────────── 신호·사건·지표
def raw_signals(d: dict, rule: str, min_tv60=None, min_price=None) -> np.ndarray:
    """규칙 조건이 참인 행의 인덱스(중복 제거 전).

    min_tv60/min_price: **동일 유동성·가격 조건**(23차 P0-2 A-3)을 걸 때 쓴다.
    continuous 패널은 적재 단계에서 이미 60분 거래대금 10억·가격 10원을 만족한 봉만
    들어 있으므로, sparse 와 공정 비교하려면 sparse 쪽에도 같은 조건을 걸어야 한다.
    """
    with np.errstate(invalid="ignore"):
        if rule == "ACCEL":
            mask = (d["r5"] >= 0.02) & (d["r5"] >= 2.0 * d["p15"])
        else:
            mask = (d["zvol"] >= 2.5) & (d["r5"] >= 0.01)
        if min_tv60 is not None:
            mask &= np.nan_to_num(d["tv60"], nan=-1.0) >= min_tv60
        if min_price is not None:
            mask &= np.nan_to_num(d["price"], nan=-1.0) >= min_price
    return np.flatnonzero(mask)


def select_fifo(ts: np.ndarray, per_day: int = BUDGET_PER_DAY, cd: int = COOLDOWN_SEC,
                key_ts: np.ndarray = None, time_ts: np.ndarray = None) -> np.ndarray:
    """한 종목의 후보 시계열 → @symbol 일 10건 예산 + 30분 쿨다운(FIFO). 반환: 선택된 인덱스.

    key_ts: 정렬 키(기본 봉 시각). 라이브 정합 비교에서는 decision_epoch 을 넣는다.
    time_ts: 예산 일 경계·쿨다운에 쓰는 시각(기본 봉 시각). B(실행 가능)에서는 decision_epoch,
             라이브 코드 모사에서는 봉 시각(forward_tracker 는 봉 시각으로 센다).
    """
    order = np.argsort(key_ts if key_ts is not None else ts, kind="stable")
    tsrc = ts if time_ts is None else time_ts
    last, cnt, keep = {}, {}, []
    for i in order:
        t = int(tsrc[i])
        day = (t + 9 * 3600) // 86400
        if cnt.get(day, 0) >= per_day:
            continue
        if t - last.get(day, -10 ** 9) < cd:
            continue
        last[day] = t
        cnt[day] = cnt.get(day, 0) + 1
        keep.append(int(i))
    return np.array(sorted(keep), dtype=np.int64)


def select_fifo_market(ts: np.ndarray, sym: np.ndarray, per_day: int = BUDGET_PER_DAY,
                       cd: int = COOLDOWN_SEC, key_ts: np.ndarray = None,
                       time_ts: np.ndarray = None, day_ts: np.ndarray = None) -> np.ndarray:
    """**@market** 합계 일 10건(FIFO) + 종목별 30분 쿨다운.

    online_evaluator.sel_fifo 와 forward_tracker 의 `day_signals` 카운터와 같은 단위다
    (전략 하나가 하루에 내는 알림은 전 종목을 합쳐 10건).
    동률(같은 시각)은 **종목 인덱스 오름차순**으로 깨진다 — sym 은 종목 코드 오름차순 목록의
    인덱스이므로 결과적으로 종목 코드 오름차순이다(24차 P0-3 타이브레이커 명시).
    key_ts 를 주면 그 키(예: decision_at)로 정렬한다.
    """
    if len(ts) == 0:
        return np.array([], np.int64)
    k = key_ts if key_ts is not None else ts
    tsrc = ts if time_ts is None else time_ts
    dsrc = tsrc if day_ts is None else day_ts
    order = np.lexsort((sym, k))          # 1순위 key_ts, 2순위 종목 코드
    last, cnt, keep = {}, {}, []
    for i in order:
        t = int(tsrc[i])
        s = int(sym[i])
        day = (int(dsrc[i]) + 9 * 3600) // 86400
        if cnt.get(day, 0) >= per_day:
            continue
        if t - last.get(s, -10 ** 9) < cd:
            continue
        last[s] = t
        cnt[day] = cnt.get(day, 0) + 1
        keep.append(int(i))
    return np.array(sorted(keep), dtype=np.int64)


def select_global(picks, per_day: int = BUDGET_PER_DAY, cd: int = COOLDOWN_SEC) -> list:
    """**@global** 예산 — 여러 전략의 선택 신호를 합쳐 하루 N건으로 제한(알림 피로도).

    picks: dict 리스트 [{strategy, market, ts, order_ts?, ...}] — 이미 각 전략의 @market 선택을 마친 신호.
    반환: 살아남은 pick 리스트(원본 참조). 타이브레이커는 (order_ts|ts, 종목, 전략) 오름차순.
    """
    order = sorted(range(len(picks)), key=lambda i: (int(picks[i].get("order_ts", picks[i]["ts"])),
                                                     picks[i]["market"],
                                                     picks[i].get("strategy", "")))
    last, cnt, keep = {}, {}, []
    for i in order:
        p = picks[i]
        t = int(p["ts"])
        s = p["market"]
        day = (t + 9 * 3600) // 86400
        if cnt.get(day, 0) >= per_day:
            continue
        if t - last.get(s, -10 ** 9) < cd:
            continue
        last[s] = t
        cnt[day] = cnt.get(day, 0) + 1
        keep.append(p)
    return keep


def select(data: dict, rule: str, budget_per_day: int = BUDGET_PER_DAY,
           budget_unit: str = "symbol", cd: int = COOLDOWN_SEC,
           min_tv60=None, min_price=None, key_ts=None, time_ts=None):
    """(규칙 조건 참인 행, 예산·쿨다운 통과 행) — 둘 다 {market: index array}.

    budget_unit: "symbol"(@symbol) · "market"(@market) · "global"(@global — select_global 사용)
    key_ts: {market: 배열} — 정렬 키(라이브 decision_at 정합). 없으면 봉 시각.
    time_ts: {market: 배열} — 예산 일 경계·쿨다운에 쓰는 시각(B 는 decision_epoch).
    """
    raw = {}
    for m, d in data.items():
        idx = raw_signals(d, rule, min_tv60, min_price)
        if len(idx):
            raw[m] = idx
    if not raw:
        return raw, {}
    sel = {}
    if budget_unit == "symbol":
        for m, idx in raw.items():
            kt = key_ts[m][idx] if key_ts is not None else None
            tt = time_ts[m][idx] if time_ts is not None else None
            k = select_fifo(data[m]["ts"][idx], budget_per_day, cd, kt, tt)
            sel[m] = idx[k]
    elif budget_unit == "market":
        ms = list(raw.keys())
        ts = np.concatenate([data[m]["ts"][raw[m]] for m in ms])
        kt = (np.concatenate([key_ts[m][raw[m]] for m in ms]) if key_ts is not None else None)
        tt = (np.concatenate([time_ts[m][raw[m]] for m in ms]) if time_ts is not None else None)
        sym = np.concatenate([np.full(len(raw[m]), i, np.int64) for i, m in enumerate(ms)])
        row = np.concatenate([raw[m] for m in ms])
        keep = select_fifo_market(ts, sym, budget_per_day, cd, kt, tt)
        for k in keep:
            sel.setdefault(ms[int(sym[k])], []).append(int(row[k]))
        sel = {m: np.array(sorted(v), np.int64) for m, v in sel.items()}
    elif budget_unit == "global":
        # @global: 각 종목의 전체 신호를 모아 한 번에 통합 예산을 건다(복수 전략 피로도 제한용).
        # 정렬 키는 time_ts(있으면) → ts → 종목 → 전략 순이다.
        picks = []
        for m, idx in raw.items():
            for i in idx:
                picks.append(dict(market=m, ts=int(data[m]["ts"][i]),
                                  order_ts=int(time_ts[m][i]) if time_ts is not None else int(data[m]["ts"][i]),
                                  strategy=rule, _i=int(i)))
        kept = select_global(picks, budget_per_day, cd)
        for p in kept:
            sel.setdefault(p["market"], []).append(p["_i"])
        sel = {m: np.array(sorted(v), np.int64) for m, v in sel.items()}
    else:
        raise ValueError(f"unknown budget_unit {budget_unit}")
    return raw, sel


def decision_epochs(ts, mode: str = "check_grid", lags=None, market: str = None) -> np.ndarray:
    """봉 시각 → **의사결정 가능 시각**(초). B(실행 가능 Causal FIFO)의 정렬·예산 기준.

    과거 데이터에는 신호별 실측 수신시각(first_received_at)이 없으므로 **실측으로 주장하지 않는다**.
    세 모드는 모두 재생/시뮬레이션이다.
      bar_close   : 봉 마감(ts+60). 정보가 확정되는 이론적 최소 시각(하한).
      check_grid  : 봉 마감 뒤 처음 도는 5분 체크 경계(forward_tracker 실행 주기, 지연 0 가정).
                    라이브에서 봉은 5분마다 도는 실행에서 처음 보이기 때문이다.
      measured    : 봉 마감 + 실측 지연분포 표본(전진 장부 first_received 지연의 p10/중앙/p90/max
                    를 분위 보간한 역CDF, (종목, 봉시각) 해시로 결정적 추출).
                    → 표본 하나의 지연을 지어내는 것이 아니라 **분포에서 재생**하는 것이다.
    """
    t = np.asarray(ts, np.int64)
    close = t + 60
    if mode == "bar_close":
        return close
    if mode == "check_grid":
        return ((close + LIVE_CHECK_SEC - 1) // LIVE_CHECK_SEC) * LIVE_CHECK_SEC
    if mode in ("lag_p10", "lag_median", "lag_p90"):
        lags = lags or {}
        lag = lags.get({"lag_p10": "p10", "lag_median": "median", "lag_p90": "p90"}[mode]) or 0.0
        return close + int(round(float(lag)))
    if mode == "measured":
        lags = lags or {}
        qs = [(float(lags.get("p10") if lags.get("p10") is not None else lags.get("median") or 0.0), 0.10),
              (float(lags.get("median") or 0.0), 0.50),
              (float(lags.get("p90") or 0.0), 0.90),
              (float(lags.get("max") or 0.0), 1.00)]
        qs = [x for x in qs if x[0] >= 0]
        if len(qs) < 2:
            return ((close + LIVE_CHECK_SEC - 1) // LIVE_CHECK_SEC) * LIVE_CHECK_SEC
        rng = np.random.RandomState(_lag_seed(market, int(t[0]) if len(t) else 0))
        u = rng.rand(len(t))
        lag = np.interp(u, [q[1] for q in qs], [q[0] for q in qs])
        return (close + np.round(lag)).astype(np.int64)
    raise ValueError(f"unknown decision mode {mode}")


def _lag_seed(market: str, ts0: int) -> int:
    """(종목, 시작 봉) → 결정적 시드 — 같은 입력은 항상 같은 재생 결과(재현성)."""
    import zlib
    return (zlib.crc32(f"{market}|{ts0}".encode()) ^ 0x25AD) & 0x7FFFFFFF


def causal_key_ts(data: dict, mode: str = "check_grid", lags=None) -> dict:
    """{market: decision_epoch 배열} — B(실행 가능) 정렬 키."""
    return {m: decision_epochs(d["ts"], mode, lags, m) for m, d in data.items()}


def select_causal(data: dict, rule: str, budget_per_day: int = BUDGET_PER_DAY,
                  budget_unit: str = "market", cd: int = COOLDOWN_SEC,
                  mode: str = "check_grid", lags=None, time_basis: str = "decision",
                  min_tv60=None, min_price=None):
    """B. 실행 가능 Causal FIFO 선택 — 의사결정 가능 시각 순서로 예산·쿨다운 적용.

    time_basis: "decision"(기본 — 확정된 시점에 예산을 쓰고 쿨다운을 센다) 또는
                "bar"(라이브 코드 그대로: 예산·쿨다운을 봉 시각으로 센다).
    """
    kt = causal_key_ts(data, mode, lags)
    tt = kt if time_basis == "decision" else None
    return select(data, rule, budget_per_day, budget_unit, cd, min_tv60, min_price,
                  key_ts=kt, time_ts=tt)


def evaluate_fifo(data: dict, rule: str, n_days: int, n_markets_total: int, ev: dict, ev_raw: dict,
                  fifo: str = "A", mode: str = "check_grid", lags=None,
                  budget_per_day: int = BUDGET_PER_DAY, budget_unit: str = "market",
                  time_basis: str = "decision", min_tv60=None, min_price=None, moves=None) -> dict:
    """A(연구용 시간순) · B(실행 가능 Causal) 한 줄 평가 — evaluate() 에 기준을 명시해 넘긴다.

    B 의 지연은 mode 로만 정해지며(기본 5분 체크 격자) **실측값이 아니다**(재생).
    """
    kt = causal_key_ts(data, mode, lags) if fifo == "B" else None
    tt = (kt if time_basis == "decision" else None) if fifo == "B" else None
    v = evaluate(data, rule, n_days, n_markets_total, ev, ev_raw, budget_per_day, budget_unit,
                 min_tv60, min_price, moves, lags, key_ts=kt, time_ts=tt)
    v["fifo"] = dict(**{**(FIFO_MODES.get(fifo) or {})}, key=fifo,
                     decision_mode=(mode if fifo == "B" else "bar_close"),
                     time_basis=(time_basis if fifo == "B" else "bar"),
                     latency_source=("measured lag distribution (재생)" if mode == "measured"
                                     else "5분 체크 격자 가정 (재생)" if mode == "check_grid"
                                     else "봉 마감 (하한)"))
    return v


def events(data: dict):
    """고유 급등 사건 — 종목별 lab==1 행을 60분 간격으로 묶는다."""
    ev, raw = {}, {}
    for m, d in data.items():
        t = d["ts"][d["lab"] == 1]
        t = np.sort(t)
        raw[m] = t
        keep, last = [], -10 ** 9
        for x in t:
            if int(x) - last > 3600:
                keep.append(int(x))
                last = int(x)
        ev[m] = np.array(keep, dtype=np.int64)
    return ev, raw


def evaluate(data: dict, rule: str, n_days: int, n_markets_total: int, ev: dict, ev_raw: dict,
             budget_per_day: int = BUDGET_PER_DAY, budget_unit: str = "symbol",
             min_tv60=None, min_price=None, moves=None, lags=None, detail: bool = False,
             key_ts=None, time_ts=None) -> dict:
    """공통 원장 한 줄(규칙 × 방법 × 모집단 × 예산단위). 모든 비율은 분자를 함께 남긴다.

    기본값(budget_per_day=10, unit="symbol")은 22차 보고의 값과 **완전히 같다**.
    승격 평가 기본 예산은 @market 10/day — 호출할 때 budget_unit="market" 을 명시한다.
    """
    raw, sel = select(data, rule, budget_per_day, budget_unit,
                      COOLDOWN_SEC, min_tv60, min_price, key_ts, time_ts)
    n_raw = int(sum(len(v) for v in raw.values()))
    raw_ts = {m: data[m]["ts"][idx] for m, idx in raw.items()}
    sigs = {}
    for m, idx in sel.items():
        if len(idx) == 0:
            continue
        d = data[m]
        sigs[m] = dict(ts=d["ts"][idx], lab=d["lab"][idx], net=d["net"][idx],
                       traded=d["traded"][idx], tv5=d["tv5"][idx], tv60=d["tv60"][idx],
                       has_next=d["has_next"][idx])
    ts_all = np.concatenate([v["ts"] for v in sigs.values()]) if sigs else np.array([], np.int64)
    n_sel = int(len(ts_all))
    labs = np.concatenate([v["lab"] for v in sigs.values()]) if sigs else np.array([], float)
    labs_f = np.array([np.nan if x is None else float(x) for x in labs], dtype=float)
    tp = int((labs_f == 1).sum())
    fp = int((labs_f == 0).sum())
    resolved = tp + fp
    cens = n_sel - resolved
    nets = np.concatenate([v["net"] for v in sigs.values()]) if sigs else np.array([], float)
    nets = np.array([np.nan if x is None else float(x) for x in nets], dtype=float) if len(nets) else nets
    nets = nets[np.isfinite(nets)] if len(nets) else nets

    # 사건 포착(1:N 구조)
    pairs = 0
    captured = 0
    first_capture = 0
    same_minute = 0
    multi_sig_ev = 0
    multi_ev_sig = 0
    leads = []
    ev_records = []
    cap_by_move = {}                       # 임계값 -> [사건수, 포착, bar_close 사전포착, 결정시각 사전포착]
    thresholds = (0.05, 0.10, 0.20)
    for m, e in ev.items():
        s = np.sort(sigs[m]["ts"]) if m in sigs else np.array([], np.int64)
        mv = (moves or {}).get(m, {})
        for t in e:
            t = int(t)
            move = mv.get(t)
            lead = None
            k = np.array([], np.int64)
            if len(s):
                k = s[(s <= t) & (s >= t - 3600)]
            if len(k):
                pairs += len(k)
                captured += 1
                if len(k) >= 2:
                    multi_sig_ev += 1
                lead = int((t - int(k.min())) // 60)
                leads.append(lead)
                if lead >= 1:
                    first_capture += 1
                else:
                    same_minute += 1
            for th in thresholds:
                if move is None or move >= th:
                    b = cap_by_move.setdefault(th, dict(events=0, captured=0, pre_bar_close=0))
                    b["events"] += 1
                    if len(k):
                        b["captured"] += 1
                        if lead is not None and lead >= 1:
                            b["pre_bar_close"] += 1
            if detail:
                ev_records.append(dict(market=m, ts=t,
                                       kst=datetime.fromtimestamp(t, KST).strftime("%Y-%m-%d %H:%M"),
                                       move_pct=None if move is None else round(move * 100, 2),
                                       signals=int(len(k)), lead_min=lead))
    for m, v in sigs.items():
        if len(v["ts"]) == 0:
            continue
        e = ev.get(m, np.array([], np.int64))
        for t in v["ts"]:
            if len(e) and ((e <= t + 3600) & (e >= t)).sum() >= 2:
                multi_ev_sig += 1
    # 중복 제거 **전** 신호로 본 포착(21차 보고 56.0%·33.5% 와 같은 정의 — 비교용)
    captured_raw = 0
    for m, e in ev.items():
        s = np.sort(raw_ts.get(m, np.array([], np.int64)))
        if len(e) == 0 or len(s) == 0:
            continue
        for t in e:
            k = s[(s <= t) & (s >= int(t) - 3600)]
            if len(k):
                captured_raw += 1
    n_ev = int(sum(len(e) for e in ev.values()))
    n_ev_raw = int(sum(len(e) for e in ev_raw.values()))
    md = max(1, len(data) * max(1, n_days))
    prec = tp / resolved if resolved else None
    leads_arr = np.array(leads, dtype=int) if leads else np.array([], int)
    dec = _decision_precapture(leads_arr, n_ev, lags)
    out = dict(
        rule=rule, protocol=dict(version=PROTOCOL_VERSION, hash=protocol_hash()),
        budget=dict(per_day=budget_per_day, unit=budget_unit,
                    unit_label=PROTOCOL["units"].get(budget_unit, {}).get("label", budget_unit),
                    cooldown_sec=COOLDOWN_SEC, min_tv60=min_tv60, min_price=min_price,
                    order_key=("bar_ts" if key_ts is None else
                               ("decision_epoch" if time_ts is not None else "decision_at")),
                    time_basis=("bar_ts" if time_ts is None else "decision_epoch")),
        markets=int(len(data)), markets_total=n_markets_total, days=n_days,
        signals_raw=n_raw, signals_selected=n_sel,
        dedup_removed=n_raw - n_sel,
        labelled=resolved, tp=tp, fp=fp, censored=cens,
        precision=dict(num=tp, den=resolved, value=_r(prec)),
        precision_worst=dict(num=tp, den=n_sel, value=_r(tp / n_sel if n_sel else None)),
        per_day=dict(signals=_r(n_sel / n_days) if n_days else None,
                     fp=_r(fp / n_days) if n_days else None,
                     fp_worst=_r((fp + cens) / n_days) if n_days else None,
                     censored=_r(cens / n_days) if n_days else None),
        per_100_market_days=dict(signals=_r(n_sel / md * 100), fp=_r(fp / md * 100)),
        alerts_per_market_day=_r(n_sel / md),
        mean_net=_r(float(np.mean(nets)) if len(nets) else None),
        net=dict(sum=_r(float(np.sum(nets)) if len(nets) else None),
                 mean=_r(float(np.mean(nets)) if len(nets) else None), n=int(len(nets)),
                 note="신호 1건 순손익(%p, 왕복 0.20% 차감)의 합 — 가상 동일금액 기준"),
        events=dict(raw=n_ev_raw, dedup=n_ev, captured=captured,
                    recall=dict(num=captured, den=n_ev, value=_r(captured / n_ev if n_ev else None)),
                    captured_raw_signals=captured_raw,
                    recall_raw_signals=dict(num=captured_raw, den=n_ev,
                                            value=_r(captured_raw / n_ev if n_ev else None)),
                    first_capture=first_capture, capture_same_minute=same_minute,
                    pairs=pairs, duplicate_matches=pairs - captured,
                    multi_signal_events=multi_sig_ev, multi_event_signals=multi_ev_sig,
                    median_lead_min=_r(float(np.median(leads)) if leads else None)),
        tradeable=_tradeable(sigs),
        metrics6=_metrics6(tp, resolved, n_sel, cens, captured, n_ev, first_capture,
                           leads_arr, dec, cap_by_move, n_days),
    )
    if detail:
        out["event_records"] = ev_records
    return out


def _decision_precapture(leads: np.ndarray, n_ev: int, lags=None) -> dict:
    """실제 결정 시각 기준 사전포착 — 신호봉 마감 + 실측 결정지연 **이후**에 사건이 시작했나.

    지연은 전진 장부에 실측된 first_received−(봉 마감) 분포를 그대로 쓴다(지어내지 않는다).
    지연 d초 → lead_min ≥ ceil((60+d)/60) 인 사건만 '결정 시점 이후 시작'이다.
    """
    out = dict(n_events=n_ev, latency_source="unknown", by_lag={})
    lags = lags or {}
    for name in ("p10", "median", "p90", "max"):
        lg = lags.get(name)
        if lg is None:
            continue
        need = int(np.ceil((60.0 + float(lg)) / 60.0))
        out["by_lag"][name] = dict(lag_sec=float(lg), need_lead_min=need,
                                   captured=int((leads >= need).sum()) if len(leads) else 0,
                                   rate=_r(float((leads >= need).sum()) / n_ev if n_ev else None))
    out["latency_source"] = lags.get("source", "unknown")
    out["no_latency_bar_close"] = dict(need_lead_min=1,
                                       captured=int((leads >= 1).sum()) if len(leads) else 0,
                                       rate=_r(float((leads >= 1).sum()) / n_ev if n_ev else None))
    return out


def _metrics6(tp, resolved, n_sel, cens, captured, n_ev, first_capture, leads, dec,
              cap_by_move, n_days) -> dict:
    """GPT 23차 4절 — 분모가 다른 여섯 지표를 **한 dict 안에서도 분리**해 유지한다."""
    def n_ge(x):
        return int((leads >= x).sum()) if len(leads) else 0
    return dict(
        m1_signal_tp_precision=dict(tp=tp, labelled=resolved,
                                    value=_r(tp / resolved if resolved else None)),
        m2_censored_precision=dict(precision_excl_censored=_r(tp / resolved if resolved else None),
                                   precision_worst=_r(tp / n_sel if n_sel else None),
                                   censored=cens, censored_per_day=_r(cens / n_days) if n_days else None,
                                   selected=n_sel),
        m3_event_capture=dict(captured=captured, events=n_ev,
                              value=_r(captured / n_ev if n_ev else None),
                              first_capture=first_capture,
                              first_capture_rate=_r(first_capture / n_ev if n_ev else None)),
        m4_decision_at_precapture=dec,
        m5_lead_bucket_precapture={
            "5min": dict(n=n_ge(5), value=_r(n_ge(5) / n_ev) if n_ev else None),
            "10min": dict(n=n_ge(10), value=_r(n_ge(10) / n_ev) if n_ev else None),
            "20min": dict(n=n_ge(20), value=_r(n_ge(20) / n_ev) if n_ev else None)},
        m5_by_move={f">={int(th * 100)}pct": dict(
            events=v["events"], captured=v["captured"],
            captured_rate=_r(v["captured"] / v["events"]) if v["events"] else None,
            pre_bar_close=v["pre_bar_close"],
            pre_bar_close_rate=_r(v["pre_bar_close"] / v["events"]) if v["events"] else None)
            for th, v in sorted(cap_by_move.items())},
        m6_additional_capture="see additional_capture() — 기존 전략이 놓친 사건 대비",
    )


def _tradeable(sigs: dict) -> dict:
    """신호가 실제로 체결 가능한 분에 났는가(P0-3 유형 3)."""
    if not sigs:
        return dict(n=0)
    tr = np.concatenate([v["traded"] for v in sigs.values()]).astype(bool)
    nx = np.concatenate([v["has_next"] for v in sigs.values()]).astype(bool)
    tv5 = np.concatenate([v["tv5"] for v in sigs.values()])
    tv60 = np.concatenate([v["tv60"] for v in sigs.values()])
    n = int(len(tr))
    return dict(n=n, on_traded_minute=int(tr.sum()),
                on_no_trade_minute=int((~tr).sum()),
                share_traded=_r(tr.mean()),
                next_minute_traded=int(nx.sum()), share_next_minute_traded=_r(nx.mean()),
                share_tv5_100k=_r(float(np.nanmean(tv5 >= 100_000))) if np.isfinite(tv5).any() else None,
                share_tv60_1e9=_r(float(np.nanmean(tv60 >= 1e9))) if np.isfinite(tv60).any() else None)


def _r(x, nd=4):
    if x is None:
        return None
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return None if not np.isfinite(v) else round(v, nd)


# ─────────────────────────────────────────────────────── 모집단 분리(P0-3)
def populations(window: str) -> dict:
    """A(동일 66종목) · B(추가 236종목) · C(전체 302) 모집단 분리 비교."""
    t0 = time.time()
    cont, _sk1 = load("continuous", window)
    A = set(cont.keys())
    allm = set(markets())
    B = allm - A
    n_days = _days(window)
    out = dict(window=window, days=n_days,
               A_markets=len(A), B_markets=len(B), C_markets=len(allm),
               A=sorted(A), B_sample=sorted(B)[:10], load_sec_cont=round(time.time() - t0, 1))
    # A: continuous (이미 적재한 것을 재사용)
    out["A_continuous"] = _block(cont, n_days, len(allm), "continuous")
    del cont
    for label, only in (("A_sparse", A), ("B_sparse", B), ("C_sparse", allm)):
        t1 = time.time()
        data, skipped = load("sparse", window, only=only)
        blk = _block(data, n_days, len(allm), "sparse")
        blk["skipped"] = len(skipped)
        blk["load_sec"] = round(time.time() - t1, 1)
        if label.startswith("B"):
            ev, _raw = events(data)
            for r, v in blk["rules"].items():
                v["type_counts"] = type_counts(data, r, ev)
        del data
        out[label] = blk
    return out


def _block(data: dict, n_days: int, n_total: int, method: str) -> dict:
    ev, ev_raw = events(data)
    ev_min = int(sum(int(((d["lab"] == 0) | (d["lab"] == 1)).sum()) for d in data.values()))
    tr_min = int(sum(len(d["ts"]) for d in data.values()))
    rules = {}
    for r in RULES:
        v = evaluate(data, r, n_days, n_total, ev, ev_raw)
        v["evaluable_minutes"] = ev_min
        v["traded_minutes"] = tr_min
        v["signals_per_1000_evaluable_min"] = _r(v["signals_selected"] / ev_min * 1000) if ev_min else None
        rules[r] = v
    return dict(method=method, markets=len(data), rows=tr_min, evaluable_minutes=ev_min,
                capped_minutes=tr_min - ev_min,
                events=dict(dedup=int(sum(len(e) for e in ev.values())),
                            raw=int(sum(len(e) for e in ev_raw.values()))),
                rules=rules)


def type_counts(data: dict, rule: str, ev: dict) -> dict:
    """P0-3 유형 1/2/3 — 급등 / 유동성 동반 급등 / 실제 체결 가능 신호."""
    n_ev = int(sum(len(e) for e in ev.values()))
    n_ev_liq = 0
    for m, e in ev.items():
        if len(e) == 0:
            continue
        d = data[m]
        tv60 = d["tv60"]
        for t in e:
            i = int(np.searchsorted(d["ts"], t))
            if i < len(d["ts"]) and d["ts"][i] == t and np.isfinite(tv60[i]) and tv60[i] >= 1e9:
                n_ev_liq += 1
    tr, nx = [], []
    for m, d in data.items():
        idx = raw_signals(d, rule)
        if len(idx) == 0:
            continue
        sel = idx[select_fifo(d["ts"][idx])]
        tr.append(d["traded"][sel])
        nx.append(d["has_next"][sel])
    tr = np.concatenate(tr).astype(bool) if tr else np.array([], bool)
    nx = np.concatenate(nx).astype(bool) if nx else np.array([], bool)
    return dict(type1_events=n_ev, type2_events_liquidity=n_ev_liq,
                type2_share=_r(n_ev_liq / n_ev) if n_ev else None,
                type3_signals=int(len(tr)),
                type3_on_traded=int(tr.sum()) if len(tr) else 0,
                type3_on_no_trade=int((~tr).sum()) if len(tr) else 0,
                type3_share_traded=_r(tr.mean()) if len(tr) else None,
                type3_next_minute_traded=int(nx.sum()) if len(nx) else 0,
                type3_share_next_minute_traded=_r(nx.mean()) if len(nx) else None)


def _days(window: str) -> int:
    lo, hi = WINDOWS[window]
    return max(1, int(round((ep(hi) - ep(lo)) / 86400)))


# ─────────────────────────────────────────────────────── 전체 원장
def full(window: str) -> dict:
    n_days = _days(window)
    allm = set(markets())
    out = dict(generated_at=datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
               window=window, days=n_days, markets_total=len(allm),
               params=dict(tp=TP, sl=SL, hold=HOLD, fee_pct=FEE_PCT,
                           budget_per_day=BUDGET_PER_DAY, cooldown_sec=COOLDOWN_SEC),
               defs=DEFS, methods={})
    lags = live_lags("UP")
    for method in ("continuous", "sparse"):
        t0 = time.time()
        data, skipped = load(method, window)
        ev, ev_raw = events(data)
        mv = event_moves(ev, window)
        ev_min = int(sum(int(((d["lab"] == 0) | (d["lab"] == 1)).sum()) for d in data.values()))
        tr_min = int(sum(len(d["ts"]) for d in data.values()))
        rules = {}
        for r in RULES:
            v = evaluate(data, r, n_days, len(allm), ev, ev_raw, moves=mv, lags=lags)
            v["evaluable_minutes"] = ev_min
            v["traded_minutes"] = tr_min
            v["signals_per_1000_evaluable_min"] = _r(v["signals_selected"] / ev_min * 1000) if ev_min else None
            rules[r] = v
        out["methods"][method] = dict(
            markets=len(data), skipped=len(skipped), rows=tr_min,
            evaluable_minutes=ev_min,
            censored_rows=int(sum(int(((d["lab"] != 0) & (d["lab"] != 1)).sum()) for d in data.values())),
            events=dict(raw=int(sum(len(e) for e in ev_raw.values())),
                        dedup=int(sum(len(e) for e in ev.values()))),
            rules=rules, load_sec=round(time.time() - t0, 1))
    return out


def reconcile(doc: dict) -> dict:
    """21차 보고값 ↔ GPT 22차 계산값을 같은 원장에서 재현한다(P0-2 불일치 규명)."""
    sp = doc["methods"]["sparse"]["rules"]
    co = doc["methods"]["continuous"]["rules"]
    out = dict(window=doc["window"], days=doc["days"], rows=[])
    for rule, rep_fp, gpt_fp in (("ACCEL", 122.6, 155.4), ("ZVOL2.5", 125.4, 148.0)):
        v = sp[rule]
        measured = v["per_day"]["fp"]
        worst = v["per_day"]["fp_worst"]
        extrap = (v["signals_selected"] * (1 - v["precision"]["value"])) / doc["days"] \
            if v["precision"]["value"] is not None else None
        out["rows"].append(dict(
            rule=rule, method="sparse",
            reported_21st=rep_fp, gpt_22nd=gpt_fp,
            ledger_fp_per_day_measured=measured,
            ledger_fp_worst_per_day=_r(worst),
            ledger_extrapolation=_r(extrap),
            signals_selected=v["signals_selected"], labelled=v["labelled"],
            censored=v["censored"], tp=v["tp"], fp=v["fp"],
            precision=v["precision"],
            check=dict(measured_matches_reported=_close(measured, rep_fp),
                       extrapolation_matches_gpt=_close(extrap, gpt_fp))))
    for rule in ("ACCEL", "ZVOL2.5"):
        c, s = co[rule], sp[rule]
        out.setdefault("continuous_vs_sparse", {})[rule] = dict(
            continuous=dict(signals=c["signals_selected"], signals_raw=c["signals_raw"], tp=c["tp"],
                            precision=c["precision"]["value"],
                            events=c["events"]["dedup"], captured=c["events"]["captured"],
                            recall=c["events"]["recall"]["value"],
                            captured_raw=c["events"]["captured_raw_signals"],
                            recall_raw=c["events"]["recall_raw_signals"]["value"],
                            pairs=c["events"]["pairs"],
                            duplicate_matches=c["events"]["duplicate_matches"]),
            sparse=dict(signals=s["signals_selected"], signals_raw=s["signals_raw"], tp=s["tp"],
                        precision=s["precision"]["value"],
                        events=s["events"]["dedup"], captured=s["events"]["captured"],
                        recall=s["events"]["recall"]["value"],
                        captured_raw=s["events"]["captured_raw_signals"],
                        recall_raw=s["events"]["recall_raw_signals"]["value"],
                        pairs=s["events"]["pairs"],
                        duplicate_matches=s["events"]["duplicate_matches"]))
    return out


def _close(a, b, tol=0.06):
    if a is None or b is None:
        return None
    return abs(float(a) - float(b)) <= tol


# ─────────────────────────────────────────── 23차: 사건 실현폭·실측 지연·추가 포착
def event_moves(ev: dict, window: str) -> dict:
    """사건별 '실현 상승폭' = max(high[t+1 .. t+60]) / close[t] − 1.

    사건은 lab==1(60분 안에 +5% 도달)로 정의되므로 최소 5%는 보장된다.
    분류 임계값(5·10·20%)으로 사건 크기별 사전포착률을 나누기 위한 값이다(23차 4절-5).
    """
    lo, hi = WINDOWS[window]
    lo, hi = ep(lo), ep(hi)
    out = {}
    for m, e in ev.items():
        if len(e) == 0:
            continue
        A = SG.read_market(_op(), m, lo - 3600, hi + 7200)
        if A is None:
            continue
        ts, c, h = A["ts"], A["c"], A["h"]
        d = {}
        for t in e:
            t = int(t)
            i = int(np.searchsorted(ts, t))
            if i < len(ts) and int(ts[i]) == t and i + HOLD < len(ts) and c[i] > 0:
                hi_win = h[i + 1:i + HOLD + 1]
                if len(hi_win) == HOLD:
                    d[t] = float(hi_win.max() / c[i] - 1.0)
        out[m] = d
    return out


def live_lags(market: str = "UP", **kw) -> dict:
    """전진 장부에 **실측**된 first_received 지연(초) — 봉 마감 기준(online_evaluator 재사용)."""
    import online_evaluator as OE
    L = OE.live_receive_lags(market)
    v = dict(L.get("verified_live") or {})
    v["n_all"] = int((L.get("delayed_observation") or {}).get("n", 0)) + int(v.get("n", 0))
    v["source"] = (f"전진 장부 first_received_epoch−(signal_bar_epoch+60) · exact=1 & lag≤360초 "
                   f"{v.get('n', 0)}건(전체 관측 {v['n_all']}건)")
    v["per_track"] = L.get("per_track")
    return v


def additional_capture(old_data, old_rule, new_data, new_rule, budget_per_day=BUDGET_PER_DAY,
                       budget_unit="symbol", min_tv60=None, min_price=None, moves=None) -> dict:
    """기존 전략이 놓친 사건 중 새 전략이 **추가로** 잡은 비율(23차 4절-6).

    사건 분모는 new_data 의 고유 사건(두 방법이 같은 종목·같은 라벨을 쓰므로 공통 분모).
    """
    ev, _ = events(new_data)
    n_ev = int(sum(len(e) for e in ev.values()))
    _, sel_o = select(old_data, old_rule, budget_per_day, budget_unit, COOLDOWN_SEC,
                      min_tv60, min_price)
    _, sel_n = select(new_data, new_rule, budget_per_day, budget_unit, COOLDOWN_SEC,
                      min_tv60, min_price)

    def caps(sel, ds):
        got = set()
        for m, idx in sel.items():
            s = np.sort(ds[m]["ts"][idx]) if m in ds else np.array([], np.int64)
            for t in ev.get(m, np.array([], np.int64)):
                t = int(t)
                if len(s) and ((s <= t) & (s >= t - 3600)).any():
                    got.add((m, t))
        return got

    co = caps(sel_o, old_data)
    cn = caps(sel_n, new_data)
    missed = {(m, int(t)) for m, e in ev.items() for t in e} - co
    add = missed & cn
    return dict(old_rule=old_rule, new_rule=new_rule, budget=budget_unit,
                events=n_ev, old_captured=len(co), new_captured=len(cn),
                missed_by_old=len(missed), additional=len(add),
                additional_rate_of_missed=_r(len(add) / len(missed) if missed else None),
                additional_rate_of_all=_r(len(add) / n_ev if n_ev else None),
                examples=sorted([(m, datetime.fromtimestamp(t, KST).strftime("%m-%d %H:%M"))
                                 for m, t in list(add)[:10]]))


# ─────────────────────────────────────────── 23차 A-1·A-2: 공통 사건 비교
def common_event_compare(window: str = "dev", rule: str = "ACCEL", budget_per_day=BUDGET_PER_DAY,
                         budget_units=("symbol", "market"), moves=None, lags=None) -> dict:
    """같은 66종목에서 두 경로가 **같은 사건 ID**를 어떻게 판정했는가(A-1), 나머지는 왜 갈렸나(A-2).

    사건 ID 는 (종목, 사건 시작 분)이다. 60분 중복 제거의 '대표 분'이 경로마다 달라지면
    같은 급등 덩어리도 다른 ID 가 되므로, 분 단위 ID 비교와 함께 **±60분 클러스터 매칭**
    (가장 가까운 상대 사건)도 같이 센다.
    """
    cont, _ = load("continuous", window)
    A = set(cont.keys())
    sp, _ = load("sparse", window, only=A)
    mk = sorted(A & set(sp.keys()))
    cont = {m: cont[m] for m in mk}
    ev_c, _ = events(cont)
    ev_s, _ = events(sp)
    moves = moves or {}
    ts_cont = {m: set(int(x) for x in cont[m]["ts"]) for m in mk}
    out = dict(window=window, rule=rule, markets=len(mk),
               events_continuous=int(sum(len(e) for e in ev_c.values())),
               events_sparse=int(sum(len(e) for e in ev_s.values())), by_budget={})
    for unit in budget_units:
        _, sc = select(cont, rule, budget_per_day, unit, COOLDOWN_SEC)
        _, ss = select(sp, rule, budget_per_day, unit, COOLDOWN_SEC)
        sig_c = {m: np.sort(cont[m]["ts"][sc[m]]) if m in sc else np.array([], np.int64) for m in mk}
        sig_s = {m: np.sort(sp[m]["ts"][ss[m]]) if m in ss else np.array([], np.int64) for m in mk}

        def lead(sig, m, t):
            s = sig.get(m, np.array([], np.int64))
            if not len(s):
                return None
            k = s[(s <= t) & (s >= t - 3600)]
            return int((t - int(k.min())) // 60) if len(k) else None

        ec = {(m, int(t)) for m in mk for t in ev_c.get(m, np.array([], np.int64))}
        es = {(m, int(t)) for m in mk for t in ev_s.get(m, np.array([], np.int64))}
        common, sp_only, co_only = ec & es, es - ec, ec - es
        cnt = dict(both=0, c_only=0, s_only=0, neither=0)
        pre = dict(both=0, c_only=0, s_only=0, neither=0)
        lead_c, lead_s, rows = [], [], []
        for (m, t) in sorted(common):
            lc, ls = lead(sig_c, m, t), lead(sig_s, m, t)
            k = ("both" if lc is not None and ls is not None else
                 "c_only" if lc is not None else "s_only" if ls is not None else "neither")
            cnt[k] += 1
            if (lc or -1) >= 1 or (ls or -1) >= 1:
                pre[k] += 1
            if lc is not None:
                lead_c.append(lc)
            if ls is not None:
                lead_s.append(ls)
            if len(rows) < 30:
                rows.append(dict(market=m, ts=t, c_lead=lc, s_lead=ls,
                                 move_pct=(round(100 * moves[m][t], 2)
                                           if moves.get(m, {}).get(t) else None)))
        # A-2: sparse 에만 있는 사건 — 그 분이 continuous 패널에 있었는가
        judgeable = sorted(x for x in sp_only if int(x[1]) in ts_cont.get(x[0], ()))
        absent = sorted(x for x in sp_only if int(x[1]) not in ts_cont.get(x[0], ()))
        # ±60분 클러스터 매칭(대표 분이 달라진 경우)
        es_by_m = {}
        for m, t in es:
            es_by_m.setdefault(m, []).append(t)
        for m in list(es_by_m):
            es_by_m[m] = np.array(sorted(es_by_m[m]), np.int64)
        matched = 0
        mat_lead_c, mat_lead_s = [], []
        for (m, t) in sorted(ec):
            arr = es_by_m.get(m)
            if arr is None or not len(arr):
                continue
            j = int(np.argmin(np.abs(arr - t)))
            if abs(int(arr[j]) - t) <= 3600:
                matched += 1
                lc, ls = lead(sig_c, m, t), lead(sig_s, m, int(arr[j]))
                if lc is not None:
                    mat_lead_c.append(lc)
                if ls is not None:
                    mat_lead_s.append(ls)
        need = 1
        if lags and lags.get("median"):
            need = int(np.ceil((60.0 + float(lags["median"])) / 60.0))
        out["by_budget"][unit] = dict(
            common_events=len(common), sparse_only=len(sp_only), continuous_only=len(co_only),
            sparse_only_minute_in_continuous=len(judgeable),
            sparse_only_minute_absent_from_continuous=len(absent),
            capture=cnt, precapture_any=pre,
            pre_capture_continuous=len([x for x in lead_c if x >= 1]),
            pre_capture_sparse=len([x for x in lead_s if x >= 1]),
            decision_at_continuous=len([x for x in lead_c if x >= need]),
            decision_at_sparse=len([x for x in lead_s if x >= need]),
            decision_need_lead_min=need,
            cluster_matched_continuous_events=matched,
            cluster_captured_continuous=len(mat_lead_c),
            cluster_captured_sparse=len(mat_lead_s),
            cluster_pre_capture_continuous=len([x for x in mat_lead_c if x >= 1]),
            cluster_pre_capture_sparse=len([x for x in mat_lead_s if x >= 1]),
            sparse_only_judgeable_examples=[
                (m, datetime.fromtimestamp(t, KST).strftime("%m-%d %H:%M")) for m, t in judgeable[:10]],
            sparse_only_absent_examples=[
                (m, datetime.fromtimestamp(t, KST).strftime("%m-%d %H:%M")) for m, t in absent[:10]],
            examples=rows)
    out["note"] = ("A-1: 두 경로 모두에 존재하는 사건 ID(종목+시작분)로만 비교. "
                   "A-2: sparse에만 있는 사건은 '그 분이 continuous 패널에 있었는가'로 나눈다 — "
                   "있었는데 사건이 아니면 라벨/대표분 판정 차이, 없었으면 continuous가 관측하지 못한 분. "
                   "cluster: 60분 중복제거 대표분이 달라진 경우를 ±60분 최근접 매칭으로 보정한 값.")
    return out


# ─────────────────────────────────────────── 23차 A-4: 동일 시각 특징·신호 대조
def same_time_compare(window: str = "dev", rule: str = "ACCEL", tol: float = 1e-9,
                      sample_examples: int = 10) -> dict:
    """같은 종목·같은 분에서 두 경로의 특징과 신호 발생이 일치하는가(A-4)."""
    cont, _ = load("continuous", window)
    A = set(cont.keys())
    sp, _ = load("sparse", window, only=A)
    mk = sorted(A & set(sp.keys()))
    out = dict(window=window, rule=rule, markets=len(mk), minutes_common=0,
               feat=dict(r5_equal=0, p15_equal=0, zvol_equal=0, zvol_nan_sparse=0, zvol_nan_cont=0),
               signal=dict(both=0, continuous_only=0, sparse_only=0, neither=0),
               diff_reason=dict(r5_diff=0, p15_diff=0, only_r5_diff=0, only_p15_diff=0),
               examples=[])
    for m in mk:
        dc, ds = cont[m], sp[m]
        pos = {int(t): i for i, t in enumerate(ds["ts"])}
        idx_c = [(i, pos[int(t)]) for i, t in enumerate(dc["ts"]) if int(t) in pos]
        if not idx_c:
            continue
        ic = np.array([x[0] for x in idx_c])
        js = np.array([x[1] for x in idx_c])
        out["minutes_common"] += len(ic)
        rc, rs = dc["r5"][ic], ds["r5"][js]
        pc, ps = dc["p15"][ic], ds["p15"][js]
        zc, zs = dc["zvol"][ic], ds["zvol"][js]
        eqr = np.isclose(rc, rs, rtol=tol, atol=1e-9) | (np.isnan(rc) & np.isnan(rs))
        eqp = np.isclose(pc, ps, rtol=tol, atol=1e-9) | (np.isnan(pc) & np.isnan(ps))
        eqz = np.isclose(zc, zs, rtol=1e-6, atol=1e-6) | (np.isnan(zc) & np.isnan(zs))
        out["feat"]["r5_equal"] += int(eqr.sum())
        out["feat"]["p15_equal"] += int(eqp.sum())
        out["feat"]["zvol_equal"] += int(eqz.sum())
        out["feat"]["zvol_nan_sparse"] += int(np.isnan(rs).sum() + np.isnan(ps).sum())
        out["feat"]["zvol_nan_cont"] += int(np.isnan(zc).sum())
        with np.errstate(invalid="ignore"):
            sc = (rc >= 0.02) & (rc >= 2 * pc) if rule == "ACCEL" else (zc >= 2.5) & (rc >= 0.01)
            ss = (rs >= 0.02) & (rs >= 2 * ps) if rule == "ACCEL" else (zs >= 2.5) & (rs >= 0.01)
        sc = np.nan_to_num(sc.astype(float), nan=0).astype(bool)
        ss = np.nan_to_num(ss.astype(float), nan=0).astype(bool)
        out["signal"]["both"] += int((sc & ss).sum())
        out["signal"]["continuous_only"] += int((sc & ~ss).sum())
        out["signal"]["sparse_only"] += int((~sc & ss).sum())
        out["signal"]["neither"] += int((~sc & ~ss).sum())
        dr = ~eqr
        dp = ~eqp
        out["diff_reason"]["r5_diff"] += int(dr.sum())
        out["diff_reason"]["p15_diff"] += int(dp.sum())
        out["diff_reason"]["only_r5_diff"] += int((dr & eqp).sum())
        out["diff_reason"]["only_p15_diff"] += int((dp & eqr).sum())
        k = np.flatnonzero(sc & ~ss)
        for n in k[:sample_examples]:
            if len(out["examples"]) >= 25:
                break
            out["examples"].append(dict(
                market=m, kst=datetime.fromtimestamp(int(dc["ts"][ic[n]]), KST).strftime("%m-%d %H:%M"),
                cont_r5=round(float(rc[n]), 6), sparse_r5=round(float(rs[n]), 6),
                cont_p15=round(float(pc[n]), 6), sparse_p15=round(float(ps[n]), 6),
                cont_zvol=round(float(zc[n]), 4), sparse_zvol=round(float(zs[n]), 4)))
    n = max(1, out["minutes_common"])
    out["feat"]["r5_equal_rate"] = _r(out["feat"]["r5_equal"] / n)
    out["feat"]["p15_equal_rate"] = _r(out["feat"]["p15_equal"] / n)
    out["feat"]["zvol_equal_rate"] = _r(out["feat"]["zvol_equal"] / n)
    tot = out["signal"]
    out["signal"]["agree_rate"] = _r((tot["both"] + tot["neither"]) / max(1, sum(tot.values())))
    return out


# ─────────────────────────────────────────── 23차 P0-1: 예산 단위 재계산
def budget_matrix(window: str = "dev", with_liquidity=True) -> dict:
    """같은 '일 10건'이라도 단위가 다르면 결과가 얼마나 달라지는가 — 4조합 재산출.

    symbol = 종목별 10건(common_ledger·sparse_grid 현재), market = 전 종목 합계 10건
    (online_evaluator·전진 트랙 현재). 둘 다 종목별 30분 쿨다운은 같다.
    """
    n_days = _days(window)
    allm = set(markets())
    cont, _ = load("continuous", window)
    A = set(cont.keys())
    res = dict(window=window, days=n_days, A_markets=len(A), note="", blocks={})
    moves_c = event_moves(events(cont)[0], window)
    lags = live_lags("UP")
    blocks = [("A_continuous", cont, "continuous", None, None)]
    for label, only, lf in (("A_sparse", A, (1e9, 10.0) if with_liquidity else (None, None)),
                            ("C_sparse", allm, (1e9, 10.0) if with_liquidity else (None, None))):
        sp, _ = load("sparse", window, only=only)
        blocks.append((label, sp, "sparse", lf[0], lf[1]))
    for label, data, method, tv, px in blocks:
        ev, ev_raw = events(data)
        mv = moves_c if method == "continuous" else event_moves(ev, window)
        res["blocks"][label] = dict(method=method, markets=len(data),
                                    events=dict(dedup=int(sum(len(e) for e in ev.values()))),
                                    budgets={})
        for unit in ("symbol", "market"):
            row = {}
            for r in RULES:
                v = evaluate(data, r, n_days, len(allm), ev, ev_raw,
                             BUDGET_PER_DAY, unit, tv, px, mv, lags)
                row[r] = {k: v[k] for k in ("signals_raw", "signals_selected", "labelled", "tp",
                                            "fp", "censored", "per_day", "mean_net")}
                row[r]["precision"] = v["precision"]["value"]
                row[r]["recall"] = v["events"]["recall"]["value"]
                row[r]["first_capture"] = v["events"]["first_capture"]
                row[r]["m4"] = v["metrics6"]["m4_decision_at_precapture"]
            res["blocks"][label]["budgets"][unit] = row
        del data
    res["note"] = ("A_continuous 는 패널 적재 단계에서 60분 거래대금 10억·가격 10원 조건이 이미 걸려 있다. "
                   "공정 비교를 위해 sparse 에도 같은 조건을 걸었다(with_liquidity=True).")
    res["live_lags"] = lags
    return res


def _sparse_zvol_series(m: str, window: str, sg: sqlite3.Connection):
    """sparse 패널의 **전체 1분 격자**에서 (ts, v1 z, v2 z) 를 계산한다."""
    mid_ = SG._mkey(sg, m, create=False)
    wid_ = SG._wkey(sg, window)
    if mid_ is None:
        return np.array([], np.int64), np.array([]), np.array([])
    pt = SH.panel_table(sg)
    rows = sg.execute(f"select minute_ts,turnover_5m from {pt} where market_id=? and window_id=?"
                      f" order by minute_ts", (mid_, wid_)).fetchall()
    ts = np.array([int(r[0]) for r in rows], np.int64)
    tv5 = np.array([np.nan if r[1] is None else float(r[1]) for r in rows], dtype=float)
    return ts, _zvol_as_built(tv5), _zvol_fixed(tv5)


def _zvol_as_built(tv5: np.ndarray, W: int = 12) -> np.ndarray:
    """sparse_grid.sparse_feats 의 z 계산을 **그대로** 재현 — 분자가 win[0](가장 오래된 창)."""
    n = len(tv5)
    z = np.full(n, np.nan)
    if n <= 5 * (W - 1):
        return z
    off = 5 * np.arange(-(W - 1), 1)
    idx = np.arange(-int(off[0]), n)
    M = tv5[idx[:, None] + off[None, :]]
    ok = ~np.isnan(M).any(1)
    num = M[:, 0]                 # ← 가장 오래된 창(55분 전)
    base = M[:, 1:]
    sd = base.std(1)
    z[idx[ok]] = (num[ok] - base.mean(1)[ok]) / np.maximum(sd[ok], 1e-9)
    return z


def zvol_definition_check(window: str = "dev", rule: str = "ZVOL2.5", budget_unit="symbol") -> dict:
    """24차 P0-1 후속: 저장 z(v2) = 현재 창 정렬, x_zvol_v1 = v1(55분 전 창) 보존 확인.

    · 저장 x_zvol      == (tv5[i]    − mean(tv5[i-55..i-5])) / std(...)   ← v2 (저장값)
    · 저장 x_zvol_v1   == (tv5[i-55] − mean(tv5[i-50..i]))   / std(...)   ← v1 (보존값)
    """
    sg = SH.open_panel(readonly=True)
    sp, _ = load("sparse", window, zcol="x_zvol")
    sp1, _ = load("sparse", window, zcol="x_zvol_v1")
    n_cmp = n_same = n1_cmp = n1_same = 0
    n_both = n_diff = 0
    for m in sorted(sp):
        fts, ab, zfx = _sparse_zvol_series(m, window, sg)
        mid_ = SG._mkey(sg, m, create=False)
        wid_ = SG._wkey(sg, window)
        stored = sg.execute(f"select minute_ts,x_zvol,x_zvol_v1 from {SH.panel_table(sg)}"
                            " where market_id=? and window_id=? and x_zvol is not null"
                            " order by minute_ts", (mid_, wid_)).fetchall()
        if not stored:
            continue
        pos = {int(t): i for i, t in enumerate(fts)}
        for t, v2, v1 in stored:
            i = pos.get(int(t))
            if i is None:
                continue
            f = zfx[i]
            if np.isfinite(f):
                n_cmp += 1
                n_same += int(abs(float(v2) - f) <= 1e-6 * max(1.0, abs(f)))
            if v1 is not None:
                a = ab[i]
                if np.isfinite(a):
                    n1_cmp += 1
                    n1_same += int(abs(float(v1) - a) <= 1e-6 * max(1.0, abs(a)))
            if v1 is not None and v2 is not None:
                n_both += 1
                n_diff += int(abs(float(v1) - float(v2)) > 1e-9)
    sg.close()
    out = dict(window=window, markets=len(sp),
               stored_v2_equals_current_window=dict(compared=n_cmp, identical=n_same,
                                                    rate=_r(n_same / n_cmp if n_cmp else None)),
               archived_v1_equals_old_formula=dict(compared=n1_cmp, identical=n1_same,
                                                   rate=_r(n1_same / n1_cmp if n1_cmp else None)),
               v1_vs_v2=dict(compared=n_both, different=n_diff,
                             rate=_r(n_diff / n_both if n_both else None)),
               rule=rule, budgets={})
    ev, ev_raw = events(sp)
    ev1, ev1_raw = events(sp1)
    for label, data, evx, evrx in (("v2_current_window", sp, ev, ev_raw),
                                   ("v1_archived_55min_lag", sp1, ev1, ev1_raw)):
        v = evaluate(data, rule, _days(window), 302, evx, evrx, BUDGET_PER_DAY, budget_unit,
                     None, None, None, None)
        out["budgets"][label] = dict(signals_raw=v["signals_raw"], signals_selected=v["signals_selected"],
                                     labelled=v["labelled"], tp=v["tp"], fp=v["fp"],
                                     precision=v["precision"]["value"],
                                     recall=v["events"]["recall"]["value"],
                                     first_capture=v["events"]["first_capture"],
                                     events=v["events"]["dedup"], mean_net=v["mean_net"])
    out["note"] = ("2026-11-20 24차 P0-1: sparse_feats 의 z 분자를 win[-1](현재 5분 창)로 고쳐 v2 로 저장하고, "
                   "v1 값은 x_zvol_v1 열에 보존했다(삭제 없음). 두 버전을 같은 라벨·같은 예산으로 비교한다.")
    return out


def precapture_abc(window: str = "hold", rule: str = "ZVOL2.5", method: str = "sparse",
                   budget_unit: str = "market", zcol: str = "x_zvol",
                   live_db: str = None) -> dict:
    """사전포착 지표를 GPT 24차 §5 기중 **A/B/C 로 분리 라벨링**한다.

    A. 연구용 사전포착 (bar_close)   — 봉 마감 시각 또는 고정 지연 조건 재생. replay 원장.
    B. 지연 시뮬레이션 (m4)          — 과거 관측 지연분포(p10/median/p90) 적용 추정치. [추정]
    C. 실제 실시간 사전포착          — forward 장부의 실측 first_received_at/decision_at 기반. [실측]
       C 는 장부에 실제로 남은 신호만 대상이다(재생 글자에는 수신 시각이 없다).
    """
    n_days = _days(window)
    allm = set(markets())
    data, _ = load(method, window, zcol=zcol) if method == "sparse" else load(method, window)
    ev, ev_raw = events(data)
    n_ev = int(sum(len(e) for e in ev.values()))
    lags = live_lags("UP")
    mv = event_moves(ev, window)
    v = evaluate(data, rule, n_days, len(allm), ev, ev_raw, BUDGET_PER_DAY, budget_unit,
                 None, None, mv, lags)
    m6 = v["metrics6"]
    dec = m6["m4_decision_at_precapture"]
    out = dict(window=window, rule=rule, method=method, budget_unit=budget_unit,
               zcol=zcol, events=n_ev,
               A_bar_close=dict(label="A. 연구용 사전포착(봉 마감 재생)",
                                captured=m6["m3_event_capture"]["captured"],
                                rate=m6["m3_event_capture"]["value"],
                                first_capture=m6["m3_event_capture"]["first_capture"],
                                first_capture_rate=m6["m3_event_capture"]["first_capture_rate"],
                                lead5=m6["m5_lead_bucket_precapture"]["5min"],
                                lead10=m6["m5_lead_bucket_precapture"]["10min"],
                                lead20=m6["m5_lead_bucket_precapture"]["20min"]),
               B_latency_sim=dict(label="B. 지연 시뮬레이션(실측 지연분포 적용) [추정]",
                                  lag_source=dec.get("latency_source"),
                                  by_lag=dec.get("by_lag"),
                                  no_latency_bar_close=dec.get("no_latency_bar_close")),
               C_live_measured=dict(label="C. 실제 실시간 사전포착(first_received·decision_at) [실측]"))
    # signal_ledger 의 rule_id 는 forward_tracker TRACKS 의 `ledger_rule` 값이다
    #   (UP_ZVOL_GATE 트랙은 'ZVOL2.5' 로 기록된다).
    rules = {"ZVOL2.5": "ZVOL2.5", "ACCEL": "ACCEL"}
    rid = rules.get(rule, rule)
    lv = live_signal_precapture(rid, window=window, live_db=live_db)
    out["C_live_measured"].update(lv)
    out["note"] = ("A/B/C 는 같은 사건 집합을 쓰지만 판정 기준이 다르다 — 하나의 숫자로 합치지 않는다. "
                   "B 는 지연분포 가정에 따른 추정, C 는 장부에 실측이 있는 신호만이다(표본 수 병기).")
    return out


def live_signal_precapture(rule_id: str, window: str = "hold", live_db: str = None) -> dict:
    """C: 실제 실시간 장부(signal_ledger) 신호가 사건 **이전에** 확정됐는가.

    판정: 사건 시작 분 t 에 대해 bar_ts < decision_epoch ≤ t (같은 분은 사전포착으로 치지 않는다).
    """
    db = Path(live_db) if live_db else \
        WS / "scheduled-actions" / "📊-업비트-전진검증-채점" / "state" / "knowledge.db"
    if not db.exists():
        return dict(status="[unmeasured] live ledger 없음", rule_id=rule_id)
    lo, hi = WINDOWS[window]
    lo, hi = ep(lo), ep(hi)
    sg = SH.open_panel(readonly=True)
    sig = []
    c = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=30)
    for sym, bar, fr, conf, exact in c.execute(
            "select symbol,bar_ts,first_received_at,confirmed_at,first_received_exact"
            " from signal_ledger where rule_id=? order by bar_ts", (rule_id,)):
        if bar is None:
            continue
        sig.append(dict(market=sym, bar_ts=int(bar), first_received_epoch=int(fr) if fr else None,
                        decision_epoch=int(conf) if conf else None, exact=bool(exact)))
    c.close()
    # 그 종목의 사건 시작 분(라벨 lab==1 의 60분 비중복 대표)
    ev_by = {}
    for s in sig:
        m = s["market"]
        if m in ev_by:
            continue
        mid_ = SG._mkey(sg, m, create=False)
        wid_ = SG._wkey(sg, window)
        if mid_ is None:
            ev_by[m] = np.array([], np.int64)
            continue
        ts = [int(r[0]) for r in sg.execute(
            f"select minute_ts from {SH.panel_table(sg)} where market_id=? and window_id=? and lab=1"
            f" order by minute_ts", (mid_, wid_))]
        keep, last = [], -10 ** 9
        for t in ts:
            if t - last > 3600:
                keep.append(t)
                last = t
        ev_by[m] = np.array(keep, np.int64)
    sg.close()
    n = len(sig)
    with_ev = captured = same_min = 0
    leads = []
    rows = []
    for s in sig:
        e = ev_by.get(s["market"], np.array([], np.int64))
        if not len(e):
            continue
        dec = s["decision_epoch"]
        bar_close = s["bar_ts"] + 60
        if dec is None:
            continue
        fut = e[(e > dec) & (e <= dec + 3600)]
        if len(fut):
            with_ev += 1
            lead = int((int(fut[0]) - dec) // 60)
            if lead >= 1:
                captured += 1
                leads.append(lead)
                if len(rows) < 15:
                    rows.append(dict(market=s["market"],
                                     bar=datetime.fromtimestamp(s["bar_ts"], KST).strftime("%m-%d %H:%M"),
                                     decision_lag_sec=int(dec - bar_close),
                                     event_in_min=lead, exact=s["exact"]))
            else:
                same_min += 1
            continue
        past = e[(e >= bar_close) & (e <= dec)]
        if len(past):
            with_ev += 1
            same_min += 1
    return dict(rule_id=rule_id, live_signals=n, signals_with_event=with_ev,
                captured_before_event=captured, same_minute_or_after=same_min,
                rate_of_all=_r(captured / n) if n else None,
                rate_of_with_event=_r(captured / with_ev) if with_ev else None,
                median_lead_min=_r(float(np.median(leads)) if leads else None),
                examples=rows,
                source=f"{db.name}:signal_ledger rule_id={rule_id} (first_received_at/confirmed_at 실측)")


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--window", default="dev", choices=list(WINDOWS))
    ap.add_argument("--populations", action="store_true")
    ap.add_argument("--abc", action="store_true", help="사전포착 A/B/C 분리 라벨 산출")
    ap.add_argument("--protocol", action="store_true", help="예산 규약 버전·정의 출력")
    ap.add_argument("--out", default=None)
    a = ap.parse_args(argv)
    if a.protocol:
        print(json.dumps(dict(protocol=PROTOCOL, hash=protocol_hash()), ensure_ascii=False, indent=1))
        return 0
    if a.abc:
        doc = {u: precapture_abc(a.window, "ZVOL2.5", "sparse", u) for u in ("market", "symbol")}
        pout = R / f"precapture_abc_{a.window}_20261120.json"
        pout.write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
        print(json.dumps(doc, ensure_ascii=False, indent=1))
        print(f"saved {pout}")
        return 0
    doc = full(a.window)
    doc["protocol"] = dict(protocol=PROTOCOL, hash=protocol_hash())
    doc["reconcile"] = reconcile(doc)
    out = Path(a.out) if a.out else R / f"common_ledger_{a.window}_20261120.json"
    out.write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(doc["reconcile"], ensure_ascii=False, indent=1))
    print(f"saved {out}")
    if a.populations:
        pop = populations(a.window)
        if a.window == "dev":
            pop["note"] = ("A=continuous_121 분석 가능 66종목, B=나머지 236종목(저유동), "
                           "C=전체 302종목. 같은 라벨·같은 FIFO 예산.")
        pout = R / f"common_ledger_populations_{a.window}_20261120.json"
        pout.write_text(json.dumps(pop, ensure_ascii=False, indent=1), encoding="utf-8")
        print(json.dumps({k: v for k, v in pop.items() if not isinstance(v, list)}, ensure_ascii=False,
                         indent=1)[:4000])
        print(f"saved {pout}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
