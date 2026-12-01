"""research/p62_lag_runner.py — 사양 외 보조 검증: 1주기 지연(틱 폐쇄 후 다음 5분에 평가).

엄격 Shadow(틱 경계 +8초)는 수집기 쓰기 지연 때문에 게이트가 거의 열리지 않는다.
운영 개선안(수집 완료 후 평가)을 검증하기 위해 같은 5분 틱을 **한 주기 늦게**,
그 시점까지 도착한 봉으로 평가한다(미래봉 사용 0 — 평가 시점 기준 가용 정보만).
결과는 `shadow_events_lag.jsonl` / `shadow_state_lag.json` 에 분리 저장한다.
"""
from __future__ import annotations

import json
import time
from datetime import datetime

import p62_causal_watch_entry as M


def run(until_kst: str, verbose: bool = True) -> dict:
    M.SHADOW_TAG = "_lag"
    st = M.shadow_state_load()
    freeze = M.jload(M.OUT / "freeze_log.json", {}) or {}
    fz = int(freeze.get("frozen_ts") or 0)
    if not st:
        st = {"started_kst": M.now_kst(), "cash": M.CAPITAL, "positions": [], "pending": [],
              "day_count": {}, "last_entry": {}, "candidates": {},
              "last_tick": (fz // M.TICK) * M.TICK,
              "anchor_last": M._seed_anchors(fz), "mode": "lag_1cycle",
              "anchor_seeded_from_kst": M.kst_str((fz // M.TICK) * M.TICK)}
        M.shadow_state_save(st)
    deadline = datetime.strptime(until_kst, "%Y-%m-%d %H:%M").replace(tzinfo=M.KST)
    polls = []

    def catch_up(cur_tick):
        cur = st
        while int(cur.get("last_tick") or 0) + M.TICK <= cur_tick:
            t = int(cur["last_tick"]) + M.TICK
            try:
                r = M.shadow_poll(cur, t + 300 + 8, tick_override=t)
                r["mode"] = "lag_1cycle"
                r["decision_lag_sec"] = 300
            except Exception as e:  # noqa: BLE001
                r = {"error": type(e).__name__, "msg": str(e)[:300]}
                M._shadow_log({"event": "error", **r})
            polls.append(r)
            if verbose:
                print(json.dumps(r, ensure_ascii=False), flush=True)
            cur = M.shadow_state_load()
        return cur

    while datetime.now(M.KST) < deadline:
        now = int(datetime.now(M.KST).timestamp())
        cur = ((now - 6) // M.TICK) * M.TICK - M.TICK
        if cur > max(int(st.get("last_tick") or 0), (fz // M.TICK) * M.TICK):
            st = catch_up(cur)
        now = int(datetime.now(M.KST).timestamp())
        nxt = ((now // M.TICK) + 1) * M.TICK + 8
        if nxt > deadline.timestamp():
            time.sleep(max(0.0, deadline.timestamp() - now))
            break
        time.sleep(max(0.0, nxt - now))
        st = M.shadow_state_load()
    return {"polls": polls}
