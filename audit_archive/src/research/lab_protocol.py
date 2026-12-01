#!/usr/bin/env python3
"""research/lab_protocol.py — strategy_lab 집계 규약(protocol) 정의.

제30차 P0-A: 29차에서 쿨다운을 `col = day*W + smin` 전역에서 **세션 경계 리셋**으로 바꿨다.
그 변경은 결과 수치의 정의 자체를 바꾸므로, 랩 산출물에는 어느 규약으로 계산됐는지가 남아야 한다.
(구판 OOS vs 신판 OOS 를 단순 비교하면 안 되는 이유이기도 하다 — 같은 표본이라도 규약이 다르다.)
"""

PROTOCOL_VERSION = "lab_protocol_v2_session_cooldown"

DESCRIPTION = (
    "30분 쿨다운을 (종목, 세션) 단위로 리셋한다. col=day*W+smin 전역 기준(v1)에서는 전일 마지막 "
    "신호가 다음날 첫 30분 신호를 지웠다. v2 는 세션 경계에서 쿨다운을 끊어, 일괄 실행과 세션 분할 "
    "실행이 같은 정의를 쓴다."
)

CHANGELOG = [
    dict(version="lab_protocol_v1_global_cooldown",
         note="쿨다운이 세션 경계를 넘어 이어짐(전일 마지막 신호가 익일 첫 신호를 제거)"),
    dict(version=PROTOCOL_VERSION, note=DESCRIPTION,
         effective="2026-11-20", reason="일괄 vs 세션분할 정합성 확보(29차 P0-5)"),
]


def of(provenance):
    """산출물 provenance 에서 규약 버전을 판정한다(없으면 v1 로 본다)."""
    p = provenance or {}
    if p.get("protocol_version"):
        return p["protocol_version"]
    scope = p.get("cooldown_scope")
    if scope == "session":
        return PROTOCOL_VERSION
    return "lab_protocol_v1_global_cooldown"


def stamp(provenance):
    """동기화 시 provenance 에 규약 버전을 각인한다."""
    p = dict(provenance or {})
    p["protocol_version"] = of(p)
    p.setdefault("protocol", dict(
        version=PROTOCOL_VERSION, description=DESCRIPTION,
        cooldown_scope=p.get("cooldown_scope"),
        note="구판 OOS 와 신판 OOS 의 단순 성능 비교는 하지 않는다(규약이 다름)"))
    return p
