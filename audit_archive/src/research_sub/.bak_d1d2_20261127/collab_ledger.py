#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""GitHub 협업 원장(monitor/·coordination/·research/) 게시 도구 — 27차 Ⅲ장.

원칙
  · 공개 저장소(mju1417-max/market-dashboard)만 쓴다. **비밀키·토큰·개인정보·대용량 DB·절대경로 금지.**
  · 사람이 읽는 요약(monitor/latest.json)은 5분마다 갱신하되, 내용이 같으면 커밋하지 않는다.
  · 사건·보고 이력은 append-only JSONL 이며 id 로 중복을 막는다.

사용
  python3 research/collab_ledger.py --push-latest     # monitor/latest.json 만 갱신·게시
  python3 research/collab_ledger.py --push-all        # 원장 전체(이벤트·조정·보고서) 게시
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path(__file__).resolve().parent.parent
R = WS / "research"
REPO = "mju1417-max/market-dashboard"
TOKEN_FILE = R / ".dashboard_pat"
KST = timezone(timedelta(hours=9))
LOCAL = R / "collab"          # 로컬 미러(JSONL 원본)
# research 캐시 TTL(초) — check.sh ⓪의 `--max-age` 와 같아야 한다(2026-11-26 89차: 1800→1200).
RESEARCH_CACHE_TTL = int(os.environ.get("RESEARCH_CACHE_TTL") or 1200)
COMMIT_AUTHOR = {"name": "mju1417-max", "email": "mju1417-max@users.noreply.github.com"}


def now_kst() -> datetime:
    return datetime.now(KST)


def _token():
    try:
        return TOKEN_FILE.read_text(encoding="utf-8").strip()
    except Exception:
        return ""


def api(url, token, method="GET", payload=None, timeout=8):
    headers = {"Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json",
               "X-GitHub-Api-Version": "2022-11-28", "User-Agent": "CollabLedger/1.0"}
    data = None
    if payload is not None:
        data = json.dumps(payload).encode()
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode())


def remote(path):
    """원격 파일의 (sha, bytes) — 없으면 (None, None)."""
    try:
        d = api(f"https://api.github.com/repos/{REPO}/contents/{path}?ref=main", _token())
        return d.get("sha"), base64.b64decode(d.get("content") or "")
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            return None, None
        raise


def push(path, content: bytes, message: str):
    token = _token()
    if not token:
        return dict(path=path, pushed=False, reason="no_token")
    sha, cur = remote(path)
    if cur is not None and cur == content:
        return dict(path=path, pushed=False, reason="unchanged")
    # 409 Conflict(다른 회차가 먼저 커밋)면 sha 를 다시 읽어 최대 3회 재시도한다.
    last = None
    for attempt in range(3):
        body = {"message": message, "content": base64.b64encode(content).decode(), "branch": "main",
                "author": COMMIT_AUTHOR, "committer": COMMIT_AUTHOR}
        if sha:
            body["sha"] = sha
        try:
            res = api(f"https://api.github.com/repos/{REPO}/contents/{path}", token, "PUT", body)
            return dict(path=path, pushed=True,
                        commit=(res.get("commit") or {}).get("sha", "")[:7])
        except urllib.error.HTTPError as exc:
            last = exc
            if exc.code != 409:
                return dict(path=path, pushed=False, reason="http_%s" % exc.code)
            _sha2, cur2 = remote(path)
            sha = _sha2
            if cur2 is not None and cur2 == content:
                return dict(path=path, pushed=False, reason="unchanged")
            time.sleep(0.4 * (attempt + 1))
    return dict(path=path, pushed=False, reason="http_%s" % (getattr(last, "code", "?")))


# ───────────────────────────────────────────────────── monitor/latest.json
def build_latest(status: dict, verification: dict | None = None) -> dict:
    """공개용 요약 — 개인정보·절대경로·전략 임계값 없이 상태만.

    제31차 P0-1·P0-2: 시장별 항목에 **전진검증(forward_*) / 연구 Shadow(research_shadow_*·shadow_*)
    / 후보(raw_lab_candidate_rows 등)** 를 나눠 싣고, totals 는 research 문서의 3시장 합계를
    권위 값으로 쓴다(트랙 표는 별도 freshness 로 합계가 몇 건 다를 수 있어 차이를 함께 기록한다).
    """
    markets = {}
    audit = {}
    SPLIT_KEYS = (
        "schema_version", "protocol_version", "protocol_hash",
        "forward_signals_observed", "forward_entries", "forward_open", "forward_closed",
        "forward_wins", "forward_win_rate", "forward_sum_pnl_pct", "forward_denominator",
        "research_shadow_registered", "research_shadow_signals_prospective",
        "research_shadow_signals_historical_replay", "shadow_labelled", "shadow_tp", "shadow_fp",
        "shadow_censored", "shadow_pending", "shadow_precision", "shadow_precision_worst",
        "latency_exact_count", "latency_assumed_count", "shadow_median_staleness_sec",
        "shadow_status", "shadow_source_ledger", "shadow_denominator",
        "raw_lab_candidate_rows", "hypotheses_tested", "trials_total", "dev_pass", "val_pass",
        "frozen_candidate_count", "prospective_shadow_registered", "rejected_count",
        "experiment_sha", "candidate_denominator", "deprecated_keys",
    )
    for k, m in (status.get("markets") or {}).items():
        markets[k] = dict(label=m.get("label"), db_ok=m.get("db_ok"),
                          db_source=m.get("db_source"),
                          candles_1m=m.get("candles_1m"), symbols=m.get("symbols_with_candles"),
                          universe=m.get("universe"), last_candle=m.get("candle_to"),
                          collector_last_run_at=m.get("collector_last_run_at"),
                          collector_errors=m.get("collector_errors"),
                          # P0-7: 봉 수의 정의와 두 수치(정의 차이를 감추지 않는다)
                          candles_1m_query=m.get("candles_1m_query"),
                          candles_1m_saved=m.get("candles_1m_saved"),
                          candle_count_delta=m.get("candle_count_delta"),
                          # 91차 #19490 2항: 이 값이 무엇인지 값과 함께 표기한다.
                          #   `candles_1m_query` 가 COUNT(*) 면 원천 고유 행 수, SUM(fetch_log.candles_saved) 면
                          #   **수집 로그 합계**다. 로그 합계만 있을 때 고유 행 수는 `미확인`으로 남긴다.
                          candles_1m_label=(
                              "원천 DB 고유 행 수(COUNT(*))" if "COUNT(*)" in str(m.get("candles_1m_query") or "")
                              else "수집 로그 합계(SUM(fetch_log.candles_saved)) — 원천 DB 고유 행 수 아님"),
                          candles_1m_unique_rows=(
                              m.get("candles_1m") if "COUNT(*)" in str(m.get("candles_1m_query") or "") else "미확인"),
                          candles_1m_unique_reason=(
                              None if "COUNT(*)" in str(m.get("candles_1m_query") or "")
                              else ("이 시장은 수집 회차에서 COUNT(*) 를 실행하지 않아 고유 행 수를 측정하지 않는다 "
                                    "— 게시값은 수집 로그 합계다")))
        audit[k] = dict(db_file=(m.get("audit") or {}).get("db_identity", {}).get("file"),
                        db_size=(m.get("audit") or {}).get("db_identity", {}).get("size"),
                        db_mtime=(m.get("audit") or {}).get("db_identity", {}).get("mtime"),
                        universe_def=(m.get("audit") or {}).get("universe_def"),
                        bars_query=(m.get("audit") or {}).get("bars_query"),
                        saved_query=(m.get("audit") or {}).get("saved_query"),
                        bars_actual=(m.get("audit") or {}).get("bars_actual"),
                        generated_at=(m.get("audit") or {}).get("generated_at"))
    tracks = {}
    for t in status.get("forward_tracks") or []:
        tracks[t.get("track")] = dict(label=t.get("label"), market=t.get("market"),
                                      signals=t.get("signals"), entries=t.get("entries"),
                                      closed=t.get("closed"), wins=t.get("wins"),
                                      losses=t.get("losses"), win_rate=t.get("win_rate"),
                                      sum_pnl_pct=t.get("sum_pnl_pct"),
                                      last_run_at=t.get("last_run_at"),
                                      buckets=(t.get("buckets") if isinstance(t, dict) else None),
                                      ledger_version=(t.get("ledger_version") if isinstance(t, dict) else None))

    # ── research(3시장) 분리 필드를 시장 항목에도 그대로 싣는다 ──
    res = verification or {}
    rmk = res.get("markets") or {}
    for k, m in markets.items():
        src = rmk.get(k) if isinstance(rmk, dict) else None
        if not isinstance(src, dict):
            continue
        for key in SPLIT_KEYS:
            if key in src:
                m[key] = src[key]
        m["research_generation_id"] = src.get("generation_id")
        m["research_status"] = src.get("research_status")
        m["research_updated_at"] = src.get("updated_at") or res.get("generated_at")
        # 30차 P1 이 넣은 connection 을 최상위 시장 항목에도 그대로 보이게 한다(값은 research 가 권위).
        if isinstance(src.get("connection"), dict):
            m["connection"] = src["connection"]
    if isinstance(res.get("stale_gate"), dict):
        stale_gate = res["stale_gate"]

    # ── totals: research 3시장 합계를 권위 값으로 ──
    cons = (res.get("consistency") or {}) if isinstance(res, dict) else {}
    totals = dict(status.get("totals") or {})
    track_sig = sum(int((t.get("signals") or 0)) for t in tracks.values())
    track_closed = sum(int((t.get("closed") or 0)) for t in tracks.values())
    track_wins = sum(int((t.get("wins") or 0)) for t in tracks.values())
    totals.update(forward_tracks_signals_sum=track_sig, forward_tracks_closed_sum=track_closed,
                  forward_tracks_wins_sum=track_wins,
                  totals_source="monitor/latest.json:forward_tracks")

    def _sum_opt(key):
        """시장별 합계 — 한 시장이라도 null(미측정)이면 합계도 null 로 둔다(0 으로 위장 금지)."""
        vals = [(mk or {}).get(key) for mk in rmk.values() if isinstance(mk, dict)]
        if not vals or any(v is None for v in vals):
            return None
        return int(sum(int(v or 0) for v in vals))

    if cons.get("forward_signals_sum") is not None:
        fwd = int(cons["forward_signals_sum"])
        fcl = int(cons.get("forward_closed_sum") or 0)
        prosp = cons.get("research_shadow_prospective_sum")
        # 93차(2026-11-27): totals 의 승리 수가 **다른 출처**에서 왔다.
        #   종전: totals 는 status.json 합계(live 트랙)로 시작해 signals·closed 만 research 로
        #   덮어썼고 forward_wins 는 덮어쓰지 않았다. 그래서 09:45 게시본은
        #   "청산 1,507(09:00 캐시) vs 승리 656(09:45 실시간)" 이라는 **섞인 쌍**을 실었다.
        #   공개 감사가 "청산 10건이 늘었는데 승리가 656 그대로"라고 읽은 원인이다.
        #   이제 청산과 승리는 **같은 출처**로 짝을 맞춘다(research 다. 한 시장이라도 null 이면 null).
        rwins = _sum_opt("forward_wins")
        totals.update(
            forward_signals_observed=fwd, forward_closed=fcl,
            forward_signals=fwd,            # 이전 이름 유지(같은 값 — 이제 전진검증 합계로 고정)
            forward_wins=(rwins if rwins is not None else totals.get("forward_wins")),
            forward_wins_research=rwins,
            forward_wins_from_tracks=track_wins,
            forward_wins_denominator=("forward_wins = research 3시장 합계(forward_closed 와 같은 스냅숏) · "
                                      "forward_wins_from_tracks = 실시간 트랙 합계(다른 시점) — 두 수를 섞지 않는다"),
            # 40차 P0-3: research Shadow 조회가 실패하면 0 이 아니라 **null + 오류 상태**로 남긴다.
            research_shadow_signals_prospective=(None if prosp is None else int(prosp)),
            research_shadow_available=(prosp is not None),
            shadow_query_error_markets=cons.get("shadow_query_error_markets") or [],
            research_shadow_labelled=_sum_opt("shadow_labelled"),
            research_shadow_tp=_sum_opt("shadow_tp"),
            research_shadow_fp=_sum_opt("shadow_fp"),
            research_shadow_censored=_sum_opt("shadow_censored"),
            forward_research_delta=dict(signals=track_sig - fwd, closed=track_closed - fcl,
                                        wins=(track_wins - rwins if rwins is not None else None)),
            forward_signal_delta=track_sig - fwd,
            forward_closed_delta=track_closed - fcl,
            # 32차 P0-3: **신호 일치**와 **총계 완전 일치**를 분리한다. 전에는 신호만 비교하고
            # 그 결과를 forward_research_consistent 라는 이름으로 실어서, closed 3건 차이를 숨겼다.
            forward_research_consistent=(track_sig == fwd),
            forward_totals_exact_match=bool(track_sig == fwd and track_closed == fcl),
            forward_closed_consistent=(track_closed == fcl),
            consistency_mode=("exact" if (track_sig == fwd and track_closed == fcl)
                              else ("signal_exact_closed_snapshot_skew" if track_sig == fwd
                                    else "signal_mismatch")),
            consistency_note=("tracks=실시간 장부(요청 시점) · research=monitor_research 캐시(최대 15분 TTL). "
                              "차이가 나면 대개 캐시 스냅숏 지연이며, signals 차이는 즉시 이상으로 본다. "
                              "이 두 상태를 하나의 bool 로 합치지 않는다."),
            research_snapshot_generated_at=res.get("generated_at"),
            # [89차 P0-2 수정안] research 캐시의 **나이와 TTL**을 게시물에 남긴다.
            #   종전에는 나이를 계산할 근거가 없어, 20분/30분 TTL 을 독자가 추정해야 했고
            #   17:45 게시물(나이 1,203초)을 'TTL 3초 초과'로 오독하게 했다.
            #   TTL 값은 check.sh ⓪의 --max-age 와 **같은 상수**를 쓴다(RESEARCH_CACHE_TTL, 기본 1200초).
            research_cache_age_sec=_cache_age_sec(res.get("generated_at")),
            research_cache_ttl_sec=RESEARCH_CACHE_TTL,
            research_cache_stale=(None if _cache_age_sec(res.get("generated_at")) is None
                                  else _cache_age_sec(res.get("generated_at")) > RESEARCH_CACHE_TTL),
            research_cache_ttl_note=("TTL 은 %d초(게시 기준 상한). check.sh ⓪ 는 TTL 에서 한 회차(300초)를 뺀 "
                                     "900초에 갱신을 트리거하므로 게시되는 나이는 이 값을 넘지 않아야 한다. "
                                     "research_cache_stale=true 면 장부가 아니라 캐시가 낡은 것이다(갱신 실패)."
                                     % RESEARCH_CACHE_TTL),
            document_generated_at=now_kst().strftime("%Y-%m-%dT%H:%M:%S+09:00"),
            forward_split_by_market=cons.get("forward_by_market"),
            research_snapshot_at=res.get("generated_at"),
            research_schema=(res.get("schema")),
            protocol_version=res.get("protocol_version"),
            forward_definition="전진검증 장부(실시간 가상 체결) — 연구 Shadow 와 합산하지 않는다",
            research_shadow_definition="프리레그istered Shadow(60분 +5% 라벨) — 전진검증과 다른 분모",
            # 91차 #19490 2항: 두 수치의 의미를 게시물에 명시한다.
            candles_1m_label=("시장별 합계 — UP·US 는 수집 로그 합계(SUM(fetch_log.candles_saved)), KR 은 원천 고유 행 수(COUNT(*)). "
                              "정의가 섞여 있으므로 UP 원천 DB 의 고유 행 수는 미확인으로 둔다"),
            candles_1m_unique_rows="미확인",
            candles_1m_unique_reason=("UP 원천 DB 의 COUNT(*) 를 수집 회차에서 중단했다(60초 타임아웃 유발). "
                                      "게시되는 봉 수는 수집 로그 합계이며 고유 행 수는 미확인으로 남긴다"),
            forward_closed_label=("전략 청산 카운터 — 전진검증 장부의 청산(exit) 건수. 봉 수·수집량과 무관한 별개 값이다"),
        )
    else:
        totals.update(forward_research_consistent=None,
                      note_forward_research="research 문서 없음 — 전진/Shadow 분리 합계 미확인")
    doc = dict(
        schema=3,
        generated_at=now_kst().strftime("%Y-%m-%dT%H:%M:%S+09:00"),
        note=("Public, de-identified collaboration snapshot. No credentials, personal data, or raw DB. "
              "schema 3: forward_signals_observed(전진검증)와 research_shadow_signals_prospective(연구 Shadow)를 "
              "분리했고, shadow_signals_measured·candidate_count 는 null(deprecated)이다."),
        totals=totals,
        markets=markets,
        forward_tracks=tracks,
        candle_count_audit=audit,
        research=verification or {},
        research_consistency=cons or None,
        stale_gate=(res.get("stale_gate") if isinstance(res.get("stale_gate"), dict) else None),
    )
    # 제85차 GitHub 자동감사 2단계 — 읽기 전용 `audit` 블록.
    #   기존 최상위 필드는 하나도 바꾸지 않고 키만 **추가**한다(읽는 쪽 호환 유지).
    #   이 블록이 실패·시간 초과해도 게시는 그대로 진행된다(절대 dash_fail_streak 을 올리지 않는다).
    try:
        if str(R) not in sys.path:
            sys.path.insert(0, str(R))
        import github_audit_summary as _audit
        doc["audit"] = _audit.build(status)
    except Exception as _exc:  # noqa: BLE001
        doc["audit"] = {"schema_version": "audit/1.0-p85",
                        "reason": "감사 블록 생성 실패(%s) — 기존 게시는 유지" % type(_exc).__name__}
    # ── 94차 #20171 3항: research 캐시 갱신 **실패**를 게시물에 남긴다(상태 파일이 아니라 게시 JSON).
    #   성공만 있으면 cache_age_sec 만 보이고, 왜·언제부터 낡았는지 알 수 없다.
    try:
        import monitor_research_20261120 as _MR
        doc["research_cache_health"] = _MR.cache_health()
    except Exception as _exc:
        doc["research_cache_health"] = {"error": type(_exc).__name__,
                                       "note": "캐시 상태 블록 생성 실패 — 게시는 계속한다"}
    # ── 94차 #20171 1항: P91 전진 Shadow를 **분리 섹션**으로 싣는다.
    #   기존 +5% 집계(forward/research_shadow)와 합산하지 않는다 — 규칙·분모가 다르다.
    #   값은 research/p91_shadow_latest.json(집계기 research/p91_shadow_report.py 산출)에서 읽고,
    #   공개면에는 집계만 싣는다(신호별 종목·가격은 비공개 연구 저장소에만).
    try:
        _p91 = _p91_public_section()
        if _p91:
            doc["p91_shadow"] = _p91
    except Exception as _exc:                              # 게시를 깨지 않는다
        doc["p91_shadow"] = {"error": "%s" % type(_exc).__name__,
                             "note": "P91 섹션 생성 실패 — 기존 게시는 유지"}
    return doc


def _p91_public_section():
    """P91 집계 문서 → 공개 섹션(집계만). 파일이 없거나 오래되면 그 사실을 함께 싣는다."""
    p = R / "p91_shadow_latest.json"
    try:
        d = json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return {"available": False, "note": "research/p91_shadow_latest.json 없음 — 집계 미연결"}
    age = _cache_age_sec(d.get("generated_at"))
    sec = dict(available=True, generated_at=d.get("generated_at"), age_sec=age,
               stale=(None if age is None else age > 3600),
               rule_id=d.get("rule_id"), separation=(d.get("separation") or {}).get("note"),
               counts=d.get("counts"), timing=d.get("timing"),
               rule_arm={k: v for k, v in (d.get("rule_arm") or {}).items()
                         if k not in ("label", "judge")},
               achievable_arm={k: v for k, v in (d.get("achievable_arm") or {}).items()
                               if k not in ("label", "judge")},
               criteria=d.get("criteria"),
               note=("P91 단일 규칙 전진 Shadow(비거래). 전진검증 +5% 장부·연구 Shadow 와 합산하지 않는다. "
                     "신호별 종목·가격은 비공개 연구 저장소(research/p91_shadow_latest.json)에만 있다"))
    return sec


def _cache_age_sec(iso_ts):
    """research 문서 생성 시각과 지금의 차이(초). 파싱 불가면 None."""
    if not iso_ts:
        return None
    try:
        d = datetime.fromisoformat(str(iso_ts))
        if d.tzinfo is None:
            d = d.replace(tzinfo=KST)
        return int((now_kst() - d).total_seconds())
    except Exception:
        return None


def _stable(doc: dict) -> bytes:
    d = dict(doc)
    d.pop("generated_at", None)
    return json.dumps(d, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()


def _research_cache_paths():
    """research 문서 캐시 후보 — 예약 샌드박스의 DASH_STATE_DIR(state/) → research/ 순."""
    out = []
    d = os.environ.get("DASH_STATE_DIR")
    if d:
        out.append(Path(d) / "monitor_research_20261120.json")
    out.append(R / "monitor_research_20261120.json")
    return out


def _load_research_cache():
    for p in _research_cache_paths():
        try:
            d = json.loads(Path(p).read_text(encoding="utf-8"))
            if isinstance(d, dict) and len((d.get("markets") or {})) == 3:
                return d, p.name
        except Exception:
            continue
    return None, None


def _remote_research():
    try:
        _sha, cur = remote("monitor/latest.json")
        if cur:
            d = json.loads(cur.decode())
            r = d.get("research") or {}
            if isinstance(r, dict) and r.get("markets"):
                return r
    except Exception:
        pass
    return None


def push_latest(status: dict, verification: dict | None = None):
    """monitor/latest.json 게시. **research 를 빈 dict 로 덮어쓰지 않는다**(30차 P0-E).

    우선순위: 인자로 받은 문서 → 캐시된 문서(DASH_STATE_DIR/research) → 원격의 기존 research.
    셋 다 없으면 research={} 로 덮어쓰지 않고 게시를 보류한다(원격이 깨지지 않게).
    """
    doc = build_latest(status, verification)
    source = "argument" if (verification or {}).get("markets") else None
    if not (doc.get("research") or {}).get("markets"):
        cached, cname = _load_research_cache()
        if cached:
            doc["research"] = cached
            source = "cache:%s" % cname
        else:
            prev = _remote_research()
            if prev:
                doc["research"] = prev
                source = "remote_preserved"
    if not (doc.get("research") or {}).get("markets"):
        return dict(path="monitor/latest.json", pushed=False, reason="research_unavailable",
                    note="research 3시장 문서를 만들 수 없어 게시 보류(원격 값 보존)")
    doc["research_source"] = source
    path = "monitor/latest.json"
    try:
        _sha, cur = remote(path)
        if cur:
            try:
                if _stable(json.loads(cur.decode())) == _stable(doc):
                    stamp = (json.loads(cur.decode()) or {}).get("generated_at")
                    if stamp:
                        doc["generated_at"] = stamp
            except Exception:
                pass
    except Exception:
        pass
    body = json.dumps(doc, ensure_ascii=False, indent=1, sort_keys=False) + "\n"
    out = push(path, body.encode("utf-8"),
               f"monitor: latest {now_kst().strftime('%Y-%m-%d %H:%M')} KST")
    out["research_source"] = source
    out["research_markets"] = sorted((doc.get("research") or {}).get("markets") or {})
    return out


# ───────────────────────────────────────────────────── JSONL 원장
def local_path(name: str) -> Path:
    p = LOCAL / name
    p.parent.mkdir(parents=True, exist_ok=True)
    return p


def append_jsonl(name: str, row: dict, key: str = "id"):
    p = local_path(name)
    rid = row.get(key)
    existing = []
    if p.exists():
        for line in p.read_text(encoding="utf-8").splitlines():
            if line.strip():
                try:
                    existing.append(json.loads(line))
                except Exception:
                    pass
    if rid and any(r.get(key) == rid for r in existing):
        return dict(name=name, appended=False, reason="duplicate")
    if not rid:
        row[key] = hashlib.sha1(json.dumps(row, sort_keys=True, ensure_ascii=False)
                                .encode()).hexdigest()[:12]
    with open(p, "a", encoding="utf-8") as fh:
        fh.write(json.dumps(row, ensure_ascii=False, sort_keys=True) + "\n")
    return dict(name=name, appended=True, id=row[key])


def push_jsonl(name: str, message: str):
    p = local_path(name)
    if not p.exists():
        return dict(path=name, pushed=False, reason="missing_local")
    return push(name, p.read_bytes(), message)


def push_report(local: Path, repo_path: str, message: str):
    if not local.exists():
        return dict(path=repo_path, pushed=False, reason="missing_local")
    return push(repo_path, local.read_bytes(), message)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--push-latest", action="store_true")
    ap.add_argument("--push-all", action="store_true")
    a = ap.parse_args()
    out = []
    if a.push_latest or a.push_all:
        import export_dashboard_json as E
        out.append(push_latest(E.build_status()))
    if a.push_all:
        for name in ("monitor/events.jsonl", "monitor/telegram_reports.jsonl",
                     "coordination/pickle_to_gpt.jsonl", "coordination/gpt_to_pickle.jsonl",
                     "coordination/review_history.jsonl"):
            out.append(push_jsonl(name, f"ledger: {name.split('/')[-1]}"))
        out.append(push_report(R / "gpt_27th_p0_report_20261120.md",
                               "research/reports/gpt_27th_p0_report_20261120.md",
                               "research: 27th P0 report"))
        for nm in ("evaluation_summaries/p0_eval_summary_20261120.json",
                   "test_results/verify_results_20261120.json"):
            out.append(push_report(LOCAL / nm, f"research/{nm}", f"research: {nm.split('/')[-1]}"))
        out.append(push_report(LOCAL / "README.md", "monitor/evidence/README.md",
                               "monitor: evidence readme"))
    print(json.dumps(out, ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
