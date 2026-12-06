#!/usr/bin/env python3
"""ENGINE_V2 상세 운영 집계 — 04시 보고 7-2c 블록용(읽기 전용, AI/네트워크 0).

읽는 것만: 상시 러너 원장·runs·summary·windows 와 예약 meta.json.
세는 규칙: 창(decision_kst) 단위로 고유하게 센다. polling 으로 같은 창을 여러 번 읽어도 1개다.
  예정 = 예약 next_run_at(1개)   실행 = runs.jsonl 고유 회차
  동결 = FROZEN 고유 창        만기 = MATURITY 고유 창(중복 제외)
  중복 = 같은 창의 MATURITY 2회 이상   기권/차단 = BLOCKED_* 고유 창 + 차단 종목 분모
  실패 = 실행 실패 상태 고유 창        다음 예정 = meta next_run_at
"""
import json
import os
from datetime import datetime, timezone, timedelta
from pathlib import Path

KST = timezone(timedelta(hours=9))
AO = Path('<WORKSPACE>/scheduled-actions/🔁-engine_v2-상시-가동')


def _read_jsonl(p, tail=5000):
    if not p.exists():
        return []
    out = []
    with open(p, encoding='utf-8', errors='replace') as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                out.append(json.loads(line))
            except Exception:
                continue
    return out[-tail:]


def _read_json(p, default=None):
    try:
        return json.loads(p.read_text(encoding='utf-8'))
    except Exception:
        return default


def collect(hours=24):
    led = _read_jsonl(AO / 'state' / 'ledger.jsonl')
    runs = _read_jsonl(AO / 'state' / 'runs.jsonl')
    summ = _read_json(AO / 'state' / 'summary.json', {}) or {}
    meta = _read_json(AO / 'meta.json', {}) or {}
    now = datetime.now(KST)
    cut = (now - timedelta(hours=hours)).strftime('%Y-%m-%dT%H:%M')
    win = {}
    dup = []
    for r in led:
        d = r.get('decision_kst')
        if not d or d < cut:
            continue
        w = win.setdefault(d, {'freeze': None, 'maturity': 0, 'status': None, 'blocked': 0})
        if r.get('kind') == 'FREEZE_ATTEMPT':
            w['status'] = r.get('status')
            w['blocked'] = r.get('n_blocked') or w['blocked']
        elif r.get('kind') == 'MATURITY':
            w['maturity'] += 1
            if w['maturity'] == 2:
                dup.append(d)
    planned = len({x.get('candidate_D') or x.get('D') for x in runs if (x.get('candidate_D') or x.get('D'))})
    attempted = len(win)
    frozen = sum(1 for w in win.values() if w['status'] in ('FROZEN', 'VALID_ON_TIME', 'SEAL_LATE'))
    matured = sum(1 for w in win.values() if w['maturity'] >= 1)
    blocked = sum(1 for w in win.values() if str(w['status'] or '').startswith('BLOCKED_'))
    failed = sum(1 for w in win.values() if w['status'] in ('MISSED_EXECUTOR_TIMEOUT', 'EXEC_ERROR', 'RUNNER_ERROR'))
    abstain_n = sum(w['blocked'] for w in win.values())
    c = summ.get('counters') or {}
    def kst(s_):
        if not s_:
            return None
        try:
            t = datetime.fromisoformat(str(s_).replace('Z', '+00:00'))
            return t.astimezone(KST).strftime('%Y-%m-%d %H:%M')
        except Exception:
            return str(s_)
    return {
        'window_hours': hours,
        'planned_next': kst(meta.get('next_run_at')),
        'runs_total': c.get('runs') or len(runs),
        'attempted_windows': attempted,
        'frozen': frozen, 'matured': matured, 'duplicate': len(dup), 'duplicate_windows': dup,
        'blocked_windows': blocked, 'abstain_symbol_slots': abstain_n,
        'failed_windows': failed,
        'counters': c,
        'last_freeze': (summ.get('last_freeze') or {}).get('decision_kst'),
        'last_maturity': (summ.get('last_maturity') or {}).get('decision_kst'),
        'generated_at_kst': now.strftime('%Y-%m-%dT%H:%M:%S+09:00'),
    }


def block(ctx=None, hours=24):
    d = collect(hours)
    L = []
    L.append('## 7-2c. ENGINE_V2 상시 러너 운영 집계 (최근 %d시간)' % hours)
    L.append('')
    L.append('- **예정 %s · 실행 %s회 · 동결 %d · 만기 %d · 중복 %d · 기권/차단 %d창(%d종목분모) · 실패 %d**'
             % (d['planned_next'] or '미정', d['runs_total'], d['frozen'], d['matured'],
                d['duplicate'], d['blocked_windows'], d['abstain_symbol_slots'], d['failed_windows']))
    L.append('- 마지막 동결 %s · 마지막 만기 %s · 다음 예정 %s'
             % (d['last_freeze'] or '없음', d['last_maturity'] or '없음', d['planned_next'] or '미정'))
    if d['blocked_windows'] and d['frozen'] == 0:
        L.append('- **정체 판정**: 관측 창 %d개 중 동결 0 — 고정 시각 D의 60초 신선도 게이트를 통과한 종목이 없다. '
                 '수집 완료 직후(anchor) 판정 전환이 필요하다(별도 승인).' % d['attempted_windows'])
    if d['duplicate']:
        L.append('- **중복 채점** %d창: %s — 멱등 수리 후 신규 고유 만기로만 복구를 판정한다.'
                 % (d['duplicate'], ', '.join(d['duplicate_windows'][:3])))
    L.append('')
    return {'lines': L, 'data': d}


if __name__ == '__main__':
    print('\n'.join(block()['lines']))
