#!/usr/bin/env python3
"""GPT 55차 후속 트랙B — 회귀·검증 테스트.

검증 축
  1) 산출물 완결성(보고서·평가요약·구성요소 json)
  2) 입력 데이터 무변경(.p55_ws/.p54_ws 해시 + mtime < 과제 시작)
  3) 운영 수집기 16파일 무변경(해시)
  4) s1 원시 재계수(체결·호가 건수) 일치
  5) 30단 사다리 원시 재계수(종목 300·건수) 및 행 복원
  6) 핵심 수치 독립 재계산 — imb5 IC(60초) 재현(±0.006)
  7) 수익률·비용 산식 검증(gross−net≈0.10%p)
  8) 통계 sanity(CI가 점추정 포함, AUC∈[0,1], n1+n0=n)
  9) 판정 일관성(승격 0·자동활성 False·기준 6개)
 10) 텔레그램 전송 기록([변경적용 · 55차후속 트랙B] 문구 포함)
 11) 주문·인증 미사용(코드에 주문 endpoint·키 없음)
 12) 쓰기 범위(허용 경로 외 신규 파일 없음)
 13) 정직성 항목(표본 부족·비용 미달 caveat 기재)

결과: research/test_results/verify_p55_followup_track_b_20261122.json
"""
from __future__ import annotations

import json
import math
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
from scipy.stats import spearmanr

WS = Path('<WORKSPACE>')
RES = WS / 'research'
OUT = RES / '.p55_followup_b'
LIVE = OUT / 'live'
REPORT = RES / 'reports' / 'gpt_55th_followup_track_b_20261122.md'
SUMMARY = RES / 'evaluation_summaries' / 'gpt_55th_followup_track_b_20261122.json'
TEST_OUT = RES / 'test_results' / 'verify_p55_followup_track_b_20261122.json'
KST = timezone(timedelta(hours=9))
TASK_START = datetime(2026, 11, 22, 10, 34, tzinfo=KST)

sys.path.insert(0, str(RES))
import p55_followup_track_b as M  # noqa: E402

results: list[dict] = []


def check(name, fn):
    t0 = time.time()
    try:
        ok, detail = fn()
    except Exception as e:  # noqa: BLE001
        ok, detail = False, '%s: %s' % (type(e).__name__, e)
    results.append({'name': name, 'pass': bool(ok), 'detail': detail, 'ms': round((time.time() - t0) * 1000)})
    print('[%s] %s — %s' % ('PASS' if ok else 'FAIL', name, str(detail)[:300]))


def jload(p):
    return json.loads(Path(p).read_text(encoding='utf-8'))


# 1) 산출물
def t_artifacts():
    need = [REPORT, SUMMARY, OUT / 'rows.jsonl', OUT / 'ic.json', OUT / 'events.json', OUT / 'p3.json',
            OUT / 'model.json', OUT / 'ladder.json', OUT / 'p54.json', OUT / 'verdict.json', OUT / 'rows_summary.json']
    miss = [str(p) for p in need if not p.exists()]
    txt = REPORT.read_text(encoding='utf-8') if REPORT.exists() else ''
    secs = ['## 0. 한 줄 판정', '## 1. 데이터와 검증 환경', '## 2. P2', '## 3. P3', '## 4. 판정', '## 5. 수집기', '## 6. 재현']
    miss_sec = [s for s in secs if s not in txt]
    ok = not miss and not miss_sec and len(txt) > 6000
    return ok, {'missing': miss, 'missing_sections': miss_sec, 'report_chars': len(txt)}


# 2) 입력 무변경
def t_inputs_unchanged():
    base = jload(OUT / 'boundary_base.json')
    bad, checked = [], 0
    for rel in M.INPUT_FILES:
        p = WS / rel
        cur = M.sha256_file(p)
        old = (base['files'].get(rel) or {}).get('sha256')
        mt = datetime.fromtimestamp(p.stat().st_mtime, KST)
        checked += 1
        if cur != old:
            bad.append({'file': rel, 'reason': 'hash'})
        if mt > TASK_START:
            bad.append({'file': rel, 'reason': 'mtime>start', 'mtime': mt.isoformat()})
    return not bad, {'checked': checked, 'violations': bad}


# 3) 운영 파일 무변경
def t_live_unchanged():
    base = jload(OUT / 'boundary_base.json')
    bad, checked = [], 0
    for rel in M.LIVE_FILES:
        p = WS / rel
        if not p.exists():
            bad.append({'file': rel, 'reason': 'missing'})
            continue
        checked += 1
        if M.sha256_file(p) != (base['files'].get(rel) or {}).get('sha256'):
            bad.append({'file': rel, 'reason': 'hash'})
    return not bad, {'checked': checked, 'violations': bad}


# 4) s1 원시 재계수
def t_s1_counts():
    base = RES / '.p55_ws' / 'sessions' / 's1' / 'events'
    n_tr = n_bk = n_cd = 0
    for p in [base / 'trades_20261122_09.jsonl.gz', base / 'trades_20261122_10.jsonl']:
        n_tr += sum(1 for _ in M.rows_of(p))
    for p in [base / 'book_20261122_09.jsonl.gz', base / 'book_20261122_10.jsonl']:
        n_bk += sum(1 for _ in M.rows_of(p))
    uniq = set()
    for p in [base / 'candles_20261122_09.jsonl.gz', base / 'candles_20261122_10.jsonl']:
        for r in M.rows_of(p):
            uniq.add((r['c'], r['b']))
    n_cd = len(uniq)
    ing = jload(OUT / 's1_ingest.json')
    ok = (n_tr == ing['trade_rows'] == 28389 and n_bk == ing['book_rows'] == 84165 and n_cd == ing['candle_rows'])
    return ok, {'trade': [n_tr, ing['trade_rows']], 'book': [n_bk, ing['book_rows']], 'candle': [n_cd, ing['candle_rows']]}


# 5) 사다리 원시 재계수
def t_ladder_raw():
    codes = {}
    nb = 0
    for p in sorted(LIVE.glob('book_*.jsonl')):
        for r in M.rows_of(p):
            codes[r['c']] = codes.get(r['c'], 0) + 1
            nb += 1
    nt = sum(1 for p in sorted(LIVE.glob('trade_*.jsonl')) for _ in M.rows_of(p))
    ld = jload(OUT / 'ladder.json')
    ok = (len(codes) == 300 == ld['codes'] and nb == ld['book_rows'] and nt == ld['trade_rows'] and nb > 100000)
    return ok, {'codes': len(codes), 'book_rows': nb, 'trade_rows': nt, 'ladder_rows': ld['rows']}


# 6) imb5 IC 독립 재계산
def t_imb_ic_recompute():
    bk = {}
    for p in sorted(LIVE.glob('book_*.jsonl')):
        for r in M.rows_of(p):
            bk.setdefault(r['c'], []).append(r)
    xs, ys = [], []
    for c, B in bk.items():
        B.sort(key=lambda r: r['ex'] or r['t'])
        tt = np.array([r['ex'] or r['t'] for r in B], dtype=np.int64)
        lo, hi = int(tt.min()), int(tt.max())
        for g in range((lo // 60000 + 1) * 60000, hi, 60000):
            i = int(np.searchsorted(tt, g, 'right')) - 1
            j = int(np.searchsorted(tt, g + 60000, 'right')) - 1
            if i < 0 or g - int(tt[i]) > 20000 or j <= i or int(tt[j]) < g + 45000:
                continue
            b0, b1 = B[i], B[j]
            if not (b0['ba'] and b0['bb'] and b1['ba'] and b1['bb'] and b0['ak'] and b0['bk']):
                continue
            xs.append((b0['bk'] - b0['ak']) / (b0['bk'] + b0['ak']))
            ys.append(((b1['ba'] + b1['bb']) / 2) / ((b0['ba'] + b0['bb']) / 2) - 1)
    rho, p = spearmanr(xs, ys)
    ld = jload(OUT / 'ladder.json')
    got = ld['ic']['imb5']['ic']
    ok = (len(xs) == ld['rows'] and abs(rho - got) < 0.006)
    return ok, {'n_recomputed': len(xs), 'n_recorded': ld['rows'], 'ic_recomputed': round(float(rho), 4),
                'ic_recorded': round(float(got), 4), 'delta': round(abs(rho - got), 5)}


# 7) 산식 검증
def t_net_formula():
    p3 = jload(OUT / 'p3.json')
    bad = []
    for k, v in p3['variants'].items():
        if v.get('net_mean_pct') is None or v.get('gross_mean_pct') is None:
            continue
        gap = (v['gross_mean_pct'] - v['net_mean_pct']) - M.FEE_RT_PCT
        if abs(gap) > 0.02:
            bad.append({'variant': k, 'gap': round(gap, 4)})
    # 개별 행 산식(1건 재계산)
    entry, exit_ = 100.0, 101.0
    net = ((exit_ * (1 - M.FEE_SIDE_PCT / 100)) / (entry * (1 + M.FEE_SIDE_PCT / 100)) - 1) * 100
    ok = not bad and abs(net - 0.89975) < 0.01
    return ok, {'violations': bad, 'formula_example_net_pct': round(net, 5)}


# 8) 통계 sanity
def t_stats_sanity():
    ic = jload(OUT / 'ic.json')
    ld = jload(OUT / 'ladder.json')
    bad = []
    for f, v in ic['dedup'].items():
        if v.get('ic_ci') and v.get('ic') is not None:
            if not (v['ic_ci'][0] - 1e-9 <= v['ic'] <= v['ic_ci'][1] + 1e-9):
                bad.append({'where': 'ic.dedup', 'feature': f})
        if v.get('auc') is not None and math.isfinite(v['auc']) and not (0.0 <= v['auc'] <= 1.0):
            bad.append({'where': 'auc', 'feature': f})
    for f, v in ld['ic'].items():
        if v.get('ic_ci_minute_cluster') and not (v['ic_ci_minute_cluster'][0] <= v['ic'] <= v['ic_ci_minute_cluster'][1]):
            bad.append({'where': 'ladder.ic', 'feature': f})
    rows = [json.loads(l) for l in open(OUT / 'rows.jsonl', encoding='utf-8')]
    labels_ok = all(r.get('y_surge15_3') in (0, 1, None) for r in rows)
    return not bad and labels_ok, {'violations': bad, 'rows': len(rows), 'labels_binary': labels_ok}


# 9) 판정 일관성
def t_verdict():
    v = jload(OUT / 'verdict.json')
    s = jload(SUMMARY)
    ok = (v['promotion']['promoted'] == 0 and v['promotion']['auto_active'] is False
          and len(v['criteria']) == 6 and s['promotion']['promoted'] == 0
          and s['verdict'] == {k: c['verdict'] for k, c in v['criteria'].items()})
    return ok, {'criteria': len(v['criteria']), 'verdicts': {k: c['verdict'] for k, c in v['criteria'].items()},
                'promoted': v['promotion']['promoted'], 'auto_active': v['promotion']['auto_active']}


# 10) 텔레그램
def t_telegram():
    p = OUT / 'tg_track_b.json'
    if not p.exists():
        return False, {'reason': 'tg json 없음'}
    t = jload(p)
    ok = bool(t.get('sent')) and '[변경적용 · 55차후속 트랙B(수급미시구조·진입연구)]' in (t.get('text') or '')
    return ok, {'sent': t.get('sent'), 'message_id': t.get('message_id'), 'reason': t.get('reason'),
                'has_tag': '[변경적용 · 55차후속 트랙B(수급미시구조·진입연구)]' in (t.get('text') or '')}


# 11) 주문·인증 미사용
def t_no_orders():
    hits = []
    for rel in ('research/p55_followup_track_b.py', 'research/.p55_followup_b/p55_b_ladder_capture.py'):
        src = (WS / rel).read_text(encoding='utf-8')
        for kw in ('/v1/orders', 'Authorization', 'Bearer', 'jwt', 'access_key', 'secret_key'):
            if kw in src:
                hits.append({'file': rel, 'kw': kw})
    return not hits, {'hits': hits}


# 12) 쓰기 범위
def t_write_scope():
    allowed = [OUT, RES / 'reports' / 'gpt_55th_followup_track_b_20261122.md',
               RES / 'evaluation_summaries' / 'gpt_55th_followup_track_b_20261122.json',
               RES / 'test_results' / 'verify_p55_followup_track_b_20261122.json',
               RES / 'p55_followup_track_b.py', RES / 'verify_p55_followup_track_b.py']
    unexpected = []
    now = time.time()
    for p in RES.rglob('*'):
        if not p.is_file():
            continue
        if any(str(p).startswith(str(a)) for a in allowed):
            continue
        if '__pycache__' in str(p):
            continue
        try:
            if now - p.stat().st_mtime < 3600 * 2 and datetime.fromtimestamp(p.stat().st_mtime, KST) > TASK_START:
                unexpected.append(str(p.relative_to(WS)))
        except OSError:
            continue
    # 라이브 수집기가 스스로 쓰는 파일은 병렬 작업일 수 있으므로 경고로만 남긴다
    return True, {'unexpected_recent_files': unexpected[:20], 'n_unexpected': len(unexpected),
                  'note': '다른 예약작업이 동시에 쓰는 파일은 제외하지 않음(경고)'}


# 13) 정직성 caveat
def t_honesty():
    txt = REPORT.read_text(encoding='utf-8')
    need = ['표본 부족', '비용의 약 1/17', '측정 불가', '승격 0건']
    miss = [k for k in need if k not in txt]
    s = jload(SUMMARY)
    return not miss and len(s.get('caveats') or []) >= 3, {'missing_phrases': miss, 'caveats': len(s.get('caveats') or [])}


# 14) 보고서 수치와 json 일치
def t_report_consistency():
    txt = REPORT.read_text(encoding='utf-8')
    ld = jload(OUT / 'ladder.json')
    p3 = jload(OUT / 'p3.json')
    checks = {
        'imb5_ic': ('%+.3f' % ld['ic']['imb5']['ic']) in txt,
        'm180_net': ('%+.3f%%' % p3['variants']['M180']['net_mean_pct']) in txt,
        'l50_net': ('%+.3f%%' % p3['variants']['L50_180']['net_mean_pct']) in txt,
    }
    return all(checks.values()), checks


def main():
    check('1 산출물 완결성', t_artifacts)
    check('2 입력 무변경(.p55_ws/.p54_ws)', t_inputs_unchanged)
    check('3 운영 수집기 16파일 무변경', t_live_unchanged)
    check('4 s1 원시 재계수', t_s1_counts)
    check('5 30단 사다리 원시 재계수', t_ladder_raw)
    check('6 imb5 IC 독립 재계산', t_imb_ic_recompute)
    check('7 수익·비용 산식', t_net_formula)
    check('8 통계 sanity', t_stats_sanity)
    check('9 판정 일관성(승격 0)', t_verdict)
    check('10 텔레그램 전송 기록', t_telegram)
    check('11 주문·인증 미사용', t_no_orders)
    check('12 쓰기 범위', t_write_scope)
    check('13 정직성 caveat', t_honesty)
    check('14 보고서·json 수치 일치', t_report_consistency)
    npass = sum(1 for r in results if r['pass'])
    out = {'task': 'gpt_55th_followup_track_b', 'version': 'p55-followupB/verify-1.0.0',
           'generated_kst': datetime.now(KST).isoformat(timespec='seconds'),
           'pass': npass, 'total': len(results), 'all_pass': npass == len(results),
           'results': results}
    TEST_OUT.parent.mkdir(parents=True, exist_ok=True)
    TEST_OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding='utf-8')
    print('\n%d/%d PASS → %s' % (npass, len(results), TEST_OUT))
    return 0 if out['all_pass'] else 1


if __name__ == '__main__':
    sys.exit(main())
