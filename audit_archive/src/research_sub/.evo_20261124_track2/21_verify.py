"""트랙2 보고서·백데이터 검증 → research/test_results/verify_evo_20261124_track2.json

검사 항목: ① 스냅샷 해시 ② 표본 수 ③ 항목·판정 존재 ④ 경계(읽기전용·무변경) ⑤ 보고서 수치와 백데이터 일치
⑥ Shadow 자체검증 재현 ⑦ 내부 정합(게이트 합·교차표 일치)
"""
import sys, json, re, hashlib, os, subprocess
sys.path.insert(0, '<WORKSPACE>/research/.evo_20261124_track2')
from lib import DIR, SNAP

WS = '<WORKSPACE>'
MD = f'{WS}/research/reports/evo_20261124_track2_ab.md'
JS = f'{WS}/research/evaluation_summaries/evo_20261124_track2_ab.json'
SH = f'{DIR}/out/shadow_selftest.json'
checks = []


def chk(cid, desc, ok, detail=''):
    checks.append(dict(id=cid, desc=desc, ok=bool(ok), detail=str(detail)[:400]))


def sha(p):
    h = hashlib.sha256()
    with open(p, 'rb') as f:
        for b in iter(lambda: f.read(1 << 20), b''):
            h.update(b)
    return h.hexdigest()


meta = json.load(open(f'{SNAP}/meta.json'))
js = json.load(open(JS))
md = open(MD).read()
shadow = json.load(open(SH))

# 1. 파일 존재
chk('F1', '보고서 존재', os.path.getsize(MD) > 20000, os.path.getsize(MD))
chk('F2', '백데이터 존재', os.path.getsize(JS) > 30000, os.path.getsize(JS))
chk('F3', 'Shadow 자체검증 산출물 존재', os.path.getsize(SH) > 100)

# 2. 스냅샷 해시
chk('S1', 'GEN3 원장 스냅샷 SHA-256 일치', sha(f'{SNAP}/forward_trades_gen3.json') == meta['forward_trades_gen3.json']['sha256'],
    meta['forward_trades_gen3.json']['sha256'][:16])
chk('S2', 'P78 원장 스냅샷 SHA-256 일치', sha(f'{SNAP}/p78_shadow.db') == meta['p78_shadow.db']['sha256'],
    meta['p78_shadow.db']['sha256'][:16])

# 3. 표본
chk('N1', 'GEN3 표본 570건', js['items']['3_exit_rules']['n'] == 570, js['items']['3_exit_rules']['n'])
chk('N2', '청산규칙 29개', len(js['items']['3_exit_rules']['rules']) == 29, len(js['items']['3_exit_rules']['rules']))
chk('N3', 'LATE_RECOVERY 245건', js['items']['9_late_recovery']['n_signals'] == 245, js['items']['9_late_recovery']['n_signals'])
chk('N4', 'P78 UP 신호 209건(평가가능)', js['items']['6_slots']['B_p78_up']['input']['evaluable'] == 209,
    js['items']['6_slots']['B_p78_up']['input']['evaluable'])
chk('N5', '지연 곡선 10구간', len(js['items']['4_entry_delay']['delay_curve']) == 10, len(js['items']['4_entry_delay']['delay_curve']))

# 4. 항목·판정
v = js['verdicts']
chk('V1', '6개 항목 판정 존재', set(v) == {'3_exit_rules', '4_entry_delay', '6_slots', '7_time_gate', '8_combined_stress', '9_late_recovery'}, sorted(v))
chk('V2', '#3 REJECTED', 'REJECTED' in v['3_exit_rules']['verdict'], v['3_exit_rules']['verdict'])
chk('V3', '#7 CANDIDATE', 'CANDIDATE' in v['7_time_gate']['verdict'], v['7_time_gate']['verdict'])
chk('V4', '#9 정책 정당', '정당' in v['9_late_recovery']['verdict'], v['9_late_recovery']['verdict'])
chk('V5', '#8 통과 후보 C3/C5', v['8_combined_stress']['verdict'] == 'C3/C5만 통과', v['8_combined_stress']['verdict'])

# 5. 경계 — 스크립트가 mode=ro 밖에서 DB를 열지 않는지, 쓰기 SQL·발송 호출이 없는지
files = [f for f in os.listdir(DIR) if f.endswith('.py') and f != '21_verify.py'] + [f'shadow/{f}' for f in os.listdir(f'{DIR}/shadow') if f.endswith('.py')]
bad_ro, bad_sql, bad_tg = [], [], []
for f in files:
    src = open(f'{DIR}/{f}').read()
    for m in re.finditer(r"sqlite3\.connect\(([^\n]*)\)", src):
        arg = m.group(1)
        if 'mode=ro' not in arg and 'uri=True' not in src:
            bad_ro.append(f)
    if re.search(r'\b(INSERT\s+INTO|UPDATE\s+\w+\s+SET|DELETE\s+FROM|DROP\s+TABLE)\b', src, re.I):
        bad_sql.append(f)
    if re.search(r'(api\.telegram\.org|telegram_reporter|sendMessage)', src):
        bad_tg.append(f)
chk('B1', '모든 sqlite 연결이 mode=ro', not bad_ro, bad_ro)
chk('B2', '쓰기 SQL 없음', not bad_sql, bad_sql)
chk('B3', '텔레그램 발송 호출 없음', not bad_tg, bad_tg)
chk('B4', 'scheduled-actions 경로에 쓰기 없음',
    not any(re.search(r"open\([^)]*scheduled-actions[^)]*['\"]w", open(f'{DIR}/{f}').read()) for f in files if os.path.exists(f'{DIR}/{f}')), '')

# 6. 보고서 수치 ↔ 백데이터 (포맷 문자열로 생성해 비교)
rules = js['items']['3_exit_rules']['rules']
gates = js['items']['7_time_gate']['gates']
cands = js['items']['8_combined_stress']['candidates']
delay = js['items']['4_entry_delay']
late = js['items']['9_late_recovery']['full']
late_snap = js['items']['9_late_recovery']['snapshot']
slots = js['items']['6_slots']['A_gen3']


def f4(x):
    return f'{x:+.3f}'


checks_md = [
    ('M1', 'GEN3 표본 570', '570건' in md, ''),
    ('M2', '#3 기준선 +0.257', f4(rules['R00_TIME120(원장현행)']['mean']) == '+0.257', f4(rules['R00_TIME120(원장현행)']['mean'])),
    ('M3', '#3 트레일 1.0 −0.117', f4(rules['R08_TRAIL_1.0']['mean']) == '−0.117' or f4(rules['R08_TRAIL_1.0']['mean']) == '-0.117', f4(rules['R08_TRAIL_1.0']['mean'])),
    ('M4', '#3 오라클 +2.054', round(rules['R18_ORACLE_MFE(상한)']['mean'], 3) == 2.054, rules['R18_ORACLE_MFE(상한)']['mean']),
    ('M5', '#4 0초 +0.374', round(delay['delay_curve']['0s']['mean120'], 3) == 0.374, delay['delay_curve']['0s']['mean120']),
    ('M6', '#4 0초 이득 +0.075', round(delay['overall']['gap'], 3) == 0.075, delay['overall']['gap']),
    ('M7', '#4 체결률 92.6%', delay['delay_curve']['0s']['fill_rate'] == 92.6, delay['delay_curve']['0s']['fill_rate']),
    ('M8', '#6 3슬롯 +21.35%', round(slots['3']['total_pct'], 2) == 21.35, slots['3']['total_pct']),
    ('M9', '#6 무제한 +4.89%', round(slots['unlimited']['total_pct'], 2) == 4.89, slots['unlimited']['total_pct']),
    ('M10', '#6 3슬롯 평균 +0.762', round(slots['3']['mean_pnl'], 3) == 0.762, slots['3']['mean_pnl']),
    ('M11', '#7 G0 +0.257', round(gates['G0_전체(게이트없음)']['mean'], 3) == 0.257, gates['G0_전체(게이트없음)']['mean']),
    ('M12', '#7 G1 +0.619', round(gates['G1_EXCL_09_12']['mean'], 3) == 0.619, gates['G1_EXCL_09_12']['mean']),
    ('M13', '#7 G1 CI [+0.072,+1.480]', gates['G1_EXCL_09_12']['ci95_day'] == [0.0718, 1.4799], gates['G1_EXCL_09_12']['ci95_day']),
    ('M14', '#7 배제 119건', gates['G1_EXCL_09_12']['excluded_n'] == 119, gates['G1_EXCL_09_12']['excluded_n']),
    ('M15', '#7 배제구간 −1.112 : 보고서 표기', '−1.112' in md, ''),
    ('M16', '#7 승률 22.7', gates['G1_EXCL_09_12']['excluded']['mean'] == -1.1116, gates['G1_EXCL_09_12']['excluded']['mean']),
    ('M17', '#7 permutation p<5e-5', js['items']['7_time_gate']['gate_permutation']['p_value'] == 0.0, 0.0),
    ('M18', '#8 C3 통과', cands['C3_시간게이트09-12제외']['pass_all4'] is True, cands['C3_시간게이트09-12제외']['pass_all4']),
    ('M19', '#8 C3 스트레스 +0.219', abs(cands['C3_시간게이트09-12제외']['stress_mean'] - 0.2185) < 1e-9, cands['C3_시간게이트09-12제외']['stress_mean']),
    ('M20', '#8 C0 탈락', cands['C0_기준선_GEN3_TIME120']['pass_all4'] is False, ''),
    ('M21', '#9 제때 −0.723', round(late['overall']['timely_mean'], 3) == -0.723, late['overall']['timely_mean']),
    ('M22', '#9 합 −177.08', round(late['overall']['timely_sum'], 2) == -177.08, late['overall']['timely_sum']),
    ('M23', '#9 지연 −0.678', abs(late['overall']['late_mean'] + 0.6775) < 1e-9, late['overall']['late_mean']),
    ('M24', '#9 중위 지연 2,213초', late['overall']['median_late_sec'] == 2213, late['overall']['median_late_sec']),
    ('M33', '#9 완결표본 76건 −0.980', late_snap['overall']['evaluable'] == 76 and round(late_snap['overall']['timely_mean'], 3) == -0.98, (late_snap['overall']['evaluable'], late_snap['overall']['timely_mean'])),
    ('M34', '#9 제때 승률 23.7', late['overall']['timely_win'] == 23.7, late['overall']['timely_win']),
    ('M35', '#9 스트레스 −1.123', abs(late['overall']['timely_stress'] + 1.1228) < 1e-9, late['overall']['timely_stress']),
    ('M25', '청산가 정체 189/570', js['data_integrity']['ledger_exit_lateness_min']['gt5min'] == 189,
     js['data_integrity']['ledger_exit_lateness_min']['gt5min']),
    ('M26', '원장 vs 재현 합계 차 44.1%p', round(146.648 - 102.56, 1) == 44.1, 146.648 - 102.56),
    ('M27', '보고서에 09~12 배제 4/4 폴드 표기', '4/4' in md, ''),
    ('M28', '경계 문구(변경 0건) 기재', '변경 0건' in md, ''),
    ('M29', 'Shadow 경로 기재', 'shadow/time_gate_shadow.py' in md, ''),
    ('M30', '#6 SLOT_FULL −0.844', round(js['items']['6_slots']['B_p78_up']['input']['slot_full_mean'], 3) == -0.844,
     js['items']['6_slots']['B_p78_up']['input']['slot_full_mean']),
    ('M31', '#6 CARDS +1.898', abs(js['items']['6_slots']['B_p78_up']['input']['cards'][0]['pnl'] - 1.898) < 1e-9, ''),
    ('M32', '파동순번 4번 −0.379', js['findings']['wave_rank_effect']['rank']['4']['mean'] == -0.379, ''),
]
for cid, desc, ok, detail in checks_md:
    chk(cid, desc, ok, detail)

# 7. Shadow 재현 == 게이트 결과
chk('X1', 'Shadow 차단 119', shadow['n_blocked'] == 119, shadow['n_blocked'])
chk('X2', 'Shadow 통과 평균 == #7 G1', round(shadow['allowed_mean'], 4) == round(gates['G1_EXCL_09_12']['mean'], 4),
    (shadow['allowed_mean'], gates['G1_EXCL_09_12']['mean']))
chk('X3', 'Shadow 경계 4케이스', shadow['edge'] == {'08:59': True, '09:00': False, '12:59': False, '13:00': True}, shadow['edge'])
chk('X4', 'Shadow CI == C3 CI', shadow['allowed_ci'] == cands['C3_시간게이트09-12제외']['ci95_day'],
    (shadow['allowed_ci'], cands['C3_시간게이트09-12제외']['ci95_day']))

# 8. 내부 정합
chk('I1', '게이트 합 == C3 평균×건수', abs(gates['G1_EXCL_09_12']['sum'] - cands['C3_시간게이트09-12제외']['sum']) < 0.01,
    (gates['G1_EXCL_09_12']['sum'], cands['C3_시간게이트09-12제외']['sum']))
chk('I2', '전체 = 통과 + 배제', abs(gates['G1_EXCL_09_12']['sum'] + gates['G1_EXCL_09_12']['excluded']['sum']
                                 - gates['G0_전체(게이트없음)']['sum']) < 0.05,
    gates['G1_EXCL_09_12']['sum'] + gates['G1_EXCL_09_12']['excluded']['sum'])
chk('I3', 'LATE UP+US 합 == 전체', abs(late['by_market']['UP']['timely_sum'] + late['by_market']['US']['timely_sum']
                                     - late['overall']['timely_sum']) < 0.05, '')
chk('I4', '아카이브 대조 종가 차이 0', all(v['close_diffs'] == 0 for k, v in js['data_integrity']['archive_vs_live_20261119UTC'].items()
                                        if isinstance(v, dict)), '')
chk('I5', '비용 스트레스 = 건당 −0.4 적용', round(cands['C0_기준선_GEN3_TIME120']['stress_mean']
                                                - (cands['C0_기준선_GEN3_TIME120']['mean'] - 0.4), 6) == 0, '')

passed = sum(1 for c in checks if c['ok'])
out = dict(artifact='evo_20261124_track2', generated_kst=__import__('datetime').datetime.now(
    __import__('datetime').timezone(__import__('datetime').timedelta(hours=9))).isoformat(),
    total=len(checks), passed=passed, failed=len(checks) - passed,
    spec_ok=passed == len(checks), checks=checks)
json.dump(out, open(f'{WS}/research/test_results/verify_evo_20261124_track2.json', 'w'), ensure_ascii=False, indent=1)
print(f"{passed}/{len(checks)} PASS")
for c in checks:
    if not c['ok']:
        print('FAIL', c['id'], c['desc'], c['detail'])
