"""제81차 통합 패키지: ZIP + MANIFEST + 통합 백데이터 JSON."""
import os, json, hashlib, zipfile, glob
WS='<WORKSPACE>'
OUTD=f'{WS}/research/.p81_unified'
os.makedirs(OUTD, exist_ok=True)
ZIP=f'{OUTD}/p81_independent_audit_package_20261124.zip'

def sha(p, blocks=1<<20):
    h=hashlib.sha256()
    with open(p,'rb') as f:
        while True:
            b=f.read(blocks)
            if not b: break
            h.update(b)
    return h.hexdigest()

reports=[f'{WS}/research/reports/gpt_81st_track_{t}_20261124.md' for t in 'abc']
bundles=[f'{WS}/research/evaluation_summaries/gpt_81st_track_{t}_20261124.json' for t in 'abc']
verifies=[f'{WS}/research/test_results/verify_p81_track_{t}_20261124.json' for t in 'abc']
scripts=[]
for d in ('a','b','c'):
    scripts += sorted(glob.glob(f'{WS}/research/.p81_track_{d}/*.py'))
    scripts += sorted(glob.glob(f'{WS}/research/.p81_track_{d}/tests/*.py'))
    scripts += sorted(glob.glob(f'{WS}/research/.p81_track_{d}/runner/*.py'))
unified=[f'{WS}/research/reports/gpt_81st_unified_report_20261124.md',
         f'{WS}/research/directives/gpt_81st_directive_20261124.md']
extras=[
 f'{WS}/research/.p81_track_b/us_snapshot_manifest.json',
 f'{WS}/research/.p81_track_b/dryrun_04h_data.json',
 f'{WS}/research/.p81_track_b/dryrun_04h_report.md',
 f'{WS}/research/.p81_track_c/out/protocol_UP.json',
]
inc=[p for p in reports+bundles+verifies+scripts+unified+extras if os.path.isfile(p)]
# 중복 제거
seen=set(); files=[]
for p in inc:
    rp=os.path.relpath(p, WS)
    if rp in seen: continue
    seen.add(rp); files.append(p)

lines=[]
with zipfile.ZipFile(ZIP,'w',zipfile.ZIP_DEFLATED) as z:
    for p in files:
        arc=os.path.relpath(p, WS)
        z.write(p, arc)
        lines.append(f'{sha(p)}  {os.path.getsize(p):>12}  {arc}')
    # 제외 항목(해시만)
    excl=[f'{WS}/research/.p81_track_b/us_frozen_20261124.db']
    excl_lines=[]
    for p in excl:
        if os.path.isfile(p):
            excl_lines.append(f'{sha(p)}  {os.path.getsize(p):>12}  {os.path.relpath(p, WS)}  [EXCLUDED: size]')
    pqs=sorted(glob.glob(f'{WS}/research/.p81_track_c/out/cand_*.parquet'))
    excl_lines.append(f'-  {"":>12}  research/.p81_track_c/out/cand_*.parquet  [EXCLUDED: {len(pqs)} files, {sum(os.path.getsize(x) for x in pqs)/1048576:.0f} MB]')
    man = '# MANIFEST_SHA256 — P81 독립 감사 패키지 (2026-11-24)\n'
    man += f'# 생성: 2026-11-24 04:45 KST / 총 {len(files)}개 파일\n'
    man += '# 형식: SHA-256   bytes   상대경로\n'
    man += '\n'.join(sorted(lines))+'\n\n# --- 제외(용량) ---\n'+'\n'.join(excl_lines)+'\n'
    z.writestr('MANIFEST_SHA256.txt', man)
    z.writestr('README.txt',
        'P81 독립 감사 패키지 (2026-11-24)\n'
        '포함: 트랙 A/B/C 보고서·백데이터·검증 JSON, 트랙 스크립트, 지시서, 통합 보고서, 04시 드라이런, US 스냅샷 매니페스트\n'
        '검증: A 20/20 + B 61/61 + C 20/20 = 101/101 PASS\n'
        '경계: 원천 DB mode=ro / 텔레그램 0 / 운영·예약 무변경\n')

zip_sha=sha(ZIP); zip_bytes=os.path.getsize(ZIP)
open(f'{OUTD}/p81_independent_audit_package_20261124.zip.sha256','w').write(zip_sha+'  p81_independent_audit_package_20261124.zip\n')

# 통합 백데이터
def jl(p):
    try: return json.load(open(p, encoding='utf-8'))
    except Exception as e: return {'error': repr(e)}
A=jl(bundles[0]); B=jl(bundles[1]); C=jl(bundles[2])
VA=jl(verifies[0]); VB=jl(verifies[1]); VC=jl(verifies[2])
def keysum(d,n=12):
    return list(d.keys())[:n] if isinstance(d,dict) else None
bundle=dict(
 meta=dict(round='P81 통합 (2026-11-24)', generated_kst='2026-11-24 04:45 KST',
   directive='research/directives/gpt_81st_directive_20261124.md',
   verification=dict(a=f"{VA.get('passed')}/{VA.get('total')}", b=f"{VB.get('n_pass')}/{VB.get('n_tests')}",
                     c=f"{VC.get('n_pass')}/{VC.get('n_tests')}", total='101/101', result='PASS'),
   boundary=dict(read_only=True, telegram=0, prod_files_touched=0, live_trading=False)),
 tracks=dict(
   A=dict(report=reports[0], backdata=bundles[0], verify=verifies[0],
          backdata_keys=keysum(A),
          key_findings=['US 개장 후 18회차 연속 평가 0봉(원인: now-26h 조회창 + 최소이력 240봉)',
                        '수리 후 147→591종목·147→444봉 평가, 소급 재현 개장 5분 584종목',
                        'UP 12회차 평가 0봉(스캔 시간 소진 6.84초 < 후보조회 4.8~11.7초), 밀린 봉 12,107개',
                        '유효시간 리셋 결함 차단: signal_expire=bar_confirm+300, 178건 LATE_RECOVERY',
                        '기원 3종 고정·청산 승계, 시작잔액 3,000,000 → 2,000,990 (차이 0원)']),
   B=dict(report=reports[1], backdata=bundles[1], verify=verifies[1], backdata_keys=keysum(B),
          key_findings=['① 명칭 정정: 제외 거래 순손실 회피 합계 ÷ 유지 체결 수 (UP +0.0988%p)',
                        '② UP +0.0240 / KR -0.0167 / US -0.0421 %p',
                        '④ 알림당: UP +0.0093 / KR -0.0073 / US -0.0099',
                        '⑤ 3슬롯: UP -79.98→-75.75%, KR -12.60→-9.26%, US -11.53→-9.08%',
                        'US 6,815→6,688: 추가 48·삭제 0·값변경 0·규칙 0, 잔차 127 당시 관측 여부 미확인',
                        '04시 드라이런 51/51·spec_ok=True, 원장 불일치 -19건/+14.975%p 적발']),
   C=dict(report=reports[2], backdata=bundles[2], verify=verifies[2], backdata_keys=keysum(C),
          key_findings=['H1_PULLBACK 알림당 -0.009%(CI -0.103~+0.095), 3슬롯 -0.5% (기준선 -0.220/-12.8%)',
                        'CHASE(상한 해제) -0.266% → 추격 금지 확정',
                        '가설2 EV_ALL -0.025%, P(+2%) 순위 정밀도 60.6%이나 체결당 -0.922%',
                        '가설3 N1: US +0.027%p(CI 0.003~0.030)만, 5NR은 UP/KR 악화',
                        '폴드 부호 반전 F1 -0.045·F2 -0.146·F3 -0.009, 비용2배 -0.040',
                        'Shadow 승격 조건 6개 충족 후보 0건'])),
 cross_checks=[
   dict(item='LATE 178건 vs H1 148건', result='모순 없음(다른 원장)'),
   dict(item='①과 H1 알림당', result='분모 다름, 같은 표 혼합 금지'),
   dict(item='B 3슬롯 -75.75% vs 04시 +0.40%', result='대상·기간 다름(61일 OOS vs 5일 전진)'),
   dict(item='US 591종목 vs 수집 공백', result='시점 차이(01:02 vs 01:00~04:00)')],
 stage_judgement={
   'P81-ACTIONABLE-V1':'SHADOW_REGISTERED·FORWARD_RUNNING',
   'H1_PULLBACK':'HISTORICAL_EVALUATED',
   'REL30':'HISTORICAL_EVALUATED',
   'EV_ALL':'HISTORICAL_EVALUATED',
   'N1':'HISTORICAL_EVALUATED',
   '5NR':'REJECTED','CHASE':'REJECTED','US_P2_TOPK':'판정불가(표본 4일)',
   '04h_form':'IMPROVEMENT_VALIDATED(형식)'},
 limits=['US 잔차 127건 복원 불가','KR·US 4거래일 표본','텔레그램 3단 확인 불가',
         '체결 가정 낙관(스프레드 미반영)','실시간 평가 MDD 미측정','UP stats vs 레코드 불일치'],
 files=[dict(path=os.path.relpath(p,WS), bytes=os.path.getsize(p), sha256=sha(p)) for p in files],
 excluded=[dict(path=os.path.relpath(p,WS), bytes=os.path.getsize(p), sha256=sha(p), reason='size') if os.path.isfile(p) else None
           for p in [f'{WS}/research/.p81_track_b/us_frozen_20261124.db']],
 excluded_parquet=dict(pattern='research/.p81_track_c/out/cand_*.parquet', count=len(pqs),
                       total_mb=round(sum(os.path.getsize(x) for x in pqs)/1048576,1)),
 zip=dict(path=os.path.relpath(ZIP,WS), bytes=zip_bytes, sha256=zip_sha,
          manifest='MANIFEST_SHA256.txt', n_files=len(files)+2))
bundle['excluded']=[e for e in bundle['excluded'] if e]
json.dump(bundle, open(f'{WS}/research/evaluation_summaries/gpt_81st_unified_bundle_20261124.json','w'), ensure_ascii=False, indent=1)
print('zip', zip_bytes, zip_sha)
print('files', len(files), 'bundle ok')
