"""제81차 통합 패키지 독립 검증."""
import os, json, hashlib, zipfile
WS='<WORKSPACE>'
ZIP=f'{WS}/research/.p81_unified/p81_independent_audit_package_20261124.zip'
BD=f'{WS}/research/evaluation_summaries/gpt_81st_unified_bundle_20261124.json'
MD=f'{WS}/research/reports/gpt_81st_unified_report_20261124.md'
def sha(p):
    h=hashlib.sha256()
    with open(p,'rb') as f:
        for b in iter(lambda: f.read(1<<20), b''): h.update(b)
    return h.hexdigest()
T=[]
def chk(n,c,d=''): T.append(dict(test=n,pass_=bool(c),detail=str(d)))
bd=json.load(open(BD)); md=open(MD,encoding='utf-8').read()
with zipfile.ZipFile(ZIP) as z:
    names=z.namelist()
    chk('zip_integrity', z.testzip() is None)
    chk('zip_has_manifest', 'MANIFEST_SHA256.txt' in names)
    chk('zip_has_readme', 'README.txt' in names)
    for t in 'abc':
        chk(f'zip_report_{t}', any(n.endswith(f'gpt_81st_track_{t}_20261124.md') for n in names))
        chk(f'zip_bundle_{t}', any(n.endswith(f'gpt_81st_track_{t}_20261124.json') for n in names))
        chk(f'zip_verify_{t}', any(n.endswith(f'verify_p81_track_{t}_20261124.json') for n in names))
    chk('zip_unified_report', any(n.endswith('gpt_81st_unified_report_20261124.md') for n in names))
    chk('zip_directive', any(n.endswith('gpt_81st_directive_20261124.md') for n in names))
    scripts=[n for n in names if n.endswith('.py')]
    chk('zip_scripts>=20', len(scripts)>=20, len(scripts))
    man=z.read('MANIFEST_SHA256.txt').decode()
    # 매니페스트 해시 vs 실제
    lines=[l for l in man.splitlines() if l and not l.startswith('#') and not l.startswith('-')]
    ok=0; bad=[]
    for l in lines:
        parts=l.split()
        if len(parts)!=3: continue
        h,b,nm=parts
        if nm not in names: bad.append(nm); continue
        if hashlib.sha256(z.read(nm)).hexdigest()==h: ok+=1
        else: bad.append(nm)
    chk('manifest_hashes_match', not bad and ok>=40, f'ok={ok} bad={bad[:3]}')
chk('bundle_zip_sha_matches', bd['zip']['sha256']==sha(ZIP), bd['zip']['sha256'][:16])
chk('bundle_files_hashes', all(sha(os.path.join(WS,f['path']))==f['sha256'] for f in bd['files']), f"{len(bd['files'])} files")
chk('bundle_verify_101', bd['meta']['verification']['total']=='101/101')
chk('bundle_boundary', bd['meta']['boundary']['read_only'] and bd['meta']['boundary']['telegram']==0)
chk('bundle_tracks', all(k in bd['tracks'] for k in 'ABC'))
chk('bundle_cross_checks', len(bd['cross_checks'])>=4)
chk('bundle_stage', 'REJECTED' in bd['stage_judgement'].values())
chk('md_has_101', '101/101' in md)
chk('md_has_D_section', '제출물 D' in md)
chk('md_has_limits', '남은 한계' in md)
chk('md_size', os.path.getsize(MD)>15000, os.path.getsize(MD))
chk('zip_size', os.path.getsize(ZIP)>200000, os.path.getsize(ZIP))
n=len(T); p=sum(t['pass_'] for t in T)
json.dump(dict(generated_kst='2026-11-24 04:47 KST', task='P81 통합 패키지 독립 검증',
   target=[ZIP,BD,MD], n_tests=n, n_pass=p, n_fail=n-p, result='PASS' if p==n else 'FAIL', tests=T),
   open(f'{WS}/research/test_results/verify_p81_unified_20261124.json','w'), ensure_ascii=False, indent=1)
print(f'{p}/{n}', 'PASS' if p==n else 'FAIL')
for t in T:
    if not t['pass_']: print('FAIL:',t['test'],t['detail'])
