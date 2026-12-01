import json, statistics, re
rows=json.load(open('.p90_audit/gh_ages.json'))
def st(s,key='calc'):
    a=[r[key] for r in s if r.get(key) is not None]
    a.sort()
    if not a: return None
    return dict(n=len(a),median=statistics.median(a),mean=round(statistics.mean(a),1),max=max(a),min=min(a),
                p90=round(float(a[int(0.9*(len(a)-1))]),0),
                gt900=sum(1 for x in a if x>900),pct900=round(100*sum(1 for x in a if x>900)/len(a),1),
                ge1200=sum(1 for x in a if x>=1200),pct1200=round(100*sum(1 for x in a if x>=1200)/len(a),1))
pre=[r for r in rows if '2026-11-26 19:00'<=r['at']<'2026-11-26 19:47']
post=[r for r in rows if r['at']>='2026-11-26 19:47']
post_ok=[r for r in post if not r.get('stale')]
hb=[]
for line in open('<WORKSPACE>/scheduled-actions/📊-업비트-전진검증-채점/state/check_heartbeat.log',encoding='utf-8',errors='ignore'):
    m=re.search(r'^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d).*cache=(\d+)s',line)
    if m: hb.append((m.group(1),int(m.group(2))))
hb=[h for h in hb if h[0]>='2026-11-26 19:46']
vals=[v for _,v in hb]
out={'pre_patch_publications':st(pre),'post_patch_publications':st(post),
     'post_patch_excl_stale_incident':st(post_ok),
     'heartbeat_cache_ages_post':{'n':len(vals),'median':statistics.median(vals) if vals else None,'max':max(vals) if vals else None,
        'gt900':sum(1 for x in vals if x>900),'gt1200':sum(1 for x in vals if x>1200),
        'values':sorted(vals)},
     'pre_patch_reference_from_88th':{'publications_1515_1920':50,'median_898':898,'pct1200':32.0,'pct1800':6.0,'max_2122':2122,
        'publications_today_176':176,'median_1170':1170,'over1200_count':77,'over1200_pct':round(77/176*100,1),'max_3653':3653},
     'config':{'old_ttl_sec':1800,'new_publish_ttl_sec':1200,'refresh_trigger_sec':900,'refresh_timeout_sec':18,
               'refresh_cost_measured_sec':[2.2,3.5],'refresh_cost_prior_sec':[4,14],'renewal_interval_sec':957}}
json.dump(out,open('.p90_audit/ttl.json','w'),ensure_ascii=False,indent=1)
print(json.dumps(out,ensure_ascii=False,indent=1))
