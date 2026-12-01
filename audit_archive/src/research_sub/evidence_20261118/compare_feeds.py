import json,urllib.request,re,datetime,statistics as st,random
def get(u):
    r=urllib.request.Request(u,headers={'User-Agent':'Mozilla/5.0'})
    with urllib.request.urlopen(r,timeout=25) as f: return f.read()
KST=datetime.timezone(datetime.timedelta(hours=9))
def yahoo(sym):
    d=json.loads(get(f'https://query1.finance.yahoo.com/v8/finance/chart/{sym}?range=3mo&interval=1d'))
    r=d['chart']['result'][0]
    return {datetime.datetime.fromtimestamp(t,KST).strftime('%Y-%m-%d'):(v,o,h,l,vol) for t,v,o,h,l,vol in zip(r['timestamp'],r['indicators']['quote'][0]['close'],r['indicators']['quote'][0]['open'],r['indicators']['quote'][0]['high'],r['indicators']['quote'][0]['low'],r['indicators']['quote'][0]['volume'])}
def fchart(code,n=12):
    b=get(f'https://fchart.stock.naver.com/sise.nhn?symbol={code}&timeframe=day&count={n}&requestType=0').decode('euc-kr','replace')
    out={}
    for it in re.findall(r'data="([^"]+)"',b):
        p=it.split('|')
        if len(p)>=6: out[f'{p[0][:4]}-{p[0][4:6]}-{p[0][6:]}']={'open':float(p[1]),'high':float(p[2]),'low':float(p[3]),'close':float(p[4]),'vol':float(p[5])}
    return out
# sample: today's top turnover + movers (production universe)
import json as J
uni=[]
for mkt,pages in (('KOSPI',range(1,4)),('KOSDAQ',range(1,4))):
    for p in pages:
        d=json.loads(get(f'https://m.stock.naver.com/api/stocks/marketValue/{mkt}?page={p}&pageSize=100'))
        for s in d.get('stocks',[]):
            c=s.get('itemCode')
            if c and c.isdigit(): uni.append((c,mkt))
random.seed(7); sample=random.sample(uni,40)
rows=[]; flips=[]; adj_diff=[]
for code,mkt in sample:
    ys=code+('.KS' if mkt=='KOSPI' else '.KQ')
    try: y=yahoo(ys)
    except Exception: continue
    try: f=fchart(code)
    except Exception: continue
    for d in sorted(set(y)&set(f))[-10:]:
        yc=y[d][0]; fc=f[d]['close']
        if yc is None or not fc: continue
        dp=(yc/fc-1)*100
        rows.append((code,d,yc,fc,dp))
print('pairs',len(rows))
ad=[abs(r[4]) for r in rows]
print('mean|diff|%% %.3f median %.3f p90 %.3f max %.3f'%(st.mean(ad),st.median(ad),sorted(ad)[int(len(ad)*.9)],max(ad)))
print('share |diff|>0.5%%: %.1f%%   >1%%: %.1f%%'%(100*sum(1 for a in ad if a>0.5)/len(ad),100*sum(1 for a in ad if a>1)/len(ad)))
json.dump({'pairs':[{'code':r[0],'date':r[1],'yahoo':r[2],'naver_fchart':r[3],'diff_pct':round(r[4],3)} for r in rows]},open('feed_compare.json','w'),ensure_ascii=False,indent=1)
