import json,urllib.request,time,numpy as np
from pathlib import Path
from datetime import datetime,timedelta,timezone
UA="p103"; BN="https://data-api.binance.vision"
def gj(u,n=3):
    for i in range(n):
        try: return json.loads(urllib.request.urlopen(urllib.request.Request(u,headers={"User-Agent":UA}),timeout=15).read())
        except Exception:
            if i==n-1: raise
            time.sleep(0.5)
uni=json.loads(Path("data/universe.json").read_text())["universe"][:30]
now=datetime.now(timezone.utc).replace(second=0,microsecond=0); end=int(now.timestamp()*1000); start=end-3*86400*1000
out={}
for u in uni:
    m=u["market"]; rows=[]; cur=start
    try:
        while cur<end:
            d=gj(f"{BN}/api/v3/klines?symbol={u['bn']}&interval=1m&startTime={cur}&endTime={end}&limit=1000")
            if not d: break
            rows+=[[k[0]//1000,float(k[4]),float(k[5]),float(k[9])] for k in d]
            cur=d[-1][0]+60000
            if len(d)<1000: break
        D=json.loads((Path("data/sym")/f"{m}.json").read_text())["up"]
        upc={int(r[0]):r[4] for r in D}
        ts=[r[0] for r in rows if r[0] in upc]
        bc=np.array([r[1] for r in rows if r[0] in upc]); vol=np.array([r[2] for r in rows if r[0] in upc]); tb=np.array([r[3] for r in rows if r[0] in upc])
        uc=np.array([upc[t] for t in ts])
        tbr=np.where(vol>0, tb/vol, np.nan)
        out[m]={"tbr":tbr.tolist(),"bc":bc.tolist(),"uc":uc.tolist(),"ts":ts}
    except Exception as e:
        print("err",m,repr(e)[:80])
Path("data/taker.json").write_text(json.dumps(out))
print("done",len(out))
