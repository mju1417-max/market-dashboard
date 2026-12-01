import json, time, urllib.request, ssl
UA="Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36"
def get(url, hdr=None, timeout=12):
    h={"User-Agent":UA,"Accept":"application/json, text/plain, */*"}
    if hdr: h.update(hdr)
    t=time.time()
    try:
        r=urllib.request.urlopen(urllib.request.Request(url,headers=h),timeout=timeout)
        b=r.read()
        return r.status, len(b), round(time.time()-t,3), b
    except Exception as e:
        return getattr(e,'code',None), 0, round(time.time()-t,3), str(e).encode()
tests=[
 ("yahoo-q1","https://query1.finance.yahoo.com/v8/finance/chart/AAPL?interval=1m&range=1d&includePrePost=true"),
 ("yahoo-q2","https://query2.finance.yahoo.com/v8/finance/chart/AAPL?interval=1m&range=1d&includePrePost=true"),
 ("yahoo-v7","https://query1.finance.yahoo.com/v7/finance/quote?symbols=AAPL"),
 ("erapi","https://open.er-api.com/v6/latest/USD"),
 ("frankfurter","https://api.frankfurter.app/latest?from=USD&to=KRW"),
 ("naver-trend","https://m.stock.naver.com/api/stock/005930/trend"),
 ("naver-orderbook","https://m.stock.naver.com/api/stock/005930/orderbook"),
 ("naver-frgn","https://m.stock.naver.com/api/stock/005930/finance/foreign-institution"),
 ("naver-prog","https://m.stock.naver.com/api/stock/005930/program"),
]
for name,u in tests:
    s,n,dt,b=get(u)
    print(f"{name:16s} {s} {dt}s {n}B :: {b[:160]!r}")
