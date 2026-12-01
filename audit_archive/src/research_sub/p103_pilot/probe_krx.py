import json, urllib.request, urllib.parse, time
UA="Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/124.0 Safari/537.36"
def post(url, data):
    h={"User-Agent":UA,"Content-Type":"application/x-www-form-urlencoded; charset=UTF-8","Referer":"http://data.krx.co.kr/comm/bldAttendant/getJsonData.cmd"}
    t=time.time()
    try:
        r=urllib.request.urlopen(urllib.request.Request(url,data=urllib.parse.urlencode(data).encode(),headers=h),timeout=15)
        b=r.read(); return r.status, round(time.time()-t,3), b
    except Exception as e:
        return getattr(e,'code',None), round(time.time()-t,3), str(e).encode()
base="http://data.krx.co.kr/comm/bldAttendant/getJsonData.cmd"
# 02301: 투자자별 거래실적(전체), 02401/02402: 프로그램 매매, 02201: 투자자별 순매수 상위종목
for bld,extra in [("dbms/MDC/STAT/standard/MDCSTAT02301",{"trdDd":"20261127","money":"1","csvxls_isNo":"false"}),
                  ("dbms/MDC/STAT/standard/MDCSTAT02401",{"trdDd":"20261127","money":"1","csvxls_isNo":"false"}),
                  ("dbms/MDC/STAT/standard/MDCSTAT02201",{"trdDd":"20261127","money":"1","csvxls_isNo":"false"})]:
    s,dt,b=post(base,{"bld":bld,**extra})
    print(bld,s,dt,len(b),"::",b[:260])
