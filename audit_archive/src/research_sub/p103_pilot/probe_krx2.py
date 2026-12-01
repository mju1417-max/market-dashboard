import json, urllib.request, urllib.parse, http.cookiejar
UA="Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/124.0 Safari/537.36"
cj=http.cookiejar.CookieJar()
op=urllib.request.build_opener(urllib.request.HTTPCookieProcessor(cj))
op.addheaders=[("User-Agent",UA)]
try:
    r=op.open("http://data.krx.co.kr/comm/bldAttendant/getJsonData.cmd/",timeout=15); r.read()
except Exception as e: print("warm",e)
print("cookies",[c.name for c in cj])
def post(data):
    h={"Content-Type":"application/x-www-form-urlencoded; charset=UTF-8","Referer":"http://data.krx.co.kr/contents/MDC/MDI/mdiLoader/index.cmd?menuId=MDC0201020101","X-Requested-With":"XMLHttpRequest","Origin":"http://data.krx.co.kr"}
    req=urllib.request.Request("http://data.krx.co.kr/comm/bldAttendant/getJsonData.cmd",data=urllib.parse.urlencode(data).encode(),headers={**{k:v for k,v in op.addheaders},**h})
    try:
        b=op.open(req,timeout=20).read(); return b
    except Exception as e:
        return str(e).encode()
b=post({"bld":"dbms/MDC/STAT/standard/MDCSTAT02301","locale":"ko_KR","trdDd":"20261127","money":"1","csvxls_isNo":"false"})
print(len(b)); print(b[:400])
import re
txt=b.decode('utf-8','ignore')
m=re.findall(r'(정상적인|접근|오류|error|Error)[^<]{0,60}',txt)
print("msgs",m[:5])
