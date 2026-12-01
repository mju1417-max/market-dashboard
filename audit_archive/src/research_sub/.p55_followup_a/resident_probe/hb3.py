import time,os
t0=time.time()
with open("hb3.log","a") as f: f.write("start %d %.1f\n"%(os.getpid(),time.time()))
while time.time()-t0<60:
    with open("hb3.log","a") as f: f.write("beat %d %.1f\n"%(os.getpid(),time.time()))
    time.sleep(2)
with open("hb3.log","a") as f: f.write("end %d %.1f\n"%(os.getpid(),time.time()))
