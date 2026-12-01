#!/usr/bin/env python3
"""P114 — KR/US 판단시점 데이터셋 (미래참조 차단: 특징 ≤ t, 진입 t+1 시가, 청산 t+1..t+120).
엄격 1분 연속 구간만 사용(경로 재생 정확)."""
import numpy as np, sys, time

MKT=sys.argv[1]
PRE="<WORKSPACE>/research/.p114/"
HMAX=120; MINRUN=122
if MKT=="KR": OPEN,CLOSE=9*3600,15*3600+1800      # KST 09:00-15:30
else:         OPEN,CLOSE=14*3600+1800,21*3600     # UTC 14:30-21:00


sym=np.load(PRE+MKT.lower()+"_sym.npy",mmap_mode="r")
ts=np.load(PRE+MKT.lower()+"_ts.npy",mmap_mode="r")
o=np.load(PRE+MKT.lower()+"_o.npy",mmap_mode="r"); h=np.load(PRE+MKT.lower()+"_h.npy",mmap_mode="r")
l=np.load(PRE+MKT.lower()+"_l.npy",mmap_mode="r"); c=np.load(PRE+MKT.lower()+"_c.npy",mmap_mode="r")
v=np.load(PRE+MKT.lower()+"_v.npy",mmap_mode="r")
N=len(ts)
print(MKT,"bars",N,flush=True)

# --- pass1: session filter + day key + r15/r60
KST=ts+9*3600
tod_utc=ts%86400
tod_kst=KST%86400
SESS_TOD=tod_kst if MKT=="KR" else tod_utc
in_sess=(SESS_TOD>=OPEN)&(SESS_TOD<CLOSE)
day_full=(KST//86400) if MKT=="KR" else (ts//86400)
day0=int(day_full[in_sess].min())
daykey_full=((day_full-day0)*1440+(SESS_TOD//60)).astype(np.int32)
uniq_keys=int(daykey_full.max())+2

r15=np.full(N,np.nan,np.float32); r60=np.full(N,np.nan,np.float32)
starts=np.r_[0,np.where(np.diff(sym)!=0)[0]+1]; ends=np.r_[starts[1:],N]
t0=time.time()
for a,b in zip(starts,ends):
    s=sym[a]
    m=in_sess[a:b]
    if m.sum()<130: continue
    idx=np.flatnonzero(m)+a
    tt=ts[idx]
    if len(tt)<130: continue
    dd=daykey_full[idx]
    brk=np.where((np.diff(tt)!=60)|(np.diff(dd)!=0))[0]
    bounds=np.r_[0,brk+1,len(idx)]
    for k in range(len(bounds)-1):
        s0,s1=bounds[k],bounds[k+1]
        if s1-s0<61: continue
        ii=idx[s0:s1]; cc=c[ii].astype(np.float64)
        r15[ii[15:]]=(cc[15:]/cc[:-15]-1)*100
        if s1-s0>=61: r60[ii[60:]]=(cc[60:]/cc[:-60]-1)*100
print("pass1",round(time.time()-t0,1),flush=True)

def agg(vals):
    ok=np.isfinite(vals)
    s=np.bincount(daykey_full[ok],weights=vals[ok],minlength=uniq_keys)
    n=np.bincount(daykey_full[ok],minlength=uniq_keys).astype(np.float64)
    mean=np.divide(s,n,out=np.full(uniq_keys,np.nan),where=n>0)
    s2=np.bincount(daykey_full[ok],weights=(vals[ok]**2),minlength=uniq_keys)
    var=np.divide(s2,n,out=np.full(uniq_keys,np.nan),where=n>0)-mean**2
    return mean,np.sqrt(np.maximum(var,0)),n
m15,s15,n15=agg(r15); m60,s60,n60=agg(r60)
breadth=(np.bincount(daykey_full[np.isfinite(r15)],weights=(r15[np.isfinite(r15)]>0).astype(float),minlength=uniq_keys)/
         np.maximum(n15,1)*100).astype(np.float32)
m15=m15.astype(np.float32); m60=m60.astype(np.float32); s60=s60.astype(np.float32)
print("agg done",flush=True)

FN=["ret1","ret3","ret5","ret10","ret15","ret30","ret60","z_ret5","vol_ratio5","vol_z","v_spike",
    "pos60","dist_high60","dist_low60","range60","sd1m30","up_frac20","ret_from_open","day_range_pos",
    "gap_open","tod_min","breadth15","mkt_ret15","rel_ret60","z_ret60_cs","consec_up","accel",
    "log_tv60","log_price","run_len","prev_day_ret","dollar_vol60"]
TPLV=[2,3,4,5,6]; SLLV=[2,3,4]
LBL=["fmax30","fmin30","fmax60","fmin60","fmax120","fmin120","ret60","ret120","entry","entry_vol"]+[f"ktp{x}" for x in TPLV]+[f"ksl{x}" for x in SLLV]

Fs=[];Ls=[];Ms=[];MD=[];MT=[]
t0=time.time(); njudge=0; nruns=0
for si,(a,b) in enumerate(zip(starts,ends)):
    if si>25: break
    m=in_sess[a:b]
    if m.sum()<MINRUN+5: continue
    idx=np.flatnonzero(m)+a
    if len(idx)<MINRUN: continue
    tt=ts[idx]; dd=day_full[idx]
    oo=o[idx].astype(np.float64); hh_=h[idx].astype(np.float64); ll_=l[idx].astype(np.float64)
    cc=c[idx].astype(np.float64); vv=v[idx].astype(np.float64)
    # day segments
    dbrk=np.where(np.diff(dd)!=0)[0]
    dbounds=np.r_[0,dbrk+1,len(idx)]
    prev_close=np.nan; prev_ret=np.nan
    for dk in range(len(dbounds)-1):
        ds,de=dbounds[dk],dbounds[dk+1]
        seg_ts=tt[ds:de]
        if de-ds<MINRUN: 
            prev_close=cc[de-1]; continue
        # runs of 60s inside day
        brk=np.where(np.diff(seg_ts)!=60)[0]
        rb=np.r_[0,brk+1,de-ds]
        for rk in range(len(rb)-1):
            rs,re=rb[rk],rb[rk+1]
            L=re-rs
            if L<MINRUN: continue
            nruns+=1
            s0=ds+rs
            O=oo[s0:s0+L]; H=hh_[s0:s0+L]; Lo=ll_[s0:s0+L]; C=cc[s0:s0+L]; V=vv[s0:s0+L]
            T=tt[s0:s0+L]; DK=daykey_full[idx[s0:s0+L]]
            dec=np.arange(60,L-HMAX)
            if len(dec)==0: continue
            def r(k):
                out=np.full(L,np.nan); out[k:]=C[k:]/C[:-k]-1; return out*100
            ret1,ret3,ret5,ret10,ret15,ret30,ret60=r(1),r(3),r(5),r(10),r(15),r(30),r(60)
            p1=np.full(L,np.nan); p1[1:]=C[1:]/C[:-1]-1
            sw3=np.lib.stride_tricks.sliding_window_view(p1,30)
            sd30=np.full(L,np.nan); sd30[29:]=sw3.std(1)
            v5=np.full(L,np.nan); v5[4:]=np.lib.stride_tricks.sliding_window_view(V,5).mean(1)
            v60=np.full(L,np.nan); v60[59:]=np.lib.stride_tricks.sliding_window_view(V,60).mean(1)
            lv=np.log1p(v5); lvm=np.full(L,np.nan); lvs=np.full(L,np.nan)
            lvm[59:]=np.lib.stride_tricks.sliding_window_view(lv,60)[:L-59].mean(1)
            lvs[59:]=np.lib.stride_tricks.sliding_window_view(lv,60)[:L-59].std(1)
            hi60=np.full(L,np.nan); lo60=np.full(L,np.nan)
            hi60[59:]=np.lib.stride_tricks.sliding_window_view(H,60).max(1)
            lo60[59:]=np.lib.stride_tricks.sliding_window_view(Lo,60).min(1)
            upf=np.full(L,np.nan); upf[19:]=np.lib.stride_tricks.sliding_window_view((p1>0).astype(float),20).mean(1)
            tv=C*V; tv60=np.full(L,np.nan); tv60[59:]=np.lib.stride_tricks.sliding_window_view(tv,60).sum(1)
            cu=np.zeros(L,dtype=np.float64)
            for zi in range(1,L): cu[zi]=cu[zi-1]+1 if p1[zi]>0 else 0
            day_low=np.minimum.accumulate(Lo); day_high=np.maximum.accumulate(H)
            gapd=(O[0]/prev_close-1)*100 if np.isfinite(prev_close) and prev_close>0 else np.nan
            sh=9*3600 if MKT=="KR" else 0
            todm=((T+sh)%86400)//60-(OPEN//60)
            feat=np.column_stack([
                ret1[dec],ret3[dec],ret5[dec],ret10[dec],ret15[dec],ret30[dec],ret60[dec],
                ret5[dec]/(sd30[dec]*np.sqrt(5)*100+1e-9),
                v5[dec]/(v60[dec]+1e-12), (lv[dec]-lvm[dec])/(lvs[dec]+1e-9), V[dec]/(v60[dec]+1e-12),
                (C[dec]-lo60[dec])/(hi60[dec]-lo60[dec]+1e-12),
                (C[dec]/hi60[dec]-1)*100, (C[dec]/lo60[dec]-1)*100,
                (hi60[dec]-lo60[dec])/C[dec]*100, sd30[dec]*100, upf[dec],
                (C[dec]/O[0]-1)*100, (C[dec]-day_low[dec])/(day_high[dec]-day_low[dec]+1e-12),
                np.full(len(dec),gapd), todm[dec], breadth[DK[dec]], m15[DK[dec]],
                ret60[dec]-m60[DK[dec]], (ret60[dec]-m60[DK[dec]])/(s60[DK[dec]]+1e-9),
                cu[dec], ret5[dec]-ret15[dec]/3, np.log10(tv60[dec]+1.0), np.log10(C[dec]),
                np.arange(rs,rs+L)[dec].astype(float), np.full(len(dec),prev_ret),
                np.log10(tv60[dec]+1.0)])
            entry=O[dec+1]; j=dec+1
            hh=np.lib.stride_tricks.sliding_window_view(H,HMAX)[j]
            ll=np.lib.stride_tricks.sliding_window_view(Lo,HMAX)[j]
            def wmax(w): return np.lib.stride_tricks.sliding_window_view(H,w)[j].max(1)
            def wmin(w): return np.lib.stride_tricks.sliding_window_view(Lo,w)[j].min(1)
            en=entry[:,None]
            def firsthit(bm):
                any_=bm.any(1); k=bm.argmax(1); return np.where(any_,k,200).astype(np.int16)
            cols=[wmax(30)/entry-1,wmin(30)/entry-1,wmax(60)/entry-1,wmin(60)/entry-1,
                  hh.max(1)/entry-1,ll.min(1)/entry-1,C[j+59]/entry-1,C[j+119]/entry-1,entry,V[j]]
            for tp in TPLV: cols.append(firsthit(hh>=en*(1+tp/100)))
            for sl in SLLV: cols.append(firsthit(ll<=en*(1-sl/100)))
            out=np.column_stack([np.asarray(x,dtype=np.float64) if np.ndim(x)==1 else x for x in cols])
            ok=(np.isfinite(feat).all(1)&np.isfinite(out).all(1)&(entry>0)&(V[j]>0))
            if nruns<=6:
                bad=[FN[q] for q in range(feat.shape[1]) if not np.isfinite(feat[:,q]).any()]
                bad2=[LBL[q] for q in range(out.shape[1]) if not np.isfinite(out[:,q]).any()]
                print("DBG run",nruns,"L",L,"dec",len(dec),"ok",int(ok.sum()),"badF",bad,"badL",bad2,flush=True)
            if ok.sum()==0: continue
            Fs.append(feat[ok].astype(np.float32)); Ls.append(out[ok].astype(np.float32))
            Ms.append(np.full(ok.sum(),si,np.int32)); MD.append(DK[dec][ok].astype(np.int32)); MT.append(T[dec][ok])
            njudge+=ok.sum()
        if np.isfinite(prev_close) and prev_close>0:
            prev_ret=(cc[de-1]/prev_close-1)*100
        prev_close=cc[de-1]
    if si%400==0: print(" sym",si,"judge",njudge,round(time.time()-t0,1),flush=True)

F=np.vstack(Fs); Lv=np.vstack(Ls)
np.save(PRE+MKT.lower()+"_F.npy",F); np.save(PRE+MKT.lower()+"_L.npy",Lv)
np.save(PRE+MKT.lower()+"_msym.npy",np.concatenate(Ms)); np.save(PRE+MKT.lower()+"_mday.npy",np.concatenate(MD))
np.save(PRE+MKT.lower()+"_mts.npy",np.concatenate(MT))
np.save(PRE+MKT.lower()+"_fnames.npy",np.array(FN)); np.save(PRE+MKT.lower()+"_lnames.npy",np.array(LBL))
print(MKT,"judgments",njudge,"runs",nruns,"features",F.shape,"labels",Lv.shape,flush=True)
