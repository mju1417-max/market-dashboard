#!/usr/bin/env python3
"""P99 파일럿 D: P97/P98 US 눌림 후보를 기존 us_1m.db만으로 사후 추적할 수 있는지 실측.

조건(brief 그대로): dist_high60 <= -3.03% & range_pos(daypos) >= 0.614 & vcontract <= 0.761
특징 정의는 research/online_evaluator.py의 build_feats와 동일하게 재현한다.
운영 DB는 mode=ro로만 읽고, 결과는 research/.p99_up_micro/ 에만 쓴다.
"""
import json, sqlite3, numpy as np, datetime as dt
from zoneinfo import ZoneInfo

DB = "<WORKSPACE>/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db"
OUT = "<WORKSPACE>/research/.p99_up_micro/us_posthoc.json"
ET = ZoneInfo("America/New_York")
COND = dict(dist_high60=-0.0303, range_pos=0.614, vcontract=0.761)
PRICE_FLOOR = 1.0
TV_FLOOR = 1e5
H = 60


def load():
    c = sqlite3.connect("file:" + DB + "?mode=ro", uri=True)
    rows = c.execute("select symbol,ts_utc,open,high,low,close,volume from candles_1m "
                     "where ts_utc >= ? order by symbol,ts_utc",
                     (int(dt.datetime(2026, 11, 22, tzinfo=dt.timezone.utc).timestamp()),)).fetchall()
    c.close()
    return rows


def main():
    rows = load()
    by = {}
    for sym, ts, o, h, l, cl, v in rows:
        by.setdefault(sym, []).append((ts, o, h, l, cl, v))

    ev_total = 0
    per_day = {}
    fwd_all = {"10": [], "30": [], "60": []}
    hit5 = 0
    n_eval = 0
    sample = []
    for sym, arr in by.items():
        if len(arr) < 130:
            continue
        ts = np.array([a[0] for a in arr], dtype=np.int64)
        h = np.array([a[2] for a in arr], dtype=float)
        l = np.array([a[3] for a in arr], dtype=float)
        c = np.array([a[4] for a in arr], dtype=float)
        v = np.array([a[5] for a in arr], dtype=float)
        tv = c * v
        L = len(arr)
        # 정규장 여부(ET 09:30~16:00) + 거래일
        et = [dt.datetime.fromtimestamp(int(t), dt.timezone.utc).astimezone(ET) for t in ts]
        reg = np.array([(x.hour * 60 + x.minute) >= 570 and (x.hour * 60 + x.minute) <= 960
                        for x in et])
        day = np.array([x.date().isoformat() for x in et])
        # 롤링 통계
        pv1 = np.concatenate([[0.0], np.cumsum(np.diff(np.log(np.maximum(c, 1e-12))))])
        pv2 = np.concatenate([[0.0], np.cumsum(np.diff(np.log(np.maximum(c, 1e-12))) ** 2)])
        pv = np.concatenate([[0.0], np.cumsum(tv)])
        i = np.arange(L)
        ok = (i >= 120) & reg & (c >= PRICE_FLOOR)
        for k in np.where(ok)[0]:
            a = max(k - 60, 0)
            n = max(k - a, 1)
            m = (pv1[k] - pv1[a]) / n
            s60 = np.sqrt(max((pv2[k] - pv2[a]) / n - m * m, 0.0))
            a15 = max(k - 15, 0)
            n15 = max(k - a15, 1)
            m15 = (pv1[k] - pv1[a15]) / n15
            s15 = np.sqrt(max((pv2[k] - pv2[a15]) / n15 - m15 * m15, 0.0))
            vcontract = s15 / max(s60, 1e-6)
            wh = h[k - 59:k + 1].max()
            wl = l[k - 59:k + 1].min()
            dist = c[k] / wh - 1.0
            rp = (c[k] - wl) / max(wh - wl, 1e-9)
            tv60 = pv[k + 1] - pv[k - 59]
            if tv60 < TV_FLOOR:
                continue
            if dist <= COND["dist_high60"] and rp >= COND["range_pos"] and vcontract <= COND["vcontract"]:
                d = day[k]
                per_day[d] = per_day.get(d, 0) + 1
                ev_total += 1
                if len(sample) < 15:
                    sample.append({"symbol": sym, "ts_kst": dt.datetime.fromtimestamp(
                        int(ts[k]), dt.timezone(dt.timedelta(hours=9))).isoformat(timespec="minutes"),
                        "close": float(c[k]), "dist_high60": round(float(dist), 4),
                        "range_pos": round(float(rp), 4), "vcontract": round(float(vcontract), 4),
                        "tv60": float(round(tv60))})
                # 전방 수익률: 같은 거래일 안에서만
                for hz in (10, 30, 60):
                    j = k + hz
                    if j < L and day[j] == d:
                        fwd_all[str(hz)].append(c[j] / c[k] - 1.0)
                j = k + H
                if j < L and day[j] == d:
                    n_eval += 1
                    if (h[k + 1:j + 1].max() / c[k] - 1.0) >= 0.05:
                        hit5 += 1

    def st(x):
        if not x:
            return None
        x = np.array(x)
        return {"n": int(len(x)), "mean_pct": round(float(x.mean() * 100), 4),
                "median_pct": round(float(np.median(x) * 100), 4),
                "pos_share": round(float((x > 0).mean()), 3)}
    res = {"cond": COND, "universe_symbols": len(by),
           "events_total": ev_total, "events_by_et_day": per_day,
           "fwd_returns": {k: st(v) for k, v in fwd_all.items()},
           "hit_plus5_within60": {"n_eval": n_eval, "hits": hit5,
                                  "rate": round(hit5 / n_eval, 3) if n_eval else None},
           "samples": sample,
           "note": "us_1m.db mode=ro, 2026-11-23~27 데이터. 특징은 online_evaluator.build_feats와 동일 정의."}
    with open(OUT, "w") as f:
        json.dump(res, f, ensure_ascii=False, indent=1)
    print(json.dumps(res, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
