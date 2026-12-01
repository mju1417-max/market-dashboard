import csv
import json
import tempfile
import unittest
from pathlib import Path

from audit_existing import analyze, group_stats, dates_audit, diagnostic_filter
from event_recall import extract_events, evaluate
from monitor_snapshot import inspect


def row(p,block='DEV',h='30',d='2026-11-12',net='-1',prob='0.1'):
    return dict(pid=p,block=block,h=h,mk='KRW-A',cand_t_kst=f'{d} 08:50',
                decision_at_kst=f'{d} 09:00',entry_at_kst=f'{d} 09:05',
                exit_at_kst=f'{d} 09:35',net_gross_pct='0',cost_full_pct='1',
                net_full_pct=net,p_watch=prob,offset='10',day=d)

class AuditTest(unittest.TestCase):
    def test_causal_ok(self):self.assertEqual(0,dates_audit([row('1')])['problems_total'])
    def test_reverse_time_detected(self):
        x=row('2');x['entry_at_kst']='2026-11-12 08:55';self.assertGreater(dates_audit([x])['problems_total'],0)
    def test_tail_concentration(self):
        xs=[row(str(i),net=v) for i,v in enumerate(['9','9','9','9','9','-2','-2'])]
        self.assertEqual(-2,group_stats(xs)['without_best5_mean_pct'])
    def test_few_days_not_ci(self):
        self.assertIsNone(group_stats([row('1')])['ci95'])
    def test_dev_only_calibration(self):
        dev=[row(str(i),prob=str(.1+i*.01)) for i in range(10)]
        other=[row('o',block='OOS',prob='.99')]
        a=diagnostic_filter(dev+other,30)
        self.assertAlmostEqual(.145,a['thresholds_from_DEV_only']['p_watch_median'])
        other[0]['p_watch']='.00001'
        b=diagnostic_filter(dev+other,30)
        self.assertEqual(a['thresholds_from_DEV_only'],b['thresholds_from_DEV_only'])
    def test_p62_csv_smoke(self):
        with tempfile.TemporaryDirectory() as d:
            x=Path(d)/'e.csv';y=Path(d)/'b.csv'
            keys=list(row('1').keys())
            with x.open('w',newline='') as f:
                w=csv.DictWriter(f,fieldnames=keys);w.writeheader();w.writerow(row('1'))
            with y.open('w',newline='') as f:
                w=csv.DictWriter(f,fieldnames=['block','h','reason']);w.writeheader();w.writerow(dict(block='DEV',h='30',reason='insufficient_cash'))
            self.assertEqual(1,analyze(x,y)['total_executed'])

class EventTest(unittest.TestCase):
    @staticmethod
    def bars():
        # 30m baseline 100, first threshold touch at 40m; cooldown collapses near events.
        a=[]
        for i in range(90):
            hi=106 if i==40 else 100
            a.append((i*60,100,hi,100,100,10))
        return {'KRW-A':a}
    def test_event_detection(self):
        a=extract_events(self.bars(),.05,30,60)
        self.assertEqual(1,len(a));self.assertEqual(40*60,a[0]['event_ts'])
    def test_event_earlier_signal_match(self):
        ev=extract_events(self.bars(),.05,30,60)
        alert=[{'symbol':'KRW-A','decision_ts':30*60,'score':1.,'source':'test',
                'receipt_ts':30*60,'created_ts':30*60,'verified':True}]
        r=evaluate(ev,alert,3,5,60,True)
        self.assertEqual(1,r['unique_events_captured']);self.assertEqual(10,r['lead_median_min'])
    def test_future_signal_not_match(self):
        ev=extract_events(self.bars(),.05,30,60)
        alert=[{'symbol':'KRW-A','decision_ts':41*60,'score':1.,'source':'test','verified':False}]
        self.assertEqual(0,evaluate(ev,alert,3)['unique_events_captured'])
    def test_strict_requires_receipt(self):
        ev=extract_events(self.bars(),.05,30,60)
        alert=[{'symbol':'KRW-A','decision_ts':30*60,'score':1.,'source':'test','verified':False}]
        self.assertEqual(0,evaluate(ev,alert,3,5,60,True)['n_alerts_selected_unique'])
    def test_topk_excludes_second(self):
        ev=extract_events(self.bars(),.05,30,60)
        al=[{'symbol':x,'decision_ts':30*60,'score':score,'source':'x','verified':True} for x,score in [('KRW-B',2),('KRW-A',1)]]
        self.assertEqual(0,evaluate(ev,al,1)['unique_events_captured'])

class MonitorTest(unittest.TestCase):
    def test_missing_and_no_economic_inference(self):
        m={'markets':{'upbit':{'forward_closed':10,'forward_sum_pnl_pct':-5,'dev_pass':0,'hypotheses_tested':272},'kr':{'forward_entries':4,'forward_closed':0}}}
        out=inspect({'generated_at':'now'},m)
        names={f['type'] for f in out['findings']}
        self.assertIn('SIM_COMPLETED_MEAN',names);self.assertIn('NO_CLOSED_SIM_TRADES',names)
        self.assertIn('MISSING_MARKET_MONITOR',names)

if __name__=='__main__':unittest.main()

class ExportTest(unittest.TestCase):
    def test_kr_epoch_export(self):
        import sqlite3
        from sqlite_ro_export import export
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/'kr_1m.db';c=sqlite3.connect(p)
            c.execute('create table candles_1m(symbol text, ts_utc integer, open real, high real, low real, close real, volume real, primary key(symbol,ts_utc))')
            c.execute('insert into candles_1m values (?, ?, ?, ?, ?, ?, ?)',('000660.KS',1795410000,100,102,99,101,10))
            c.commit();c.close()
            j=export(p,Path(d)/'bars.csv','KR','2026-11-23T00:00:00Z','2026-11-24T00:00:00Z')
            self.assertEqual(1,j['rows']);self.assertEqual(1,j['symbols_with_rows']);self.assertTrue(j['csv_sha256'])
            self.assertEqual(1,sqlite3.connect(p).execute('select count(*) from candles_1m').fetchone()[0])
    def test_up_text_export(self):
        import sqlite3
        from sqlite_ro_export import export
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/'up_1m.db';c=sqlite3.connect(p)
            c.execute('create table candles_1m(market text, ts_utc text, open real, high real, low real, close real, volume real, primary key(market,ts_utc))')
            c.execute('insert into candles_1m values (?, ?, ?, ?, ?, ?, ?)',('KRW-BTC','2026-11-23T09:00:00',100,102,99,101,10))
            c.commit();c.close()
            j=export(p,Path(d)/'bars.csv','UP','2026-11-23T00:00:00Z','2026-11-24T00:00:00Z')
            self.assertEqual(1,j['rows'])

