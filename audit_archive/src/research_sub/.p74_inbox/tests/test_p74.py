import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from datetime import datetime,timedelta,timezone
from zoneinfo import ZoneInfo
import sys, sqlite3,importlib.util, json
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from p74_ops_preflight import probe_collector_db,extract_sample,update_history,evaluate_12_runs,KST
from p74_universe_temporal_audit import analyse_universe

class Tests(unittest.TestCase):
 def setUp(self):
  self.d=TemporaryDirectory();self.addCleanup(self.d.cleanup)
  self.p=Path(self.d.name)/'candles.db'
  c=sqlite3.connect(self.p)
  c.executescript('CREATE TABLE candles_1m(market TEXT NOT NULL, ts_utc TEXT NOT NULL, close REAL, volume REAL, PRIMARY KEY (market,ts_utc));')
  self.now=datetime(2026,11,23,18,35,tzinfo=KST)
  for m,delay in [('A',300),('B',360),('C',3600)]:
   for j in range(200):
    ts=(self.now-timedelta(seconds=delay+j*60)).astimezone(timezone.utc).strftime('%Y-%m-%dT%H:%M:%S')
    c.execute('INSERT INTO candles_1m VALUES (?,?,?,?)',(m,ts,100,1))
  c.commit();c.close()
 def test_indexed_probe(self):
  j=probe_collector_db(self.p,now=self.now)
  self.assertEqual(j['verdict'],'VERIFIED_FRESH');self.assertEqual(j['query_method'],'indexed_group_by_market')
  self.assertEqual(j['coverage']['fresh_observed_bar_markets'],2)
  self.assertEqual(j['coverage']['market_rows'],3)
 def test_latest_matches_global_max(self):
  c=sqlite3.connect(self.p); mx=c.execute('SELECT max(ts_utc) FROM candles_1m').fetchone()[0];c.close()
  j=probe_collector_db(self.p,now=self.now)
  self.assertEqual(j['latest_candle'],datetime.fromisoformat(mx).replace(tzinfo=timezone.utc).isoformat())
 def test_missing(self):
  j=probe_collector_db(Path(self.d.name)/'missing',now=self.now)
  self.assertEqual(j['verdict'],'UNVERIFIED')
 def test_only_read(self):
  before=self.p.read_bytes();probe_collector_db(self.p,now=self.now);self.assertEqual(before,self.p.read_bytes())
 def test_fallback_without_index(self):
  q=Path(self.d.name)/'fallback.db';c=sqlite3.connect(q);c.execute('create table candles_1m(market text,ts_utc text)');c.execute('insert into candles_1m values (?,?)',('A','2026-11-23T09:30:00'));c.commit();c.close()
  j=probe_collector_db(q,now=self.now);self.assertEqual(j['query_method'],'global_max_fallback')
 def test_bad_schema(self):
  q=Path(self.d.name)/'empty.db';c=sqlite3.connect(q);c.execute('create table candles_1m(market text, foo text)');c.close()
  self.assertEqual(probe_collector_db(q,now=self.now)['verdict'],'UNVERIFIED')
 def test_cutoff_future_label_safe_effective(self):
  asof=datetime(2026,11,23,13,38,tzinfo=KST)
  label=int(datetime(2026,11,23,15,30,tzinfo=KST).timestamp())
  effective=int(datetime(2026,11,23,13,37,tzinfo=KST).timestamp())
  x=analyse_universe(dict(market='KR',cutoff_epoch=effective,cutoff_label_epoch=label,selection_window={'end_epoch':effective}),asof)
  self.assertEqual(x['verdict'],'STRUCTURAL_PASS_WITH_WARNINGS')
  self.assertIn('SESSION_END_LABEL_FUTURE_NOT_PROOF_OF_DATA_LEAK',x['warnings'])
  self.assertEqual(x['receipt_provenance'],'NOT_RECEIPT_PROVEN')
 def test_cutoff_actual_future_fails(self):
  asof=datetime(2026,11,23,13,38,tzinfo=KST)
  effective=int(datetime(2026,11,23,15,30,tzinfo=KST).timestamp())
  x=analyse_universe({'market':'KR','cutoff_epoch':effective,'selection_window':{'end_epoch':effective}},asof)
  self.assertEqual(x['verdict'],'INVALID')
 def test_out_of_order_selection_fails(self):
  asof=datetime(2026,11,23,13,38,tzinfo=KST)
  effective=int(datetime(2026,11,23,13,30,tzinfo=KST).timestamp())
  x=analyse_universe({'market':'KR','cutoff_epoch':effective,'selection_window':{'end_epoch':effective+60}},asof)
  self.assertEqual(x['verdict'],'INVALID')
 def test_us_premarket_flag(self):
  eff=datetime(2026,11,23,4,35,tzinfo=ZoneInfo('America/New_York'))
  label=eff.replace(hour=16,minute=0)
  x=analyse_universe({'market':'US','cutoff_epoch':int(eff.timestamp()),'cutoff_label_epoch':int(label.timestamp()),'selection_window':{'end_epoch':int(eff.timestamp())}},eff+timedelta(seconds=120))
  self.assertIn('PREMARKET_CUTOFF_MAY_INCLUDE_OUT_OF_SESSION_BARS',x['warnings'])
 def test_late_receipt_fails(self):
  asof=datetime(2026,11,23,13,38,tzinfo=KST)
  d={'market':'KR','cutoff_epoch':int((asof-timedelta(minutes=1)).timestamp()),'selection_window':{'end_epoch':int((asof-timedelta(minutes=1)).timestamp())}}
  x=analyse_universe(d,asof,max_receipt_at=asof+timedelta(seconds=1))
  self.assertEqual(x['verdict'],'INVALID')

if __name__=='__main__': unittest.main(verbosity=2)
