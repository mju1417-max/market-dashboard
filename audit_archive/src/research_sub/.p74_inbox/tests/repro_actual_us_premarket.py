"""Run against an actual Pickle research_universe.py; read-only on supplied source.
Creates a disposable synthetic SQLite DB. Does not modify the original script.
Usage: python tests/repro_actual_us_premarket.py /path/to/research_universe.py
"""
from pathlib import Path
from tempfile import TemporaryDirectory
from datetime import datetime
from zoneinfo import ZoneInfo
import importlib.util,sqlite3,sys,json


def main():
    if len(sys.argv)!=2:
        raise SystemExit('Usage: python repro_actual_us_premarket.py /path/to/research_universe.py')
    source=Path(sys.argv[1]).resolve()
    spec=importlib.util.spec_from_file_location('ru_p73_review',str(source))
    ru=importlib.util.module_from_spec(spec)
    spec.loader.exec_module(ru)
    et=ZoneInfo('America/New_York')
    def when(day,hour,minute):
        return int(datetime(2026,11,day,hour,minute,tzinfo=et).timestamp())
    friday=when(20,15,59)
    monday_premarket=when(23,4,35)
    with TemporaryDirectory() as tmp:
        db=Path(tmp)/'us_1m.db'
        c=sqlite3.connect(db)
        c.execute('CREATE TABLE candles_1m(symbol TEXT, ts_utc INTEGER, close REAL, volume REAL, PRIMARY KEY(symbol,ts_utc))')
        c.executemany('INSERT INTO candles_1m VALUES (?,?,?,?)',[
            ('AAPL',friday,200,100),
            ('ZZZ',friday,100,1),
            ('ZZZ',monday_premarket,100,10000),
        ])
        c.commit();c.close()
        ru.MARKETS['US']['db']=db
        label=ru.last_complete_cutoff('US')
        doc=ru.build_universe('US',n=1,min_bars=1)
        assert doc['symbols']==['ZZZ'],doc['symbols']
        assert doc['cutoff_epoch']==monday_premarket
        assert doc['cutoff_label_epoch']==when(23,16,0)
        assert doc['selection_window']['end_epoch']==monday_premarket
        print(json.dumps({
          'source':str(source),'friday_last_regular_bar_et':datetime.fromtimestamp(friday,et).isoformat(),
          'monday_premarket_bar_et':datetime.fromtimestamp(monday_premarket,et).isoformat(),
          'label_et':datetime.fromtimestamp(label,et).isoformat(),
          'effective_cutoff_et':datetime.fromtimestamp(doc['cutoff_epoch'],et).isoformat(),
          'selection_end_et':datetime.fromtimestamp(doc['selection_window']['end_epoch'],et).isoformat(),
          'selected_symbol':doc['symbols'][0],
          'finding':'PREMARKET_BAR_INCLUDED_IN_US_UNIVERSE_RANKING',
          'causal_note':'In this synthetic test premarket data existed before a 04:36 ET decision, so this proves a regular-session definition mismatch, NOT necessarily future-data leakage.'
        },indent=2))


if __name__=='__main__':main()
