#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P74: read-only cutoff metadata & as-of audit for research_universe output.

A future *session close label* is not by itself future-data leakage. It must be
separated from the effective data cutoff and data receipt/availability proof.
"""
from __future__ import annotations
import argparse
from datetime import datetime, timezone, time
from pathlib import Path
from zoneinfo import ZoneInfo
import json

KST = ZoneInfo('Asia/Seoul')
ET = ZoneInfo('America/New_York')


def analyse_universe(doc: dict, asof: datetime, *, max_receipt_at: datetime | None = None) -> dict:
    if asof.tzinfo is None:
        raise ValueError('asof must have an explicit UTC offset')
    market = doc.get('market')
    errors, warnings = [], []
    try:
        effective = datetime.fromtimestamp(int(doc['cutoff_epoch']), timezone.utc)
    except (KeyError, TypeError, ValueError, OverflowError):
        return {'verdict': 'UNVERIFIED', 'errors': ['effective_cutoff_missing_or_invalid']}
    selection = (doc.get('selection_window') or {}).get('end_epoch')
    selection_dt = (datetime.fromtimestamp(int(selection), timezone.utc)
                    if selection is not None else None)
    label_epoch = doc.get('cutoff_label_epoch')
    label = (datetime.fromtimestamp(int(label_epoch), timezone.utc)
             if label_epoch is not None else None)
    if effective > asof:
        errors.append('EFFECTIVE_CUTOFF_IN_FUTURE')
    if selection_dt is None:
        warnings.append('SELECTION_WINDOW_END_UNAVAILABLE')
    else:
        if selection_dt > asof:
            errors.append('SELECTION_WINDOW_IN_FUTURE')
        if selection_dt > effective:
            errors.append('SELECTION_WINDOW_EXCEEDS_EFFECTIVE_CUTOFF')
    if label and label > asof:
        warnings.append('SESSION_END_LABEL_FUTURE_NOT_PROOF_OF_DATA_LEAK')

    if market in ('KR', 'US'):
        zone = KST if market == 'KR' else ET
        session_open = time(9, 0) if market == 'KR' else time(9, 30)
        session_close = time(15, 30) if market == 'KR' else time(16, 0)
        loc_eff = effective.astimezone(zone)
        loc_asof = asof.astimezone(zone)
        if loc_eff.date() == loc_asof.date():
            if loc_eff.time() < session_open:
                warnings.append('PREMARKET_CUTOFF_MAY_INCLUDE_OUT_OF_SESSION_BARS')
            elif loc_eff.time() < session_close:
                warnings.append('PARTIAL_SESSION_NOT_COMPLETED_SESSION')

    # A historically timestamped bar alone never proves it had been received
    # by this actual run. Keep receipt provenance separate from candle time.
    if max_receipt_at is None:
        provenance = 'NOT_RECEIPT_PROVEN'
    elif max_receipt_at.tzinfo is None:
        raise ValueError('max_receipt_at must be offset-aware')
    elif max_receipt_at > asof:
        errors.append('RECEIPT_ARRIVED_AFTER_ASOF')
        provenance = 'LATE_RECEIPT'
    else:
        provenance = 'RECEIPT_BOUND_ONLY; individual row coverage unverified'
    return {
        'verdict': 'INVALID' if errors else 'STRUCTURAL_PASS_WITH_WARNINGS' if warnings else 'STRUCTURAL_PASS',
        'market': market, 'asof': asof.isoformat(),
        'effective_cutoff': effective.isoformat(),
        'label': label.isoformat() if label else None,
        'selection_window_end': selection_dt.isoformat() if selection_dt else None,
        'receipt_provenance': provenance,
        'errors': errors, 'warnings': warnings,
        'note':'Structural checks alone cannot establish contemporaneous receipt availability or trade executability'
    }


def main() -> int:
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--universe-json', type=Path, required=True)
    p.add_argument('--asof', required=True, help='ISO8601 datetime with timezone offset')
    p.add_argument('--max-receipt-at', help='Optional latest verified received-at ISO8601')
    a=p.parse_args()
    doc=json.loads(a.universe_json.read_text(encoding='utf-8'))
    out=analyse_universe(doc,datetime.fromisoformat(a.asof),
        max_receipt_at=datetime.fromisoformat(a.max_receipt_at) if a.max_receipt_at else None)
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 2 if out['verdict']=='INVALID' else 3 if out['receipt_provenance']=='NOT_RECEIPT_PROVEN' else 0

if __name__=='__main__':
    raise SystemExit(main())
