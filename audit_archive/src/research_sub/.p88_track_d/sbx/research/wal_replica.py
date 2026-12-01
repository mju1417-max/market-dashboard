#!/usr/bin/env python3
"""88차 트랙D 샌드박스용 스텁 — 복제본 동기화는 이 시험이 측정 대상이 아니다."""
import json, sys
print(json.dumps({"status": "skipped", "reason": "sandbox_split_test", "cutoff": {}, "cutoff_gate": {}}))
sys.exit(0)
