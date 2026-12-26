"""The Score Alerts with True Labels page: the score of a whole day with many faults.
Run test_a_pipeline_day.yaml first, with this file and pipeline_under_test.py beside it.
"""

from pipeline_under_test import find_surges, read_lines, score

alerts = find_surges(read_lines("output/data"))
result = score(alerts, read_lines("output/labels"))
print(len(alerts), "alerts")
for name, value in result.items():
    print(f"{name}: {value:.2f}")
