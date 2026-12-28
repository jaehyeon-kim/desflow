"""Input files with a cell that cannot be used are refused with the place."""

import pytest

from desflow.analysis.fit import read_column
from desflow.mining.readers import read_log


def test_fit_names_the_line_of_a_cell_that_is_too_long(tmp_path):
    path = tmp_path / "times.csv"
    path.write_text("seconds\n1\n" + "x" * 200_000 + "\n2\n")
    with pytest.raises(ValueError, match="times.csv, line 3: field larger"):
        read_column(path, "seconds")


@pytest.mark.parametrize("moment", ["9999-12-31T23:59:59", "0001-01-01T00:00:00+00:00"])
def test_a_time_that_stands_for_never_is_refused(tmp_path, moment):
    zone = "+00:00" if moment.endswith("+00:00") else ""
    path = tmp_path / "log.csv"
    path.write_text(
        "case_id,activity,start_time,end_time\n"
        f"a,pack,2026-03-02T09:00:00{zone},{moment}\n"
    )
    with pytest.raises(ValueError, match="is not the time of an activity"):
        read_log(path)
