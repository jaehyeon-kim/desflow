"""The own process of a sink whose run is measured.

It does what `desflow.connectors.egress._worker` does, and listens to two signals of the run:
the first notes the processor time, and the second begins the profile and then ends it. It
then leaves the time between the first two notes and the steps in a file.
"""

import cProfile
import os
import pickle
import signal
import time
from pathlib import Path
from typing import Any, List

from desflow.connectors.egress import _worker
from desflow.profile.groups import steps_of


def main(fd: int) -> None:
    """Runs a sink in this process, as `_worker.main` does.

    Args:
        fd: The file descriptor of the connection to the run.
    """
    folder = Path(os.environ["DESFLOW_PROFILE_FOLDER"])
    marks: List[float] = []
    profiles: List[cProfile.Profile] = []

    def mark(*_: Any) -> None:
        marks.append(time.process_time())

    def switch(*_: Any) -> None:
        if not profiles:
            profiles.append(cProfile.Profile())
            profiles[0].enable()
            return
        profiles[0].disable()
        found = marks[1] - marks[0], steps_of(profiles[0], waits=False)
        # Under another name first, so that the run never reads half of it
        half = folder / f"sink-{os.getpid()}.half"
        half.write_bytes(pickle.dumps(found))
        half.rename(half.with_suffix(".pickle"))

    signal.signal(signal.SIGUSR1, mark)
    signal.signal(signal.SIGUSR2, switch)
    _worker.main(fd)
