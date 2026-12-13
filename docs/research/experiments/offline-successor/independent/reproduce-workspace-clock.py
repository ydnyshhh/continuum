import sys
import time
from pathlib import Path
from unittest.mock import patch

import measure_workspace

from continuum import orchestration
from continuum.config import RunConfig
from continuum.jobs import JobRegistry

offset_ns = 0


class InjectedRealtimeRegistry(JobRegistry):
    def __init__(self, directory):
        super().__init__(directory, clock_ns=lambda: time.time_ns() + offset_ns)

    def _event(self, db, campaign, kind, **kwargs):
        global offset_ns
        if kind == "committing" and offset_ns == 0:
            offset_ns = -2_000_000_000
        super()._event(db, campaign, kind, **kwargs)


output = Path(sys.argv[1])
output.mkdir()
try:
    with patch.object(orchestration, "JobRegistry", InjectedRealtimeRegistry):
        measure_workspace.measure(output, RunConfig(repeats=2), workers=1)
except RuntimeError as error:
    assert str(error) == "durable lease clocks cannot measure this trial", repr(error)
    assert offset_ns == -2_000_000_000
    print("Exact benchmark gate reproduced by injected -2s realtime step:", str(error), flush=True)
else:
    raise AssertionError("benchmark accepted a negative duration")
