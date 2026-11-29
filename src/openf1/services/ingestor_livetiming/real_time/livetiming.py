"""Runs the fastf1_livetiming recorder with a fixed SignalR Core message handler.

Use it like the original module: `python -m <this module> save <file> <topics...> --auth`.

The original handler ignores every message received in the 5 seconds after a (re)connection.
The response to the Subscribe call (the current state of every topic: DriverList, TimingData,
TimingAppData...) arrives in that window, so it was always dropped. An ingestor started while a
session is in progress then never gets the driver list and misses the current positions.

The snapshot is now kept, but only on the first connection of the process, when the processing
state is empty. On a reconnection it would be processed again on top of the existing state:
`PitOut: false` marks every lap in progress as an out lap, and `LastLapTime` puts the previous lap
time on the lap in progress. Streamed messages are still ignored in the 5 seconds after a
(re)connection, as before.

The snapshot lines used to be written with an empty timestamp, which left `date` empty on the
documents built from them (position, intervals...). They now get the time they were received.
"""

import json
import runpy
import time
from datetime import datetime, timezone

from fastf1_livetiming.signalrcore.client import SignalRCoreClient
from signalrcore.messages.completion_message import CompletionMessage


def _on_message(self, msg: list | CompletionMessage):
    if isinstance(msg, CompletionMessage):
        if getattr(self, "_snapshot_taken", False):
            return
        self._snapshot_taken = True
    elif time.time() - self._connection_start_time < 5:
        return

    self._t_last_message = time.time()
    self._has_received_message = True

    if isinstance(msg, CompletionMessage):
        received = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        formatted = "\n".join(
            str([key, json.dumps(value), received]) for key, value in msg.result.items()
        )
    elif isinstance(msg, list):
        formatted = str(msg)
    else:
        return

    try:
        self._output_file.write(formatted + "\n")
        self._output_file.flush()
    except Exception:
        self.logger.exception("Exception while writing message to file")


SignalRCoreClient._on_message = _on_message

if __name__ == "__main__":
    runpy.run_module("fastf1_livetiming", run_name="__main__", alter_sys=True)
