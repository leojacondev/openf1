from copy import deepcopy
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Iterator

import pytz

from openf1.services.ingestor_livetiming.core.objects import (
    Collection,
    Document,
    Message,
)
from openf1.util.misc import to_datetime


@dataclass(eq=False)
class Pit(Document):
    meeting_key: int
    session_key: int
    lap_number: int
    driver_number: int
    date: datetime | None
    pit_duration: float | None  # deprecated, same as 'lane_duration'
    lane_duration: float | None
    stop_duration: float | None

    @property
    def unique_key(self) -> tuple:
        return (self.session_key, self.lap_number, self.driver_number)


@dataclass
class PitCollection(Collection):
    name = "pit"
    # TimingData (InPit) publishes the stop when the car enters the pit lane, as the official feed
    # does; SessionInfo tells whether lap numbers are offset by one (race)
    source_topics = {
        "PitLaneTimeCollection",
        "PitStop",
        "PitStopSeries",
        "TimingData",
        "SessionInfo",
    }
    pits: dict = field(default_factory=dict)

    _pitstop_last_lap = None
    _pitstopseries_last_lap = None
    is_session_a_race: bool = False
    _in_pit: dict = field(default_factory=dict)  # driver -> last InPit value seen
    _laps_done: dict = field(default_factory=dict)  # driver -> NumberOfLaps
    # Outside races: driver -> (date, lap_number) of the last pit entry seen, used when the
    # duration arrives on exit, so that date and lap_number are the entry's, as in races
    _entries: dict = field(default_factory=dict)

    def _merge(self, pit: "Pit", overwrite: bool = False) -> "Pit | None":
        """Merges into the stop published at pit entry.

        Returns the document to publish, or None when nothing changed. The entry date is kept.
        Only PitStop overwrites durations; the fallback topics fill the ones still missing, as
        they used to apply only when no stop was known.
        """
        old = self.pits.get(pit.unique_key)
        if old is None:
            self.pits[pit.unique_key] = pit
            return pit
        changed = False
        for attr in ("pit_duration", "lane_duration", "stop_duration"):
            value = getattr(pit, attr)
            if (
                value is not None
                and getattr(old, attr) != value
                and (overwrite or getattr(old, attr) is None)
            ):
                setattr(old, attr, value)
                changed = True
        if old.date is None and pit.date is not None:
            old.date = pit.date
            changed = True
        return old if changed else None

    def _entry_of(
        self, driver_number: int, exit_date: datetime, lane_duration: float, lap: int
    ) -> tuple[datetime, int]:
        """Date and lap of the pit entry for a duration received on exit, outside races.

        Uses the entry seen in TimingData when it matches the duration (it falls within a
        minute of exit - duration); otherwise the date is estimated as exit - duration and
        the lap is the one F1 sent.
        """
        entry = self._entries.pop(driver_number, None)
        estimated = exit_date - timedelta(seconds=lane_duration)
        if entry is not None and abs((entry[0] - estimated).total_seconds()) < 60:
            return entry
        return estimated, lap

    def _process_timing_data(self, message: Message) -> Iterator["Pit"]:
        lines = message.content.get("Lines")
        if not isinstance(lines, dict):
            return
        for driver_number, data in lines.items():
            try:
                driver_number = int(driver_number)
            except Exception:
                continue
            if not isinstance(data, dict):
                continue
            if isinstance(data.get("NumberOfLaps"), int):
                self._laps_done[driver_number] = data["NumberOfLaps"]
            if "InPit" not in data:
                continue
            in_pit = bool(data["InPit"])
            was = self._in_pit.get(driver_number)
            self._in_pit[driver_number] = in_pit
            # Only the transition out -> in. The first state seen (snapshot) is not a stop:
            # cars that retired in the garage would show up as stopping. Stops are published at
            # entry only in races (sprints included, SessionInfo type "Race"): in practice and
            # qualifying most entries are returns to the garage, which F1 never closes with a
            # duration, so there the entry is only remembered for when a duration arrives.
            if (
                was is not False
                or not in_pit
                or data.get("Retired")
                or data.get("Stopped")
            ):
                continue
            laps_done = self._laps_done.get(driver_number)
            if laps_done is None:
                continue
            lap_number = laps_done + 1 if self.is_session_a_race else laps_done
            if not self.is_session_a_race:
                self._entries[driver_number] = (message.timepoint, lap_number)
                continue
            merged = self._merge(
                Pit(
                    meeting_key=self.meeting_key,
                    session_key=self.session_key,
                    driver_number=driver_number,
                    date=message.timepoint,
                    pit_duration=None,
                    lane_duration=None,
                    stop_duration=None,
                    lap_number=lap_number,
                )
            )
            if merged is not None:
                yield deepcopy(merged)

    def process_message(self, message: Message) -> Iterator[Pit]:
        if message.topic == "SessionInfo":
            try:
                self.is_session_a_race = message.content["Type"].lower() == "race"
            except Exception:
                pass
            return
        if message.topic == "TimingData":
            yield from self._process_timing_data(message)
            return
        if message.topic == "PitStop":
            date = message.timepoint

            try:
                driver_number = int(message.content["RacingNumber"])
            except Exception:
                return

            try:
                lap_number = int(message.content["Lap"])
                self._pitstop_last_lap = lap_number
            except Exception:
                lap_number = self._pitstop_last_lap
            if lap_number is None:
                return

            try:
                lane_duration = float(message.content["PitLaneTime"])
            except Exception:
                lane_duration = None

            try:
                stop_duration = float(message.content["PitStopTime"])
            except Exception:
                stop_duration = None

            pit = Pit(
                meeting_key=self.meeting_key,
                session_key=self.session_key,
                driver_number=driver_number,
                date=date,
                pit_duration=lane_duration,
                lane_duration=lane_duration,
                stop_duration=stop_duration,
                lap_number=lap_number,
            )

            merged = self._merge(pit, overwrite=True)
            if merged is not None:
                yield deepcopy(merged)

        # Fallback 1: use collection "PitStopSeries" in case "PitStop" is not available.
        elif message.topic == "PitStopSeries":
            for driver_number, data in message.content["PitTimes"].items():
                try:
                    driver_number = int(driver_number)
                except Exception:
                    continue

                if isinstance(data, dict):
                    data = list(data.values())
                elif not isinstance(data, list):
                    continue

                for pit_info in data:
                    if not isinstance(pit_info, dict):
                        continue

                    if "PitStop" not in pit_info:
                        continue

                    try:
                        timestamp = pit_info["Timestamp"]
                        date = to_datetime(timestamp)
                        date = pytz.utc.localize(date)
                    except Exception:
                        date = None

                    try:
                        lap_number = int(pit_info["PitStop"]["Lap"])
                        self._pitstopseries_last_lap = lap_number
                    except Exception:
                        lap_number = self._pitstopseries_last_lap
                    if lap_number is None:
                        continue

                    try:
                        lane_duration = float(pit_info["PitStop"]["PitLaneTime"])
                    except Exception:
                        lane_duration = None

                    try:
                        stop_duration = float(pit_info["PitStop"]["PitStopTime"])
                    except Exception:
                        stop_duration = None

                    pit = Pit(
                        meeting_key=self.meeting_key,
                        session_key=self.session_key,
                        driver_number=driver_number,
                        date=date,
                        pit_duration=lane_duration,
                        lane_duration=lane_duration,
                        stop_duration=stop_duration,
                        lap_number=lap_number,
                    )
                    merged = self._merge(pit)
                    if merged is not None:
                        yield deepcopy(merged)

        # Fallback 2: use collection "PitLaneTimeCollection" in case "PitStop" and
        # "PitStopSeries" are not available.
        # "PitLaneTimeCollection" has less details and is less accurate.
        elif message.topic == "PitLaneTimeCollection":
            for driver_number, data in message.content["PitTimes"].items():
                try:
                    driver_number = int(driver_number)
                except Exception:
                    continue

                if not isinstance(data, dict):
                    continue

                try:
                    lane_duration = float(data["Duration"])
                except Exception:
                    lane_duration = None

                try:
                    lap_number = int(data["Lap"])
                except Exception:
                    continue
                # Outside races, an entry without a duration is a car leaving the garage
                # (F1 sends Duration ""), not a pit stop: it would stay open forever
                if lane_duration is None and not self.is_session_a_race:
                    continue

                date = message.timepoint
                if not self.is_session_a_race:
                    date, lap_number = self._entry_of(
                        driver_number, message.timepoint, lane_duration, lap_number
                    )

                pit = Pit(
                    meeting_key=self.meeting_key,
                    session_key=self.session_key,
                    driver_number=driver_number,
                    date=date,
                    pit_duration=lane_duration,
                    lane_duration=lane_duration,
                    stop_duration=None,
                    lap_number=lap_number,
                )
                merged = self._merge(pit)
                if merged is not None:
                    yield deepcopy(merged)
