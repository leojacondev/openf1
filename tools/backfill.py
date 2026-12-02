"""Ingests the archived sessions of a season that have ended, while the live ingestor keeps running.

Usage: python tools/backfill.py 2026 [session_key ...]

With session keys, only those sessions are ingested. BACKFILL_DELAY_HOURS (default 3) is how long
after a session ends its archive is considered complete; F1 can leave ArchiveStatus at
"Generating" well after the content is complete, so check LapCount/RaceControlMessages before
lowering it.

Differences from `historical.main ingest-season`:
- Document ids stay apart from the live ingestor's. Both generate _id from the clock in
  milliseconds, unique only within one process: running side by side they collide (E11000) and the
  live ingestor loses data. A large backfill also pushes its counter hours ahead of the clock, so
  collisions go on after it ends. Here ids come from a private range below ID_CEIL (2017 in
  milliseconds), continuing after the previous run.
- One session at a time; an error in one session doesn't stop the others.
- Once a session is ingested from the archive, its documents from the live ingestor are deleted.
  The archive is complete, while live data can have gaps (reconnections, a start mid-session), and
  queries keep the document with the highest _id for each _key, which would be the live one.
- Ingesting a session again replaces its previous archive copy instead of adding another one: the
  new copy has the highest ids, so after it succeeds everything older in the private range goes.

The schedule must be in the database first (f1_scraping.schedule ingest-meetings/ingest-sessions).
"""

import os
import sys
import traceback
from datetime import datetime, timedelta, timezone

from loguru import logger

from openf1.services.ingestor_livetiming.core import objects
from openf1.services.ingestor_livetiming.historical.main import ingest_session
from openf1.util.db import _get_mongo_db_sync

ID_FLOOR, ID_CEIL = 10**12, 15 * 10**11
# F1 publishes the archive of a session some time after it ends
ARCHIVE_DELAY = timedelta(hours=float(os.environ.get("BACKFILL_DELAY_HOURS", "3")))

db = _get_mongo_db_sync()
_next_id = ID_FLOOR
for name in db.list_collection_names():
    top = db[name].find_one(
        {"_id": {"$gte": ID_FLOOR, "$lt": ID_CEIL}},
        sort=[("_id", -1)],
        projection={"_id": 1},
    )
    if top:
        _next_id = max(_next_id, top["_id"] + 1)


def _backfill_id() -> int:
    global _next_id
    _next_id += 1
    assert _next_id < ID_CEIL
    return _next_id - 1


objects._generate_mongo_id_sync = _backfill_id


def main(year: int, session_keys: list[int]):
    cutoff = datetime.now(timezone.utc).replace(tzinfo=None) - ARCHIVE_DELAY
    query = {"year": year, "is_cancelled": False, "date_end": {"$lt": cutoff}}
    if session_keys:
        query["session_key"] = {"$in": session_keys}
    sessions = list(db["sessions"].find(query, sort=[("date_start", 1)]))
    logger.info(f"{len(sessions)} ended sessions in {year}; ids from {_next_id}")
    ok, failed = 0, []
    for s in sessions:
        label = f"{s['session_key']} {s['location']} {s['session_name']}"
        try:
            logger.info(f"ingesting {label}")
            first_id = _next_id
            ingest_session(
                year=year,
                meeting_key=s["meeting_key"],
                session_key=s["session_key"],
                verbose=False,
            )
            live = previous = 0
            for name in db.list_collection_names():
                if name in ("meetings", "sessions"):
                    continue
                coll = db[name]
                live += coll.delete_many(
                    {"session_key": s["session_key"], "_id": {"$gte": ID_CEIL}}
                ).deleted_count
                previous += coll.delete_many(
                    {
                        "session_key": s["session_key"],
                        "_id": {"$gte": ID_FLOOR, "$lt": first_id},
                    }
                ).deleted_count
            if live:
                logger.info(f"{label}: {live} live documents replaced by the archive")
            if previous:
                logger.info(
                    f"{label}: {previous} documents of an older archive copy removed"
                )
            ok += 1
        except Exception:
            logger.error(f"failed {label}:\n{traceback.format_exc(limit=3)}")
            failed.append(label)
    logger.info(f"done: {ok} ok, {len(failed)} failed: {failed}")


if __name__ == "__main__":
    main(int(sys.argv[1]), [int(key) for key in sys.argv[2:]])
