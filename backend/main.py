import asyncio
import csv
import logging
import os
import secrets
import math
import time

from collections import deque
from contextlib import asynccontextmanager, suppress
from datetime import datetime, timezone
from pathlib import Path
from threading import RLock
from typing import List, Optional
from uuid import uuid4

from fastapi import Depends, FastAPI, Header, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field


# ============================================================
# 1. FILE PATHS AND SETTINGS
# ============================================================

BASE_DIR = Path(__file__).resolve().parent.parent

JEWELLERY_CSV = BASE_DIR / "data" / "jewellery_master.csv"

RFID_EVENTS_CSV = BASE_DIR / "data" / "rfid_events.csv"

TRAY_ID = "TRAY001"

PRESENCE_TIMEOUT_SECONDS = 3.0

CHECK_INTERVAL = 0.1

HEARTBEAT_TIMEOUT = 1.5

MAX_OBSERVATION_AGE = 2.0


# ============================================================
# 2. LIVE SYSTEM STATE
# ============================================================

lock = RLock()

inventory = {}

catalogue = {}

latest_events = {}

observations = deque(maxlen=20000)

sequence = 0

last_heartbeat = None

reader_ok = False

stream_ok = False

healthy_since = 0.0

EVENT_FIELDS = [
    "event_id",
    "epc",
    "article_id",
    "tray_id",
    "event_type",
    "timestamp",
    "antenna",
    "rssi"
]

event_fields = EVENT_FIELDS.copy()

logger = logging.getLogger("uvicorn.error")


# ============================================================
# 3. RFID AND RTLS DATA MODELS
# ============================================================

class RFIDTagEvent(BaseModel):

    epc: str

    antenna: int

    rssi: float

    read_count: int = Field(ge=0)

    frequency: Optional[float] = None

    timestamp: Optional[datetime] = None

    reader_id: str = "READER_001"


class RFIDBatch(BaseModel):

    reader_id: str = "READER_001"

    reader_ok: bool

    stream_ok: bool = True

    observations: List[RFIDTagEvent] = Field(
        default_factory=list
    )


# ============================================================
# 4. UTILITY FUNCTIONS
# ============================================================

def utc_now():

    return datetime.now(timezone.utc)


def clean(value):

    return str(value or "").strip()


# ============================================================
# 5. SAFELY READ HISTORICAL RFID EVENTS
# ============================================================

def read_events():

    with RFID_EVENTS_CSV.open(
        encoding="utf-8-sig",
        newline=""
    ) as f:

        for row in csv.DictReader(f):

            epc = clean(row.get("epc")).upper()

            # Skip incomplete historical records.
            # Prevent NoneType strip errors.

            if (
                not epc
                or not clean(row.get("event_type"))
                or not clean(row.get("timestamp"))
            ):

                continue

            yield {
                **{
                    k: v or ""
                    for k, v in row.items()
                    if k is not None
                },
                "epc": epc
            }


# ============================================================
# 6. LOAD JEWELLERY MASTER AND EVENT HISTORY
# ============================================================

def load_files():

    global event_fields

    catalogue.clear()

    latest_events.clear()

    with JEWELLERY_CSV.open(
        encoding="utf-8-sig",
        newline=""
    ) as f:

        rows = sorted(
            csv.DictReader(f),
            key=lambda r: clean(r.get("article_id"))
        )

    for row in rows:

        epc = clean(row.get("epc")).upper()

        article_id = clean(row.get("article_id"))

        # Safely handle missing values.

        if not epc or not article_id:

            logger.warning(
                "Skipping catalogue row with missing EPC "
                "or article ID"
            )

            continue

        if epc in catalogue:

            raise ValueError(
                "Duplicate EPC in jewellery_master.csv: "
                + epc
            )

        catalogue[epc] = {

            "article_id": article_id,

            "name": clean(row.get("name")),

            "article_type": clean(
                row.get("article_type")
            ),

            "metal": clean(row.get("metal")),

            "purity": clean(row.get("purity")),

            "stone": clean(row.get("stone")),

            "weight": float(row["weight"]),

            "slot_index": len(catalogue)
        }


    # Initialize RFID event file only when necessary.

    RFID_EVENTS_CSV.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    if (
        not RFID_EVENTS_CSV.exists()
        or RFID_EVENTS_CSV.stat().st_size == 0
    ):

        with RFID_EVENTS_CSV.open(
            "w",
            encoding="utf-8",
            newline=""
        ) as f:

            csv.DictWriter(
                f,
                fieldnames=EVENT_FIELDS
            ).writeheader()


    # Preserve the existing CSV column order.

    with RFID_EVENTS_CSV.open(
        encoding="utf-8-sig",
        newline=""
    ) as f:

        event_fields = (
            csv.DictReader(f).fieldnames or []
        )

    if not {
        "epc",
        "event_type",
        "timestamp"
    }.issubset(event_fields):

        raise ValueError(
            "Invalid header in rfid_events.csv; "
            "preserve the file and check its columns."
        )


    # Load latest valid event for each EPC.

    for row in read_events():

        latest_events[row["epc"]] = row

    logger.info(
        "Jewellery articles loaded: %s",
        len(catalogue)
    )

    logger.info(
        "Latest RFID events loaded: %s",
        len(latest_events)
    )


# ============================================================
# 7. SAVE RFID STATE TRANSITIONS
# ============================================================

def save_event(item, event_type, timestamp):

    epc = item["epc"]

    row = dict(

        event_id="EVT_" + uuid4().hex,

        epc=epc,

        article_id=catalogue.get(
            epc, {}
        ).get("article_id", ""),

        tray_id=TRAY_ID,

        event_type=event_type,

        timestamp=timestamp.isoformat(),

        antenna=item["antenna"],

        rssi=item["rssi"]
    )

    with RFID_EVENTS_CSV.open(
        "a",
        encoding="utf-8",
        newline=""
    ) as f:

        csv.DictWriter(
            f,
            fieldnames=event_fields,
            extrasaction="ignore"
        ).writerow(row)

    latest_events[epc] = row


# ============================================================
# 8. READER HEALTH MONITORING
# ============================================================

def healthy(clock):

    return (
        reader_ok
        and stream_ok
        and last_heartbeat is not None
        and clock - last_heartbeat <= HEARTBEAT_TIMEOUT
    )


def set_health(ok, stream, clock):

    global last_heartbeat
    global reader_ok
    global stream_ok
    global healthy_since

    was_healthy = healthy(clock)

    last_heartbeat = clock

    reader_ok = ok

    stream_ok = stream

    if healthy(clock) and not was_healthy:

        healthy_since = clock


def health_info():

    clock = time.monotonic()

    return dict(

        reader_healthy=healthy(clock),

        reader_reported_ok=reader_ok,

        stream_ok=stream_ok,

        heartbeat_age_seconds=(

            None

            if last_heartbeat is None

            else round(
                clock - last_heartbeat,
                3
            )
        ),

        presence_timeout_seconds=
            PRESENCE_TIMEOUT_SECONDS
    )


# ============================================================
# 9. PROCESS RFID OBSERVATIONS
# ============================================================

def ingest(event, now, clock):

    global sequence

    epc = clean(event.epc).upper()


    # Validate RFID information.

    if not epc or not math.isfinite(event.rssi):

        return False

    if (
        event.frequency is not None
        and not math.isfinite(event.frequency)
    ):

        return False


    # Preserve original observation timestamp.

    ts = event.timestamp or now

    if ts.tzinfo is None:

        ts = ts.replace(
            tzinfo=timezone.utc
        )

    ts = ts.astimezone(timezone.utc)

    age = (now - ts).total_seconds()


    # Reject excessively delayed observations.

    if age > MAX_OBSERVATION_AGE or age < -1:

        return False

    ts = min(ts, now)

    item = inventory.get(epc)


    # Reject out-of-order observations.

    if item is not None:

        if ts < item["last_seen"]:

            return False

        if (
            item["status"] == "absent"
            and ts <= item["removed_at"]
        ):

            return False


    # Detect new placement or re-placement.

    placed = (
        item is None
        or item["status"] == "absent"
    )

    if placed:

        item = dict(

            epc=epc,

            status="present",

            first_seen=ts,

            read_count=0,

            zone="UNKNOWN"
        )


    # Update live RFID metadata.

    item.update(

        antenna=event.antenna,

        rssi=event.rssi,

        frequency=event.frequency,

        reader_id=event.reader_id,

        last_seen=ts,

        last_clock=clock - max(age, 0)
    )

    item["read_count"] += event.read_count


    # Update event timestamp only during placement.

    if placed:

        save_event(

            item,

            "PLACED_ON_TRAY",

            ts
        )

    inventory[epc] = item


    # ========================================================
    # RTLS OBSERVATION BUFFER
    # ========================================================

    sequence += 1

    observations.append(

        dict(

            observation_id=sequence,

            epc=epc,

            antenna=event.antenna,

            rssi=event.rssi,

            frequency=event.frequency,

            read_count=event.read_count,

            timestamp=ts.isoformat(),

            reader_id=event.reader_id
        )
    )

    return True


# ============================================================
# 10. OPTIMIZED PRESENCE ENGINE
# ============================================================

def update_presence():

    with lock:

        clock = time.monotonic()


        # Prevent false removals during reported faults.

        if not healthy(clock):

            return


        # Allow recovery after communication interruption.

        if (
            clock - healthy_since
            < PRESENCE_TIMEOUT_SECONDS
        ):

            return


        # Check every detected article independently.

        for item in inventory.values():

            if (
                item["status"] == "present"

                and clock - item["last_clock"]
                >= PRESENCE_TIMEOUT_SECONDS
            ):

                now = utc_now()

                save_event(

                    item,

                    "REMOVED_FROM_TRAY",

                    now
                )

                item.update(

                    status="absent",

                    zone="UNKNOWN",

                    removed_at=now
                )


# ============================================================
# 11. CONTINUOUS BACKGROUND MONITORING
# ============================================================

async def monitor():

    while True:

        try:

            await asyncio.to_thread(
                update_presence
            )

        except Exception:

            logger.exception(
                "Presence monitor error"
            )

        await asyncio.sleep(
            CHECK_INTERVAL
        )


# ============================================================
# 12. FASTAPI STARTUP AND SHUTDOWN
# ============================================================

@asynccontextmanager
async def lifespan(app):

    load_files()

    task = asyncio.create_task(
        monitor()
    )

    try:

        yield

    finally:

        task.cancel()

        with suppress(asyncio.CancelledError):

            await task


# ============================================================
# 13. FASTAPI APPLICATION
# ============================================================

app = FastAPI(

    title="Smart Jewellery RFID API",

    version="2.2",

    lifespan=lifespan
)

if __package__:
    from .rtls_routes import router as rtls_router
else:
    from rtls_routes import router as rtls_router

app.include_router(rtls_router)


# ============================================================
# 14. CORS CONFIGURATION
# ============================================================

app.add_middleware(

    CORSMiddleware,

    allow_origins=["*"],

    allow_methods=["*"],

    allow_headers=["*"]
)


# ============================================================
# 15. ROOT ENDPOINT
# ============================================================

@app.get("/")
def root():

    return {

        "message":
            "Smart Jewellery RFID API is running",

        "version": "2.2"
    }


# ============================================================
# 16. OPTIMIZED BATCH RFID ENDPOINT
# ============================================================

def require_rfid_api_key(
    x_api_key: Optional[str] = Header(default=None, alias="X-API-Key")
):
    # Local development remains compatible when no key is configured.
    # Cloud ingestion fails closed even when the secret is missing.
    expected = os.environ.get("AURELLE_RFID_API_KEY", "").strip()
    required = (
        os.environ.get("RENDER", "").lower() == "true"
        or os.environ.get("AURELLE_REQUIRE_API_KEY", "").lower() == "true"
    )
    if not expected:
        if required:
            raise HTTPException(status_code=503, detail="RFID ingestion key not configured")
        return
    if not x_api_key or not secrets.compare_digest(
        x_api_key.encode("utf-8"), expected.encode("utf-8")
    ):
        raise HTTPException(status_code=401, detail="Invalid or missing RFID API key")


@app.post("/api/rfid/tag-batch", dependencies=[Depends(require_rfid_api_key)])
def receive_batch(batch: RFIDBatch):

    with lock:

        now = utc_now()

        clock = time.monotonic()

        accepted = sum(

            ingest(event, now, clock)

            for event in batch.observations
        )

        set_health(

            batch.reader_ok,

            batch.stream_ok
            and accepted == len(batch.observations),

            clock
        )

        return {

            "success": True,

            "accepted": accepted,

            "ignored":
                len(batch.observations) - accepted
        }


# ============================================================
# 17. ORIGINAL SINGLE RFID EVENT ENDPOINT
# ============================================================

@app.post("/api/rfid/tag-event", dependencies=[Depends(require_rfid_api_key)])
def receive_tag(event: RFIDTagEvent):

    with lock:

        now = utc_now()

        ok = ingest(

            event,

            now,

            time.monotonic()
        )

        return dict(

            success=ok,

            epc=clean(event.epc).upper(),

            status="present" if ok else "ignored",

            timestamp=now.isoformat()
        )


# ============================================================
# 18. READER HEALTH ENDPOINT
# ============================================================

@app.get("/api/rfid/health")
def get_health():

    with lock:

        return health_info()


# ============================================================
# 19. SERIALIZE INVENTORY DATA
# ============================================================

def public_item(item):

    result = {

        k: v

        for k, v in item.items()

        if k not in (

            "last_clock",

            "removed_at"
        )
    }

    for k in (

        "first_seen",

        "last_seen"
    ):

        result[k] = result[k].isoformat()

    result["stale"] = not healthy(
        time.monotonic()
    )

    return result


# ============================================================
# 20. GET ALL DETECTED RFID TAGS
# ============================================================

@app.get("/api/inventory")
def get_inventory():

    with lock:

        return [

            public_item(item)

            for item in inventory.values()
        ]


# ============================================================
# 21. GET CURRENTLY PRESENT JEWELLERY
# ============================================================

@app.get("/api/inventory/present")
def get_present_inventory():

    with lock:

        items = []

        for epc, item in inventory.items():

            if item["status"] != "present":

                continue

            meta = catalogue.get(

                epc,

                dict(

                    article_id=None,

                    name="Unregistered Tag",

                    article_type=None,

                    metal=None,

                    purity=None,

                    stone=None,

                    weight=None,

                    slot_index=None
                )
            )

            items.append({

                **public_item(item),

                **meta
            })


        # Preserve stable catalogue ordering.

        items.sort(

            key=lambda x: (

                x["slot_index"] is None,

                x["slot_index"] or 0,

                x["epc"]
            )
        )

        return dict(

            count=len(items),

            items=items,

            registered_count=sum(

                x["article_id"] is not None

                for x in items
            ),

            **health_info()
        )


# ============================================================
# 22. COMPLETE RFID EVENT HISTORY
# ============================================================

@app.get("/api/events")
def get_events():

    with lock:

        events = list(
            read_events()
        )

        return dict(

            count=len(events),

            events=events
        )


# ============================================================
# 23. LATEST RFID EVENTS
# ============================================================

@app.get("/api/events/latest")
def get_latest_events():

    with lock:

        return dict(

            count=len(latest_events),

            events=dict(latest_events)
        )


# ============================================================
# 24. RTLS OBSERVATIONS FOR ML TRAINING
# ============================================================

@app.get("/api/rtls/observations")
def get_observations(

    after_id: int = 0,

    limit: int = Query(
        500,
        ge=1,
        le=5000
    )
):

    with lock:

        items = [

            o for o in observations

            if o["observation_id"] > after_id

        ][:limit]

        return dict(

            count=len(items),

            observations=items,

            oldest_id=(

                observations[0]["observation_id"]

                if observations

                else None
            ),

            latest_id=sequence
        )