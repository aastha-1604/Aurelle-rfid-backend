import csv
import json
import math
import random
import time

from pathlib import Path
from datetime import datetime, timezone
from urllib.request import urlopen
from uuid import uuid4


# ============================================================
# 1. CONFIGURATION
# ============================================================

API_BASE = "http://127.0.0.1:8001"

OBSERVATION_URL = API_BASE + "/api/rtls/observations"

HEALTH_URL = API_BASE + "/api/rfid/health"

INVENTORY_URL = API_BASE + "/api/inventory/present"

BASE_DIR = Path(__file__).resolve().parent.parent

DATA_DIR = BASE_DIR / "data"

OUTPUT_FILE = DATA_DIR / "rtls_calibration.csv"

COLLECTION_SECONDS = 20

SETTLE_SECONDS = 2

POLL_INTERVAL = 0.25

MIN_OBSERVATIONS = 15

ZONES = ["NORTH", "SOUTH", "EAST", "WEST"]


# ============================================================
# 2. DATASET COLUMNS
# ============================================================

CSV_FIELDS = [
    "session_id",
    "capture_id",
    "observation_id",
    "timestamp",
    "epc",
    "antenna",
    "rssi",
    "frequency",
    "read_count",
    "reader_id",
    "zone"
]


# ============================================================
# 3. API COMMUNICATION
# ============================================================

def get_json(url):

    with urlopen(url, timeout=3) as response:

        return json.loads(
            response.read().decode("utf-8")
        )


def utc_now():

    return datetime.now(timezone.utc)


def parse_timestamp(value):

    timestamp = datetime.fromisoformat(
        value.replace("Z", "+00:00")
    )

    if timestamp.tzinfo is None:

        raise ValueError(
            "Observation timestamp has no timezone."
        )

    return timestamp.astimezone(timezone.utc)


# ============================================================
# 4. VERIFY READER HEALTH
# ============================================================

def check_reader():

    health = get_json(HEALTH_URL)

    if not health.get("reader_healthy"):

        raise RuntimeError(
            "Reader is unhealthy. "
            "Check RFID bridge and FastAPI backend."
        )

    return health


# ============================================================
# 5. DISPLAY AVAILABLE RFID TAGS
# ============================================================

def show_detected_tags():

    result = get_json(INVENTORY_URL)

    items = result.get("items", [])

    print("\nCurrently detected RFID tags:")
    print("-" * 60)

    for item in items:

        print(
            item.get("epc", ""),
            "|",
            item.get("name", "Unknown"),
            "| RSSI:",
            item.get("rssi")
        )

    if not items:

        print("No RFID tags currently detected.")

    print("-" * 60)


# ============================================================
# 6. CREATE CALIBRATION DATASET
# ============================================================

def initialize_dataset():

    DATA_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    if (
        not OUTPUT_FILE.exists()
        or OUTPUT_FILE.stat().st_size == 0
    ):

        with OUTPUT_FILE.open(
            "w",
            newline="",
            encoding="utf-8"
        ) as file:

            writer = csv.DictWriter(
                file,
                fieldnames=CSV_FIELDS
            )

            writer.writeheader()

        print("Calibration dataset created.")

    else:

        with OUTPUT_FILE.open(
            encoding="utf-8-sig",
            newline=""
        ) as file:

            header = next(csv.reader(file), [])

        if header != CSV_FIELDS:

            raise RuntimeError(
                "Existing calibration CSV has "
                "different columns."
            )

        print("Existing calibration dataset loaded.")


# ============================================================
# 7. SAVE RFID MEASUREMENTS
# ============================================================

def save_measurements(rows):

    with OUTPUT_FILE.open(
        "a",
        newline="",
        encoding="utf-8"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=CSV_FIELDS
        )

        writer.writerows(rows)


# ============================================================
# 8. GET LATEST OBSERVATION ID
# ============================================================

def get_latest_id():

    response = get_json(
        OBSERVATION_URL + "?limit=1"
    )

    return int(
        response.get("latest_id", 0)
    )


# ============================================================
# 9. COLLECT DATA FOR ONE ZONE
# ============================================================

def collect_zone(session_id, target_epc, zone):

    check_reader()

    capture_id = uuid4().hex

    print("\n" + "=" * 60)

    print("COLLECTING ZONE:", zone)

    print("TARGET EPC:", target_epc)

    print("=" * 60)

    print(
        "Keep the tag stationary until collection finishes."
    )

    time.sleep(SETTLE_SECONDS)

    # Ignore measurements recorded before calibration.

    cursor = get_latest_id()

    start_timestamp = utc_now()

    start_clock = time.monotonic()

    end_clock = start_clock + COLLECTION_SECONDS

    end_timestamp = (
        start_timestamp.timestamp()
        + COLLECTION_SECONDS
    )

    # Allow delayed observations to arrive.

    drain_deadline = end_clock + 1.5

    rows = []

    last_display = -1

    while time.monotonic() < drain_deadline:

        check_reader()

        response = get_json(

            OBSERVATION_URL

            + "?after_id="

            + str(cursor)

            + "&limit=5000"
        )

        latest_id = int(
            response.get("latest_id", 0)
        )

        oldest_id = response.get("oldest_id")


        # Check whether the backend restarted.

        if latest_id < cursor:

            raise RuntimeError(
                "Backend restarted during collection."
            )


        # Check for missing observations.

        if (
            oldest_id is not None
            and oldest_id > cursor + 1
        ):

            raise RuntimeError(
                "Observation buffer overflow. "
                "Repeat this capture."
            )

        observations = response.get(
            "observations",
            []
        )

        for observation in observations:

            obs_id = int(
                observation["observation_id"]
            )

            if obs_id <= cursor:

                continue

            cursor = obs_id

            epc = str(
                observation.get("epc") or ""
            ).strip().upper()


            # Collect only the selected RFID tag.

            if epc != target_epc:

                continue

            timestamp = parse_timestamp(
                observation["timestamp"]
            )


            # Exclude readings outside the capture period.

            if timestamp < start_timestamp:

                continue

            if timestamp.timestamp() > end_timestamp:

                continue

            rssi = float(
                observation["rssi"]
            )

            if not math.isfinite(rssi):

                continue


            # Store actual RFID measurements.

            row = {

                "session_id": session_id,

                "capture_id": capture_id,

                "observation_id": obs_id,

                "timestamp": timestamp.isoformat(),

                "epc": epc,

                "antenna": observation.get("antenna"),

                "rssi": rssi,

                "frequency": observation.get("frequency"),

                "read_count": observation.get("read_count"),

                "reader_id": observation.get("reader_id"),

                "zone": zone
            }

            rows.append(row)


        # Display collection progress.

        elapsed = min(
            int(time.monotonic() - start_clock),
            COLLECTION_SECONDS
        )

        if elapsed != last_display:

            print(

                f"Zone: {zone:5s} | "

                f"Time: {elapsed:2d}/"

                f"{COLLECTION_SECONDS}s | "

                f"Samples: {len(rows)}"
            )

            last_display = elapsed

        time.sleep(POLL_INTERVAL)


    # ========================================================
    # VALIDATE COLLECTED MEASUREMENTS
    # ========================================================

    if len(rows) < MIN_OBSERVATIONS:

        raise RuntimeError(

            f"Only {len(rows)} observations collected. "

            "Check tag placement and repeat this zone."
        )

    save_measurements(rows)

    rssi_values = [
        row["rssi"]
        for row in rows
    ]

    average_rssi = (
        sum(rssi_values)
        / len(rssi_values)
    )

    print("\nCOLLECTION COMPLETE")

    print("Zone:", zone)

    print("Observations saved:", len(rows))

    print("Average RSSI:", round(average_rssi, 2))

    print("Minimum RSSI:", min(rssi_values))

    print("Maximum RSSI:", max(rssi_values))

    print("Dataset:", OUTPUT_FILE)

    return len(rows)


# ============================================================
# 10. DISPLAY DATASET SUMMARY
# ============================================================

def show_dataset_summary():

    zone_counts = {
        zone: 0
        for zone in ZONES
    }

    unique_tags = set()

    sessions = set()

    captures = set()

    with OUTPUT_FILE.open(
        encoding="utf-8-sig",
        newline=""
    ) as file:

        reader = csv.DictReader(file)

        for row in reader:

            zone = row["zone"]

            if zone in zone_counts:

                zone_counts[zone] += 1

            unique_tags.add(row["epc"])

            sessions.add(row["session_id"])

            captures.add(row["capture_id"])

    print("\n" + "=" * 60)

    print("AURELLE RTLS DATASET SUMMARY")

    print("=" * 60)

    for zone, count in zone_counts.items():

        print(
            f"{zone:6s}: {count} observations"
        )

    print(
        "Total observations:",
        sum(zone_counts.values())
    )

    print("Unique RFID tags:", len(unique_tags))

    print("Calibration sessions:", len(sessions))

    print("Zone captures:", len(captures))

    print("Dataset location:", OUTPUT_FILE)

    print("=" * 60)


# ============================================================
# 11. MAIN PROGRAM
# ============================================================

def main():

    print("=" * 60)

    print("       AURELLE RTLS CALIBRATION SYSTEM")

    print("=" * 60)

    initialize_dataset()

    check_reader()

    print("\nRFID reader is healthy.")

    while True:

        show_detected_tags()

        target_epc = input(

            "\nEnter EPC of the tag for calibration "

            "(or Q to finish): "

        ).strip().upper()

        if target_epc == "Q":

            break

        if not target_epc:

            print("Please enter a valid EPC.")

            continue

        session_id = uuid4().hex


        # Randomize zone order to reduce experimental bias.

        zone_order = ZONES.copy()

        random.shuffle(zone_order)

        print("\nCalibration session:", session_id)

        print(
            "Zone order:",
            " -> ".join(zone_order)
        )

        print(
            "Use the same RFID tag throughout this session."
        )

        for zone in zone_order:

            while True:

                print("\n" + "-" * 60)

                print("NEXT ZONE:", zone)

                print(
                    "Physically place the selected "
                    "RFID tag in this zone."
                )

                input(
                    "Press ENTER when ready..."
                )

                try:

                    collect_zone(
                        session_id,
                        target_epc,
                        zone
                    )

                    break

                except Exception as error:

                    print(
                        "\nCOLLECTION FAILED:",
                        error
                    )

                    print(
                        "No data from the failed "
                        "capture will be saved."
                    )

                    retry = input(

                        "Retry this zone? (Y/N): "

                    ).strip().upper()

                    if retry != "Y":

                        print("Calibration stopped.")

                        show_dataset_summary()

                        return

        show_dataset_summary()

        again = input(

            "\nStart another calibration session? "

            "(Y/N): "

        ).strip().upper()

        if again != "Y":

            break

    show_dataset_summary()

    print("\nRTLS calibration completed.")


# ============================================================
# 12. EXECUTION
# ============================================================

if __name__ == "__main__":

    try:

        main()

    except KeyboardInterrupt:

        print(
            "\nCalibration stopped by user."
        )

    except Exception as error:

        print(
            "\nERROR:",
            error
        )