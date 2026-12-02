import time
import requests

# FastAPI endpoint
API_URL = "http://127.0.0.1:8001/api/rfid/tag-event"

# All 25 jewellery EPCs
EPCS = [
    "0000000000000001",
    "0000000000000002",
    "0000000000000003",
    "0000000000000004",
    "0000000000000005",
    "0000000000000006",
    "0000000000000007",
    "0000000000000008",
    "0000000000000009",
    "000000000000000A",
    "000000000000000B",
    "000000000000000C",
    "000000000000000D",
    "000000000000000E",
    "000000000000000F",
    "0000000000000010",
    "0000000000000011",
    "0000000000000012",
    "0000000000000013",
    "0000000000000014",
    "0000000000000015",
    "0000000000000016",
    "0000000000000017",
    "0000000000000018",
    "0000000000000019",
]


print("RFID simulator started")
print("Total registered tags:", len(EPCS))
print("Expected present tags: 24")
print("Press Ctrl+C to stop.\n")


try:

    while True:

        for epc in EPCS:

            payload = {
                "epc": epc,
                "antenna": 1,
                "rssi": -45,
                "read_count": 1
            }

            try:

                response = requests.post(
                    API_URL,
                    json=payload,
                    timeout=2
                )

                if response.ok:
                    print(f"READ  {epc}")

                else:
                    print(
                        f"ERROR {epc}: "
                        f"{response.status_code} {response.text}"
                    )

            except requests.RequestException as error:

                print(
                    f"Connection error for {epc}: {error}"
                )

        # Wait one second before starting the next
        # simulated RFID inventory cycle.
        time.sleep(1)


except KeyboardInterrupt:

    print("\nRFID simulator stopped.")