import json
import pathlib
import time
from collections import Counter

from websockets.sync.client import connect

LAKE_DIR = pathlib.Path(__file__).parent.joinpath("lake")


def main():
    LAKE_DIR.mkdir(exist_ok=True)

    with connect("wss://jetstream1.us-east.bsky.network/subscribe") as socket:
        while True:
            counts = Counter()
            latest_time_us = 0

            for _ in range(1000):
                event = json.loads(socket.recv())

                latest_time_us = event["time_us"]

                if event["kind"] != "commit":
                    continue

                counts[event["commit"]["collection"]] += 1

            for collection, count in counts.most_common(5):
                print(f"{collection}: {count / counts.total():.1%}")

            # Comparing the latest event time to our clock tells us how far
            # behind the live network we are.
            latency = time.time() - latest_time_us / 1_000_000
            print(f"latency: {latency:.2f}s\n")

            # The stream does not skip events when we are sleeping, so the
            # next loop will have to catch up and might fall behind
            time.sleep(5)


if __name__ == "__main__":
    main()
