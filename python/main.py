import json
import pathlib
from collections import Counter

from websockets.sync.client import connect

LAKE_DIR = pathlib.Path(__file__).parent.joinpath("lake")


def main():
    LAKE_DIR.mkdir(exist_ok=True)

    with connect("wss://jetstream1.us-east.bsky.network/subscribe") as socket:
        while True:
            counts = Counter()

            for _ in range(1000):
                event = json.loads(socket.recv())
                if event["kind"] != "commit":
                    continue

                counts[event["commit"]["collection"]] += 1

            for collection, count in counts.most_common(5):
                print(f"{collection}: {count / counts.total():.1%}")
            print()


if __name__ == "__main__":
    main()
