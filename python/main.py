import json
import pathlib

from websockets.sync.client import connect

LAKE_DIR = pathlib.Path(__file__).parent.joinpath("lake")


def main():
    LAKE_DIR.mkdir(exist_ok=True)

    with connect("wss://jetstream1.us-east.bsky.network/subscribe") as socket:
        while True:
            event = json.loads(socket.recv())

            # Besides commits (records being created, updated or deleted in a
            # user's repository), the stream also contains `identity` and
            # `account` events, which we are not interested in.
            if event["kind"] != "commit":
                continue

            print(event["commit"]["collection"])


if __name__ == "__main__":
    main()
