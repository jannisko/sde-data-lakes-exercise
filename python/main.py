import json
import pathlib

from websockets.sync.client import connect

LAKE_DIR = pathlib.Path(__file__).parent.joinpath("lake")


def main():

    LAKE_DIR.mkdir(exist_ok=True)

    with connect("wss://jetstream1.us-east.bsky.network/subscribe") as socket:
        while True:
            event = json.loads(socket.recv())
            print(event)


if __name__ == "__main__":
    main()
