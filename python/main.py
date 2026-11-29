import json
import pathlib

from websockets.sync.client import connect

LAKE_DIR = pathlib.Path(__file__).parent.joinpath("lake")


def main():
    LAKE_DIR.mkdir(exist_ok=True)

    with connect(
        "wss://jetstream1.us-east.bsky.network/subscribe"
        "?wantedCollections=app.bsky.feed.like&wantedCollections=app.bsky.feed.post"
    ) as socket:
        while True:
            event = json.loads(socket.recv())

            if event["kind"] != "commit":
                continue

            commit = event["commit"]

            # Delete events carry no record, and records may omit optional
            # fields. Using `.get` turns all of these into `None`.
            record = commit.get("record", {})

            row = {
                "did": event["did"],
                "time_us": event["time_us"],
                "operation": commit["operation"],
                "rkey": commit["rkey"],
                "created_at": record.get("createdAt"),
            }
            if commit["collection"] == "app.bsky.feed.like":
                row["subject_uri"] = record.get("subject", {}).get("uri")
            else:
                row["text"] = record.get("text")
                row["langs"] = record.get("langs")

            print(commit["collection"], row)


if __name__ == "__main__":
    main()
