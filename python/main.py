import json
import pathlib
import time

import polars as pl
from websockets.sync.client import connect

LAKE_DIR = pathlib.Path(__file__).parent / "lake"

# Without explicit schemas, polars infers each column's type from the data.
# A batch in which a field is always missing (e.g. no post has `langs`) would
# then get the type `Null`, and files of the same table would end up with
# different schemas randomly.
SCHEMAS = {
    "app.bsky.feed.like": {
        "did": pl.String,
        "time_us": pl.Int64,
        "operation": pl.String,
        "rkey": pl.String,
        "created_at": pl.String,
        "subject_uri": pl.String,
    },
    "app.bsky.feed.post": {
        "did": pl.String,
        "time_us": pl.Int64,
        "operation": pl.String,
        "rkey": pl.String,
        "created_at": pl.String,
        "text": pl.String,
        "langs": pl.List(pl.String),
    },
}


def main():
    for collection in SCHEMAS:
        (LAKE_DIR / collection).mkdir(parents=True, exist_ok=True)

    # Writing a file per event would produce a huge number of tiny files, so we
    # collect rows in memory and write one file per collection every 5 seconds.
    buffers = {collection: [] for collection in SCHEMAS}
    last_flush = time.time()

    with connect(
        "wss://jetstream1.us-east.bsky.network/subscribe"
        "?wantedCollections=app.bsky.feed.like&wantedCollections=app.bsky.feed.post"
    ) as socket:
        while True:
            event = json.loads(socket.recv())
            if event["kind"] != "commit":
                continue

            commit = event["commit"]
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

            buffers[commit["collection"]].append(row)

            if time.time() - last_flush >= 5:
                for collection, rows in buffers.items():
                    pl.DataFrame(rows, schema=SCHEMAS[collection]).write_parquet(
                        LAKE_DIR / collection / f"{time.time_ns()}.parquet"
                    )
                    rows.clear()

                last_flush = time.time()


if __name__ == "__main__":
    main()
