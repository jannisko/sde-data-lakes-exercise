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

    # Compaction runs whenever a new minute (or hour) has started since the
    # last flush. Both are counted since the Unix epoch.
    last_minute = int(time.time()) // 60
    last_hour = int(time.time()) // 3600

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
                now = int(time.time())
                minute = now // 60
                hour = now // 3600

                for collection, rows in buffers.items():
                    directory = LAKE_DIR / collection

                    pl.DataFrame(rows, schema=SCHEMAS[collection]).write_parquet(
                        directory / f"raw_{time.time_ns()}.parquet"
                    )
                    rows.clear()

                    # The file prefixes tell the compaction levels apart, so
                    # each level only merges the files of the level below.
                    if minute != last_minute:
                        raw_files = list(directory.glob("raw_*.parquet"))
                        pl.concat(
                            pl.read_parquet(file) for file in raw_files
                        ).write_parquet(directory / f"minute_{last_minute}.parquet")
                        for file in raw_files:
                            file.unlink()

                    # A new hour is always also a new minute, so the minute
                    # file written just above is included here.
                    if hour != last_hour:
                        minute_files = list(directory.glob("minute_*.parquet"))
                        pl.concat(
                            pl.read_parquet(file) for file in minute_files
                        ).write_parquet(directory / f"hour_{last_hour}.parquet")
                        for file in minute_files:
                            file.unlink()

                last_flush = time.time()
                last_minute = minute
                last_hour = hour


if __name__ == "__main__":
    main()
