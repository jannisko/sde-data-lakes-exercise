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

    # The manifest of each collection lists the files that currently make up
    # its table; files not listed in it must be ignored by readers. We keep a
    # copy in memory, which is only safe because this is the only writer.
    manifests = {}
    for collection in SCHEMAS:
        manifest_path = LAKE_DIR / collection / "manifest.json"
        if manifest_path.exists():
            manifests[collection] = json.loads(manifest_path.read_text())
        else:
            manifests[collection] = []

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

                # Files that have been merged into a larger one. They may only
                # be deleted once no manifest references them anymore.
                merged_files = []

                for collection, rows in buffers.items():
                    directory = LAKE_DIR / collection
                    manifest = manifests[collection]

                    raw_name = f"raw_{time.time_ns()}.parquet"
                    pl.DataFrame(rows, schema=SCHEMAS[collection]).write_parquet(
                        directory / raw_name
                    )
                    manifest.append(raw_name)
                    rows.clear()

                    if minute != last_minute:
                        raw_names = [
                            name for name in manifest if name.startswith("raw_")
                        ]
                        minute_name = f"minute_{last_minute}.parquet"
                        pl.concat(
                            pl.read_parquet(directory / name) for name in raw_names
                        ).write_parquet(directory / minute_name)
                        manifest = [name for name in manifest if name not in raw_names]
                        manifest.append(minute_name)
                        merged_files += [directory / name for name in raw_names]

                    if hour != last_hour:
                        minute_names = [
                            name for name in manifest if name.startswith("minute_")
                        ]
                        hour_name = f"hour_{last_hour}.parquet"
                        pl.concat(
                            pl.read_parquet(directory / name) for name in minute_names
                        ).write_parquet(directory / hour_name)
                        manifest = [
                            name for name in manifest if name not in minute_names
                        ]
                        manifest.append(hour_name)
                        merged_files += [directory / name for name in minute_names]

                    manifests[collection] = manifest

                    # Overwriting the manifest in place could let a reader see
                    # a half-written file. Renaming a file over another one is
                    # atomic instead, so readers see either the old or the new
                    # manifest.
                    temporary_path = directory / "manifest.json.tmp"
                    temporary_path.write_text(json.dumps(manifest))
                    temporary_path.replace(directory / "manifest.json")

                for file in merged_files:
                    file.unlink()

                last_flush = time.time()
                last_minute = minute
                last_hour = hour


if __name__ == "__main__":
    main()
