## Scalable Data Engineering Exercise: Data Lakes

In this exercise, you will be slowly building up a data lake based on data from the [AT Protocol Public Firehose](https://atproto.com/) (on the site, scroll down to "Public Firehose", and press "start stream" for a preview).
The Firehose is a replicated stream of all events in the ATProto network (e.g. [Bluesky](https://bsky.app), [Tangled](https://tangled.org)) exposed as a public JSON websocket.
This makes it very easy to consume from any programming language.

In a language of your choice (this repository contains templates for Python and Rust), you will be consuming this streaming data, saving it into Parquet files in your data lake, dealing with batching and compaction, and dealing with multiple writers.

> [!NOTE]
> Step by step solutions for the tasks can be found in the commit history of the `solutions` branch.

### 0. Raw Events

Using a websocket library, open the Firehose at "wss://jetstream1.us-east.bsky.network/subscribe", parse each individual event as json, and print them out to get a feel for the structure.
Then, filter the events down to only those where `event["kind"] == "commit"`, and print out its `commit.collection` (the unique type of each event).
You should see types such as: `app.bsky.feed.like` and `app.bsky.feed.post`.

_Recommended websocket libraries: [websockets](https://pypi.org/project/websockets/) (python), [tungstenite](https://crates.io/crates/tungstenite) (rust)_

### 1. Counting Events

Implement a simple counter which counts how often events of each collection were received in batches of 1000 events.
After each batch, print out the top 5 collections and what percentage of events they constitute in their batch.

### 2. Latency

After each batch, compare the latest event timestamp (`time_us`) to the current timestamp on your machine and print out the difference.

Next, test out what a 5 second sleep between each batch does.
What do you notice?

### 3. Extracting Relevant Data

Lets now focus on just two collections: `app.bsky.feed.like` and `app.bsky.feed.post`.
You can filter the incoming events by appending `?wantedCollections=app.bsky.feed.like&wantedCollections=app.bsky.feed.post` to your `wss://` url.

We will only need the following fields from each of the collections:

- for both: `event.did`, `event.time_us`, `commit.operation`, `commit.rkey`, `commit.record.createdAt`
- `app.bsky.feed.like`: `commit.record.subject.uri`
- `app.bsky.feed.post`: `commit.record.text`, `commit.record.langs`

Since ATProto events have optional fields, make sure you write a `NULL` value whenever one of these fields is missing.

### 4. Writing Files

Now start writing separate `.parquet` files from the incoming events into two directories `lake/app.bsky.feed.like/` and `lake/app.bsky.feed.post/`.

Since we don't want to write a full file for each individual event, buffer incoming data for 5 seconds before writing each new file.

_Recommended parquet libraries: [polars](https://pypi.org/project/polars/) or [pandas](https://pypi.org/project/pandas/) (python), [polars](https://crates.io/crates/polars) (rust)._

### 4.1 Querying

You now have a working data lake! Try it out by running a simple query on it e.g. with duckdb: `SELECT count(*) FROM 'lake/app.bsky.feed.like/*.parquet'`, or with polars: `pl.scan_parquet('lake/app.bsky.feed.like/*.parquet').count().collect()`.

Next, try to actually perform a join on this data!
Each `like` event contains `commit.record.subject.uri` which is a foreign key to the `post` events combined primary key `at://{did}/app.bsky.feed.post/{rkey}`.
You should be able to find the top 5 posts in terms of the number of likes they received!

### 5. Compaction

Our program now writes two new `.parquet` files every 5 seconds, which amounts to ~35000 files per day.
Since any reader of our data lake needs to read all those files for each query, read queries will slow down significantly.

Implement a periodic compaction step running in the same thread as the rest of the ingestion.
Every minute, all new files from that minute should be merged into one.
Every hour, all files from that hour should be merged.

_Hint: libraries like polars and pandas can load files using a wildcard e.g. `read_parquet("*.parquet")`. To avoid accidentally merging the wrong files, start naming your files like `raw_[...].parquet`, `minute_[...].parquet`, `hour_[...].parquet`._

### 6. Atomic Operations

During our merge process, there is now a short timeframe in which both the merged file, and the to-be-deleted files exist, so queries during this time will produce duplicate results.
Write and maintain a `manifest.json` file for each event type, which just contains a list of all currently valid Parquet files for this event.
Readers will have to read this file first before opening any Parquet files.
During compaction, after the merged file has been written, the manifest should be updated in one go, by removing the references to old files and adding the merged file to the list.
Only then can old files be deleted.

_Hint: to update the manifest in one go, first write a new `manifest.json.new` file, and then rename it to `manifest.json`. This way, no reader ever sees a partially written manifest._

### 7. Epochs

The current solution still has issues with long-running queries, which read an old manifest list and try to access now-deleted files.
Describe how we can avoid deleting files before they are used by the last reader which needs them.
You do not need to implement this operation.
