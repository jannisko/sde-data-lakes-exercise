#import "tud-db-typst-slide-template/lib.typ": *

#show: db-theme.with(config-info(
  title: [Data Lakes],
  subtitle: [Scalable Data Engineering Exercise],
))

#show raw: set text(size: 9pt)
#show raw.where(block: true): block.with(fill: colors.gray-10, inset: 6pt, radius: 2pt, width: 100%)

#let small(body) = text(size: 10pt, fill: colors.gray-80, body)
#let hint(body) = block(
  fill: colors.blue-2.lighten(70%),
  inset: 6pt,
  radius: 2pt,
  width: 100%,
  text(size: 11pt, body),
)
#let file(name, fill: colors.gray-10, stroke: colors.gray-40) = box(
  fill: fill,
  stroke: 0.5pt + stroke,
  inset: (x: 4pt, y: 3pt),
  radius: 2pt,
  text(size: 8pt, font: "DejaVu Sans Mono", name),
)
#let node(body, fill: colors.blue-2.lighten(50%)) = box(
  fill: fill,
  inset: 6pt,
  radius: 3pt,
  align(center, text(size: 10pt, body)),
)
#let arrow = text(size: 14pt, fill: colors.gray-60)[→]
#let down-arrow = align(center, text(size: 14pt, fill: colors.gray-60)[↓])

#title-slide()

== Overview

#slide[
  - Build a data lake from the *AT Protocol Public Firehose* (#link("https://atproto.com/")[atproto.com] → "Public Firehose")
  - Replicated stream of all events in the ATProto network (e.g. Bluesky, Tangled), exposed as a public JSON websocket
  - Any language works. Templates for *Python* and *Rust* are in the repository
  - Steps: consume the stream → write Parquet files → batching & compaction → multiple writers / readers

  #v(1fr)
  #align(center, stack(
    dir: ltr,
    spacing: 6pt,
    node[Firehose\ #small[websocket]],
    arrow,
    node[Your consumer\ #small[parse, filter, buffer]],
    arrow,
    node(fill: colors.green-2.lighten(40%))[`lake/`\ #small[Parquet files]],
    arrow,
    node(fill: colors.yellow-2.lighten(30%))[Queries\ #small[duckdb, polars]],
  ))
  #v(1fr)
]

== 0. Raw Events

#slide[
  - Open the Firehose:\
    #text(size: 10pt)[`wss://jetstream1.us-east.bsky.network/subscribe`]
  - Parse each event as JSON and print it to get a feel for the structure
  - Filter to `event["kind"] == "commit"` and print `commit.collection` (the unique type of each event)
  - You should see e.g. `app.bsky.feed.like`, `app.bsky.feed.post`

  #v(6pt)
  #small[Recommended websocket libraries: #link("https://pypi.org/project/websockets/")[websockets] (Python), #link("https://crates.io/crates/tungstenite")[tungstenite] (Rust)]
][
  ```json
  {
    "did": "did:plc:4hqjfn7m6n5hno3doamuhgef",
    "time_us": 1764423847293811,
    "kind": "commit",
    "commit": {
      "operation": "create",
      "collection": "app.bsky.feed.like",
      "rkey": "3m6qk2zf7xc2a",
      "record": {
        "$type": "app.bsky.feed.like",
        "createdAt": "2025-11-29T13:44:07.112Z",
        "subject": {
          "uri": "at://did:plc:…/app.bsky.feed.post/3m6q…"
        }
      }
    }
  }
  ```
]

== 1. Counting Events

#slide[
  - Count how often events of each collection were received, in *batches of 1000 events*
  - After each batch, print the *top 5 collections* and the percentage of the batch they make up
][
  #v(1fr)
  #text(size: 11pt, weight: "bold")[Example output after one batch]
  #v(4pt)
  ```
  app.bsky.feed.like: 51.2%
  app.bsky.graph.follow: 17.1%
  app.bsky.feed.post: 12.4%
  app.bsky.feed.repost: 9.8%
  app.bsky.actor.profile: 2.1%
  ```
  #v(4pt)
  #small[Illustrative numbers]
  #v(1fr)
]

== 2. Latency

#slide[
  - After each batch, compare the *latest event timestamp* (`time_us`) with the current time on your machine and print the difference
  - Then add a *5 second sleep* between batches. What do you notice?
][
  #v(1fr)
  #align(center, stack(
    spacing: 4pt,
    node[Event created on the network\ #small[`time_us`]],
    down-arrow,
    node[Firehose],
    down-arrow,
    node[Received & processed by you\ #small[`now()`]],
  ))
  #v(6pt)
  #align(center)[latency = `now()` − `time_us`]
  #v(1fr)
]

== 3. Extracting Relevant Data

#slide[
  - Focus on `app.bsky.feed.like` and `app.bsky.feed.post` only
  - Filter server-side by appending to the URL:\
    #text(size: 9pt)[`?wantedCollections=app.bsky.feed.like`\
      `&wantedCollections=app.bsky.feed.post`]
  - ATProto fields are optional: write `NULL` whenever a field is missing
][
  #set text(size: 10pt)
  #let field(path) = text(size: 9pt, font: "DejaVu Sans Mono", path)
  #let check = text(fill: colors.green-1)[✓]
  #v(1fr)
  #table(
    columns: (1fr, auto, auto),
    stroke: (x, y) => if y == 0 { (bottom: 0.5pt + colors.gray-60) } else { (bottom: 0.5pt + colors.gray-20) },
    align: (left, center, center),
    inset: 4pt,
    table.header[*Field*][*like*][*post*],
    field("event.did"), check, check,
    field("event.time_us"), check, check,
    field("commit.operation"), check, check,
    field("commit.rkey"), check, check,
    field("commit.record.createdAt"), check, check,
    field("commit.record.subject.uri"), check, [],
    field("commit.record.text"), [], check,
    field("commit.record.langs"), [], check,
  )
  #v(1fr)
]

== 4. Writing Files

#slide[
  - Write the incoming events as `.parquet` files into two directories:
    - `lake/app.bsky.feed.like/`
    - `lake/app.bsky.feed.post/`
  - Don't write a file per event: *buffer incoming data for 5 seconds* before writing each new file

  #v(6pt)
  #small[Recommended Parquet libraries: #link("https://pypi.org/project/polars/")[polars] or #link("https://pypi.org/project/pandas/")[pandas] (Python), #link("https://crates.io/crates/polars")[polars] (Rust)]
][
  #v(1fr)
  #let tick = box(width: 3pt, height: 10pt, fill: colors.blue-1)
  #let window(label) = stack(
    spacing: 4pt,
    box(
      stroke: 0.5pt + colors.gray-40,
      inset: 4pt,
      radius: 2pt,
      stack(dir: ltr, spacing: 3pt, ..(tick,) * 7),
    ),
    align(center, text(size: 9pt, fill: colors.gray-60, label)),
    down-arrow,
    align(center, file[\<ts\>.parquet]),
  )
  #align(center, stack(
    dir: ltr,
    spacing: 8pt,
    window[0–5 s],
    window[5–10 s],
    window[10–15 s],
  ))
  #v(10pt)
  ```
  lake/
  ├── app.bsky.feed.like/
  │   ├── 1764423840.parquet
  │   └── 1764423845.parquet
  └── app.bsky.feed.post/
      ├── 1764423840.parquet
      └── 1764423845.parquet
  ```
  #v(1fr)
]

== 4.1 Querying

#slide[
  You now have a working data lake! Try a simple query:

  - duckdb:\
    #text(size: 9pt)[`SELECT count(*) FROM 'lake/app.bsky.feed.like/*.parquet'`]
  - polars:\
    #text(size: 9pt)[`pl.scan_parquet('lake/app.bsky.feed.like/*.parquet')`\
      `  .count().collect()`]

  Then perform a *join*: find the *top 5 posts* by number of likes they received.
][
  #v(1fr)
  #let entity(title, fields) = box(
    stroke: 0.5pt + colors.gray-60,
    radius: 2pt,
    clip: true,
    stack(
      block(fill: colors.blue-1, inset: 5pt, width: 100%, text(fill: white, weight: "bold", size: 10pt, title)),
      block(inset: 5pt, text(size: 9pt, font: "DejaVu Sans Mono", fields)),
    ),
  )
  #grid(
    columns: (1fr, 1fr),
    column-gutter: 16pt,
    entity[like][`did`, `rkey`, #text(fill: colors.red-1)[`subject.uri`], `…`],
    entity[post][#text(fill: colors.red-1)[`did`], #text(fill: colors.red-1)[`rkey`], `text`, `…`],
  )
  #v(8pt)
  #align(center)[
    #text(size: 10pt)[
      #text(font: "DejaVu Sans Mono", fill: colors.red-1)[like.subject.uri] \
      $=$\
      #text(
        font: "DejaVu Sans Mono",
      )[at:\/\/#text(fill: colors.red-1)[{did}]/app.bsky.feed.post/#text(fill: colors.red-1)[{rkey}]]
    ]
  ]
  #v(1fr)
]

== 5. Compaction

#slide[
  - Two new files every 5 seconds ≈ *35 000 files per day*, and every query has to open all of them
  - Implement a periodic compaction step, in the *same thread* as the ingestion:
    - every *minute*: merge all new files from that minute into one
    - every *hour*: merge all files from that hour into one

  #v(6pt)
  #hint[Libraries like polars and pandas can load files with a wildcard, e.g. `read_parquet("*.parquet")`. To avoid merging the wrong files, name them `raw_[…]`, `minute_[…]`, `hour_[…]`.]
][
  #v(1fr)
  #let raws = stack(dir: ltr, spacing: 2pt, ..(file[raw],) * 6, text(size: 9pt)[…])
  #let minute = file(fill: colors.blue-2.lighten(40%), stroke: colors.blue-1)[minute]
  #let hour = file(fill: colors.green-2.lighten(30%), stroke: colors.green-1)[hour]
  #align(center, stack(
    spacing: 6pt,
    raws,
    small[12 files per minute],
    down-arrow,
    stack(dir: ltr, spacing: 4pt, ..(minute,) * 4, text(size: 9pt)[…]),
    small[60 files per hour],
    down-arrow,
    hour,
  ))
  #v(1fr)
]

== 6. Atomic Operations

#slide[
  - During a merge, both the merged file and the to-be-deleted files exist → queries see *duplicates*
  - Maintain a `manifest.json` per event type: the list of all currently valid Parquet files
  - Readers read the manifest first, then open only the listed files
  - During compaction: write merged file → update manifest *in one go* → only then delete old files

  #v(6pt)
  #hint[Write a new `manifest.json.new`, then *rename* it to `manifest.json`. No reader ever sees a partially written manifest.]
][
  #v(1fr)
  #set text(size: 10pt)
  #let step(number, body) = grid(
    columns: (16pt, 1fr),
    column-gutter: 6pt,
    align: horizon,
    box(width: 16pt, height: 16pt, radius: 8pt, fill: colors.blue-1, align(center + horizon, text(
      fill: white,
      size: 9pt,
      weight: "bold",
      str(number),
    ))),
    body,
  )
  #stack(
    spacing: 10pt,
    step(1)[write #file[minute_A.parquet]],
    step(2)[write #file[manifest.json.new] listing `minute_A` instead of `raw_1 … raw_12`],
    step(3)[rename #file[manifest.json.new] → #file[manifest.json] #small[(atomic)]],
    step(4)[delete #file[raw_1] … #file[raw_12]],
  )
  #v(1fr)
]

== 7. Epochs

#slide[
  - Problem: a *long-running query* reads an old manifest, then tries to open files that compaction has already deleted
  - *Describe* how we can avoid deleting files before the last reader which needs them is done
  - No implementation needed
][
  #v(1fr)
  #set text(size: 10pt)
  #let lane(label, body) = grid(
    columns: (60pt, 1fr),
    align: (right + horizon, left + horizon),
    column-gutter: 8pt,
    text(weight: "bold", label), body,
  )
  #stack(
    spacing: 12pt,
    lane[Reader][
      #box(fill: colors.blue-2.lighten(40%), inset: 4pt, radius: 2pt)[read manifest]
      #h(1fr)
      #box(fill: colors.red-2.lighten(30%), inset: 4pt, radius: 2pt)[open `raw_3` ✗]
    ],
    lane[Compactor][
      #h(1fr)
      #box(fill: colors.gray-10, inset: 4pt, radius: 2pt)[swap manifest]
      #box(fill: colors.gray-10, inset: 4pt, radius: 2pt)[delete `raw_*`]
      #h(1fr)
    ],
    lane[][#line(length: 100%, stroke: 0.5pt + colors.gray-60)],
    lane[][#align(right, small[time →])],
  )
  #v(1fr)
]
