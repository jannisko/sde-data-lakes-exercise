use std::collections::HashMap;
use std::fs::{File, create_dir_all, read_to_string, remove_file, rename, write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use polars::prelude::*;
use serde_json::Value;
use tungstenite::{Message, connect};

fn main() {
    let lake = Path::new("lake");
    create_dir_all(lake.join("app.bsky.feed.like")).unwrap();
    create_dir_all(lake.join("app.bsky.feed.post")).unwrap();

    // The manifest of each collection lists the files that currently make up
    // its table; files not listed in it must be ignored by readers. We keep a
    // copy in memory, which is only safe because this is the only writer.
    let mut manifests: HashMap<&str, Vec<String>> = HashMap::new();
    for collection in ["app.bsky.feed.like", "app.bsky.feed.post"] {
        let manifest = match read_to_string(lake.join(collection).join("manifest.json")) {
            Ok(text) => serde_json::from_str(&text).unwrap(),
            Err(_) => Vec::new(),
        };
        manifests.insert(collection, manifest);
    }

    // Writing a file per event would produce a huge number of tiny files, so
    // we collect events in memory and write one file per collection every
    // 5 seconds.
    let mut likes: Vec<Value> = Vec::new();
    let mut posts: Vec<Value> = Vec::new();
    let mut last_flush = Instant::now();

    // Compaction runs whenever a new minute (or hour) has started since the
    // last flush. Both are counted since the Unix epoch.
    let start = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let mut last_minute = start.as_secs() / 60;
    let mut last_hour = start.as_secs() / 3600;

    let (mut socket, _) = connect(
        "wss://jetstream1.us-east.bsky.network/subscribe\
        ?wantedCollections=app.bsky.feed.like&wantedCollections=app.bsky.feed.post",
    )
    .unwrap();

    loop {
        let Message::Text(text) = socket.read().unwrap() else {
            continue;
        };
        let event: Value = serde_json::from_str(&text).unwrap();
        if event["kind"] != "commit" {
            continue;
        }

        if event["commit"]["collection"] == "app.bsky.feed.like" {
            likes.push(event);
        } else {
            posts.push(event);
        }

        if last_flush.elapsed() >= Duration::from_secs(5) {
            // Parquet is a columnar format, so we extract the fields column by
            // column. As in step 3, missing fields become `None` (i.e. NULL).
            let likes_frame = df!(
                "did" => likes.iter().map(|event| event["did"].as_str()).collect::<Vec<_>>(),
                "time_us" => likes.iter().map(|event| event["time_us"].as_i64()).collect::<Vec<_>>(),
                "operation" => likes.iter().map(|event| event["commit"]["operation"].as_str()).collect::<Vec<_>>(),
                "rkey" => likes.iter().map(|event| event["commit"]["rkey"].as_str()).collect::<Vec<_>>(),
                "created_at" => likes.iter().map(|event| event["commit"]["record"]["createdAt"].as_str()).collect::<Vec<_>>(),
                "subject_uri" => likes.iter().map(|event| event["commit"]["record"]["subject"]["uri"].as_str()).collect::<Vec<_>>(),
            )
            .unwrap();

            let mut posts_frame = df!(
                "did" => posts.iter().map(|event| event["did"].as_str()).collect::<Vec<_>>(),
                "time_us" => posts.iter().map(|event| event["time_us"].as_i64()).collect::<Vec<_>>(),
                "operation" => posts.iter().map(|event| event["commit"]["operation"].as_str()).collect::<Vec<_>>(),
                "rkey" => posts.iter().map(|event| event["commit"]["rkey"].as_str()).collect::<Vec<_>>(),
                "created_at" => posts.iter().map(|event| event["commit"]["record"]["createdAt"].as_str()).collect::<Vec<_>>(),
                "text" => posts.iter().map(|event| event["commit"]["record"]["text"].as_str()).collect::<Vec<_>>(),
                "langs" => posts
                    .iter()
                    .map(|event| {
                        event["commit"]["record"]["langs"]
                            .as_array()
                            .map(|langs| langs.iter().filter_map(|lang| lang.as_str()).collect::<Series>())
                    })
                    .collect::<Vec<_>>(),
            )
            .unwrap();

            // If no post in this batch has `langs`, polars can't know the type
            // of the list elements and infers `Null`. Files of the same table
            // would then have different schemas, so we cast explicitly.
            let langs = posts_frame
                .column("langs")
                .unwrap()
                .cast(&DataType::List(Box::new(DataType::String)))
                .unwrap();
            posts_frame.with_column(langs).unwrap();

            let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
            let minute = now.as_secs() / 60;
            let hour = now.as_secs() / 3600;

            // Files that have been merged into a larger one. They may only be
            // deleted once no manifest references them anymore.
            let mut merged_files: Vec<PathBuf> = Vec::new();

            for (collection, mut frame) in [
                ("app.bsky.feed.like", likes_frame),
                ("app.bsky.feed.post", posts_frame),
            ] {
                let directory = lake.join(collection);
                let manifest = manifests.get_mut(collection).unwrap();

                let raw_name = format!("raw_{}.parquet", now.as_nanos());
                ParquetWriter::new(File::create(directory.join(&raw_name)).unwrap())
                    .finish(&mut frame)
                    .unwrap();
                manifest.push(raw_name);

                if minute != last_minute {
                    let raw_names: Vec<String> = manifest
                        .iter()
                        .filter(|name| name.starts_with("raw_"))
                        .cloned()
                        .collect();

                    let mut merged = DataFrame::empty_with_schema(frame.schema());
                    for name in &raw_names {
                        let file = File::open(directory.join(name)).unwrap();
                        merged
                            .vstack_mut(&ParquetReader::new(file).finish().unwrap())
                            .unwrap();
                    }
                    let minute_name = format!("minute_{last_minute}.parquet");
                    ParquetWriter::new(File::create(directory.join(&minute_name)).unwrap())
                        .finish(&mut merged)
                        .unwrap();

                    manifest.retain(|name| !raw_names.contains(name));
                    manifest.push(minute_name);
                    merged_files.extend(raw_names.iter().map(|name| directory.join(name)));
                }

                if hour != last_hour {
                    let minute_names: Vec<String> = manifest
                        .iter()
                        .filter(|name| name.starts_with("minute_"))
                        .cloned()
                        .collect();

                    let mut merged = DataFrame::empty_with_schema(frame.schema());
                    for name in &minute_names {
                        let file = File::open(directory.join(name)).unwrap();
                        merged
                            .vstack_mut(&ParquetReader::new(file).finish().unwrap())
                            .unwrap();
                    }
                    let hour_name = format!("hour_{last_hour}.parquet");
                    ParquetWriter::new(File::create(directory.join(&hour_name)).unwrap())
                        .finish(&mut merged)
                        .unwrap();

                    manifest.retain(|name| !minute_names.contains(name));
                    manifest.push(hour_name);
                    merged_files.extend(minute_names.iter().map(|name| directory.join(name)));
                }

                // Overwriting the manifest in place could let a reader see a
                // half-written file. Renaming a file over another one is
                // atomic instead, so readers see either the old or the new
                // manifest.
                let temporary_path = directory.join("manifest.json.tmp");
                write(&temporary_path, serde_json::to_string(manifest).unwrap()).unwrap();
                rename(&temporary_path, directory.join("manifest.json")).unwrap();
            }

            for path in &merged_files {
                remove_file(path).unwrap();
            }

            likes.clear();
            posts.clear();
            last_flush = Instant::now();
            last_minute = minute;
            last_hour = hour;
        }
    }
}
