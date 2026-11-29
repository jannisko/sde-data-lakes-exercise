use std::fs::{File, create_dir_all, read_dir, remove_file};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use polars::prelude::*;
use serde_json::Value;
use tungstenite::{Message, connect};

fn main() {
    let lake = Path::new("lake");
    create_dir_all(lake.join("app.bsky.feed.like")).unwrap();
    create_dir_all(lake.join("app.bsky.feed.post")).unwrap();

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

            for (collection, mut frame) in [
                ("app.bsky.feed.like", likes_frame),
                ("app.bsky.feed.post", posts_frame),
            ] {
                let directory = lake.join(collection);

                let file = File::create(directory.join(format!("raw_{}.parquet", now.as_nanos())))
                    .unwrap();
                ParquetWriter::new(file).finish(&mut frame).unwrap();

                // The file prefixes tell the compaction levels apart, so each
                // level only merges the files of the level below.
                if minute != last_minute {
                    let raw_files: Vec<PathBuf> = read_dir(&directory)
                        .unwrap()
                        .map(|entry| entry.unwrap().path())
                        .filter(|path| {
                            path.file_name()
                                .unwrap()
                                .to_str()
                                .unwrap()
                                .starts_with("raw_")
                        })
                        .collect();

                    let mut merged = DataFrame::empty_with_schema(frame.schema());
                    for path in &raw_files {
                        merged
                            .vstack_mut(
                                &ParquetReader::new(File::open(path).unwrap())
                                    .finish()
                                    .unwrap(),
                            )
                            .unwrap();
                    }
                    let file =
                        File::create(directory.join(format!("minute_{last_minute}.parquet")))
                            .unwrap();
                    ParquetWriter::new(file).finish(&mut merged).unwrap();

                    for path in &raw_files {
                        remove_file(path).unwrap();
                    }
                }

                // A new hour is always also a new minute, so the minute file
                // written just above is included here.
                if hour != last_hour {
                    let minute_files: Vec<PathBuf> = read_dir(&directory)
                        .unwrap()
                        .map(|entry| entry.unwrap().path())
                        .filter(|path| {
                            path.file_name()
                                .unwrap()
                                .to_str()
                                .unwrap()
                                .starts_with("minute_")
                        })
                        .collect();

                    let mut merged = DataFrame::empty_with_schema(frame.schema());
                    for path in &minute_files {
                        merged
                            .vstack_mut(
                                &ParquetReader::new(File::open(path).unwrap())
                                    .finish()
                                    .unwrap(),
                            )
                            .unwrap();
                    }
                    let file =
                        File::create(directory.join(format!("hour_{last_hour}.parquet"))).unwrap();
                    ParquetWriter::new(file).finish(&mut merged).unwrap();

                    for path in &minute_files {
                        remove_file(path).unwrap();
                    }
                }
            }

            likes.clear();
            posts.clear();
            last_flush = Instant::now();
            last_minute = minute;
            last_hour = hour;
        }
    }
}
