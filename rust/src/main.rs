use std::fs::create_dir_all;
use std::path::Path;

use serde_json::Value;
use tungstenite::{Message, connect};

fn main() {
    let lake = Path::new("lake");
    create_dir_all(lake).unwrap();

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

        // Indexing a `Value` with a missing key yields `Value::Null` instead
        // of panicking, and `as_str` turns that into `None`. This covers both
        // delete events, which carry no record, and omitted optional fields.
        let commit = &event["commit"];
        let record = &commit["record"];

        let did = event["did"].as_str();
        let time_us = event["time_us"].as_i64();
        let operation = commit["operation"].as_str();
        let rkey = commit["rkey"].as_str();
        let created_at = record["createdAt"].as_str();

        if commit["collection"] == "app.bsky.feed.like" {
            let subject_uri = record["subject"]["uri"].as_str();
            println!(
                "like: {did:?} {time_us:?} {operation:?} {rkey:?} {created_at:?} {subject_uri:?}"
            );
        } else {
            let text = record["text"].as_str();
            let langs: Option<Vec<&str>> = record["langs"]
                .as_array()
                .map(|langs| langs.iter().filter_map(|lang| lang.as_str()).collect());
            println!(
                "post: {did:?} {time_us:?} {operation:?} {rkey:?} {created_at:?} {text:?} {langs:?}"
            );
        }
    }
}
