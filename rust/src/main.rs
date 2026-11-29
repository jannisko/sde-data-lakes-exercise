use std::collections::HashMap;
use std::fs::create_dir_all;
use std::path::Path;
use std::thread::sleep;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::Value;
use tungstenite::{Message, connect};

fn main() {
    let lake = Path::new("lake");
    create_dir_all(lake).unwrap();

    let (mut socket, _) = connect("wss://jetstream1.us-east.bsky.network/subscribe").unwrap();

    loop {
        let mut counts: HashMap<String, usize> = HashMap::new();
        let mut latest_time_us = 0;

        for _ in 0..1000 {
            let Message::Text(text) = socket.read().unwrap() else {
                continue;
            };
            let event: Value = serde_json::from_str(&text).unwrap();

            latest_time_us = event["time_us"].as_i64().unwrap();

            if event["kind"] != "commit" {
                continue;
            }

            let collection = event["commit"]["collection"].as_str().unwrap();
            *counts.entry(collection.to_string()).or_default() += 1;
        }

        let total: usize = counts.values().sum();
        let mut sorted: Vec<(String, usize)> = counts.into_iter().collect();
        sorted.sort_by_key(|(_, count)| std::cmp::Reverse(*count));

        for (collection, count) in sorted.iter().take(5) {
            println!("{collection}: {:.1}%", 100.0 * *count as f64 / total as f64);
        }

        // Comparing the latest event time to our clock tells us how far
        // behind the live network we are.
        let now_us = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_micros() as i64;
        println!(
            "latency: {:.2}s\n",
            (now_us - latest_time_us) as f64 / 1_000_000.0
        );

        // The stream does not skip events when we are sleeping, so the
        // next loop will have to catch up and might fall behind
        sleep(Duration::from_secs(5));
    }
}
