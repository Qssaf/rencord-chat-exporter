// SPDX-License-Identifier: MIT

//! Runs `export()` in every format against a simulated channel (~1 s pages, optional token-bucket
//! limit) on tokio's paused clock: msg/s is what that latency allows, cpu is real time spent.
//!
//!     cargo run --release --example fake_export -- [messages] [pages-per-second-limit]

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chat_export::{export, snowflake_from_unix_ms, ChannelInfo, Cursor, ExportOptions, FetchError, Format, Page, PageSource};
use serde_json::{json, Value};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

struct SimulatedChannel {
    messages: Vec<(u64, Value)>,
    /// Pages per second Discord allows on the channel (`None`: unlimited), burst 30.
    limit: Option<f64>,
    bucket: Mutex<(f64, Instant)>,
}

impl PageSource for SimulatedChannel {
    fn fetch(&self, cursor: Cursor) -> Pin<Box<dyn Future<Output = Result<Page, FetchError>> + Send + '_>> {
        Box::pin(async move {
            if let Some(per_sec) = self.limit {
                let mut bucket = self.bucket.lock().unwrap();
                let now = Instant::now();
                bucket.0 = (bucket.0 + (now - bucket.1).as_secs_f64() * per_sec).min(30.0);
                bucket.1 = now;
                if bucket.0 < 1.0 {
                    let retry_after = Duration::from_secs_f64((1.0 - bucket.0) / per_sec);
                    return Err(FetchError::RateLimited { retry_after, global: false });
                }
                bucket.0 -= 1.0;
            }
            tokio::time::sleep(Duration::from_millis(1000)).await;
            let page = match cursor {
                Cursor::After(a) => {
                    let i = self.messages.partition_point(|(id, _)| *id <= a);
                    &self.messages[i..(i + 100).min(self.messages.len())]
                }
                Cursor::Before(b) => {
                    let i = self.messages.partition_point(|(id, _)| *id < b);
                    &self.messages[i.saturating_sub(100)..i]
                }
            };
            Ok(Page { messages: page.iter().rev().map(|(_, m)| m.clone()).collect(), was_rate_limited: false })
        })
    }
}

fn simulated_messages(count: u64) -> Vec<(u64, Value)> {
    let start = 1_735_689_600_000i64; // 2025-01-01
    (0..count)
        .map(|i| {
            let ms = start + i as i64 * 45_000;
            let id = snowflake_from_unix_ms(ms) + i % 4096;
            let time = chrono::DateTime::from_timestamp_millis(ms).unwrap().to_rfc3339();
            let message = json!({
                "id": id.to_string(),
                "timestamp": time,
                "content": format!("message **{i}** with a link https://example.com/{i} and <:emoji:{i}>"),
                "author": { "id": (i % 5).to_string(), "username": format!("user{}", i % 5), "avatar": "abc", "bot": i % 9 == 0 },
                "attachments": if i % 10 == 0 { json!([{ "filename": "a.png", "content_type": "image/png", "url": "https://cdn.example/a.png", "size": 2048 }]) } else { json!([]) },
                "reactions": if i % 7 == 0 { json!([{ "emoji": { "id": null, "name": "👍" }, "count": 3 }]) } else { json!([]) },
            });
            (id, message)
        })
        .collect()
}

fn main() {
    let mut args = std::env::args().skip(1);
    let count: u64 = args.next().map_or(20_000, |a| a.parse().expect("messages must be a number"));
    let limit: Option<f64> = args.next().map(|a| a.parse().expect("the limit must be pages per second"));
    let runtime = tokio::runtime::Builder::new_current_thread().enable_time().start_paused(true).build().unwrap();
    let messages = simulated_messages(count);
    let channel = ChannelInfo { id: snowflake_from_unix_ms(1_704_067_200_000), name: "simulated".into() };
    println!("{count} messages, ~1 s per page, limit {}", limit.map_or("none".into(), |l| format!("{l} pages/s")));

    for hyper in [true, false] {
        for format in Format::ALL {
            let source = Arc::new(SimulatedChannel { messages: messages.clone(), limit, bucket: Mutex::new((30.0, Instant::now())) });
            let opts = ExportOptions { format, after: None, before: None, max_messages: None, include_bots: true, newest_first: false, hyper };
            let mut out = Vec::new();
            let last = Mutex::new(None);
            let cpu = std::time::Instant::now();
            let n = runtime
                .block_on(export(&channel, &opts, source, &mut out, CancellationToken::new(), |p| *last.lock().unwrap() = Some(p)))
                .expect("the simulated export failed");
            let p = last.into_inner().unwrap().expect("no progress was reported");
            println!(
                "{:<5} {:<10} {n} messages, {:>9} bytes, {:>6.0} msg/s, {:>4} requests, {:>3} 429s, cpu {:>5} ms",
                if hyper { "hyper" } else { "paced" },
                format!("{format:?}"),
                out.len(),
                p.msg_per_sec,
                p.requests,
                p.rate_limited,
                cpu.elapsed().as_millis()
            );
        }
    }
}
