// SPDX-License-Identifier: MIT

// Whole exports through the public API, against a fake channel with Discord's paging rules.
// The golden files come from ChatExporter's TypeScript renderers (see tests/golden/generate.ts).

use std::future::Future;
use std::io::{self, Write};
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use chat_export::{
    export, export_in, snowflake_from_unix_ms, ChannelInfo, Cursor, ExportError, ExportOptions, FetchError, Format, Page, PageSource, Progress,
};
use chrono::{TimeZone, Utc};
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

/// Messages sorted by id, paged like GET /channels/{id}/messages (100 at most, newest first).
struct FakeChannel {
    messages: Vec<(u64, Value)>,
    fail_at: Option<u64>,
    requests: Mutex<u64>,
}

impl FakeChannel {
    fn new(messages: Vec<Value>) -> Arc<Self> {
        let mut messages: Vec<(u64, Value)> = messages.into_iter().map(|m| (m["id"].as_str().unwrap().parse().unwrap(), m)).collect();
        messages.sort_by_key(|(id, _)| *id);
        Arc::new(FakeChannel { messages, fail_at: None, requests: Mutex::new(0) })
    }

    fn failing_at(messages: Vec<Value>, request: u64) -> Arc<Self> {
        let mut channel = Arc::into_inner(Self::new(messages)).unwrap();
        channel.fail_at = Some(request);
        Arc::new(channel)
    }
}

impl PageSource for FakeChannel {
    fn fetch(&self, cursor: Cursor) -> Pin<Box<dyn Future<Output = Result<Page, FetchError>> + Send + '_>> {
        Box::pin(async move {
            let n = {
                let mut requests = self.requests.lock().unwrap();
                *requests += 1;
                *requests
            };
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            if self.fail_at == Some(n) {
                return Err(FetchError::Fatal("HTTP 403: Missing Access".into()));
            }
            let ids = &self.messages;
            let page = match cursor {
                Cursor::After(a) => {
                    let i = ids.partition_point(|(id, _)| *id <= a);
                    &ids[i..(i + 100).min(ids.len())]
                }
                Cursor::Before(b) => {
                    let i = ids.partition_point(|(id, _)| *id < b);
                    &ids[i.saturating_sub(100)..i]
                }
            };
            Ok(Page { messages: page.iter().rev().map(|(_, m)| m.clone()).collect(), was_rate_limited: false })
        })
    }
}

fn options(format: Format) -> ExportOptions {
    ExportOptions { format, after: None, before: None, max_messages: None, include_bots: true, newest_first: false, hyper: true }
}

fn channel() -> ChannelInfo {
    ChannelInfo { id: snowflake_from_unix_ms(Utc.with_ymd_and_hms(2024, 1, 1, 0, 0, 0).unwrap().timestamp_millis()), name: "general".into() }
}

/// `count` messages a minute apart from 2025-01-01, alternating authors, every 5th by a bot.
fn generated(count: usize) -> Vec<Value> {
    let start = Utc.with_ymd_and_hms(2025, 1, 1, 0, 0, 0).unwrap().timestamp_millis();
    (0..count)
        .map(|i| {
            let ms = start + i as i64 * 60_000;
            let id = snowflake_from_unix_ms(ms) + i as u64 % 7;
            let time = Utc.timestamp_millis_opt(ms).unwrap().to_rfc3339();
            json!({
                "id": id.to_string(),
                "timestamp": time,
                "content": format!("message {i}"),
                "author": { "id": (i % 3).to_string(), "username": format!("user{}", i % 3), "bot": i % 5 == 0 },
            })
        })
        .collect()
}

async fn run(format: Format, opts: ExportOptions, source: Arc<FakeChannel>) -> (Result<u64, ExportError>, Vec<u8>, Vec<Progress>) {
    let progress = Mutex::new(Vec::new());
    let mut out = Vec::new();
    let result = export(&channel(), &ExportOptions { format, ..opts }, source, &mut out, CancellationToken::new(), |p| {
        progress.lock().unwrap().push(p)
    })
    .await;
    (result, out, progress.into_inner().unwrap())
}

fn ids_of(json: &Value) -> Vec<String> {
    json["messages"].as_array().unwrap().iter().map(|m| m["id"].as_str().unwrap().to_string()).collect()
}

#[tokio::test(start_paused = true)]
async fn matches_the_typescript_renderers_byte_for_byte() {
    let fixture: Value = serde_json::from_str(include_str!("golden/fixture.json")).unwrap();
    let messages = fixture["messages"].as_array().unwrap().clone();
    let info = ChannelInfo { id: fixture["channel"]["id"].as_str().unwrap().parse().unwrap(), name: fixture["channel"]["name"].as_str().unwrap().into() };
    let fixed_now = || Utc.with_ymd_and_hms(2026, 12, 20, 18, 30, 0).unwrap();
    for (format, golden) in [
        (Format::HtmlDark, include_str!("golden/dark.html")),
        (Format::HtmlLight, include_str!("golden/light.html")),
        (Format::Json, include_str!("golden/export.json")),
        (Format::Csv, include_str!("golden/export.csv")),
        (Format::PlainText, include_str!("golden/export.txt")),
    ] {
        let mut out = Vec::new();
        let opts = ExportOptions { before: Some(snowflake_from_unix_ms(fixed_now().timestamp_millis())), ..options(format) };
        let n = export_in(&info, &opts, FakeChannel::new(messages.clone()), &mut out, CancellationToken::new(), |_| {}, &Utc, fixed_now)
            .await
            .unwrap();
        assert_eq!(n, messages.len() as u64);
        let out = String::from_utf8(out).unwrap();
        if out != golden {
            let at = out.bytes().zip(golden.bytes()).position(|(a, b)| a != b).unwrap_or(out.len().min(golden.len()));
            let from = at.saturating_sub(200);
            panic!(
                "{format:?} differs from the TypeScript output at byte {at}:\n--- rust ---\n{}\n--- typescript ---\n{}",
                &out[from..(at + 200).min(out.len())],
                &golden[from..(at + 200).min(golden.len())]
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn json_has_every_message_once_in_order_across_several_flushes() {
    // More than FLUSH_THRESHOLD (20,000), so the rows are written in three batches.
    let messages = generated(45_000);
    let expected: Vec<String> = messages.iter().map(|m| m["id"].as_str().unwrap().to_string()).collect();
    let (result, out, progress) = run(Format::Json, options(Format::Json), FakeChannel::new(messages)).await;
    assert_eq!(result.unwrap(), 45_000);
    let json: Value = serde_json::from_slice(&out).unwrap();
    assert_eq!(ids_of(&json), expected);
    assert_eq!(json["messageCount"], 45_000);
    assert_eq!(json["channel"], json!({ "id": channel().id.to_string(), "name": "general" }));
    let last = progress.last().unwrap();
    assert_eq!((last.messages, last.fraction), (45_000, 1.0));
    assert!(last.requests >= 450 && last.msg_per_sec > 0.0, "{last:?}");
}

#[tokio::test(start_paused = true)]
async fn newest_first_with_a_limit_writes_the_newest_n_oldest_first() {
    let messages = generated(25_000);
    let expected: Vec<String> = messages[25_000 - 21_000..].iter().map(|m| m["id"].as_str().unwrap().to_string()).collect();
    let opts = ExportOptions { max_messages: Some(21_000), newest_first: true, ..options(Format::Json) };
    let (result, out, _) = run(Format::Json, opts, FakeChannel::new(messages)).await;
    assert_eq!(result.unwrap(), 21_000);
    assert_eq!(ids_of(&serde_json::from_slice(&out).unwrap()), expected);
}

#[tokio::test(start_paused = true)]
async fn a_limit_takes_the_oldest_n_and_without_a_limit_newest_first_changes_nothing() {
    let messages = generated(1_000);
    let ids: Vec<String> = messages.iter().map(|m| m["id"].as_str().unwrap().to_string()).collect();
    let limited = ExportOptions { max_messages: Some(150), ..options(Format::Json) };
    let (result, out, _) = run(Format::Json, limited, FakeChannel::new(messages.clone())).await;
    assert_eq!(result.unwrap(), 150);
    assert_eq!(ids_of(&serde_json::from_slice(&out).unwrap()), ids[..150]);
    // Some(0) means no limit, and newest_first only applies with a limit.
    let unlimited = ExportOptions { max_messages: Some(0), newest_first: true, ..options(Format::Json) };
    let (result, out, _) = run(Format::Json, unlimited, FakeChannel::new(messages)).await;
    assert_eq!(result.unwrap(), 1_000);
    assert_eq!(ids_of(&serde_json::from_slice(&out).unwrap()), ids);
}

#[tokio::test(start_paused = true)]
async fn bots_are_left_out_when_asked() {
    let messages = generated(600);
    let humans: Vec<String> = messages.iter().filter(|m| m["author"]["bot"] == false).map(|m| m["id"].as_str().unwrap().to_string()).collect();
    let opts = ExportOptions { include_bots: false, ..options(Format::Json) };
    let (result, out, _) = run(Format::Json, opts, FakeChannel::new(messages)).await;
    assert_eq!(result.unwrap(), humans.len() as u64);
    assert_eq!(ids_of(&serde_json::from_slice(&out).unwrap()), humans);
}

#[tokio::test(start_paused = true)]
async fn every_format_exports_an_empty_channel() {
    for format in Format::ALL {
        let (result, out, _) = run(format, options(format), FakeChannel::new(Vec::new())).await;
        assert_eq!(result.unwrap(), 0, "{format:?}");
        let out = String::from_utf8(out).unwrap();
        match format {
            Format::Json => {
                let json: Value = serde_json::from_str(&out).unwrap();
                assert_eq!(json["messages"], json!([]));
                assert_eq!(json["messageCount"], 0);
            }
            Format::Csv => assert_eq!(out, "MessageID,AuthorID,Author,Date,Content,Attachments,Reactions,Stickers,ReplyTo\n"),
            Format::PlainText => assert!(out.starts_with("=====") && out.contains("Channel: general (")),
            Format::HtmlDark | Format::HtmlLight => assert!(out.starts_with("<!DOCTYPE html>") && out.ends_with("</html>") && out.contains("Exported 0 messages")),
        }
    }
}

#[tokio::test(start_paused = true)]
async fn every_format_exports_a_channel_through_the_engine() {
    let messages = generated(350);
    for format in Format::ALL {
        let (result, out, _) = run(format, options(format), FakeChannel::new(messages.clone())).await;
        assert_eq!(result.unwrap(), 350, "{format:?}");
        let out = String::from_utf8(out).unwrap();
        for i in [0, 177, 349] {
            assert!(out.contains(&format!("message {i}")), "{format:?} lacks message {i}");
        }
        if format == Format::Csv {
            assert_eq!(out.lines().count(), 351);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn csv_quotes_every_field_and_doubles_quotes() {
    let message = json!({
        "id": "1100000000000000000",
        "timestamp": "2025-06-01T12:00:00.5+00:00",
        "content": "He said \"hi\", then\nleft",
        "author": { "id": "7", "username": "x", "global_name": "The \"Boss\"" },
        "attachments": [{ "url": "https://cdn.example/a" }, { "url": "https://cdn.example/b" }],
        "reactions": [{ "emoji": { "id": null, "name": "say \"cheese\"" }, "count": 2 }],
        "sticker_items": [{ "id": "1", "name": "Big \"wave\"" }],
        "referenced_message": { "id": "1099999999999999999" },
    });
    let (result, out, _) = run(Format::Csv, options(Format::Csv), FakeChannel::new(vec![message])).await;
    assert_eq!(result.unwrap(), 1);
    let row = String::from_utf8(out).unwrap().lines().skip(1).collect::<Vec<_>>().join("\n");
    assert_eq!(
        row,
        r#""1100000000000000000","7","The ""Boss""","2025-06-01T12:00:00.500Z","He said ""hi"", then
left","https://cdn.example/a https://cdn.example/b","say ""cheese"":2","Big ""wave""","1099999999999999999""#
    );
}

#[tokio::test(start_paused = true)]
async fn html_escapes_message_content_and_attribute_values() {
    let message = json!({
        "id": "1100000000000000000",
        "timestamp": "2025-06-01T12:00:00+00:00",
        "content": "<script>alert(1)</script> <img src=x onerror=alert(2)>",
        "author": { "id": "7", "username": "<b>x</b>" },
        "attachments": [{ "filename": "a.bin", "url": "https://cdn.example/a\" onmouseover=\"alert(3)" }],
        "embeds": [{ "title": "t", "url": "javascript:alert(4)" }],
        "referenced_message": { "id": "1');alert(5);('", "content": "hi" },
    });
    let (result, out, _) = run(Format::HtmlDark, options(Format::HtmlDark), FakeChannel::new(vec![message])).await;
    assert_eq!(result.unwrap(), 1);
    let html = String::from_utf8(out).unwrap();
    let body = &html[html.find("<div class=\"chatlog\">").unwrap()..];
    assert!(body.contains("&lt;script&gt;alert(1)&lt;/script&gt; &lt;img src=x onerror=alert(2)&gt;"));
    assert!(!body.contains("<script>") && !body.contains("<img src=x"));
    assert!(body.contains("&lt;b&gt;x&lt;/b&gt;") && !body.contains("<b>x</b>"));
    assert!(body.contains(r#"href="https://cdn.example/a&quot; onmouseover=&quot;alert(3)""#));
    assert!(body.contains(r##"<a href="#" target="_blank">t</a>"##) && !body.contains("javascript:"));
    assert!(body.contains(r#"onclick="scrollToMessage(event, '1\&#039;);alert(5);(\&#039;')""#), "{body}");
}

#[tokio::test(start_paused = true)]
async fn html_groups_consecutive_messages_within_seven_minutes() {
    let at = |m: u32, s: u32| Utc.with_ymd_and_hms(2025, 6, 1, 12, m, s).unwrap();
    let msg = |id: u64, author: &str, time: chrono::DateTime<Utc>| {
        json!({ "id": id.to_string(), "timestamp": time.to_rfc3339(), "content": format!("m{id}"), "author": { "id": author, "username": author } })
    };
    let base = snowflake_from_unix_ms(at(0, 0).timestamp_millis());
    let messages = vec![
        msg(base + 1, "a", at(0, 0)),
        msg(base + 2, "a", at(6, 59)),
        msg(base + 3, "a", at(7, 1)), // 7:01 after the group's first: new group
        msg(base + 4, "b", at(7, 2)),
        msg(base + 5, "a", at(7, 3)), // another author in between: new group
    ];
    let (result, out, _) = run(Format::HtmlDark, options(Format::HtmlDark), FakeChannel::new(messages)).await;
    assert_eq!(result.unwrap(), 5);
    let html = String::from_utf8(out).unwrap();
    let groups: Vec<&str> = html.split("<div class=\"chatlog__message-group\">").skip(1).collect();
    let counts: Vec<usize> = groups.iter().map(|g| g.matches("class=\"chatlog__message-container\"").count()).collect();
    assert_eq!(counts, vec![2, 1, 1, 1]);
    assert!(groups[0].contains("chatlog__short-timestamp"), "the second message of a group shows only its time");
}

#[tokio::test(start_paused = true)]
async fn a_fatal_fetch_error_fails_the_export() {
    let (result, _, _) = run(Format::Json, options(Format::Json), FakeChannel::failing_at(generated(5_000), 3)).await;
    match result {
        Err(ExportError::Fetch(msg)) => assert!(msg.contains("HTTP 403"), "{msg}"),
        other => panic!("expected the 403, got {other:?}"),
    }
}

#[tokio::test(start_paused = true)]
async fn a_malformed_timestamp_fails_the_export_instead_of_writing_a_wrong_date() {
    let message = json!({ "id": "1100000000000000000", "timestamp": "yesterday", "content": "x", "author": { "id": "1" } });
    for format in Format::ALL {
        let (result, _, _) = run(format, options(format), FakeChannel::new(vec![message.clone()])).await;
        match result {
            Err(ExportError::Fetch(msg)) => assert!(msg.contains("invalid timestamp: yesterday"), "{format:?}: {msg}"),
            Err(other) => panic!("{format:?}: {other:?}"),
            Ok(n) if format == Format::Json => assert_eq!(n, 1, "JSON copies messages as they are"),
            Ok(n) => panic!("{format:?} exported {n} messages with a bad timestamp"),
        }
    }
}

#[tokio::test(start_paused = true)]
async fn cancel_returns_canceled_promptly() {
    let cancel = CancellationToken::new();
    let trigger = cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        trigger.cancel();
    });
    let started = tokio::time::Instant::now();
    let mut out = Vec::new();
    let result = export(&channel(), &options(Format::Json), FakeChannel::new(generated(50_000)), &mut out, cancel, |_| {}).await;
    assert!(matches!(result, Err(ExportError::Canceled)), "{result:?}");
    assert!(started.elapsed() <= std::time::Duration::from_secs(2), "{:?}", started.elapsed());
}

struct BrokenDisk;

impl Write for BrokenDisk {
    fn write(&mut self, _: &[u8]) -> io::Result<usize> {
        Err(io::Error::other("disk full"))
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn a_write_error_is_reported_as_io() {
    let result = export(&channel(), &options(Format::Csv), FakeChannel::new(generated(10)), BrokenDisk, CancellationToken::new(), |_| {}).await;
    match result {
        Err(ExportError::Io(e)) => assert_eq!(e.to_string(), "disk full"),
        other => panic!("expected the write error, got {other:?}"),
    }
}

#[test]
fn the_export_future_can_be_spawned() {
    fn assert_send<T: Send>(_: T) {}
    let source: Arc<dyn PageSource> = FakeChannel::new(Vec::new());
    assert_send(export(&channel(), &options(Format::Json), source, Vec::new(), CancellationToken::new(), |_| {}));
}

#[test]
fn formats_and_snowflakes() {
    let exts: Vec<_> = Format::ALL.iter().map(|f| f.extension()).collect();
    assert_eq!(exts, ["html", "html", "json", "csv", "txt"]);
    assert_eq!(Format::Json.label(), "JSON (Full message & metadata)");
    assert_eq!(snowflake_from_unix_ms(1_420_070_400_000), 0);
    assert_eq!(snowflake_from_unix_ms(0), 0);
    // 2026-12-01T00:00:00Z, as fetchEngine.ts's snowflakeFromMs computes it.
    assert_eq!(snowflake_from_unix_ms(1_796_083_200_000), 1_577_111_991_091_200_000);
}
