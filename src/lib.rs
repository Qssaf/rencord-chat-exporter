// SPDX-License-Identifier: MIT
// Ported from ChatExporter (Copyright (c) 2026 Vendicated and contributors).

//! ChatExporter's parallel message-history fetcher and its HTML, JSON, CSV and plain-text renderers.
//! [`export`] runs the whole job for one channel; [`engine`] and [`render`] are its parts.

use std::fmt;
use std::future::Future;
use std::io::Write;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Local, TimeZone};
use serde_json::Value;
use tokio_util::sync::CancellationToken;

pub mod engine;
pub mod render;

use engine::{Direction, EngineOptions, ParallelFetcher};

pub type Snowflake = u64;

/// Discord's epoch (2015-01-01T00:00:00Z) in Unix milliseconds.
pub const DISCORD_EPOCH_MS: i64 = 1_420_070_400_000;

/// Messages rendered and written at a time (the TypeScript plugin's `FLUSH_THRESHOLD`).
pub const FLUSH_THRESHOLD: usize = 20_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Format {
    HtmlDark,
    HtmlLight,
    Json,
    Csv,
    PlainText,
}

impl Format {
    pub const ALL: [Format; 5] = [Format::HtmlDark, Format::HtmlLight, Format::Json, Format::Csv, Format::PlainText];

    pub fn extension(&self) -> &'static str {
        match self {
            Format::HtmlDark | Format::HtmlLight => "html",
            Format::Json => "json",
            Format::Csv => "csv",
            Format::PlainText => "txt",
        }
    }

    pub fn label(&self) -> &'static str {
        match self {
            Format::HtmlDark => "HTML (Dark Theme - Discord Styled)",
            Format::HtmlLight => "HTML (Light Theme - Discord Styled)",
            Format::Json => "JSON (Full message & metadata)",
            Format::Csv => "CSV (Spreadsheet compatible)",
            Format::PlainText => "Plain Text (.txt)",
        }
    }

    fn is_html(&self) -> bool {
        matches!(self, Format::HtmlDark | Format::HtmlLight)
    }
}

#[derive(Clone, Debug)]
pub struct ExportOptions {
    pub format: Format,
    /// Exclusive lower id bound.
    pub after: Option<Snowflake>,
    /// Exclusive upper id bound; `None` means now.
    pub before: Option<Snowflake>,
    /// `None` or `Some(0)`: no limit.
    pub max_messages: Option<u64>,
    pub include_bots: bool,
    /// With `max_messages`, take the newest N instead of the oldest (still written oldest first).
    pub newest_first: bool,
    /// Hyper-Speed: 12 requests in flight at up to 10/s instead of 3 at 2/s.
    pub hyper: bool,
}

#[derive(Clone, Debug)]
pub struct ChannelInfo {
    pub id: Snowflake,
    pub name: String,
}

#[derive(Clone, Copy, Debug)]
pub enum Cursor {
    After(Snowflake),
    Before(Snowflake),
}

pub struct Page {
    pub messages: Vec<Value>,
    /// The source already waited out a 429 for this page: the engine slows down but doesn't pause.
    pub was_rate_limited: bool,
}

#[derive(Debug)]
pub enum FetchError {
    /// Discord answered 429: the engine pauses every request for `retry_after` and slows down.
    RateLimited { retry_after: Duration, global: bool },
    /// A network failure or a 5xx answer, tried again with backoff.
    Transient(String),
    /// Anything else (403, 404, a Cloudflare block): the export fails.
    Fatal(String),
}

pub trait PageSource: Send + Sync + 'static {
    /// Up to 100 raw Discord message objects after/before the cursor, any order.
    fn fetch(&self, cursor: Cursor) -> Pin<Box<dyn Future<Output = Result<Page, FetchError>> + Send + '_>>;
}

#[derive(Clone, Debug, Default)]
pub struct Progress {
    pub messages: u64,
    pub fraction: f64,
    pub msg_per_sec: f64,
    pub requests: u64,
    pub rate_limited: u64,
}

#[derive(Debug)]
pub enum ExportError {
    Canceled,
    /// A page couldn't be fetched, or a message in it was malformed.
    Fetch(String),
    Io(std::io::Error),
}

impl fmt::Display for ExportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ExportError::Canceled => f.write_str("Export canceled"),
            ExportError::Fetch(msg) => write!(f, "Export failed: {msg}"),
            ExportError::Io(e) => write!(f, "Writing the export failed: {e}"),
        }
    }
}

impl std::error::Error for ExportError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            ExportError::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<std::io::Error> for ExportError {
    fn from(e: std::io::Error) -> Self {
        ExportError::Io(e)
    }
}

/// The first snowflake of that millisecond; times before Discord's epoch give 0.
pub fn snowflake_from_unix_ms(ms: i64) -> Snowflake {
    if ms <= DISCORD_EPOCH_MS {
        return 0;
    }
    ((ms - DISCORD_EPOCH_MS) as u64) << 22
}

/// How hard to pull, measured live (Dec 2026): pages take ~1 s, and Discord's shared per-channel
/// limit allows about 5-6 pages/s sustained. Hyper aims just under that; paced looks like fast scrolling.
pub struct Speed {
    pub concurrency: usize,
    pub start_rate: f64,
    pub max_rate: f64,
    pub min_rate: f64,
}

pub const HYPER: Speed = Speed { concurrency: 12, start_rate: 6.0, max_rate: 10.0, min_rate: 1.0 };
pub const PACED: Speed = Speed { concurrency: 3, start_rate: 2.0, max_rate: 2.0, min_rate: 0.5 };

/// Export one channel, DM or thread into `out`, returning how many messages were written.
///
/// On any error the bytes already written to `out` are an incomplete export: discard them.
pub async fn export<W: Write + Send>(
    channel: &ChannelInfo,
    opts: &ExportOptions,
    source: Arc<dyn PageSource>,
    out: W,
    cancel: CancellationToken,
    progress: impl Fn(Progress) + Send + Sync,
) -> Result<u64, ExportError> {
    export_in(channel, opts, source, out, cancel, progress, &Local, Local::now).await
}

/// [`export`] with the time zone and clock used for the dates in the output (not for pacing).
#[allow(clippy::too_many_arguments)]
pub async fn export_in<W, Tz>(
    channel: &ChannelInfo,
    opts: &ExportOptions,
    source: Arc<dyn PageSource>,
    mut out: W,
    cancel: CancellationToken,
    progress: impl Fn(Progress) + Send + Sync,
    tz: &Tz,
    now: impl Fn() -> DateTime<Tz> + Send + Sync,
) -> Result<u64, ExportError>
where
    W: Write + Send,
    Tz: TimeZone + Send + Sync,
    Tz::Offset: fmt::Display + Send + Sync,
{
    let format = opts.format;
    let is_dark = format != Format::HtmlLight;
    let header = match format {
        Format::HtmlDark | Format::HtmlLight => render::render_html_header(&channel.name, &channel.id.to_string(), is_dark),
        Format::Json => render::json_header(channel),
        Format::Csv => render::CSV_HEADER.to_string(),
        Format::PlainText => render::plain_text_header(channel, &now()),
    };
    out.write_all(header.as_bytes())?;
    if cancel.is_cancelled() {
        return Err(ExportError::Canceled);
    }

    let max_messages = opts.max_messages.filter(|&n| n > 0);
    // "Newest N" arrives newest first; it is written oldest first once it's all in.
    let newest_first = opts.newest_first && max_messages.is_some();
    let speed = if opts.hyper { &HYPER } else { &PACED };
    let mut engine_opts = EngineOptions::new(
        opts.after.unwrap_or(0),
        opts.before.unwrap_or_else(|| snowflake_from_unix_ms(chrono::Utc::now().timestamp_millis() + 1000)),
        speed.concurrency,
    );
    engine_opts.partition_from = Some(channel.id);
    engine_opts.direction = if newest_first { Direction::Desc } else { Direction::Asc };
    engine_opts.start_rate = Some(speed.start_rate);
    engine_opts.max_rate = Some(speed.max_rate);
    engine_opts.min_rate = Some(speed.min_rate);
    engine_opts.max_messages = max_messages;
    if !opts.include_bots {
        engine_opts.filter = Some(Box::new(|m: &Value| !render::truthy(render::path(m, &["author", "bot"]))));
    }
    let fetcher = ParallelFetcher::new(engine_opts, cancel);

    let started = tokio::time::Instant::now();
    let mut total: u64 = 0;
    let mut last_report: Option<tokio::time::Instant> = None;
    let report = |total: u64, fraction: f64, requests: u64, rate_limited: u64, last: &mut Option<tokio::time::Instant>, force: bool| {
        let now = tokio::time::Instant::now();
        if !force && last.is_some_and(|t| now - t < Duration::from_millis(100)) {
            return;
        }
        *last = Some(now);
        let elapsed = (now - started).as_secs_f64().max(0.1);
        progress(Progress { messages: total, fraction, msg_per_sec: total as f64 / elapsed, requests, rate_limited });
    };

    let mut write_buffer: Vec<Value> = Vec::new();
    let mut newest_batches: Vec<Vec<Value>> = Vec::new();
    let mut first_batch = true;
    let flush = |buf: &mut Vec<Value>, out: &mut W, first: &mut bool| -> Result<(), ExportError> {
        if buf.is_empty() {
            return Ok(());
        }
        let chunk = render::render_chunk(format, buf, *first, tz)?;
        out.write_all(chunk.as_bytes())?;
        *first = false;
        buf.clear();
        Ok(())
    };

    fetcher
        .run(source, |batch, stats| {
            total += batch.len() as u64;
            if newest_first {
                newest_batches.push(batch);
            } else {
                write_buffer.extend(batch);
                if write_buffer.len() >= FLUSH_THRESHOLD {
                    flush(&mut write_buffer, &mut out, &mut first_batch)?;
                }
            }
            let fraction = match max_messages {
                Some(max) => (total as f64 / max as f64).min(1.0),
                None => stats.fraction,
            };
            report(total, fraction, stats.requests, stats.rate_limited, &mut last_report, false);
            Ok(())
        })
        .await?;
    let stats = fetcher.stats();
    report(total, 1.0, stats.requests, stats.rate_limited, &mut last_report, true);

    for mut batch in newest_batches.into_iter().rev() {
        batch.reverse();
        write_buffer.extend(batch);
        if write_buffer.len() >= FLUSH_THRESHOLD {
            flush(&mut write_buffer, &mut out, &mut first_batch)?;
        }
    }
    flush(&mut write_buffer, &mut out, &mut first_batch)?;

    if format.is_html() {
        out.write_all(render::render_html_footer(total, &now()).as_bytes())?;
    } else if format == Format::Json {
        out.write_all(render::json_footer(total).as_bytes())?;
    }
    out.flush()?;
    Ok(total)
}
