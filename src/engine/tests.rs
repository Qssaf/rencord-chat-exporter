// SPDX-License-Identifier: MIT
// Ported from ChatExporter's fetchEngine.test.ts (Copyright (c) 2026 Vendicated and contributors).

// A simulated channel with Discord's paging, 429s and token bucket checks the real engine without a
// network; tests run on tokio's paused clock, so latency and pacing take virtual time.

use std::collections::HashSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{TimeZone, Utc};
use serde_json::{json, Value};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::*;
use crate::{snowflake_from_unix_ms, Cursor, ExportError, FetchError, Page, PageSource};

fn rng(mut seed: u32) -> impl FnMut() -> f64 {
    move || {
        seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        f64::from(seed) / 4_294_967_296.0
    }
}

struct Channel {
    channel_id: u64,
    sorted: Vec<u64>,
    end: u64,
}

/// Bursty history: quiet years, then dense bursts, like most real channels.
fn make_channel(count: usize, seed: u32, burst_frac: f64) -> Channel {
    let mut r = rng(seed);
    let created = Utc.with_ymd_and_hms(2021, 1, 1, 0, 0, 0).unwrap().timestamp_millis() as f64;
    let now = Utc.with_ymd_and_hms(2026, 12, 1, 0, 0, 0).unwrap().timestamp_millis() as f64;
    let mut ids = HashSet::new();
    let bursts: Vec<f64> = (0..12).map(|_| created + r() * (now - created)).collect();
    while ids.len() < count {
        let t = if r() >= burst_frac {
            created + r() * (now - created)
        } else {
            let burst = bursts[(r() * bursts.len() as f64).floor() as usize];
            burst + r() * 3.0 * 86_400_000.0
        };
        if t >= now {
            continue;
        }
        ids.insert(snowflake_from_unix_ms(t.floor() as i64) | (r() * 4096.0).floor() as u64);
    }
    let mut sorted: Vec<u64> = ids.into_iter().collect();
    sorted.sort_unstable();
    Channel { channel_id: snowflake_from_unix_ms(created as i64), sorted, end: snowflake_from_unix_ms(now as i64) + 1 }
}

#[derive(Default)]
struct ServerOpts {
    /// Milliseconds per answer.
    latency: Option<Box<dyn FnMut() -> f64 + Send>>,
    /// Requests allowed per window before 429s; `None` means no limit.
    per_window: Option<u32>,
    window_ms: Option<f64>,
    transient_every: Option<u64>,
    /// A token bucket like Discord's shared per-channel limit: burst size and refill per second.
    bucket: Option<(f64, f64)>,
    /// This request (1-based) fails fatally.
    fatal_at: Option<u64>,
    /// Instead of answering 429, wait it out and flag the page, like RustCord's HTTP client.
    absorb_429s: bool,
}

#[derive(Default, Clone, Copy, Debug)]
struct Log {
    requests: u64,
    limited: u64,
}

struct ServerState {
    opts: ServerOpts,
    window_start: Instant,
    in_window: u32,
    n: u64,
    tokens: f64,
    refilled_at: Instant,
    log: Log,
}

struct FakeServer {
    sorted: Arc<Vec<u64>>,
    st: Mutex<ServerState>,
}

impl FakeServer {
    fn new(sorted: &[u64], opts: ServerOpts) -> Arc<Self> {
        let tokens = opts.bucket.map_or(0.0, |(capacity, _)| capacity);
        Arc::new(FakeServer {
            sorted: Arc::new(sorted.to_vec()),
            st: Mutex::new(ServerState {
                opts,
                window_start: Instant::now(),
                in_window: 0,
                n: 0,
                tokens,
                refilled_at: Instant::now(),
                log: Log::default(),
            }),
        })
    }

    fn log(&self) -> Log {
        self.st.lock().unwrap().log
    }

    /// The 429 this request gets, if any, in milliseconds to wait.
    fn admit(st: &mut ServerState) -> Option<f64> {
        let now = Instant::now();
        if let Some((capacity, per_sec)) = st.opts.bucket {
            st.tokens = capacity.min(st.tokens + (now - st.refilled_at).as_secs_f64() * per_sec);
            st.refilled_at = now;
            if st.tokens < 1.0 {
                return Some(((1.0 - st.tokens) / per_sec * 1000.0).ceil());
            }
            st.tokens -= 1.0;
        }
        if let Some(per_window) = st.opts.per_window {
            let window_ms = st.opts.window_ms.unwrap_or(1000.0);
            let elapsed = (now - st.window_start).as_secs_f64() * 1000.0;
            if elapsed >= window_ms {
                st.window_start = now;
                st.in_window = 0;
            }
            st.in_window += 1;
            if st.in_window > per_window {
                return Some((window_ms - (now - st.window_start).as_secs_f64() * 1000.0).max(1.0));
            }
        }
        None
    }

    async fn answer(&self, cursor: Cursor) -> Result<Page, FetchError> {
        let mut was_rate_limited = false;
        let (n, latency) = loop {
            let wait_ms = {
                let mut st = self.st.lock().unwrap();
                st.log.requests += 1;
                st.n += 1;
                match Self::admit(&mut st) {
                    None => {
                        let latency = st.opts.latency.as_mut().map_or(0.0, |f| f());
                        break (st.n, latency);
                    }
                    Some(retry_ms) => {
                        st.log.limited += 1;
                        if !st.opts.absorb_429s {
                            return Err(FetchError::RateLimited { retry_after: Duration::from_secs_f64(retry_ms / 1000.0), global: false });
                        }
                        retry_ms
                    }
                }
            };
            was_rate_limited = true;
            tokio::time::sleep(Duration::from_secs_f64(wait_ms / 1000.0)).await;
        };
        tokio::time::sleep(Duration::from_secs_f64(latency / 1000.0)).await;
        {
            let st = self.st.lock().unwrap();
            if st.opts.fatal_at == Some(n) {
                return Err(FetchError::Fatal("HTTP 403: Forbidden".into()));
            }
            if st.opts.transient_every.is_some_and(|every| n % every == 0) {
                return Err(FetchError::Transient("HTTP 502".into()));
            }
        }
        let sorted = &self.sorted;
        let page = match cursor {
            Cursor::After(a) => {
                let i = sorted.partition_point(|&x| x < a + 1);
                &sorted[i..(i + PAGE_SIZE).min(sorted.len())]
            }
            Cursor::Before(b) => {
                let i = sorted.partition_point(|&x| x < b);
                &sorted[i.saturating_sub(PAGE_SIZE)..i]
            }
        };
        let messages = page.iter().rev().map(|id| json!({ "id": id.to_string(), "bot": id % 7 == 0 })).collect();
        Ok(Page { messages, was_rate_limited })
    }
}

impl PageSource for FakeServer {
    fn fetch(&self, cursor: Cursor) -> Pin<Box<dyn Future<Output = Result<Page, FetchError>> + Send + '_>> {
        Box::pin(self.answer(cursor))
    }
}

struct Collected {
    out: Vec<u64>,
    n: u64,
    stats: EngineStats,
}

fn opts(after: u64, before: u64) -> EngineOptions {
    EngineOptions::new(after, before, 12)
}

async fn collect_with(o: EngineOptions, server: &Arc<FakeServer>, cancel: CancellationToken) -> Result<Collected, ExportError> {
    let fetcher = ParallelFetcher::new(o, cancel);
    let mut out = Vec::new();
    let n = fetcher
        .run(server.clone(), |batch, _| {
            out.extend(batch.iter().map(|m| m["id"].as_str().unwrap().parse::<u64>().unwrap()));
            Ok(())
        })
        .await?;
    Ok(Collected { out, n, stats: fetcher.stats() })
}

async fn collect(o: EngineOptions, server: &Arc<FakeServer>) -> Result<Collected, ExportError> {
    collect_with(o, server, CancellationToken::new()).await
}

fn latency(ms: f64) -> Option<Box<dyn FnMut() -> f64 + Send>> {
    Some(Box::new(move || ms))
}

fn channel() -> Channel {
    make_channel(25_000, 1, 0.85)
}

fn fingerprint(c: &Channel) -> (usize, u64, u64, u64, u64, u64) {
    let sum = c.sorted.iter().fold(0u64, |a, &x| a.wrapping_add(x));
    (c.sorted.len(), c.sorted[0], *c.sorted.last().unwrap(), sum, c.channel_id, c.end)
}

#[test]
fn simulated_channels_match_the_typescript_ones() {
    // From fetchEngine.test.ts's makeChannel under bun: count, first, last, sum mod 2^64, channel id, end.
    assert_eq!(
        fingerprint(&make_channel(25_000, 1, 0.85)),
        (25000, 794653999360904203, 1576755449762414818, 8155504752349410200, 794354201395200000, 1577111991091200001)
    );
    assert_eq!(
        fingerprint(&make_channel(120_000, 5, 0.85)),
        (120000, 794373516429362418, 1577109179154301978, 14901153192193978622, 794354201395200000, 1577111991091200001)
    );
    assert_eq!(
        fingerprint(&make_channel(30, 4, 0.85)),
        (30, 834075772439233297, 1562210131574262216, 16888011232714480306, 794354201395200000, 1577111991091200001)
    );
    assert_eq!(
        fingerprint(&make_channel(25_000, 2, 0.0)),
        (25000, 794378986846162706, 1577090844802942028, 5177518754687074853, 794354201395200000, 1577111991091200001)
    );
}

#[tokio::test(start_paused = true)]
async fn returns_every_message_once_in_ascending_order() {
    let ch = channel();
    let server = FakeServer::new(&ch.sorted, ServerOpts { latency: latency(1.0), ..Default::default() });
    let mut o = opts(0, ch.end);
    o.partition_from = Some(ch.channel_id);
    let r = collect(o, &server).await.unwrap();
    assert_eq!(r.n, ch.sorted.len() as u64);
    assert_eq!(r.out, ch.sorted);
}

#[tokio::test(start_paused = true)]
async fn matches_a_single_sequential_cursor_on_a_bounded_range() {
    let ch = channel();
    let (a, b) = (ch.sorted[3000] - 1, ch.sorted[17000]);
    let server = FakeServer::new(&ch.sorted, ServerOpts { latency: latency(1.0), ..Default::default() });
    let mut o = opts(a, b);
    o.partition_from = Some(ch.channel_id);
    let par = collect(o, &server).await.unwrap();
    let seq = collect(EngineOptions::new(a, b, 1), &server).await.unwrap();
    assert_eq!(par.out, seq.out);
    assert_eq!(par.out.len(), 14000);
}

#[tokio::test(start_paused = true)]
async fn desc_with_a_limit_takes_the_newest_n_newest_first() {
    let ch = channel();
    let server = FakeServer::new(&ch.sorted, ServerOpts { latency: latency(1.0), ..Default::default() });
    let mut o = opts(0, ch.end);
    o.direction = Direction::Desc;
    o.max_messages = Some(1234);
    let r = collect(o, &server).await.unwrap();
    let expected: Vec<u64> = ch.sorted[ch.sorted.len() - 1234..].iter().rev().copied().collect();
    assert_eq!(r.out, expected);
}

#[tokio::test(start_paused = true)]
async fn asc_with_a_limit_and_a_filter_counts_only_kept_messages() {
    let ch = channel();
    let server = FakeServer::new(&ch.sorted, ServerOpts { latency: latency(1.0), ..Default::default() });
    let mut o = opts(0, ch.end);
    o.partition_from = Some(ch.channel_id);
    o.max_messages = Some(5000);
    o.filter = Some(Box::new(|m: &Value| !m["bot"].as_bool().unwrap()));
    let r = collect(o, &server).await.unwrap();
    let expected: Vec<u64> = ch.sorted.iter().copied().filter(|id| id % 7 != 0).take(5000).collect();
    assert_eq!(r.out, expected);
}

#[tokio::test(start_paused = true)]
async fn survives_429s_and_transient_errors_without_losing_or_repeating_anything() {
    let ch = channel();
    let server = FakeServer::new(
        &ch.sorted,
        ServerOpts { latency: latency(2.0), per_window: Some(6), window_ms: Some(40.0), transient_every: Some(37), ..Default::default() },
    );
    let mut o = opts(0, ch.end);
    o.partition_from = Some(ch.channel_id);
    let r = collect(o, &server).await.unwrap();
    let log = server.log();
    assert_eq!(r.out, ch.sorted);
    assert!(log.limited > 0);
    assert_eq!(r.stats.rate_limited, log.limited);
    assert!(r.stats.retries > 0);
}

#[tokio::test(start_paused = true)]
async fn a_fatal_error_fails_the_run_instead_of_returning_a_partial_export() {
    let ch = channel();
    let server = FakeServer::new(&ch.sorted, ServerOpts { latency: latency(1.0), fatal_at: Some(30), ..Default::default() });
    let mut o = opts(0, ch.end);
    o.partition_from = Some(ch.channel_id);
    match collect(o, &server).await {
        Err(ExportError::Fetch(msg)) => assert!(msg.contains("HTTP 403"), "{msg}"),
        Err(other) => panic!("expected the 403, got {other:?}"),
        Ok(r) => panic!("expected the 403, got {} messages", r.n),
    }
}

#[tokio::test(start_paused = true)]
async fn transient_errors_give_up_after_max_attempts() {
    let ch = channel();
    let server = FakeServer::new(&ch.sorted, ServerOpts { latency: latency(1.0), transient_every: Some(1), ..Default::default() });
    match collect(opts(0, ch.end), &server).await {
        Err(ExportError::Fetch(msg)) => assert!(msg.contains("HTTP 502") && msg.contains("4 attempts"), "{msg}"),
        other => panic!("expected the 502 to fail the run, got {:?}", other.map(|r| r.n)),
    }
    assert_eq!(server.log().requests, 4);
}

#[tokio::test(start_paused = true)]
async fn cancel_stops_the_run_with_canceled() {
    let ch = channel();
    let server = FakeServer::new(&ch.sorted, ServerOpts { latency: latency(5.0), ..Default::default() });
    let cancel = CancellationToken::new();
    let trigger = cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(30)).await;
        trigger.cancel();
    });
    let started = Instant::now();
    let r = collect_with(opts(0, ch.end), &server, cancel).await;
    assert!(matches!(r, Err(ExportError::Canceled)), "{:?}", r.map(|r| r.n));
    // Promptly: requests in flight are dropped, not waited for.
    assert!(started.elapsed() < Duration::from_millis(40), "{:?}", started.elapsed());
}

#[tokio::test(start_paused = true)]
async fn memory_stays_bounded_by_max_buffered_however_big_the_channel() {
    let mut peaks = Vec::new();
    for data in [channel(), make_channel(120_000, 5, 0.85)] {
        let server = FakeServer::new(&data.sorted, ServerOpts { latency: latency(1.0), ..Default::default() });
        let mut o = opts(0, data.end);
        o.partition_from = Some(data.channel_id);
        o.max_buffered = 2000;
        let r = collect(o, &server).await.unwrap();
        assert_eq!(r.out, data.sorted);
        println!("{} messages: peak {} buffered", data.sorted.len(), r.stats.peak_buffered);
        peaks.push(r.stats.peak_buffered);
    }
    // Pages already in flight when the cap is reached still land, so some overshoot is
    // expected; what matters is that it doesn't grow with the channel (5x more messages).
    for &p in &peaks {
        assert!(p <= 2000 * 4, "peak {p}");
    }
    assert!(peaks[1] as f64 <= peaks[0] as f64 * 1.5, "{peaks:?}");
}

#[tokio::test(start_paused = true)]
async fn a_channel_that_fits_in_one_page_costs_one_request_at_any_concurrency() {
    let small = make_channel(30, 4, 0.85);
    for concurrency in [4, 12] {
        let server = FakeServer::new(&small.sorted, ServerOpts { latency: latency(50.0), ..Default::default() });
        let mut o = EngineOptions::new(0, small.end, concurrency);
        o.partition_from = Some(small.channel_id);
        let r = collect(o, &server).await.unwrap();
        assert_eq!(r.out, small.sorted);
        assert_eq!(server.log().requests, 1);
    }
}

#[tokio::test(start_paused = true)]
async fn empty_and_tiny_ranges() {
    let ch = channel();
    let server = FakeServer::new(&ch.sorted, ServerOpts { latency: latency(1.0), ..Default::default() });
    assert_eq!(collect(opts(5, 6), &server).await.unwrap().n, 0);
    let empty = FakeServer::new(&[], ServerOpts::default());
    assert_eq!(collect(opts(0, ch.end), &empty).await.unwrap().n, 0);
    let one = collect(opts(ch.sorted[10] - 1, ch.sorted[10] + 1), &server).await.unwrap();
    assert_eq!(one.out, vec![ch.sorted[10]]);
}

// Time below runs 20x faster than live: ~1 s per page as measured becomes 50 ms, and rates are
// multiplied by 20 (kept from the TypeScript tests so the thresholds read the same).
const SCALE: f64 = 20.0;

async fn twelve_workers_no_limit(shape: &str, data: Channel, min_rate: f64, max_waste: f64) {
    let mut r = rng(7);
    let server = FakeServer::new(&data.sorted, ServerOpts { latency: Some(Box::new(move || 40.0 + r() * 20.0)), ..Default::default() });
    let mut o = opts(0, data.end);
    o.partition_from = Some(data.channel_id);
    o.max_rate = Some(12.0 * SCALE);
    o.start_rate = Some(12.0 * SCALE);
    let t0 = Instant::now();
    let res = collect(o, &server).await.unwrap();
    let secs = t0.elapsed().as_secs_f64() * SCALE;
    let n = res.n as f64;
    let ideal = (n / PAGE_SIZE as f64).ceil();
    let log = server.log();
    println!("{shape}: {} msg/s, {} requests for {ideal} ideal pages, {} chains", (n / secs).round(), log.requests, res.stats.chains);
    assert_eq!(res.n, data.sorted.len() as u64);
    assert!(n / secs > min_rate, "{} msg/s", n / secs);
    assert!((log.requests as f64) < ideal * max_waste, "{} requests", log.requests);
}

#[tokio::test(start_paused = true)]
async fn twelve_workers_at_discord_like_latency_no_limit_steady_channel() {
    // One cursor does ~100 msg/s here (a page per second); 12 workers should do 8x that.
    twelve_workers_no_limit("steady", make_channel(25_000, 2, 0.0), 800.0, 1.15).await;
}

#[tokio::test(start_paused = true)]
async fn twelve_workers_at_discord_like_latency_no_limit_bursty_channel() {
    twelve_workers_no_limit("bursty", channel(), 650.0, 1.5).await;
}

#[tokio::test(start_paused = true)]
async fn the_pacer_settles_under_a_token_bucket_limit_instead_of_bouncing_off_it() {
    // Live: about 6 pages/s sustained on one channel, bursts of ~30.
    let ch = channel();
    let mut r = rng(11);
    let server = FakeServer::new(
        &ch.sorted,
        ServerOpts { latency: Some(Box::new(move || 40.0 + r() * 20.0)), bucket: Some((30.0, 6.0 * SCALE)), ..Default::default() },
    );
    let mut o = opts(0, ch.end);
    o.partition_from = Some(ch.channel_id);
    o.max_rate = Some(12.0 * SCALE);
    o.start_rate = Some(8.0 * SCALE);
    o.min_rate = Some(SCALE);
    let t0 = Instant::now();
    let res = collect(o, &server).await.unwrap();
    let secs = t0.elapsed().as_secs_f64() * SCALE;
    let log = server.log();
    let rate = res.out.len() as f64 / secs;
    println!(
        "bucket 6/s: {} msg/s, {} requests, {} 429s, final rate {:.2}/s",
        rate.round(),
        log.requests,
        log.limited,
        res.stats.rate / SCALE
    );
    assert_eq!(res.out, ch.sorted);
    assert!((log.limited as f64 / log.requests as f64) < 0.1, "{log:?}");
    assert!(rate > 450.0, "{rate} msg/s");
}

#[tokio::test(start_paused = true)]
async fn pages_the_source_already_waited_out_slow_the_pacer_without_pausing_it() {
    // RustCord's HTTP client sleeps through 429s itself and flags the page: the engine must still
    // back off (once per burst), count them, and lose nothing.
    let ch = channel();
    let mut r = rng(11);
    let server = FakeServer::new(
        &ch.sorted,
        ServerOpts {
            latency: Some(Box::new(move || 40.0 + r() * 20.0)),
            bucket: Some((30.0, 6.0 * SCALE)),
            absorb_429s: true,
            ..Default::default()
        },
    );
    let mut o = opts(0, ch.end);
    o.partition_from = Some(ch.channel_id);
    // The same settings as the token-bucket test above, so the two runs compare directly.
    o.max_rate = Some(12.0 * SCALE);
    o.start_rate = Some(8.0 * SCALE);
    o.min_rate = Some(SCALE);
    let t0 = Instant::now();
    let res = collect(o, &server).await.unwrap();
    let secs = t0.elapsed().as_secs_f64() * SCALE;
    let log = server.log();
    println!(
        "absorbed 429s: {} msg/s, {} requests, {} 429s, {} flagged pages, final rate {:.2}/s",
        (res.out.len() as f64 / secs).round(),
        log.requests,
        log.limited,
        res.stats.rate_limited,
        res.stats.rate / SCALE
    );
    assert_eq!(res.out, ch.sorted);
    assert!(res.stats.rate_limited > 0, "no flagged pages reached the engine");
    assert!(res.stats.rate < 12.0 * SCALE, "the rate was never cut: {}", res.stats.rate);
    assert!(res.stats.rate >= SCALE, "cut below min_rate: {}", res.stats.rate);
}

#[test]
fn a_flagged_page_cuts_the_rate_once_per_burst() {
    let rt = tokio::runtime::Builder::new_current_thread().enable_time().start_paused(true).build().unwrap();
    rt.block_on(async {
        let pacer = Pacer::new(Some(10.0), Some(8.0), Some(1.0));
        let sent = pacer.now_ms();
        tokio::time::advance(Duration::from_millis(5)).await;
        pacer.congested(sent);
        assert_eq!(pacer.rate(), 6.0);
        // Sent before that cut: same burst, no second cut.
        pacer.congested(sent);
        assert_eq!(pacer.rate(), 6.0);
        // No pause: the next slot is immediate.
        let t0 = Instant::now();
        assert!(pacer.acquire(&CancellationToken::new()).await.is_ok());
        assert_eq!(t0.elapsed(), Duration::ZERO);
        // A request sent after the cut that is flagged again starts a new burst.
        let later = pacer.now_ms();
        pacer.congested(later);
        assert_eq!(pacer.rate(), 4.5);
    });
}
