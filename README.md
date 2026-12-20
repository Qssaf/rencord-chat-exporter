# rencord-chat-exporter

The core of the RustCord port of ChatExporter, the Vencord plugin that exports a
Discord channel, DM or thread to HTML, JSON, CSV or plain text. This crate is the part that doesn't
depend on a client:

- the parallel history fetcher (`fetchEngine.ts`): it cuts the snowflake range into chains with
  their own cursors, keeps up to 12 requests in flight, paces them with an AIMD rate that settles
  under Discord's per-channel limit, keeps memory bounded, and hands messages out in exact order;
- the renderers from `index.tsx`: Discord-styled HTML (dark and light), JSON, CSV and plain text,
  written to any `std::io::Write` in batches of 20,000 messages.

RustCord supplies the HTTP side by implementing `PageSource`, and the UI (format picker, progress,
cancel button) around `export()`.

## API

```rust
pub type Snowflake = u64;
pub enum Format { HtmlDark, HtmlLight, Json, Csv, PlainText }   // .extension(), .label(), Format::ALL
pub struct ExportOptions { format, after, before, max_messages, include_bots, newest_first, hyper }
pub struct ChannelInfo { id: Snowflake, name: String }
pub enum Cursor { After(Snowflake), Before(Snowflake) }
pub struct Page { messages: Vec<serde_json::Value>, was_rate_limited: bool }
pub enum FetchError { RateLimited { retry_after: Duration, global: bool }, Transient(String), Fatal(String) }
pub trait PageSource: Send + Sync + 'static {
    fn fetch(&self, cursor: Cursor) -> Pin<Box<dyn Future<Output = Result<Page, FetchError>> + Send + '_>>;
}
pub struct Progress { messages, fraction, msg_per_sec, requests, rate_limited }
pub enum ExportError { Canceled, Fetch(String), Io(std::io::Error) }

pub async fn export<W: Write + Send>(channel: &ChannelInfo, opts: &ExportOptions, source: Arc<dyn PageSource>,
    out: W, cancel: CancellationToken, progress: impl Fn(Progress) + Send + Sync) -> Result<u64, ExportError>;
pub fn snowflake_from_unix_ms(ms: i64) -> Snowflake;
```

- `PageSource::fetch` returns up to 100 raw Discord message objects strictly after/before the
  cursor, in any order (`GET /channels/{id}/messages?limit=100&after=|before=`).
  - `Err(RateLimited)`: Discord answered 429. Every request pauses for `retry_after`, and the rate
    drops by a quarter (once per burst of 429s).
  - `Ok(Page { was_rate_limited: true, .. })`: the source already waited out a 429 itself. The rate
    drops the same way, without a pause.
  - `Err(Transient)`: network error or 5xx. The page is retried with backoff, up to 4 attempts in all.
  - `Err(Fatal)`: anything else. The export fails.
- `export` returns how many messages it wrote. On any error, what was already written to `out` is
  an incomplete export, so the caller should delete it. Cancelling the token returns
  `ExportError::Canceled` straight away, because requests in flight are dropped.
- `max_messages: Some(0)` means no limit. `newest_first` only matters with a limit: it takes the
  newest N, which are still written oldest first.
- `progress` is called after each batch of messages (at most every 100 ms) and once at the end,
  with `fraction` set to 1.0.
- Speed profiles: `hyper` runs 12 requests in flight, starting at 6/s and allowed between 1 and
  10/s. Paced runs 3 in flight at 2/s, allowed between 0.5 and 2/s. Both come from the plugin's
  `HYPER`/`PACED`, which were measured live.
  - So 1000 msg/s (10 pages/s) is hyper's ceiling.
  - Discord's per-channel limit was measured at about 5–6 pages/s. Against a simulated channel
    (~1 s pages) limited to 6 pages/s, hyper averaged ~560 msg/s over 20,000 messages.
  - With no limit, the rate ramps from 6 to 10 pages/s: hyper averaged 692 msg/s over 20,000
    messages and 911 msg/s over 200,000 (`examples/fake_export.rs`).
  - In RustCord, use `Http::export_page`. `Http::messages` and `messages_after` also wait on
    `ratelimit::history_page` (0.5 pages/s, then 0.1/s after 30 pages), which would cap an export at
    50 msg/s or less.

Also public, beyond what `export` needs:

- `export_in`: `export` with a chosen time zone and clock for the dates in the output. `export`
  uses the local zone.
- `engine`: `ParallelFetcher`, `EngineOptions`, `Pacer` (shareable between fetchers, as the forum
  exporter needs), `EngineStats` and `Direction`.
- `render`: the individual renderers, `group_messages`, `format_markdown` and `sanitize_html`.

## Tests

```sh
cargo test                         # engine, renderer and whole-export tests
cargo clippy --all-targets
cargo run --release --example fake_export -- 20000 6   # every format, against a simulated channel limited to 6 pages/s
```

- **Engine tests** (`src/engine/tests.rs`): every test in `fetchEngine.test.ts`, ported, plus
  tests for `was_rate_limited` and transient give-up.
  - They run against a fake server with Discord's paging rules, 429s, 5xx errors and a token
    bucket.
  - They run on tokio's paused clock, so latency, `retry_after` and pacing take virtual time, and
    the msg/s thresholds hold however busy the machine is.
  - The simulated channels are checked against the TypeScript ones (same ids).
  - The stats are close to the bun run: 253/287 requests and 12/53 chains, against bun's
    253/286 and 12/53.
- **Golden tests** (`tests/golden/`): the exact output of ChatExporter's own TypeScript
  renderers, for a fixture covering markdown, attachments, embeds, reactions, stickers, replies,
  grouping and a lone surrogate. `tests/export.rs` checks that `export_in` reproduces all five
  formats byte for byte. To regenerate them:

  ```sh
  TZ=UTC bun tests/golden/generate.ts ../ChatExporter/index.tsx "$(mktemp -d)"
  ```

## Not ported

- **Forums** (the thread catalog in one file, or the ZIP with one page per post) and thread
  discovery.
- **The plugin's UI**: modal, export dock, toasts, save dialog and the context-menu entries.
- **HTTP**: RustCord's client implements `PageSource`.

## Differences from the TypeScript

- **HTML escaping.** Values the original put into HTML unescaped are now escaped: attachment and
  embed URLs, ids, content types, sizes, reaction names and counts. URLs from message data that
  aren't http(s) become `#`, and ids inside `onclick` are escaped for JavaScript. For normal
  Discord data the bytes don't change, except that `&` in a URL becomes `&amp;`, which browsers
  read back as `&`.
- **CSV quoting.** Every CSV field doubles its quotes. The original left attachment URLs,
  reactions and sticker names unescaped.
- **Bad timestamps.** A missing or unparsable `timestamp` (or `edited_timestamp`) fails the export
  with `ExportError::Fetch`. The original printed "Invalid Date" in HTML and threw in CSV and
  plain text. JSON still copies messages as they are.
- **Date format.** Dates are always en-US (`3/5/2026, 7:04:09 AM`, `07:04 AM`, `1,234`), in the
  zone given to `export_in`. The original used the browser's locale.
- **Dollar signs stay literal.** The original put code spans and links back with JavaScript's
  `String.replace`, which expands `$$`, `$&` and similar in the text being inserted, so
  `` `echo $$` `` came out as `echo $`. Here they come out as written.
- **NUL characters** in message text become U+FFFD before markdown, because NUL delimits the
  markdown placeholders.
- **JSON key order.** Keys inside message rows come out sorted, because serde_json runs without
  `preserve_order`, as it does in RustCord. The original kept Discord's order.
- **Pacer sleeps** are rounded up to whole microseconds. Otherwise a float remainder becomes a
  zero-length sleep, and the pacer spins on it.
- **Rendering blocks the export task.** Rendering a 20,000-message HTML batch takes a few hundred
  milliseconds in release builds, and it runs inside the `export` future, as it ran on the JS
  thread before. Run `export` on a runtime thread that nothing latency-sensitive shares.

## Dependencies

All of these are already in RustCord's `Cargo.lock`, and this crate's lockfile pins the same
versions, so the crate adds nothing new:

- `tokio`, `tokio-util` (`CancellationToken`), `serde_json`, `chrono`.
- `futures-util` (`alloc` only), for `join_all`. The workers run concurrently inside the one
  `export` future instead of being spawned, so the fetcher's state changes stay atomic between
  awaits, as they were in JavaScript.
- `regex`, already a dependency of RustCord's `crates/rencord`. `format_markdown` makes the
  original's 13 regex passes in the same order, so it renders the same.

## License

MIT (see `LICENSE`). ChatExporter itself is GPL-3.0-or-later; this port is relicensed by its author so it can be built into RustCord, which is under the PolyForm Noncommercial License. The HTML export's stylesheet follows [DiscordChatExporter](https://github.com/Tyrrrz/DiscordChatExporter)'s template (MIT, Oleksii Holub); its notice is in `LICENSE`.
