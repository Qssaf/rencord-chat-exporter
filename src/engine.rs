// SPDX-License-Identifier: MIT
// Ported from ChatExporter's fetchEngine.ts (Copyright (c) 2026 Vendicated and contributors).

//! Cuts the snowflake range into chains with their own cursors, so several pages of history are in
//! flight at once while messages still come out in exact order; idle workers take the earliest work.

use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use futures_util::future::join_all;
use serde_json::Value;
use tokio::sync::Notify;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::{Cursor, ExportError, FetchError, PageSource, Snowflake};

pub const PAGE_SIZE: usize = 100;

/// Keep a message? Rejected ones don't count toward `max_messages`.
pub type Filter = Box<dyn Fn(&Value) -> bool + Send + Sync>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Direction {
    /// Oldest messages first.
    Asc,
    /// Newest messages first; only differs from `Asc` with `max_messages`.
    Desc,
}

pub struct EngineOptions {
    /// Exclusive lower bound of the id range.
    pub after_id: Snowflake,
    /// Exclusive upper bound of the id range.
    pub before_id: Snowflake,
    /// Where to start cutting the range (the channel's own id: nothing older exists).
    pub partition_from: Option<Snowflake>,
    pub direction: Direction,
    /// Requests in flight at most.
    pub concurrency: usize,
    /// Requests per second to aim for at most (`None`: unlimited). The rate starts at
    /// `start_rate`, drops by a quarter on every 429 and creeps back up while answers keep coming.
    pub max_rate: Option<f64>,
    pub start_rate: Option<f64>,
    pub min_rate: Option<f64>,
    /// Share one pacer between fetchers (a forum's threads), so together they keep to one rate.
    pub pacer: Option<Arc<Pacer>>,
    /// Stop after this many accepted messages.
    pub max_messages: Option<u64>,
    pub filter: Option<Filter>,
    /// Don't split a busy chain unless about this many messages are expected in its rest.
    pub min_split_messages: f64,
    /// Messages that may wait in memory for earlier ones. Below this, workers keep going on the
    /// chains they have; at it, they only take work at the front of the export.
    pub max_buffered: u64,
    /// Attempts per page on transient errors.
    pub max_attempts: u32,
}

impl EngineOptions {
    pub fn new(after_id: Snowflake, before_id: Snowflake, concurrency: usize) -> Self {
        EngineOptions {
            after_id,
            before_id,
            partition_from: None,
            direction: Direction::Asc,
            concurrency,
            max_rate: None,
            start_rate: None,
            min_rate: None,
            pacer: None,
            max_messages: None,
            filter: None,
            min_split_messages: 800.0,
            max_buffered: 20_000,
            max_attempts: 4,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct EngineStats {
    pub requests: u64,
    pub rate_limited: u64,
    pub retries: u64,
    pub accepted: u64,
    /// Messages fetched but thrown away because they fell past their chain's end.
    pub discarded: u64,
    pub chains: u64,
    /// 0..1, how much of the id range is covered.
    pub fraction: f64,
    pub concurrency: usize,
    /// Requests per second the pacer allows right now.
    pub rate: f64,
    /// Most messages held in memory at once, waiting for earlier ones.
    pub peak_buffered: u64,
}

struct Canceled;

/// Rounded up to whole microseconds: a float remainder like 2e-13 ms would otherwise become a
/// zero-length sleep, and the pacer would spin on it without the clock moving.
async fn sleep_ms(ms: f64, cancel: &CancellationToken) -> Result<(), Canceled> {
    let duration = Duration::from_micros((ms * 1000.0).ceil().max(0.0) as u64);
    tokio::select! {
        _ = cancel.cancelled() => Err(Canceled),
        _ = tokio::time::sleep(duration) => Ok(()),
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().expect("a chat-export engine lock was poisoned by an earlier panic")
}

/// Spaces requests out to a rate that adapts to Discord: a 429 cuts it by a quarter (once per
/// burst of 429s, not once per request in flight) and pauses everything for `retry_after`;
/// steady answers raise it again a little at a time, up to `max_rate`.
pub struct Pacer {
    origin: Instant,
    inner: Mutex<PacerInner>,
}

struct PacerInner {
    rate: f64,
    max_rate: f64,
    min_rate: f64,
    // Milliseconds since `origin`, so the arithmetic matches the Date.now() original.
    next_slot: f64,
    pause_until: f64,
    last_cut: f64,
    streak: u32,
}

impl Pacer {
    /// `None` for `max_rate` means unlimited; `start_rate` defaults to it, `min_rate` to 1.
    pub fn new(max_rate: Option<f64>, start_rate: Option<f64>, min_rate: Option<f64>) -> Self {
        let max_rate = max_rate.unwrap_or(f64::INFINITY);
        Pacer {
            origin: Instant::now(),
            inner: Mutex::new(PacerInner {
                rate: start_rate.unwrap_or(max_rate).min(max_rate),
                max_rate,
                min_rate: min_rate.unwrap_or(1.0),
                next_slot: 0.0,
                pause_until: 0.0,
                last_cut: 0.0,
                streak: 0,
            }),
        }
    }

    pub fn rate(&self) -> f64 {
        lock(&self.inner).rate
    }

    fn now_ms(&self) -> f64 {
        self.origin.elapsed().as_secs_f64() * 1000.0
    }

    /// Wait for this request's turn.
    async fn acquire(&self, cancel: &CancellationToken) -> Result<(), Canceled> {
        loop {
            let wait = {
                let mut p = lock(&self.inner);
                let now = self.now_ms();
                if p.pause_until > now {
                    Some((p.pause_until - now, true))
                } else if !p.rate.is_finite() {
                    return Ok(());
                } else {
                    let slot = now.max(p.next_slot);
                    p.next_slot = slot + 1000.0 / p.rate;
                    (slot > now).then_some((slot - now, false))
                }
            };
            match wait {
                Some((ms, true)) => {
                    sleep_ms(ms, cancel).await?;
                    continue;
                }
                Some((ms, false)) => sleep_ms(ms, cancel).await?,
                None => {}
            }
            // A 429 during the wait moved the pause past this slot: wait for that too.
            if lock(&self.inner).pause_until <= self.now_ms() {
                return Ok(());
            }
        }
    }

    fn rate_limited(&self, sent_at: f64, retry_after_ms: f64) {
        let now = self.now_ms();
        let mut p = lock(&self.inner);
        p.streak = 0;
        p.pause_until = p.pause_until.max(now + retry_after_ms + 50.0);
        p.next_slot = p.next_slot.max(p.pause_until);
        Self::cut(&mut p, sent_at, now);
    }

    /// The source already waited out a 429 for this request: slow down, but don't pause.
    fn congested(&self, sent_at: f64) {
        let now = self.now_ms();
        let mut p = lock(&self.inner);
        p.streak = 0;
        Self::cut(&mut p, sent_at, now);
    }

    fn cut(p: &mut PacerInner, sent_at: f64, now: f64) {
        if p.rate.is_finite() && sent_at >= p.last_cut {
            p.rate = p.min_rate.max(p.rate * 0.75);
            p.last_cut = now;
        }
    }

    fn succeeded(&self) {
        let mut p = lock(&self.inner);
        p.streak += 1;
        if p.streak >= 8 && p.rate.is_finite() && p.rate < p.max_rate {
            p.rate = p.max_rate.min(p.rate + p.max_rate / 40.0);
            p.streak = 0;
        }
    }
}

/// Key space: ascending ids for `Asc`, negated ids for `Desc`, so chains always move up.
type Key = i128;

struct Chain {
    id: u64,
    /// Exclusive, in key space: the next request continues after it.
    cursor: Key,
    /// Exclusive, in key space.
    end: Key,
    start: Key,
    busy: bool,
    done: bool,
    buf: Vec<Value>,
    /// Messages per key unit, from this chain's last full page.
    density: Option<f64>,
}

impl Chain {
    fn new(id: u64, cursor: Key, end: Key) -> Self {
        Chain { id, cursor, end, start: cursor, busy: false, done: false, buf: Vec::new(), density: None }
    }
}

struct State {
    chains: Vec<Chain>,
    next_chain_id: u64,
    /// Waiting for the first page before cutting the range.
    probing: bool,
    in_flight: usize,
    global_density: Option<f64>,
    emitted: u64,
    /// Accepted messages not handed out yet.
    buffered: u64,
    /// No more requests: everything is fetched, the limit was reached, or it failed.
    finished: bool,
    /// No more output: the limit was reached, or it failed.
    halted: bool,
    failure: Option<ExportError>,
    stats: EngineStats,
}

impl State {
    fn chain(&mut self, id: u64) -> Option<&mut Chain> {
        self.chains.iter_mut().find(|c| c.id == id)
    }

    fn new_chain(&mut self, cursor: Key, end: Key) -> Chain {
        self.next_chain_id += 1;
        Chain::new(self.next_chain_id, cursor, end)
    }
}

/// Why a fetch stopped before its page was merged.
enum Stop {
    /// The internal token fired: canceled by the caller, the limit was reached, or another worker failed.
    Aborted,
    Failed(ExportError),
}

pub struct ParallelFetcher {
    o: EngineOptions,
    dir: Key,
    total: Key,
    p_lo: Key,
    p_hi: Key,
    pacer: Arc<Pacer>,
    /// The caller's token; `ctrl` is its child, also fired when the fetch ends early.
    cancel: CancellationToken,
    ctrl: CancellationToken,
    state: Mutex<State>,
    changed: Notify,
}

impl ParallelFetcher {
    pub fn new(o: EngineOptions, cancel: CancellationToken) -> Self {
        let dir: Key = if o.direction == Direction::Desc { -1 } else { 1 };
        let pacer = o.pacer.clone().unwrap_or_else(|| Arc::new(Pacer::new(o.max_rate, o.start_rate, o.min_rate)));
        let ctrl = cancel.child_token();
        let (after, before) = (Key::from(o.after_id), Key::from(o.before_id));
        let from = if dir > 0 { after } else { -before };
        let to = if dir > 0 { before } else { -after };
        let total = if to - from > 0 { to - from } else { 0 };
        let mut state = State {
            chains: Vec::new(),
            next_chain_id: 0,
            probing: false,
            in_flight: 0,
            global_density: None,
            emitted: 0,
            buffered: 0,
            finished: false,
            halted: false,
            failure: None,
            stats: EngineStats { rate: pacer.rate(), ..EngineStats::default() },
        };
        let (mut p_lo, mut p_hi) = (0, 0);
        if total > 1 {
            // Ids under the channel's own id can't exist: when cutting the range, that part
            // stays with the chain at its edge.
            p_lo = from;
            p_hi = to;
            if let Some(pf) = o.partition_from {
                let edge = (Key::from(pf) - 1) * dir;
                if dir > 0 && edge > from && edge < to {
                    p_lo = edge;
                }
                if dir < 0 && edge < to && edge > from {
                    p_hi = edge;
                }
            }
            // One chain until its first page is back: most channels and forum posts fit in one
            // page, and cutting the range before knowing would cost a request per chain.
            let first = state.new_chain(from, to);
            state.chains.push(first);
            state.probing = true;
            state.stats.chains = 1;
        }
        ParallelFetcher { o, dir, total, p_lo, p_hi, pacer, cancel, ctrl, state: Mutex::new(state), changed: Notify::new() }
    }

    pub fn stats(&self) -> EngineStats {
        lock(&self.state).stats.clone()
    }

    /// Fetch everything, handing accepted messages to `sink` in direction order; returns how many.
    /// The workers run inside this one future, not spawned, so state changes between awaits stay atomic as in the JS original.
    pub async fn run<F>(&self, source: Arc<dyn PageSource>, sink: F) -> Result<u64, ExportError>
    where
        F: FnMut(Vec<Value>, &EngineStats) -> Result<(), ExportError> + Send,
    {
        let sink = Mutex::new(sink);
        join_all((0..self.o.concurrency.max(1)).map(|_| self.worker(&source, &sink))).await;
        let mut st = lock(&self.state);
        if let Some(e) = st.failure.take() {
            return Err(e);
        }
        if self.cancel.is_cancelled() {
            return Err(ExportError::Canceled);
        }
        st.stats.fraction = 1.0;
        Ok(st.emitted)
    }

    fn wake(&self) {
        self.changed.notify_waiters();
    }

    fn fail(&self, st: &mut State, err: ExportError) {
        if st.failure.is_none() {
            st.failure = Some(err);
        }
        st.finished = true;
        st.halted = true;
        self.ctrl.cancel();
        self.wake();
    }

    fn expected_in(&self, st: &State, c: &Chain, span: Key) -> Option<f64> {
        c.density.or(st.global_density).map(|d| span as f64 * d)
    }

    /// The earliest work there is: an idle chain, or the far half of a busy one.
    fn pick(&self, st: &mut State) -> Option<usize> {
        if st.probing {
            let first = st.chains.first()?;
            return (!first.busy && !first.done).then_some(0);
        }
        let max_buffered = self.o.max_buffered;
        let full = st.buffered >= max_buffered;
        if !full {
            if let Some(i) = st.chains.iter().position(|c| !c.done && !c.busy) {
                return Some(i);
            }
        }
        // Memory is full: only work at the front drains it, so stay within the stretch after
        // the front that holds about max_buffered messages (or the first few chains, before
        // there's a density to measure that by).
        let d0 = st.global_density.filter(|&d| d != 0.0);
        let window_end = match (full, st.chains.iter().find(|c| !c.done), d0) {
            (true, Some(front), Some(d0)) => Some(front.cursor.saturating_add((max_buffered as f64 / d0).ceil() as Key)),
            _ => None,
        };
        let mut seen = 0usize;
        for i in 0..st.chains.len() {
            let c = &st.chains[i];
            if c.done {
                continue;
            }
            if full {
                let outside = match window_end {
                    Some(end) => c.start > end,
                    None => {
                        seen += 1;
                        seen > self.o.concurrency
                    }
                };
                if outside {
                    return None;
                }
            }
            if !c.busy {
                return Some(i);
            }
            let rest = c.end - c.cursor;
            if rest < 4 {
                continue;
            }
            // Unknown density: split only ranges longer than ten minutes.
            let worth = match self.expected_in(st, c, rest) {
                None => rest > (600_000 << 22),
                Some(expected) => expected >= self.o.min_split_messages,
            };
            if !worth {
                continue;
            }
            // Halve it; with memory full, cut just past the next few pages instead, so the new
            // chain is the next stretch of the front rather than something far ahead.
            let mut at = c.cursor + rest / 2;
            if let Some(d) = c.density.or(st.global_density).filter(|&d| full && d != 0.0) {
                let step = (self.o.min_split_messages / 2.0 / d).ceil() as Key;
                if step > 0 && step < rest / 2 {
                    at = c.cursor + step;
                }
            }
            let end = c.end;
            st.chains[i].end = at;
            let next = st.new_chain(at - 1, end);
            st.chains.insert(i + 1, next);
            st.stats.chains += 1;
            return Some(i + 1);
        }
        None
    }

    /// The first page came back full: cut the rest of the range evenly, one chain per worker.
    fn partition(&self, st: &mut State) {
        let Some(c) = st.chains.first() else { return };
        if c.done {
            return;
        }
        let lo = c.cursor.max(self.p_lo);
        let hi = c.end.min(self.p_hi);
        let n = self.o.concurrency.max(1) as Key;
        let span = hi - lo;
        if span <= n {
            return;
        }
        let (cursor, end) = (c.cursor, c.end);
        let mut prev = cursor;
        let mut cuts = Vec::new();
        for i in 1..=n {
            let cut = if i == n { end } else { lo + span * i / n };
            if cut <= prev + 1 {
                continue;
            }
            if prev == cursor {
                st.chains[0].end = cut;
            } else {
                cuts.push((prev, cut));
            }
            prev = cut - 1;
        }
        let added: Vec<Chain> = cuts.into_iter().map(|(from, to)| st.new_chain(from, to)).collect();
        st.stats.chains += added.len() as u64;
        st.chains.splice(1..1, added);
    }

    fn all_done(st: &State) -> bool {
        st.chains.iter().all(|c| c.done)
    }

    async fn worker<F>(&self, source: &Arc<dyn PageSource>, sink: &Mutex<F>)
    where
        F: FnMut(Vec<Value>, &EngineStats) -> Result<(), ExportError> + Send,
    {
        loop {
            // Registered before looking at the state, so no wake between the two is missed.
            let changed = self.changed.notified();
            let picked = {
                let mut st = lock(&self.state);
                if st.finished {
                    return;
                }
                if self.ctrl.is_cancelled() {
                    if st.failure.is_none() && self.cancel.is_cancelled() {
                        self.fail(&mut st, ExportError::Canceled);
                    }
                    return;
                }
                if Self::all_done(&st) {
                    st.finished = true;
                    self.wake();
                    return;
                }
                let picked = if st.in_flight < self.o.concurrency { self.pick(&mut st) } else { None };
                picked.map(|i| {
                    // Hold the chain (so no one else takes it) while waiting for a turn to send.
                    st.chains[i].busy = true;
                    st.chains[i].id
                })
            };
            let Some(id) = picked else {
                tokio::select! {
                    _ = changed => {}
                    _ = self.ctrl.cancelled() => {}
                }
                continue;
            };

            if self.pacer.acquire(&self.ctrl).await.is_err() {
                let mut st = lock(&self.state);
                if let Some(c) = st.chain(id) {
                    c.busy = false;
                }
                if st.failure.is_none() && self.cancel.is_cancelled() {
                    self.fail(&mut st, ExportError::Canceled);
                }
                self.wake();
                return;
            }
            {
                let mut st = lock(&self.state);
                let finished = st.finished;
                match st.chain(id) {
                    Some(c) if !finished && !c.done => {}
                    other => {
                        if let Some(c) = other {
                            c.busy = false;
                        }
                        self.wake();
                        continue;
                    }
                }
                st.in_flight += 1;
                st.stats.concurrency = st.stats.concurrency.max(st.in_flight);
            }

            let result = self.fetch_chain(id, source, sink).await;
            let mut st = lock(&self.state);
            match result {
                Ok(()) => {}
                Err(Stop::Aborted) => {
                    if st.failure.is_none() && self.cancel.is_cancelled() {
                        self.fail(&mut st, ExportError::Canceled);
                    }
                }
                Err(Stop::Failed(e)) => self.fail(&mut st, e),
            }
            if let Some(c) = st.chain(id) {
                c.busy = false;
            }
            st.in_flight -= 1;
            self.wake();
        }
    }

    async fn fetch_chain<F>(&self, id: u64, source: &Arc<dyn PageSource>, sink: &Mutex<F>) -> Result<(), Stop>
    where
        F: FnMut(Vec<Value>, &EngineStats) -> Result<(), ExportError> + Send,
    {
        let Some(k0) = lock(&self.state).chain(id).map(|c| c.cursor) else { return Ok(()) };
        let cursor_id = Snowflake::try_from(k0 * self.dir)
            .map_err(|_| Stop::Failed(ExportError::Fetch(format!("cursor {} is outside the snowflake range", k0 * self.dir))))?;
        let cursor = if self.dir > 0 { Cursor::After(cursor_id) } else { Cursor::Before(cursor_id) };
        let mut attempt = 1u32;
        let (page, sent_at) = loop {
            lock(&self.state).stats.requests += 1;
            let sent_at = self.pacer.now_ms();
            let answer = tokio::select! {
                _ = self.ctrl.cancelled() => return Err(Stop::Aborted),
                answer = source.fetch(cursor) => answer,
            };
            match answer {
                Ok(page) => break (page, sent_at),
                Err(FetchError::RateLimited { retry_after, .. }) => {
                    // Every chain shares this channel's bucket: the pacer holds them all.
                    self.pacer.rate_limited(sent_at, retry_after.as_secs_f64() * 1000.0);
                    let mut st = lock(&self.state);
                    st.stats.rate_limited += 1;
                    st.stats.rate = self.pacer.rate();
                    return Ok(());
                }
                Err(FetchError::Transient(_)) if attempt < self.o.max_attempts => {
                    lock(&self.state).stats.retries += 1;
                    sleep_ms(250.0 * 2f64.powi(attempt as i32), &self.ctrl).await.map_err(|Canceled| Stop::Aborted)?;
                    attempt += 1;
                }
                Err(FetchError::Transient(msg)) => {
                    return Err(Stop::Failed(ExportError::Fetch(format!("{msg} (gave up after {attempt} attempts)"))));
                }
                Err(FetchError::Fatal(msg)) => return Err(Stop::Failed(ExportError::Fetch(msg))),
            }
        };

        // Held from merge to hand-off, so batches reach the sink in the order they were cut.
        let mut sink = lock(sink);
        let (batches, stats) = {
            let mut st = lock(&self.state);
            if st.finished {
                return Ok(());
            }
            if page.was_rate_limited {
                self.pacer.congested(sent_at);
                st.stats.rate_limited += 1;
            } else {
                self.pacer.succeeded();
            }
            st.stats.rate = self.pacer.rate();

            let full = page.messages.len() >= PAGE_SIZE;
            let mut msgs = Vec::with_capacity(page.messages.len());
            for m in page.messages {
                let k = Key::from(message_id(&m).map_err(Stop::Failed)?) * self.dir;
                if k > k0 {
                    msgs.push((m, k));
                }
            }
            msgs.sort_unstable_by_key(|&(_, k)| k);

            if full {
                if let Some(&(_, last)) = msgs.last() {
                    let d = msgs.len() as f64 / ((last - k0) as f64).max(1.0);
                    if let Some(c) = st.chain(id) {
                        c.density = Some(d);
                    }
                    st.global_density = Some(st.global_density.map_or(d, |g| g * 0.8 + d * 0.2));
                }
            }

            self.merge(&mut st, k0, msgs, full);
            if st.probing {
                st.probing = false;
                if full {
                    self.partition(&mut st);
                }
            }
            let batches = self.emit(&mut st);
            (batches, st.stats.clone())
        };
        for batch in batches {
            sink(batch, &stats).map_err(Stop::Failed)?;
        }
        Ok(())
    }

    /// A page holds every message after `k0`, up to 100 (all of them when it isn't full), so it
    /// continues every chain it reaches, not only the one that asked: what runs past a chain's
    /// end is the start of the next one. Messages a chain already has are skipped.
    fn merge(&self, st: &mut State, k0: Key, msgs: Vec<(Value, Key)>, full: bool) {
        let n = msgs.len();
        let mut msgs = msgs.into_iter().peekable();
        let mut taken = 0usize;
        let State { chains, stats, buffered, .. } = st;
        for ci in 0..chains.len() {
            let c = &mut chains[ci];
            if c.end <= k0 + 1 {
                continue;
            }
            if c.cursor < k0 {
                break;
            }
            // Already known: before this chain's cursor, or the whole of a finished chain.
            let known = if c.done { c.end - 1 } else { c.cursor };
            while msgs.next_if(|(_, k)| *k <= known).is_some() {
                taken += 1;
                stats.discarded += 1;
            }
            while !c.done {
                let Some((m, k)) = msgs.next_if(|(_, k)| *k < c.end) else { break };
                taken += 1;
                c.buf.push(m);
                c.cursor = k;
                stats.accepted += 1;
                *buffered += 1;
                stats.peak_buffered = stats.peak_buffered.max(*buffered);
            }
            if msgs.peek().is_some() {
                c.done = true;
                continue;
            }
            if !full {
                // Nothing exists past this page: this chain and every later one are complete.
                for later in &mut chains[ci..] {
                    later.done = true;
                }
            }
            break;
        }
        stats.discarded += (n - taken) as u64;
    }

    /// Take what's ready at the front, in order, applying the filter and the limit.
    fn emit(&self, st: &mut State) -> Vec<Vec<Value>> {
        let mut out = Vec::new();
        while !st.chains.is_empty() && !st.halted {
            let head = &mut st.chains[0];
            if !head.buf.is_empty() {
                let mut batch = std::mem::take(&mut head.buf);
                st.buffered -= batch.len() as u64;
                if let Some(filter) = &self.o.filter {
                    batch.retain(|m| filter(m));
                }
                if let Some(max) = self.o.max_messages {
                    if st.emitted + batch.len() as u64 >= max {
                        batch.truncate((max - st.emitted) as usize);
                        st.emitted += batch.len() as u64;
                        if !batch.is_empty() {
                            out.push(batch);
                        }
                        st.finished = true;
                        st.halted = true;
                        self.ctrl.cancel();
                        self.wake();
                        return out;
                    }
                }
                st.emitted += batch.len() as u64;
                if !batch.is_empty() {
                    out.push(batch);
                }
            }
            let head = &st.chains[0];
            if head.done && head.buf.is_empty() {
                st.chains.remove(0);
            } else {
                break;
            }
        }
        self.update_fraction(st);
        out
    }

    fn update_fraction(&self, st: &mut State) {
        if self.total == 0 {
            return;
        }
        let rest: Key = st.chains.iter().filter(|c| !c.done).map(|c| c.end - c.cursor).sum();
        st.stats.fraction = (1.0 - rest as f64 / self.total as f64).clamp(0.0, 1.0);
    }
}

fn message_id(m: &Value) -> Result<Snowflake, ExportError> {
    match m.get("id") {
        Some(Value::String(s)) => s.parse().map_err(|_| ExportError::Fetch(format!("a message has an invalid id {s:?}"))),
        other => Err(ExportError::Fetch(format!("a message has no string id (got {other:?})"))),
    }
}

#[cfg(test)]
mod tests;
