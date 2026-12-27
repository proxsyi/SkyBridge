//! Read-only metadata replay. No network, execution, media or capture hooks.
use serde::Deserialize;
use sky_bridge_protocol::events::known_event_names;
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::fs::File;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::process::ExitCode;

const LIMIT: usize = 1024 * 1024;
/// Most recent command batches remembered while waiting for results.
const BATCH_LIMIT: usize = 4096;
/// Response times kept for the median and 95th percentile (8 MB per kind).
const SAMPLE_LIMIT: usize = 1_000_000;
const STOPPED: &str = "Replay stopped: invalid or oversized record, or I/O failure";
const DIRECTIONS: [&str; 2] = ["client_to_server", "server_to_client"];
const USAGE: &str = "\
Usage:
  sky-inspect [FILE] [--direction client_to_server|server_to_client]
              [--type NAME]... [--unknown] [--format tsv|jsonl] [RANGE]
  sky-inspect --summary [FILE] [RANGE]
  sky-inspect --compare FILE FILE [RANGE]
  sky-inspect --compare-latency FILE FILE [RANGE]

RANGE is --from-ms N and/or --to-ms N, in milliseconds after the first row, inclusive.
Without FILE, rows are read from standard input.";

// Derived structs also accept positional arrays. Capture precedes wire validation,
// so require named fields at both levels without materializing payload values.
fn object<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    struct Object<T>(std::marker::PhantomData<T>);

    impl<'de, T: Deserialize<'de>> serde::de::Visitor<'de> for Object<T> {
        type Value = T;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a JSON object")
        }

        fn visit_map<M: serde::de::MapAccess<'de>>(self, map: M) -> Result<T, M::Error> {
            T::deserialize(serde::de::value::MapAccessDeserializer::new(map))
        }
    }

    deserializer.deserialize_map(Object(std::marker::PhantomData))
}

#[derive(Deserialize)]
struct Record {
    ts_unix_us: u64,
    direction: String,
    bytes: u64,
    #[serde(deserialize_with = "object")]
    event: Event,
}

#[derive(Deserialize)]
struct Event {
    #[serde(rename = "type")]
    kind: String,
}

/// Read apart from `Record` so a missing or malformed counter never rejects a row.
#[derive(Deserialize)]
struct BatchRecord {
    event: BatchEvent,
}

#[derive(Deserialize)]
struct BatchEvent {
    batch_seq: u64,
}

struct Row {
    ts: u64,
    /// Signed gap from the preceding row in the file, shown or not.
    delta: i128,
    /// How many times the timestamp has gone backwards so far.
    clock_steps: u64,
    direction: &'static str,
    bytes: u64,
    kind: &'static str,
    batch_seq: Option<u64>,
    /// Inside `--from-ms` and `--to-ms`.
    in_range: bool,
}

#[derive(Clone, Copy, Default, PartialEq)]
enum Mode {
    #[default]
    Rows,
    Summary,
    Compare,
    CompareLatency,
    Help,
}

#[derive(Clone, Copy, PartialEq)]
enum Format {
    Tsv,
    Jsonl,
}

#[derive(Default)]
struct Options {
    mode: Mode,
    files: Vec<OsString>,
    direction: Option<&'static str>,
    kinds: Vec<&'static str>,
    only_unknown: bool,
    from_ms: Option<u64>,
    to_ms: Option<u64>,
    format: Option<Format>,
}

fn known_types() -> BTreeSet<&'static str> {
    DIRECTIONS
        .into_iter()
        .filter_map(known_event_names)
        .flatten()
        .copied()
        .collect()
}

/// Errors are fixed text: arguments may hold private names or session IDs.
fn parse(args: impl IntoIterator<Item = OsString>) -> Result<Options, &'static str> {
    fn once<T>(slot: &mut Option<T>, value: T) -> Result<(), &'static str> {
        match slot.replace(value) {
            None => Ok(()),
            Some(_) => Err("An option was repeated or conflicts with another"),
        }
    }

    let mut options = Options::default();
    let mut mode = None;
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        let mut value = || {
            args.next()
                .and_then(|value| value.into_string().ok())
                .ok_or("An option is missing its value")
        };
        match arg.to_str() {
            Some("--help") => once(&mut mode, Mode::Help)?,
            Some("--summary") => once(&mut mode, Mode::Summary)?,
            Some("--compare") => once(&mut mode, Mode::Compare)?,
            Some("--compare-latency") => once(&mut mode, Mode::CompareLatency)?,
            Some("--unknown") => options.only_unknown = true,
            Some("--direction") => {
                let value = value()?;
                let known = DIRECTIONS.into_iter().find(|&d| d == value);
                once(&mut options.direction, known.ok_or("Invalid direction")?)?;
            }
            Some("--type") => {
                let value = value()?;
                let known = known_types().into_iter().find(|&k| k == value);
                options.kinds.push(known.ok_or("Not a known event type")?);
            }
            Some("--format") => {
                let format = match value()?.as_str() {
                    "tsv" => Format::Tsv,
                    "jsonl" => Format::Jsonl,
                    _ => return Err("Invalid format"),
                };
                once(&mut options.format, format)?;
            }
            Some("--from-ms") => {
                let ms = value()?.parse().map_err(|_| "Invalid time")?;
                once(&mut options.from_ms, ms)?;
            }
            Some("--to-ms") => {
                let ms = value()?.parse().map_err(|_| "Invalid time")?;
                once(&mut options.to_ms, ms)?;
            }
            Some(other) if other.starts_with('-') => return Err("Unrecognized option"),
            _ => options.files.push(arg),
        }
    }
    options.mode = mode.unwrap_or_default();

    let row_options = options.direction.is_some()
        || !options.kinds.is_empty()
        || options.only_unknown
        || options.format.is_some();
    if matches!(options.mode, Mode::Summary | Mode::Compare) && row_options {
        return Err("--summary and --compare accept only --from-ms and --to-ms");
    }
    if options.mode == Mode::CompareLatency && row_options {
        return Err("--compare-latency accepts only --from-ms and --to-ms");
    }
    if options.only_unknown && !options.kinds.is_empty() {
        return Err("--unknown cannot be combined with --type");
    }
    if matches!((options.from_ms, options.to_ms), (Some(from), Some(to)) if from > to) {
        return Err("--from-ms is after --to-ms");
    }
    match options.mode {
        Mode::Compare if options.files.len() != 2 => Err("--compare needs two files"),
        Mode::CompareLatency if options.files.len() != 2 => {
            Err("--compare-latency needs two files")
        }
        Mode::Rows | Mode::Summary if options.files.len() > 1 => Err("Too many files"),
        _ => Ok(options),
    }
}

/// Validates every row in file order and passes it on, marked with whether it is in range.
fn read_rows(
    mut input: impl BufRead,
    options: &Options,
    mut each: impl FnMut(Row) -> io::Result<()>,
) -> io::Result<()> {
    let from = options.from_ms.map(|ms| i128::from(ms) * 1000);
    let to = options.to_ms.map(|ms| i128::from(ms) * 1000);
    let mut buf = Vec::new();
    let mut first = None;
    let mut previous = None;
    let mut clock_steps = 0;
    loop {
        buf.clear();
        let n = input
            .by_ref()
            .take((LIMIT + 1) as u64)
            .read_until(b'\n', &mut buf)?;
        if n == 0 {
            return Ok(());
        }
        if n > LIMIT {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let mut decoder = serde_json::Deserializer::from_slice(&buf);
        let record: Record = object(&mut decoder).map_err(|_| io::ErrorKind::InvalidData)?;
        decoder.end().map_err(|_| io::ErrorKind::InvalidData)?;
        let direction = DIRECTIONS
            .into_iter()
            .find(|&d| d == record.direction)
            .ok_or(io::ErrorKind::InvalidData)?;
        let kind = known_event_names(direction)
            .unwrap_or_default()
            .iter()
            .copied()
            .find(|&k| k == record.event.kind)
            .unwrap_or("unknown");
        let ts = record.ts_unix_us;
        let delta = i128::from(ts) - i128::from(previous.unwrap_or(ts));
        previous = Some(ts);
        if delta < 0 {
            clock_steps += 1;
        }
        let offset = i128::from(ts) - i128::from(*first.get_or_insert(ts));
        let in_range =
            from.is_none_or(|from| offset >= from) && to.is_none_or(|to| offset <= to);
        let batch_seq = match kind {
            "computer.commands" | "computer.command.results" => {
                serde_json::from_slice::<BatchRecord>(&buf)
                    .ok()
                    .map(|record| record.event.batch_seq)
            }
            _ => None,
        };
        each(Row {
            ts,
            delta,
            clock_steps,
            direction,
            bytes: record.bytes,
            kind,
            batch_seq,
            in_range,
        })?;
    }
}

fn print_rows(input: impl BufRead, mut out: impl Write, options: &Options) -> io::Result<()> {
    read_rows(input, options, |row| {
        if !row.in_range
            || options.direction.is_some_and(|d| d != row.direction)
            || (!options.kinds.is_empty() && !options.kinds.contains(&row.kind))
            || (options.only_unknown && row.kind != "unknown")
        {
            return Ok(());
        }
        let Row {
            ts,
            delta,
            direction,
            bytes,
            kind,
            ..
        } = row;
        // Only numbers and fixed names are written, so nothing needs JSON escaping.
        match options.format.unwrap_or(Format::Tsv) {
            Format::Tsv => writeln!(out, "{ts}\t{delta}\t{direction}\t{bytes}\t{kind}"),
            Format::Jsonl => writeln!(
                out,
                r#"{{"ts_unix_us":{ts},"delta_us":{delta},"direction":"{direction}","bytes":{bytes},"event":{{"type":"{kind}"}}}}"#
            ),
        }
    })
}

#[derive(Clone, Copy)]
struct Sent {
    ts: u64,
    clock_steps: u64,
    in_range: bool,
}

impl From<&Row> for Sent {
    fn from(row: &Row) -> Self {
        Self {
            ts: row.ts,
            clock_steps: row.clock_steps,
            in_range: row.in_range,
        }
    }
}

/// Response times, plus the reason for every request or reply that was not timed. Rows outside
/// the range are never counted, but they still decide which pairs are certain.
#[derive(Default)]
struct Responses {
    times_us: Vec<u64>,
    clock_backwards: u64,
    over_limit: u64,
    requests_without_reply: u64,
    requests_ambiguous: u64,
    requests_without_number: u64,
    replies_without_request: u64,
    replies_ambiguous: u64,
    replies_without_number: u64,
    replies_repeated: u64,
}

impl Responses {
    fn pair(&mut self, sent: Sent, reply: &Row) {
        if !(sent.in_range && reply.in_range) {
            // At most one side is in range, and only that side is reported.
            self.requests_without_reply += u64::from(sent.in_range);
            self.replies_without_request += u64::from(reply.in_range);
        } else if sent.clock_steps != reply.clock_steps {
            self.clock_backwards += 1;
        } else if self.times_us.len() == SAMPLE_LIMIT {
            self.over_limit += 1;
        } else {
            self.times_us.push(reply.ts - sent.ts);
        }
    }
}

/// Typed input carries no recorded ID, so it is paired only when one input is waiting.
#[derive(Default)]
struct TypedInput {
    waiting: u64,
    only: Option<Sent>,
    responses: Responses,
}

impl TypedInput {
    fn request(&mut self, row: &Row) {
        self.waiting += 1;
        if self.waiting == 1 {
            self.only = Some(row.into());
        } else {
            // The input that was waiting alone becomes ambiguous too.
            self.responses.requests_ambiguous += u64::from(row.in_range)
                + u64::from(self.only.take().is_some_and(|sent| sent.in_range));
        }
    }

    fn reply(&mut self, row: &Row) {
        if self.waiting == 0 {
            self.responses.replies_without_request += u64::from(row.in_range);
            return;
        }
        self.waiting -= 1;
        match self.only.take() {
            Some(sent) => self.responses.pair(sent, row),
            None => self.responses.replies_ambiguous += u64::from(row.in_range),
        }
    }

    fn finish(mut self) -> Responses {
        self.responses.requests_without_reply +=
            u64::from(self.only.is_some_and(|sent| sent.in_range));
        self.responses
    }
}

enum Batch {
    Waiting(Sent),
    Answered,
    /// The same number was sent twice, so its results cannot be told apart.
    Reused,
}

#[derive(Default)]
struct Commands {
    batches: BTreeMap<u64, Batch>,
    /// Whether any row stored a batch number; older recordings have none.
    numbered: bool,
    responses: Responses,
}

impl Commands {
    fn request(&mut self, row: &Row) {
        self.numbered |= row.batch_seq.is_some();
        let Some(seq) = row.batch_seq.filter(|&seq| seq != 0) else {
            self.responses.requests_without_number += u64::from(row.in_range);
            return;
        };
        if let Some(batch) = self.batches.get_mut(&seq) {
            self.responses.requests_ambiguous += u64::from(row.in_range)
                + u64::from(matches!(batch, Batch::Waiting(sent) if sent.in_range));
            *batch = Batch::Reused;
            return;
        }
        self.batches.insert(seq, Batch::Waiting(row.into()));
        // Numbers only go up within a session, so the lowest is the oldest.
        if self.batches.len() > BATCH_LIMIT {
            if let Some((_, Batch::Waiting(sent))) = self.batches.pop_first() {
                self.responses.over_limit += u64::from(sent.in_range);
            }
        }
    }

    fn reply(&mut self, row: &Row) {
        self.numbered |= row.batch_seq.is_some();
        // Zero means the client did not say which batch the results belong to.
        let Some(seq) = row.batch_seq.filter(|&seq| seq != 0) else {
            self.responses.replies_without_number += u64::from(row.in_range);
            return;
        };
        match self.batches.get_mut(&seq) {
            None => self.responses.replies_without_request += u64::from(row.in_range),
            Some(Batch::Answered) => self.responses.replies_repeated += u64::from(row.in_range),
            Some(Batch::Reused) => self.responses.replies_ambiguous += u64::from(row.in_range),
            Some(batch) => {
                if let Batch::Waiting(sent) = std::mem::replace(batch, Batch::Answered) {
                    self.responses.pair(sent, row);
                }
            }
        }
    }

    fn finish(mut self) -> (Responses, bool) {
        let waiting = |batch: &&Batch| matches!(batch, Batch::Waiting(sent) if sent.in_range);
        self.responses.requests_without_reply +=
            self.batches.values().filter(waiting).count() as u64;
        let r = &self.responses;
        let unavailable =
            !self.numbered && r.requests_without_number + r.replies_without_number > 0;
        (self.responses, unavailable)
    }
}

/// Nearest-rank percentile, so the answer is always a recorded time.
fn percentile(sorted: &[u64], percent: usize) -> Option<u64> {
    let rank = (sorted.len() * percent).div_ceil(100);
    sorted.get(rank.checked_sub(1)?).copied()
}

const TIMING_NAMES: [&str; 4] = ["count", "median_us", "p95_us", "max_us"];

/// Values in `TIMING_NAMES` order.
#[derive(Clone, Copy)]
enum Timings {
    /// The recording is too old to time this kind.
    Unavailable,
    /// A value is missing when nothing was timed.
    Known([Option<u64>; 4]),
}

impl Timings {
    fn new(responses: &mut Responses) -> Self {
        let times = &mut responses.times_us;
        times.sort_unstable();
        Self::Known([
            Some(times.len() as u64),
            percentile(times, 50),
            percentile(times, 95),
            times.last().copied(),
        ])
    }

    fn value(&self, index: usize) -> Option<u64> {
        match self {
            Self::Unavailable => None,
            Self::Known(values) => values[index],
        }
    }

    fn cell(&self, index: usize) -> String {
        match (self, self.value(index)) {
            (Self::Unavailable, _) => "unavailable".to_owned(),
            (_, None) => "-".to_owned(),
            (_, Some(value)) => value.to_string(),
        }
    }
}

/// Pairs both kinds of request with their replies.
#[derive(Default)]
struct Pairing {
    typed: TypedInput,
    commands: Commands,
}

impl Pairing {
    /// Needs every row, including those outside the range.
    fn observe(&mut self, row: &Row) {
        match row.kind {
            "input.text.append" => self.typed.request(row),
            "input.accepted" => self.typed.reply(row),
            "computer.commands" => self.commands.request(row),
            "computer.command.results" => self.commands.reply(row),
            _ => {}
        }
    }

    /// Typed input, then commands.
    fn finish(self) -> [(Responses, Timings); 2] {
        let mut typed = self.typed.finish();
        let (mut commands, unavailable) = self.commands.finish();
        let typed_timings = Timings::new(&mut typed);
        let command_timings = if unavailable {
            Timings::Unavailable
        } else {
            Timings::new(&mut commands)
        };
        [(typed, typed_timings), (commands, command_timings)]
    }
}

fn summary(input: impl BufRead, mut out: impl Write, options: &Options) -> io::Result<()> {
    let mut totals = BTreeMap::<_, (u64, u128)>::new();
    let mut range: Option<(u64, u64)> = None;
    let mut steps: Option<(u64, u64)> = None;
    let mut pairing = Pairing::default();
    read_rows(input, options, |row| {
        pairing.observe(&row);
        if !row.in_range {
            return Ok(());
        }
        let total = totals.entry((row.direction, row.kind)).or_default();
        total.0 += 1;
        total.1 += u128::from(row.bytes);
        let (low, high) = range.unwrap_or((row.ts, row.ts));
        range = Some((low.min(row.ts), high.max(row.ts)));
        steps = Some((steps.map_or(row.clock_steps, |s| s.0), row.clock_steps));
        Ok(())
    })?;

    writeln!(out, "direction\ttype\tcount\tbytes")?;
    for ((direction, kind), (count, bytes)) in &totals {
        writeln!(out, "{direction}\t{kind}\t{count}\t{bytes}")?;
    }
    let count = |only: Option<&str>| -> u64 {
        totals
            .iter()
            .filter(|((_, kind), _)| only.is_none_or(|only| only == *kind))
            .map(|(_, (count, _))| count)
            .sum()
    };
    writeln!(out, "\nrows\t{}", count(None))?;
    writeln!(out, "unknown\t{}", count(Some("unknown")))?;
    writeln!(
        out,
        "length_us\t{}",
        range.map_or(0, |(low, high)| high - low)
    )?;
    writeln!(
        out,
        "clock_backwards\t{}",
        steps.map_or(0, |(first, last)| last - first)
    )?;

    let [(typed, typed_timings), (commands, command_timings)] = pairing.finish();
    writeln!(out, "\nresponse_times\ttyped_input\tcommands")?;
    for (index, name) in TIMING_NAMES.iter().enumerate() {
        let (typed, commands) = (typed_timings.cell(index), command_timings.cell(index));
        writeln!(out, "{name}\t{typed}\t{commands}")?;
    }
    let reasons = |r: &Responses| {
        [
            ("pairs_clock_backwards", r.clock_backwards),
            ("requests_over_limit", r.over_limit),
            ("requests_without_reply", r.requests_without_reply),
            ("requests_ambiguous", r.requests_ambiguous),
            ("requests_without_number", r.requests_without_number),
            ("replies_without_request", r.replies_without_request),
            ("replies_ambiguous", r.replies_ambiguous),
            ("replies_without_number", r.replies_without_number),
            ("replies_repeated", r.replies_repeated),
        ]
    };
    for ((name, typed), (_, commands)) in reasons(&typed).into_iter().zip(reasons(&commands)) {
        writeln!(out, "{name}\t{typed}\t{commands}")?;
    }
    Ok(())
}

fn compare(inputs: [BufReader<File>; 2], mut out: impl Write, options: &Options) -> io::Result<()> {
    let mut totals = BTreeMap::<_, [u64; 2]>::new();
    for (index, input) in inputs.into_iter().enumerate() {
        read_rows(input, options, |row| {
            if row.in_range {
                totals.entry((row.direction, row.kind)).or_default()[index] += 1;
            }
            Ok(())
        })?;
    }
    writeln!(
        out,
        "direction\ttype\tfirst\tsecond\tdifference\tpresent_in"
    )?;
    for ((direction, kind), [first, second]) in totals {
        let difference = i128::from(second) - i128::from(first);
        let present = match (first, second) {
            (_, 0) => "first_only",
            (0, _) => "second_only",
            _ => "both",
        };
        writeln!(
            out,
            "{direction}\t{kind}\t{first}\t{second}\t{difference:+}\t{present}"
        )?;
    }
    writeln!(
        out,
        "\nDifferences can come from what happened in each session. They do not show that the app version changed."
    )
}

/// Writes nothing until both inputs have been read in full.
fn compare_latency(
    inputs: [impl BufRead; 2],
    mut out: impl Write,
    options: &Options,
) -> io::Result<()> {
    let mut timings = [[Timings::Unavailable; 2]; 2];
    for (input, timings) in inputs.into_iter().zip(&mut timings) {
        let mut pairing = Pairing::default();
        read_rows(input, options, |row| {
            pairing.observe(&row);
            Ok(())
        })?;
        // Only the four values are kept, so the samples are freed before the next file.
        *timings = pairing.finish().map(|(_, timings)| timings);
    }
    let [first, second] = timings;
    writeln!(out, "response_times\tmetric\tfirst\tsecond\tdifference")?;
    for (kind, (first, second)) in ["typed_input", "commands"]
        .into_iter()
        .zip(first.into_iter().zip(second))
    {
        for (index, name) in TIMING_NAMES.iter().enumerate() {
            let difference = match (first.value(index), second.value(index)) {
                (Some(first), Some(second)) => {
                    format!("{:+}", i128::from(second) - i128::from(first))
                }
                _ => "-".to_owned(),
            };
            let (first, second) = (first.cell(index), second.cell(index));
            writeln!(out, "{kind}\t{name}\t{first}\t{second}\t{difference}")?;
        }
    }
    Ok(())
}

fn run(options: &Options) -> Result<(), &'static str> {
    // The path is left out of errors because capture filenames hold session IDs.
    let open = |path: &OsString| {
        File::open(path)
            .map(BufReader::new)
            .map_err(|_| "Cannot open capture file")
    };
    let out = io::stdout().lock();
    if options.mode == Mode::Help {
        return help(out).map_err(|_| STOPPED);
    }
    if let (Mode::Compare, [first, second]) = (options.mode, options.files.as_slice()) {
        return compare([open(first)?, open(second)?], out, options).map_err(|_| STOPPED);
    }
    if let (Mode::CompareLatency, [first, second]) = (options.mode, options.files.as_slice()) {
        return compare_latency([open(first)?, open(second)?], out, options).map_err(|_| STOPPED);
    }
    let input: Box<dyn BufRead> = match options.files.first() {
        Some(path) => Box::new(open(path)?),
        None => Box::new(io::stdin().lock()),
    };
    match options.mode {
        Mode::Summary => summary(input, out, options),
        _ => print_rows(input, out, options),
    }
    .map_err(|_| STOPPED)
}

fn help(mut out: impl Write) -> io::Result<()> {
    writeln!(out, "{USAGE}\n\nKnown event types:")?;
    for kind in known_types() {
        writeln!(out, "  {kind}")?;
    }
    Ok(())
}

fn main() -> ExitCode {
    let options = match parse(std::env::args_os().skip(1)) {
        Ok(options) => options,
        Err(message) => {
            eprintln!("{message}. Run with --help for usage.");
            return ExitCode::from(2);
        }
    };
    match run(&options) {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("{message}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn replay(input: impl BufRead, out: impl Write) -> io::Result<()> {
        print_rows(input, out, &Options::default())
    }

    fn options(args: &[&str]) -> Result<Options, &'static str> {
        parse(args.iter().map(OsString::from))
    }

    #[test]
    fn compare_latency_requires_two_captures_and_no_row_filters() {
        let flag = "--compare-latency";
        assert!(options(&[flag, "a", "b", "--from-ms", "1"]).is_ok());
        assert!(options(&[flag, "a"]).is_err());
        assert!(options(&[flag, "a", "b", "--unknown"]).is_err());
    }

    #[test]
    fn compare_latency_keeps_sessions_separate_and_omits_private_fields() {
        let first = br#"{"ts_unix_us":10,"direction":"client_to_server","bytes":10,"event":{"type":"input.text.append","text":"secret"}}
{"ts_unix_us":60,"direction":"server_to_client","bytes":10,"event":{"type":"input.accepted"}}
{"ts_unix_us":70,"direction":"server_to_client","bytes":10,"event":{"type":"computer.commands","batch_seq":1}}
{"ts_unix_us":90,"direction":"client_to_server","bytes":10,"event":{"type":"computer.command.results","batch_seq":1}}
"#;
        let second = br#"{"ts_unix_us":400,"direction":"client_to_server","bytes":10,"event":{"type":"input.text.append"}}
{"ts_unix_us":430,"direction":"server_to_client","bytes":10,"event":{"type":"input.accepted"}}
{"ts_unix_us":440,"direction":"server_to_client","bytes":10,"event":{"type":"computer.commands"}}
"#;
        let mut out = Vec::new();
        compare_latency([&first[..], &second[..]], &mut out, &Options::default()).unwrap();
        let report = String::from_utf8(out).unwrap();
        assert!(report.contains("typed_input\tmedian_us\t50\t30\t-20\n"));
        assert!(report.contains("commands\tp95_us\t20\tunavailable\t-\n"));
        assert!(!report.contains("secret"));
    }

    #[test]
    fn replays_both_directions_without_content() {
        let input = br#"{"ts_unix_us":40,"session_id":"private","direction":"client_to_server","bytes":100,"event":{"type":"input.text.append","text":"secret"}}
{"ts_unix_us":45,"session_id":"private","direction":"server_to_client","bytes":60,"event":{"type":"input.accepted","client_event_id":"private"}}
"#;
        let mut out = Vec::new();
        replay(&input[..], &mut out).unwrap();
        assert_eq!(String::from_utf8(out).unwrap(), "40\t0\tclient_to_server\t100\tinput.text.append\n45\t5\tserver_to_client\t60\tinput.accepted\n");
    }

    #[test]
    fn never_echoes_a_future_event_or_untrusted_direction() {
        let input = br#"{"ts_unix_us":10,"direction":"server_to_client","bytes":30,"event":{"type":"secret"}}
{"ts_unix_us":5,"direction":"secret","bytes":50,"event":{}}
"#;
        let mut out = Vec::new();
        assert!(replay(&input[..], &mut out).is_err());
        assert_eq!(out, b"10\t0\tserver_to_client\t30\tunknown\n");
    }

    #[test]
    fn oversized_record_is_rejected_before_output() {
        let mut input = vec![b' '; LIMIT];
        input.extend_from_slice(br#"{"ts_unix_us":1,"direction":"client_to_server","bytes":9,"event":{"type":"audio_clear"}}"#);
        let mut out = Vec::new();
        assert!(replay(&input[..], &mut out).is_err());
        assert!(out.is_empty());
    }

    #[test]
    fn filters_rows_and_exports_the_same_fields() {
        let input = br#"{"ts_unix_us":1000,"session_id":"private","direction":"client_to_server","bytes":10,"event":{"type":"input.text.append","text":"secret"}}
{"ts_unix_us":2000,"direction":"server_to_client","bytes":20,"event":{"type":"computer.commands","batch_seq":1}}
{"ts_unix_us":4000,"direction":"server_to_client","bytes":30,"event":{"type":"secret"}}
{"ts_unix_us":4500,"direction":"client_to_server","bytes":40,"event":{"type":"computer.command.results","batch_seq":"secret"}}
{"ts_unix_us":9000,"direction":"server_to_client","bytes":50,"event":{"type":"computer.commands","batch_seq":2}}
"#;
        let show = |args: &[&str]| {
            let mut out = Vec::new();
            print_rows(&input[..], &mut out, &options(args).unwrap()).unwrap();
            String::from_utf8(out).unwrap()
        };
        assert_eq!(
            show(&["--type", "computer.commands", "--type", "computer.command.results", "--to-ms", "4"]),
            "2000\t1000\tserver_to_client\t20\tcomputer.commands\n4500\t500\tclient_to_server\t40\tcomputer.command.results\n"
        );
        assert_eq!(
            show(&["--unknown"]),
            "4000\t2000\tserver_to_client\t30\tunknown\n"
        );
        let exported = show(&[
            "--direction",
            "server_to_client",
            "--from-ms",
            "3",
            "--format",
            "jsonl",
        ]);
        assert_eq!(
            exported,
            r#"{"ts_unix_us":4000,"delta_us":2000,"direction":"server_to_client","bytes":30,"event":{"type":"unknown"}}
{"ts_unix_us":9000,"delta_us":4500,"direction":"server_to_client","bytes":50,"event":{"type":"computer.commands"}}
"#
        );
        // The error is fixed text, so it cannot repeat what was typed.
        assert_eq!(
            options(&["--type", "secret"]).err(),
            Some("Not a known event type")
        );
    }

    #[test]
    fn summary_times_only_certain_pairs_and_counts_the_rest() {
        let (up, down) = ("client_to_server", "server_to_client");
        let (typed, accepted) = ((up, "input.text.append"), (down, "input.accepted"));
        let (commands, results) = (
            (down, "computer.commands"),
            (up, "computer.command.results"),
        );
        let summarize = |args: &[&str], rows: &[(u64, (&str, &str), Option<u64>)]| {
            let input: String = rows
                .iter()
                .map(|(ts, (direction, kind), seq)| {
                    let seq = seq.map_or(String::new(), |seq| format!(r#","batch_seq":{seq}"#));
                    format!(
                        r#"{{"ts_unix_us":{ts},"direction":"{direction}","bytes":10,"event":{{"type":"{kind}"{seq}}}}}"#
                    ) + "\n"
                })
                .collect();
            let mut out = Vec::new();
            summary(input.as_bytes(), &mut out, &options(args).unwrap()).unwrap();
            String::from_utf8(out).unwrap()
        };

        let out = summarize(&[], &[
            (100, accepted, None), // no request
            (200, typed, None),
            (230, accepted, None), // 30
            (300, typed, None),
            (310, typed, None),
            (320, accepted, None), // could answer either input
            (330, accepted, None),
            (400, commands, Some(1)),
            (410, commands, Some(2)),
            (420, commands, Some(3)), // never answered
            (450, results, Some(2)),  // 40, out of order
            (460, results, Some(1)),  // 60
            (470, results, Some(1)),  // a further part
            (480, results, Some(0)),  // does not name its batch
            (490, results, Some(9)),  // no request
            (500, commands, Some(4)),
            (350, results, Some(4)), // the clock went back
            (360, (up, "secret"), None),
            (600, typed, None), // never answered
        ]);
        assert_eq!(
            out,
            "direction\ttype\tcount\tbytes
client_to_server\tcomputer.command.results\t6\t60
client_to_server\tinput.text.append\t4\t40
client_to_server\tunknown\t1\t10
server_to_client\tcomputer.commands\t4\t40
server_to_client\tinput.accepted\t4\t40

rows\t19
unknown\t1
length_us\t500
clock_backwards\t1

response_times\ttyped_input\tcommands
count\t1\t2
median_us\t30\t40
p95_us\t30\t60
max_us\t30\t60
pairs_clock_backwards\t0\t1
requests_over_limit\t0\t0
requests_without_reply\t1\t1
requests_ambiguous\t2\t0
requests_without_number\t0\t0
replies_without_request\t1\t1
replies_ambiguous\t2\t0
replies_without_number\t0\t1
replies_repeated\t0\t1
"
        );

        // Older recordings have no batch numbers, so nothing is estimated.
        let old = summarize(&[], &[(1, commands, None), (2, results, None)]);
        assert!(old.contains("median_us\t-\tunavailable\n"));
        assert!(old.contains("requests_without_number\t0\t1\n"));

        // Rows before the range are not counted, but still decide which pairs are certain.
        let late = summarize(
            &["--from-ms", "1"],
            &[
                (0, typed, None),
                (10, commands, Some(1)),
                (20, commands, Some(2)),
                (1000, typed, None), // overlaps the first input
                (1100, commands, Some(1)), // reuses a number
                (2000, accepted, None),
                (2100, results, Some(1)),
                (2200, results, Some(2)), // answers a request before the range
                (5000, accepted, None),
            ],
        );
        assert!(late.contains("\nrows\t6\n"));
        assert!(late.contains("\ncount\t0\t0\n"));
        assert!(late.contains("\nrequests_ambiguous\t1\t1\n"));
        assert!(late.contains("\nreplies_without_request\t0\t1\n"));
        assert!(late.contains("\nreplies_ambiguous\t2\t1\n"));
    }
}
