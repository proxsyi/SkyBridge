# DataChannel metadata inspector

`sky-inspect` reads the `channel_metadata_<session>.jsonl` files described in [channel-capture.md](channel-capture.md). It never starts a capture, uses the network, executes commands or accesses the screen or microphone. Use one authorized, single-session file at a time. From the repository root:

```sh
alias sky-inspect='cargo run --locked --offline -q -p sky-bridge-protocol --bin sky-inspect --'
sky-inspect capture.jsonl
sky-inspect < capture.jsonl
```

With no arguments it reads standard input and prints TSV. `--help` lists the options and the known event types.

No payload, raw type, session ID, filename or header is printed, including in errors. This is envelope inspection, not payload validation.

## Rows

TSV columns: Unix microseconds, signed gap from the preceding row (first zero), direction, declared bytes and direction-specific event type. File order is preserved. Gaps are not execution latency, and clocks can go backwards. `unknown` means an unfamiliar type or unexpected direction for that type.

| Option | Shows |
| --- | --- |
| `--direction client_to_server` or `server_to_client` | One direction |
| `--type NAME` | One event type. Repeat it for more. This is the only search: there is no payload to search. |
| `--unknown` | Only `unknown` rows. Cannot be combined with `--type`. |
| `--from-ms N`, `--to-ms N` | Rows in this range of milliseconds after the first row, inclusive |
| `--format jsonl` | JSON Lines instead of TSV |

Filters combine. The gap is always measured from the preceding row in the file, even if that row is hidden. A name that is not a known event type is refused without repeating it.

JSON Lines holds the same five fields, and the inspector can read it back:

```json
{"ts_unix_us":4000,"delta_us":2000,"direction":"server_to_client","bytes":30,"event":{"type":"unknown"}}
```

It leaves out `batch_seq` and any rows you filtered out, so always summarize the original file, not an export.

## Summary

`sky-inspect --summary capture.jsonl` prints the event count and total bytes for each direction and type, then the number of rows and unknown events, the length in microseconds from the earliest to the latest timestamp, and how often the timestamp went backwards. Only `--from-ms` and `--to-ms` can be added. Rows outside the range are not counted, but they are still used to decide which pairs are certain. A pair is timed only if both rows are in the range.

Response times are the time between two recorded rows, not execution time. The median and 95th percentile use the nearest rank, so each is a time that was recorded.

**Pairing rule**

- Typed input: `input.text.append` is paired with the next `input.accepted` only if it was the only input waiting. If a second input arrives first, all of them are ambiguous until every one has a reply. If one reply is missing, later inputs stay ambiguous too.
- Commands: `computer.commands` is paired with the first `computer.command.results` that has the same `batch_seq`. Later results with that number are further parts and are not timed. Batches start at 1. A result with batch 0, or none, does not say which batch it answers and is not paired.
- If the timestamp went backwards anywhere between a request and its reply, the pair is not timed.

Everything that was not timed is counted:

| Line | Meaning |
| --- | --- |
| `pairs_clock_backwards` | Paired, but the timestamp went backwards in between |
| `requests_over_limit` | Dropped to limit memory |
| `requests_without_reply` | No matching reply in the file, or it is outside the range. This is normal for command batches that only hold previews or partial text. |
| `requests_ambiguous`, `replies_ambiguous` | Typed inputs that overlapped, or a batch number that was sent twice |
| `requests_without_number`, `replies_without_number` | Command rows with no batch number, or batch 0 |
| `replies_without_request` | No matching request before it in the file, or the request was dropped or is outside the range |
| `replies_repeated` | Further results for a batch that already had one |

The latest 4096 command batches are remembered, and up to 1,000,000 times are kept for each kind. Files are read one row at a time.

Files recorded before `batch_seq` was added still open. Their command times say `unavailable`. A `-` means there was nothing to time.

## Compare

`sky-inspect --compare first.jsonl second.jsonl` prints the count of each event type in both files, the difference (second minus first) and whether the type is present in only one. Only `--from-ms` and `--to-ms` can be added, and each file is measured from its own first row. All unfamiliar types are counted together as `unknown`.

Differences can help you decide where to look after an app update, but they can also come from what happened in each session. They do not show that the app version changed.

## Compare response times

`sky-inspect --compare-latency first.jsonl second.jsonl` prints the response times of both files as TSV, with the signed difference (second minus first). It needs exactly two files. Only `--from-ms` and `--to-ms` can be added, and each file is measured from its own first row.

Illustrative output (not benchmark results):

```text
response_times	metric	first	second	difference
typed_input	count	3	2	-1
typed_input	median_us	30000	28000	-2000
typed_input	p95_us	52000	61000	+9000
typed_input	max_us	52000	61000	+9000
commands	count	unavailable	2	-
commands	median_us	unavailable	41000	-
commands	p95_us	unavailable	75000	-
commands	max_us	unavailable	75000	-
```

Pairing, range and memory limits are the same as in [Summary](#summary). As there, `-` means there was nothing to time and `unavailable` means command rows lack batch numbers, as in older captures or filtered exports. If either value is missing, the difference is `-`. No difference is `+0`.

The files are read one after the other, once each. Nothing is printed unless both are valid.

Check the counts first: with few pairs, the 95th percentile is often just the maximum. Pairs that were not timed are not shown, so run `--summary` on each file to see how many there were and why. Differences can come from what happened in each session. They do not show the cause.

## Errors

Invalid JSON, missing required fields, invalid direction, I/O failures or records larger than 1 MiB including newline stop the inspector with exit code 1. Discard partial output after failure. Invalid options exit with code 2.
