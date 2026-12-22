//! Read-only metadata replay. No network, execution, media or capture hooks.
use serde::Deserialize;
use std::io::{self, BufRead, Read, Write};

const LIMIT: usize = 1024 * 1024;
const CLIENT: &[&str] = &[
    "input.text.append",
    "computer.command.results",
    "computer.input.nack",
    "computer.inspect.started",
    "audio_clear",
    "tool.result.submit",
    "telemetry.report",
    "memory.updated",
    "memory.history.page",
    "memory.attachment.chunk",
    "memory.attachment.unavailable",
    "client.error",
    "session.close",
];
const SERVER: &[&str] = &[
    "session.created",
    "input.accepted",
    "computer.commands",
    "computer.label.updated",
    "computer.safety.started",
    "computer.safety.finished",
    "computer.inspect.started",
    "tool.call",
    "memory.update",
    "memory.history.request",
    "memory.attachment.request",
    "memory.attachment.chunk",
    "memory.attachment.unavailable",
    "telemetry.frame",
    "session.closed",
    "client.error",
];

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

fn replay(mut input: impl BufRead, mut out: impl Write) -> io::Result<()> {
    let mut buf = Vec::new();
    let mut previous = None;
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
        let row: Record = object(&mut decoder).map_err(|_| io::ErrorKind::InvalidData)?;
        decoder.end().map_err(|_| io::ErrorKind::InvalidData)?;
        let kinds = match row.direction.as_str() {
            "client_to_server" => CLIENT,
            "server_to_client" => SERVER,
            _ => return Err(io::ErrorKind::InvalidData.into()),
        };
        let kind = kinds
            .iter()
            .copied()
            .find(|&k| k == row.event.kind)
            .unwrap_or("unknown");
        let t = row.ts_unix_us;
        let delta = i128::from(t) - i128::from(previous.unwrap_or(t));
        previous = Some(t);
        writeln!(
            out,
            "{t}\t{delta}\t{}\t{}\t{kind}",
            row.direction, row.bytes
        )?;
    }
}

fn main() -> std::process::ExitCode {
    match replay(io::stdin().lock(), io::stdout().lock()) {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(_) => {
            eprintln!("Replay stopped: invalid or oversized record, or I/O failure");
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
