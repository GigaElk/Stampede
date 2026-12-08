<p align="center">
  <img src="docs/assets/stampede-header.webp" alt="Stampede" width="600" />
</p>

Stampede is a Rust CLI for generating HTTP, WebSocket and Socket.IO load. Use it only against systems you are authorized to test.

## Install

Install a current stable Rust toolchain, then:

```sh
cargo install --path .
stampede --help
```

`cargo build --release` produces `target/release/stampede` (or `stampede.exe` on Windows).

## Quick start

```sh
stampede init --preset http
stampede check --config stampede.config.json
stampede run --config stampede.config.json --users 200 --duration 2m
```

`init` also supports `ws`, `socketio`, and `sails`; it will not overwrite an existing file. Configuration may be JSON or YAML. CLI options override file values; repeating `--header`, `--query`, or `--join` replaces the corresponding file list. Boolean CLI switches enable their setting. `STAMPEDE_TARGET`, `STAMPEDE_PROTOCOL`, `STAMPEDE_CONFIG`, `STAMPEDE_USERS`, `STAMPEDE_RATE`, and `STAMPEDE_DURATION` provide environment fallbacks.

## Examples

```sh
# HTTP: 50 VUs, 10 requests/second each, JSON body
stampede run https://localhost:3000/api -u 50 -r 10 -d 60s \
  -m POST -H 'Content-Type: application/json' \
  -b '{"user":{{vu_id}},"sequence":{{seq}}}'

# WebSocket echo: measure response latency
stampede run wss://localhost:3000/ws -p ws -u 100 -r 2 \
  -b 'hello {{uuid}}' --wait-ack --timeout 3000 --tui

# Socket.IO / Sails: Engine.IO v4, namespace, auth, room join and ack
stampede run http://localhost:1337 -p socketio \
  -q '__sails_io_sdk_version=1.2.1' --namespace /chat \
  --auth '{"token":"example"}' --join 'join={"room":"lobby"}' \
  -e message -b '{"vu":{{vu_id}},"seq":{{seq}}}' --wait-ack
```

`check` uses one VU, sends one sample, waits for a response or acknowledgement and prints it. `run` infers HTTP or WebSocket from the URL; Socket.IO must be selected explicitly. Socket.IO uses a direct Engine.IO v4 WebSocket connection, not polling or Engine.IO v3. A root URL uses `/socket.io/`; a non-root URL path is used as the Socket.IO endpoint. Socket.IO payloads and join data must be JSON; an empty payload sends `null`. Join steps are emitted in order after every connection, with acknowledgements if `--wait-ack` is enabled. Sails request envelopes can be supplied as event payloads, for example `-e get -b '{"url":"/","data":{}}'`.

## Run options

| Option | Meaning |
| --- | --- |
| `-t, --target URL`, positional `URL` | Target URL |
| `-p, --protocol http\|ws\|socketio` | Protocol |
| `-c, --config FILE` | JSON or YAML scenario |
| `-H, --header KEY:VALUE`, `-q, --query KEY=VALUE` | Repeatable headers and query parameters |
| `-u, --users N` | VUs; default 100 |
| `-r, --rate N`, `--rate-mode per-user\|global` | Operations per second, default 1 per user |
| `-d, --duration D`, `--ramp-up D` | Duration (default 60s) and linear VU ramp; durations accept `ms`, `s`, `m`, `h`, or seconds without a suffix |
| `--burst-at D`, `--burst-multiplier N` | Multiply the rate from that time until the test ends; default multiplier 2 |
| `--jitter MS`, `--churn PERCENT` | Add random timing jitter; every 10 seconds each WebSocket or Socket.IO connection has the given chance of reconnecting |
| `-m, --method METHOD`, `-e, --event NAME` | HTTP method (default GET), Socket.IO event (default message) |
| `-b, --body TEXT\|@FILE` | Body template; Socket.IO requires JSON |
| `--binary` | Send the UTF-8 body bytes as a WebSocket binary frame |
| `--wait-ack`, `--timeout MS` | Wait for a WebSocket response or Socket.IO ack; timeout defaults to 5000 ms. HTTP always waits for the response |
| `--namespace NAME`, `--auth JSON`, `--join EVENT=JSON` | Socket.IO namespace, authentication and repeatable ordered join events |
| `--tui`, `--no-color` | Interactive dashboard; disable ANSI colors (`NO_COLOR` also disables colors) |
| `-o, --log-dir DIR`, `--csv FILE` | JSONL log directory and optional CSV time series |
| `--fail-on-error-rate PERCENT` | Exit nonzero if errors divided by completed successes plus errors exceed this percentage |

Use `stampede run --help` for the full parser reference. Templates support `{{vu_id}}`, `{{seq}}`, `{{timestamp_ms}}`, `{{uuid}}`, and `{{rand_int:MIN:MAX}}`. Quote tokens appropriately for JSON. Each VU starts sequence numbers at zero.

## Output and diagnostics

The standard view prints per-second throughput in cyan and errors in red; the final summary is green. `--no-color` or `NO_COLOR` disables styling. The dashboard shows recent throughput, active VUs, p95 latency and errors. Press `b` to toggle a burst, `+`/`-` to adjust the rate, or `q` to stop. Ctrl-C also stops the test.

By default, logs are written under `logs/<UTC timestamp>/`. `summary.jsonl` has one record per collection interval, including a final partial interval; `errors.jsonl` records individual failures. Both include ISO-8601 UTC and epoch-millisecond timestamps. CSV contains the same numeric bucket fields. Byte counts are application payload bytes, not wire bytes. Latencies are for successful completed operations; without `--wait-ack`, WebSocket and Socket.IO latency measures the send, not a server response. Incoming WebSocket messages are ignored unless acknowledgement waiting is enabled.

The bounded telemetry channel never waits for disk I/O. If it overflows, the summary reports dropped events and the process exits nonzero because statistics are incomplete. A connection failure is included in the error-rate denominator even if it occurs before an operation is sent. Scheduled/manual bursts multiply the configured rate; jitter may temporarily move individual operations across rate boundaries. Engine.IO heartbeats are answered but ping/pong counts and latency are not currently reported.
