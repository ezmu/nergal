# Nergal 𒀭

**Load, stress and latency tester for 𒀭Ereshkigal — and anything that speaks HTTP/1.1.**

Nergal is a single-binary, dependency-free load generator written in C for Linux. It measures what the server actually delivers, corrects for coordinated omission, flags client-side bottlenecks, and tells you whether a result is even valid.

Part of the [𒀭Kigal](https://kigal.co) ecosystem.

---

## Quick start

```bash
# Build
gcc -O2 -Wall -Wextra -Werror -pthread -o nergal nergal.c -lm

# Smoke test
./nergal -c 10 -d 5s http://127.0.0.1:8080/

# Realistic test
./nergal -c 200 -t 4 -d 30s --warmup 5s -k \
  --watch ezmu_httpd \
  http://10.0.0.5:8080/
```

Output:

```
Requests      131,028 completed in 10.00 s  (13,102 req/s, 2.06 MB/s, avg response 165 B)
Errors        0 (0.000% of 131,028 attempts)

Latency (ms)       min      avg    stdev       p50       p75       p90       p95       p99
  total        21.68    76.13    19.73     75.90     85.25     98.81    108.80    139.78
  connect       0.08    36.21    13.32     37.18     42.75     50.17     56.26     72.45
  ttfb          9.59    39.82    10.69     38.27     43.97     52.03     58.94     76.42

Client CPU    avg 49% · max 51% per thread
Stalls        none (median 13,082 req/s)
Verdict       VALID
```

---

## Why Nergal

A load generator is only useful if you can trust what it tells you. Nergal is built around four commitments:

### 1. Latency is measured from the *intended* send time

In a fixed-rate test, if the server stalls, a naïve tool simply stops sending and the stall disappears from the latency histogram. Nergal measures latency from the moment each request *should* have been sent — the **coordinated omission** correction. Stalls show up in the tail instead of vanishing.

### 2. Timeouts are censored samples, not omissions

A request that times out is recorded at the timeout value and marked as censored. The report prints `>=` in front of any percentile that falls inside the censored mass, so you never read a p99 that is really "p99 of the requests that happened to finish."

### 3. The tool tells you when *it* is the bottleneck

If the client is CPU-bound, if the ephemeral port range is exhausted, if AWS is shaping packets, or if the connection count exceeds the file-descriptor limit — the round is flagged, not silently reported as a server result.

### 4. One binary, no dependencies

No JVM, no Python runtime, no Go toolchain. Nergal links against libc, libpthread and libm. Build it once and copy it anywhere.

---

## Features

- **Two load models**: closed-loop (capacity) and open-loop (latency with correction)
- **Real HTTP/1.1 parser**: Content-Length, chunked, read-until-close, HEAD, 1xx, trailers
- **epoll edge-triggered**, one instance per worker thread
- **Timing wheel** for O(1) timeout handling — scales to 1M connections
- **HdrHistogram-style** histograms at 0.2% resolution, up to ~19 hours
- **Censored samples** for timeouts and overruns, with `>=` marker in reports
- **Server watch** via `/proc/<pid>`: CPU, threads, RSS, fds — single or multi-PID
- **NIC/ENA counters** via ethtool, to detect AWS shaping
- **Multi-round** runs with drift detection and peak tracking
- **RSS slope** detection, flags suspected leaks
- **`--bind-ips`** with `IP_BIND_ADDRESS_NO_PORT` to pass the ephemeral-port limit
- **Verdict** on every round: `VALID`, `STALL`, `CLIENT-BOUND`, `NET-SHAPED`, `PORT-EXHAUSTION`, `ERRORS`, `RSS-GROWING`
- **JSON / CSV / HdrHistogram** outputs
- **CI gate** via `--fail-on-errors` and `--fail-on-flag`
- **Clean shutdown** on Ctrl+C or Ctrl+\ with partial results

---

## Install

### Requirements

- Linux kernel ≥ 4.5 (for `epoll` edge-triggering)
- GCC or Clang, plus `libpthread` and `libm`
- Root (optional — only for `ethtool` NIC counters)

### Build

```bash
gcc -O2 -Wall -Wextra -Werror -pthread -o nergal nergal.c -lm
./nergal --version
# → nergal 2.8.0
```

### System preparation

Raise the open-files limit to cover your connection count:

```bash
ulimit -n 1048576

# Persist it:
echo "* soft nofile 1048576" | sudo tee -a /etc/security/limits.conf
echo "* hard nofile 1048576" | sudo tee -a /etc/security/limits.conf
```

For very high connection counts to a single server address, widen the ephemeral port range:

```bash
sudo sysctl -w net.ipv4.ip_local_port_range="1024 65535"

# Persist:
echo 'net.ipv4.ip_local_port_range = 1024 65535' | sudo tee -a /etc/sysctl.conf
```

Or add source IPs with `--bind-ips` (see below).

> **Tip:** For meaningful numbers, run Nergal on a *different* machine than the server under test, connected by the same network path your users will see. Testing on the same host is fine for correctness and leak detection, but it does not measure the network.

---

## Usage

```
nergal [options] URL
```

The URL must be a plain `http://` URL. HTTPS is not supported (put a TLS terminator in front, or use a different tool).

### Load

| Flag | Description |
|---|---|
| `-c`, `--connections` N | Concurrent connections (default 100, max 1,000,000) |
| `-t`, `--threads` N | Worker threads (default = allowed CPUs; `auto` = all allowed) |
| `-d`, `--duration` T | Measured time; units `s`, `ms`, `m`, `h` (default 10s) |
| `--warmup` T | Run first, excluded from results (default 0) |
| `--warmup-auto` | Extend the warm-up until RSS and throughput are stable |
| `--warmup-stable` T | Stability window (default 5s) |
| `--warmup-max` T | Hard cap for adaptive warm-up (default 60s) |
| `--ramp` T | Open connections gradually over T |
| `-R`, `--rate` N | Open-loop: N requests/s total |
| `-k`, `--keep-alive` | Reuse connections (auto-disabled if server closes) |
| `--rounds` N | Repeat the whole test N times (default 1) |
| `--round-pause` T | Pause between rounds (default 2s) |

### Request

| Flag | Description |
|---|---|
| `-X`, `--method` M | HTTP method (default GET) |
| `-i`, `--head` | Shorthand for `-X HEAD` |
| `-H`, `--header 'K: V'` | Extra header (repeatable) |
| `-b`, `--body` STR | Request body |
| `--body-file` FILE | Body from a file |
| `--paths` FILE | Weighted path list (see below) |
| `--miss-ratio` P | Fraction 0..1 of requests with unique query string |

### Client

| Flag | Description |
|---|---|
| `--timeout` T | Per-request timeout (default 10s) |
| `--bind-ips` A,B,… | Round-robin source addresses |
| `--pin` | Pin worker threads to allowed CPUs |
| `--cpus` LIST | CPU list, e.g. `0-7` or `2,4,6` |

### Observation

| Flag | Description |
|---|---|
| `--watch` PID\|NAME[,PID\|NAME...] | Sample local servers each second |
| `--rss-leak-threshold` MBPS | RSS slope flagged as leak (default 2.0) |
| `--net-stats` IF | NIC/ENA counters (IF or `auto`) |
| `--json` FILE\|- | Full machine-readable result |
| `--csv` FILE | Per-second timeline as CSV |
| `--hgrm` FILE | HdrHistogram percentile distribution |
| `-q`, `--quiet` | No per-second timeline |
| `--no-preflight` | Skip the single-request check |
| `--max-error-pct` P | Errors above P% flag the round (default 1) |
| `--fail-on-errors` | Exit 2 when a round is flagged |
| `--fail-on-flag` L | Exit 2 when specific verdicts appear |
| `-h`, `--help` | Help |
| `-V`, `--version` | Version |

---

## Examples

### Basic load test

```bash
./nergal -c 1000 -t 4 -d 10s --no-preflight \
  http://127.0.0.1:8080/api/cache/static
```

### Open-loop latency

```bash
./nergal -c 400 -t 4 -R 15000 -d 20s --warmup 3s -k \
  http://127.0.0.1:8080/api/cache/static
```

The latency table shows **two** rows: `corrected` and `service`. The gap between them is the queueing delay that closed-loop tools would hide.

### Server monitoring

```bash
# By PID
./nergal -c 1000 -t 4 -d 20s --watch 9932 \
  http://127.0.0.1:8080/api/cache/static

# By name (resolved via comm + cmdline)
./nergal -c 1000 -t 4 -d 20s --watch Ereshkigal \
  http://127.0.0.1:8080/api/cache/static

# Multi-PID
./nergal -c 500 -d 15s --watch 9932,9933 \
  http://127.0.0.1:8080/api/cache/static
```

### Leak detection

```bash
./nergal -c 500 -t 4 -k --rounds 5 --round-pause 10s \
  --watch 9932 \
  --json /tmp/leak.json \
  http://127.0.0.1:8080/api/cache/static
```

```python
# Parse the JSON
import json
d = json.load(open('/tmp/leak.json'))
for r in d['rounds']:
    s = r['server']
    print(f"round {r['round']}: rps={r['rps']:.0f} "
          f"rss={s['rss_end_mb']:.1f}MB slope={s['rss_slope_end_mbps']:+.2f}MB/s")
```

If RSS keeps growing across rounds (positive slope in every round), it is a leak. If it grows during a round then drops during the pause, it is a cache or a thread pool draining — the peak is reported separately.

### CI gate

```bash
./nergal -c 500 -t 4 -d 10s -k \
  --max-error-pct 0.1 \
  --fail-on-errors \
  --fail-on-flag CLIENT-BOUND,STALL \
  http://127.0.0.1:8080/api/cache/static

echo "exit=$?"   # 0 = pass, 2 = fail
```

### Finding the ceiling

```bash
for R in 5000 8000 10000 12000 14000; do
  ./nergal -c 2000 -t 4 -R $R -d 10s -q \
    --watch 9932 \
    http://127.0.0.1:8080/api/cache/static \
    | grep -E "Requests|Verdict|Stalls"
  echo "--- end $R ---"
done
```

### Full-stack test

```bash
./nergal \
  -c 2000 -t 8 -d 30s --warmup 5s -k \
  -R 10000 \
  --ramp 3s \
  --timeout 20s \
  --miss-ratio 0.05 \
  --paths /tmp/nergal-paths.txt \
  --pin --cpus 0-3 \
  --watch 9932 \
  --net-stats auto \
  --json /tmp/run.json \
  --csv /tmp/run.csv \
  --hgrm /tmp/run.hgrm \
  --fail-on-errors \
  http://127.0.0.1:8080/
```

### Compare with `ab`

```bash
# Nergal
./nergal -c 1000 -t 4 -d 10s --no-preflight \
  http://127.0.0.1:8080/api/cache/static

# ab
ab -n 10000 -c 1000 http://127.0.0.1:8080/api/cache/static
```

Nergal will report higher RPS than `ab` on multicore machines because `ab` is single-threaded. Compare the **latency table**, not just the RPS line.

---

## Paths file

Mix several endpoints in one run:

```bash
cat > /tmp/paths.txt <<'EOF'
# comment
/                         1
/api/health               1
GET /api/products         10
GET /api/products/42      5
POST /api/cart            2
/static/app.js            8
EOF

./nergal -c 500 -k --paths /tmp/paths.txt http://127.0.0.1:8080/
```

- Lines starting with `#` and blank lines are ignored.
- Weight defaults to `1`. Weights are relative, not percentages.
- `-X` is ignored for lines that specify their own method.

---

## Verdicts

Every round ends with a verdict. Read it before believing the number.

| Verdict | Meaning | Action |
|---|---|---|
| `VALID` | Nothing flagged the run as suspect | Trust the numbers |
| `CLIENT-BOUND` | A worker thread used > 90% CPU | Add threads, add machines, or reduce connections |
| `STALL` | A measured second fell below 25% of the reference rate | Inspect the stall list |
| `NET-SHAPED` | AWS (or another provider) shaped packets | The result measures the instance allowance, not the server |
| `PORT-EXHAUSTION` | `EADDRNOTAVAIL` was returned | Add `--bind-ips` or widen `ip_local_port_range` |
| `ERRORS` | Error rate > `--max-error-pct` | Check status breakdown and transport counters |
| `RSS-GROWING` | Server RSS slope > `--rss-leak-threshold` | Run `--rounds 5` to confirm |

---

## Retry policy

A connection that fails to open is **not** retried forever. Nergal uses a bounded policy, identical in closed-loop and open-loop mode:

1. Failed connection enters `C_RETRY` with a 50 ms backoff and is re-armed by the sweep.
2. After **3** consecutive failures the connection is released back to the free list with its counter reset.
3. A successful response resets the counter to zero.

This prevents deadlock (a failing connection re-entering the scheduler immediately and starving the main loop) and silent failure (a connection that can never succeed is eventually released so a healthy server can pick it up).

---

## Exit codes

| Code | Meaning |
|---|---|
| `0` | Success — even if a round was flagged, unless a fail flag was set |
| `1` | CLI error, preflight failure, or unrecoverable setup problem |
| `2` | With `--fail-on-errors` or `--fail-on-flag`: at least one round was flagged |

---

## Output

### Timeline

```
  sec      req/s    err/s     MB/s   avg ms    max ms    conns  │  srvCPU    thr    rssMB     fds
    1w     12480        0    12.31     0.92      6.11      200  │    3.42    212    184.3     245
    2w     13102        0    12.94     0.88      5.24      200  │    3.51    212    184.3     245
    3      13077        0    12.91     0.89      7.02      200  │    3.48    212    184.3     245
```

The `w` suffix marks warm-up seconds (excluded from the round result).

### Round result

```
  Requests      131,028 completed in 10.00 s  (13,102 req/s, 2.06 MB/s, avg response 165 B)
  Errors        0 (0.000% of 131,028 attempts)
  Status        2xx 131,028 · 3xx 0 · 4xx 0 (429: 0) · 5xx 0 (503: 0) · other 0

  Latency (ms)       min      avg    stdev       p50       p75       p90       p95       p99
  total        21.68    76.13    19.73     75.90     85.25     98.81    108.80    139.78
  connect       0.08    36.21    13.32     37.18     42.75     50.17     56.26     72.45
  ttfb          9.59    39.82    10.69     38.27     43.97     52.03     58.94     76.42

  Client CPU    avg 49% · max 51% per thread
  Stalls        none (median 13,082 req/s)
  Verdict       VALID
```

### Multi-round summary

```
  round      req/s    p99 ms    max ms     err%  srv thr   rss MB     fds  verdict
      1      13011      3.41      8.02    0.000      212    184.3     245  VALID
      2      12998      3.52      7.94    0.000      212    184.3     245  VALID
      3      13022      3.38      8.11    0.000      212    184.3     245  VALID

  Drift first → last:  req/s +0.1% · server threads +0 · RSS +0.0 MB (peak +0.0 MB) · fds +0
```

---

## Tuning

| Limit | Symptom | Fix |
|---|---|---|
| Open files | `nergal: open-files limit is N but M are needed` | `ulimit -n 1048576` |
| Ephemeral ports | `PORT-EXHAUSTION` verdict, `EADDRNOTAVAIL` | Widen `ip_local_port_range` or use `--bind-ips` |
| Client CPU | `CLIENT-BOUND` verdict | More threads, fewer connections, or a second client |
| AWS bandwidth | `NET-SHAPED` verdict | Bigger instance, split clients, or move in-region |
| Backlog | Heavy `overrun` in open-loop | Reduce `-R`, add threads |

---

## Troubleshooting

### The test stalls immediately
- Preflight prints the first response. If it is a 4xx, every request counts as an error. Check the URL.
- If preflight prints *"server closes the connection after the response"* and you passed `-k`, Nergal auto-disables `-k` and continues.
- If preflight times out, run `curl -v` against the URL from the same machine.

### Client CPU is above 90%
Nergal is running out of client CPU before the server is busy. This is not a server result. Add `-t`, reduce `-c`, or use a second machine.

### `PORT-EXHAUSTION` verdict
You have more connections than distinct source ports. Widen the range, or add source IPs:

```bash
sudo sysctl -w net.ipv4.ip_local_port_range="1024 65535"
# or
./nergal -c 40000 --bind-ips 10.0.0.10,10.0.0.11 … http://…
```

### `NET-SHAPED` verdict
AWS is throttling you. Use a bigger instance, split across clients, or move the client in-region.

### p99 has a `>=` prefix
More than 1% of requests timed out or were skipped. The real p99 is at or above the timeout value. Raise `--timeout` to capture the real distribution, or accept the tail is unbounded.

### Server threads / RSS grow across rounds
That is the point of `--rounds`. Increase `--round-pause` to give the server time to release resources; if the growth persists, it is a leak.

### Open-loop reports 0 req/s after warm-up
The server cannot accept connections fast enough at the requested `-R`. Reduce `-R` until the server can keep up, or verify the server is healthy with a closed-loop test first.

---

## FAQ

**Does Nergal support HTTPS?**
No. Nergal targets plain HTTP/1.1 only. Put a reverse proxy in front for TLS.

**Can Nergal generate traffic from multiple machines?**
Yes, by running multiple instances. They do not coordinate, but each round is reported independently.

**Does Nergal parse chunked responses?**
Yes. Content-Length, chunked, read-until-close, HEAD and 1xx interim responses are all handled.

**What does *censored* mean?**
A sample that only gives a lower bound. Timeouts and open-loop overruns are censored. Any percentile inside the censored mass is printed with a `>=` prefix.

**Why does Nergal flag some results as not `VALID`?**
Because it is more useful than not telling you. A `CLIENT-BOUND` or `NET-SHAPED` round is not a server measurement. `--fail-on-errors` makes flagged rounds a CI failure.

**Can I run Nergal on the same machine as the server?**
Yes, for correctness tests and smoke tests. For performance numbers, run it on a different machine.

**How does Nergal compare to wrk / wrk2?**
Nergal shares wrk's epoll design and wrk2's coordinated-omission correction. It adds a real HTTP/1.1 parser, multi-round runs with drift detection, per-second `/proc` watch, NIC counter-based shaping detection, and a validity verdict.

**What happens on Ctrl+C or Ctrl+\?**
Nergal catches both SIGINT and SIGQUIT, drains the workers cleanly, and prints `Interrupted: partial results above.` — along with whatever was measured up to that point. No core dump.

---

## Changelog highlights

- **2.8** — Bounded retries for connect failures, so the main loop cannot be starved. Also catches SIGQUIT.
- **2.7** — Open-loop scheduler no longer uses a gate that waits for 90% of connections; SIGQUIT handled; `g_abort` checked at top of loops.
- **2.6** — Wait, this is bundled into 2.7's fixes.
- **2.5** — `--warmup-auto` elapsed time computed against a local measure-start, not a global that was set mid-loop.
- **2.4** — `--rss-leak-threshold` added; format-truncation warnings eliminated; correct `--fail-on-flag CLIENT-BOUND` recipe.
- **2.3** — `srvCPU` clamp for PID 1; relaxed `--warmup-auto` thresholds; `--warmup-tolerance` options.
- **2.2** — SIGINT crash fixed; `--watch NAME` uses comm + cmdline; `-k` auto-disable; `--net-stats auto` skipped on loopback; drift + peak in summary; timeouts vs overruns split.
- **2.1** — Atomic counters; timing wheel instead of O(n) sweep; censored overruns.
- **2.0** — Initial release with closed-loop, open-loop, coordinated omission correction, HDR-style histograms, verdicts.

---

## Part of the Kigal ecosystem

[Kigal](https://kigal.co) builds **Ereshkigal**, a native infrastructure runtime that replaces the stack of proxy, gateway, cache and application-server services most applications require. One binary. Zero dependencies. Runs entirely on your servers.

Nergal is the load generator that measures it — and anything else.

| Component | Role |
|---|---|
| **Ereshkigal** | The runtime — reverse proxy, rules engine, embedded Lua, direct DB access, smart cache, security layer |
| **Nergal** | The load generator — measures with a correctness-first methodology |
| **Kigal** | The company — compliance, sovereignty, self-hosted by design |

---

## License

Nergal is distributed as part of the Kigal ecosystem. See the `LICENSE` file that ships with the source for the exact terms. For commercial support, compliance documentation, or to discuss custom development, contact [kigal.co](https://kigal.co).

---

<p align="center">
  𒀭 &nbsp; <strong>Nergal 2.8.0</strong> &nbsp;·&nbsp; part of the <a href="https://kigal.co">Kigal</a> ecosystem
</p>
