# Invalid results

These files are kept for the record but are not evidence for any claim in the README.

## latency.json

`meterline loadtest latency` at commit `fca8294`: 300 requests x 5 rounds per mode (`off`, `naive`,
`reserve`), 20 at a time, `max_tokens` 128, against the local mock (80 ms to first token).

The run is invalid. The machine was a laptop shared with several other heavy jobs, and the noise
between rounds was larger than any effect being measured: the `off` baseline's p95 time to first
token ranged from 610 ms to 3,767 ms between rounds, and both metered modes came out *faster* than
`off`, which is impossible for code that only adds work. The paired bootstrap intervals in the
file resample requests within rounds, so they do not cover noise that moves whole rounds, and they
are too narrow. The time measured inside the gateway is inflated by the same contention.

Use `results/overhead.json` (the metering steps timed alone) for what metering costs. An
end-to-end latency comparison needs a quiet machine and has not been done.
