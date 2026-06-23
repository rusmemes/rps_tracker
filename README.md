# RPSTracker

A high-performance, lock-free requests-per-second tracker for Rust.

`RPSTracker` is designed for extremely high write throughput in multi-threaded services. It maintains a rolling time window of request counts and reports average requests per second without storing individual samples.

## Features

- Lock-free recording path using atomics
- Thread-local batching to minimize contention
- Sliding time window, 10 seconds by default
- Average requests per second over the active window
- Multi-threaded friendly
- Service isolation with multiple independent trackers
- Constant memory usage
- Compile-time configuration via environment variables

## How It Works

### Per-second aggregation

Each request increments a compact per-thread batch. Batches are flushed into striped per-second buckets, which keeps the write path cheap under heavy contention.

### Thread-local batching

Threads accumulate request counts locally and flush them periodically.

Benefits:

- Fewer atomic operations
- Reduced cache contention
- Better scalability under heavy load

### Striped architecture

The tracker uses 64 independent stripes by default. Each thread is assigned a stripe based on its thread ID hash.

The number of stripes can be configured at compile time using the `RPS_TRACKER_STRIPES` environment variable. The value must be a power of two.

### Sliding Window

Data is stored in per-second buckets across a rolling 10-second window by default.

Only buckets belonging to the active window are used when computing the average requests per second.

The window size can be configured at compile time using the `RPS_TRACKER_WINDOW` environment variable.

## Installation

Add to your `Cargo.toml`:

```toml
[dependencies]
rps_tracker = "0.1"
```

## Usage

```rust
use rps_tracker::RPSTracker;

let metrics = RPSTracker::new();

metrics.record(1);
metrics.record(1);
metrics.record(1);

metrics.flush_thread_local();

println!("RPS: {:.2}", metrics.rps());
```

## API

### Create tracker

```rust
let tracker = RPSTracker::new();
```

### Record request

```rust
tracker.record(1);
```

### Flush thread-local data

```rust
tracker.flush_thread_local();
```

Call this before reading the rate if recent observations are still buffered in the current thread.

### Read average requests per second

```rust
tracker.rps();
tracker.requests_per_second();
tracker.average_requests_per_second();
```

## Performance Characteristics

### Write path

- O(1)
- Lock-free
- Thread-local batching

### Read path

Rate calculation scans the active window:

- O(number_of_buckets)
- Constant memory
- Suitable for frequent monitoring

## Default Configuration

The library uses compile-time constants for its internal data structures. By default, the configuration is:

| Parameter | Environment variable | Default value |
|------------|----------------------|---------------|
| Window | `RPS_TRACKER_WINDOW` | `10` seconds |
| Stripes | `RPS_TRACKER_STRIPES` | `64` |
| Flush threshold | `RPS_TRACKER_FLUSH_EVERY` | `512` samples |

These values can be overridden at compile time using environment variables.

Example:

```bash
RPS_TRACKER_WINDOW=30
RPS_TRACKER_STRIPES=128
RPS_TRACKER_FLUSH_EVERY=1024
cargo build
```

For tests:

```bash
RPS_TRACKER_WINDOW=30 RPS_TRACKER_STRIPES=128 cargo test
```

### Configuration constraints

The following constraints are validated during compilation:

- `RPS_TRACKER_WINDOW` must be greater than `0`
- `RPS_TRACKER_STRIPES` must be greater than `0`
- `RPS_TRACKER_STRIPES` must be a power of two
- `RPS_TRACKER_FLUSH_EVERY` must be greater than `0`

Because these values affect array sizes and internal memory layout, they are compile-time settings, not runtime settings.

## Testing

The library includes tests covering:

- Empty tracker behavior
- Sliding-window eviction
- Multi-threaded recording
- Service isolation
- Long-running write loops

Run tests:

```bash
cargo test
```

## License

MIT
