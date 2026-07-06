use std::cell::RefCell;
use std::collections::HashMap;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Instant;

include!(concat!(env!("OUT_DIR"), "/config.rs"));

static NEXT_TRACKER_ID: AtomicUsize = AtomicUsize::new(1);

#[repr(align(64))]
struct Bucket {
    epoch: AtomicU64,
    requests: AtomicU64,
}

impl Bucket {
    fn new() -> Self {
        Self {
            epoch: AtomicU64::new(0),
            requests: AtomicU64::new(0),
        }
    }
}

struct RpsState {
    stripes: Vec<[Bucket; BUCKETS]>,
    start: Instant,
}

impl RpsState {
    fn new() -> Self {
        let mut stripes = Vec::with_capacity(STRIPES);

        for _ in 0..STRIPES {
            stripes.push(std::array::from_fn(|_| Bucket::new()));
        }

        Self {
            stripes,
            start: Instant::now(),
        }
    }

    #[inline(always)]
    fn now_sec(&self) -> u64 {
        self.start.elapsed().as_secs()
    }

    #[inline(always)]
    fn bucket(&self, stripe: usize, b_idx: usize) -> &Bucket {
        &self.stripes[stripe][b_idx]
    }
}

#[derive(Clone)]
pub struct RPSTracker {
    id: usize,
    state: Arc<RpsState>,
}

impl RPSTracker {
    pub fn new() -> Self {
        Self {
            id: NEXT_TRACKER_ID.fetch_add(1, Ordering::Relaxed),
            state: Arc::new(RpsState::new()),
        }
    }

    #[inline(always)]
    pub fn record(&self, requests: u32) {
        if requests == 0 {
            return;
        }

        let now = self.state.now_sec();
        let stripe = get_stripe();

        BATCHES.with(|batches| {
            let mut batches = batches.borrow_mut();
            let batch = batches.entry(self.id).or_insert_with(Batch::new);

            if batch.start_sec == 0 || batch.start_sec != now {
                if batch.count > 0 {
                    self.flush_batch(batch, stripe);
                }

                batch.count = 0;
                batch.sum = 0;
                batch.start_sec = now;
            }

            batch.count += 1;
            batch.sum += requests as u64;

            if batch.count >= FLUSH_EVERY {
                self.flush_batch(batch, stripe);

                batch.count = 0;
                batch.sum = 0;
            }
        });
    }

    #[inline(always)]
    #[deprecated(since = "0.2.0", note = "use `record` instead")]
    pub fn record_request(&self) {
        self.record(1);
    }

    pub fn flush_thread_local(&self) {
        BATCHES.with(|batches| {
            let mut batches = batches.borrow_mut();

            if let Some(batch) = batches.get_mut(&self.id) {
                if batch.count > 0 {
                    let stripe = get_stripe();

                    self.flush_batch(batch, stripe);

                    batch.count = 0;
                    batch.sum = 0;
                    batch.start_sec = 0;
                }
            }
        });
    }

    #[inline(always)]
    pub fn rps(&self) -> f64 {
        let now = self.state.now_sec();
        let mut total_requests = 0u64;

        for stripe in &self.state.stripes {
            for bucket in stripe {
                let epoch = bucket.epoch.load(Ordering::Acquire);

                if now.saturating_sub(epoch) > WINDOW {
                    continue;
                }

                total_requests += bucket.requests.load(Ordering::Relaxed);
            }
        }

        if total_requests == 0 {
            return 0.0;
        }

        let active_window_secs = now.saturating_add(1).min(WINDOW);

        total_requests as f64 / active_window_secs as f64
    }

    #[inline(always)]
    #[deprecated(since = "0.2.0", note = "use `rps` instead")]
    pub fn requests_per_second(&self) -> f64 {
        self.rps()
    }

    #[inline(always)]
    #[deprecated(since = "0.2.0", note = "use `rps` instead")]
    pub fn average_requests_per_second(&self) -> f64 {
        self.rps()
    }

    #[inline(always)]
    fn flush_batch(&self, batch: &Batch, stripe: usize) {
        let b_idx = (batch.start_sec as usize) % BUCKETS;

        flush(&self.state, batch.sum, batch.start_sec, stripe, b_idx);
    }
}

impl Default for RPSTracker {
    fn default() -> Self {
        Self::new()
    }
}

struct Batch {
    sum: u64,
    count: u32,
    start_sec: u64,
}

impl Batch {
    fn new() -> Self {
        Self {
            sum: 0,
            count: 0,
            start_sec: 0,
        }
    }
}

thread_local! {
    static STRIPE: RefCell<Option<usize>> = const { RefCell::new(None) };
    static BATCHES: RefCell<HashMap<usize, Batch>> = RefCell::new(HashMap::new());
}

#[inline(always)]
fn get_stripe() -> usize {
    STRIPE.with(|cell| {
        let mut stripe = cell.borrow_mut();

        match *stripe {
            Some(value) => value,
            None => {
                let mut hasher = DefaultHasher::new();

                std::thread::current().id().hash(&mut hasher);

                let value = (hasher.finish() as usize) & (STRIPES - 1);

                *stripe = Some(value);

                value
            }
        }
    })
}

#[inline(always)]
fn flush(state: &RpsState, requests: u64, epoch: u64, stripe: usize, b_idx: usize) {
    let bucket = state.bucket(stripe, b_idx);
    let prev = bucket.epoch.load(Ordering::Relaxed);

    if prev != epoch {
        if bucket
            .epoch
            .compare_exchange(prev, epoch, Ordering::AcqRel, Ordering::Relaxed)
            .is_ok()
        {
            bucket.requests.store(requests, Ordering::Relaxed);
            return;
        }
    }

    bucket.requests.fetch_add(requests, Ordering::Relaxed);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicBool;
    use std::thread;
    use std::time::Duration;

    #[test]
    fn empty_tracker_reports_zero() {
        let metrics = RPSTracker::new();
        assert_eq!(metrics.rps(), 0.0);
    }

    #[test]
    fn flush_thread_local_makes_data_visible() {
        let metrics = RPSTracker::new();

        for _ in 0..10 {
            metrics.record(1);
        }

        metrics.flush_thread_local();

        assert!(metrics.rps() > 0.0);
    }

    #[test]
    fn flush_threshold_does_not_double_count() {
        let metrics = RPSTracker::new();

        for _ in 0..(FLUSH_EVERY + 1) {
            metrics.record(1);
        }

        metrics.flush_thread_local();

        let total_requests: u64 = metrics
            .state
            .stripes
            .iter()
            .flat_map(|stripe| stripe.iter())
            .map(|bucket| bucket.requests.load(Ordering::Relaxed))
            .sum();

        assert_eq!(total_requests, (FLUSH_EVERY + 1) as u64);
    }

    #[test]
    fn recording_across_second_boundary_keeps_both_batches() {
        let mut metrics = RPSTracker::new();

        for _ in 0..10 {
            metrics.record(1);
        }

        Arc::get_mut(&mut metrics.state).unwrap().start -= Duration::from_secs(1);

        for _ in 0..20 {
            metrics.record(1);
        }

        metrics.flush_thread_local();

        let total_requests: u64 = metrics
            .state
            .stripes
            .iter()
            .flat_map(|stripe| stripe.iter())
            .map(|bucket| bucket.requests.load(Ordering::Relaxed))
            .sum();

        assert_eq!(total_requests, 30);
    }

    #[test]
    fn record_zero_is_noop_and_alias_methods_match() {
        let metrics = RPSTracker::new();

        metrics.record(0);
        metrics.record_request();
        metrics.flush_thread_local();

        let rps = metrics.rps();

        assert_eq!(rps, metrics.requests_per_second());
        assert_eq!(rps, metrics.average_requests_per_second());
        assert!(rps > 0.0);
    }

    #[test]
    fn more_requests_yield_higher_rate() {
        let low = RPSTracker::new();
        let high = RPSTracker::new();

        for _ in 0..1_000 {
            low.record(1);
        }
        low.flush_thread_local();

        for _ in 0..10_000 {
            high.record(1);
        }
        high.flush_thread_local();

        assert!(high.rps() >= low.rps());
    }

    #[test]
    fn sliding_window_discards_old_data() {
        let mut metrics = RPSTracker::new();

        for _ in 0..1_000 {
            metrics.record(1);
        }
        metrics.flush_thread_local();

        let initial = metrics.rps();
        assert!(initial > 0.0);

        Arc::get_mut(&mut metrics.state).unwrap().start -= Duration::from_secs(WINDOW + 2);

        for _ in 0..100 {
            metrics.record(1);
        }
        metrics.flush_thread_local();

        let current = metrics.rps();

        assert!(current > 0.0);
        assert!(current < initial, "current={current}, initial={initial}");
    }

    #[test]
    fn multi_threaded_recording() {
        let metrics = RPSTracker::new();
        let mut handles = Vec::new();

        for _ in 0..16 {
            let metrics = metrics.clone();

            handles.push(thread::spawn(move || {
                for _ in 0..10_000 {
                    metrics.record(1);
                }

                metrics.flush_thread_local();
            }));
        }

        for handle in handles {
            handle.join().unwrap();
        }

        assert!(metrics.rps() > 0.0);
    }

    #[test]
    fn services_are_isolated() {
        let first = RPSTracker::new();
        let second = RPSTracker::new();

        for _ in 0..10_000 {
            first.record(1);
        }
        first.flush_thread_local();

        for _ in 0..100_000 {
            second.record(1);
        }
        second.flush_thread_local();

        assert!(second.rps() >= first.rps());
    }

    #[test]
    fn long_running_recording_loop_is_supported() {
        let metrics_service = Arc::new(RPSTracker::new());
        const THREADS: usize = 16;

        let stop = Arc::new(AtomicBool::new(false));

        let mut handles = Vec::new();

        for _ in 0..THREADS {
            let stop = stop.clone();
            let service_clone = metrics_service.clone();

            handles.push(thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    service_clone.record(1);
                    thread::sleep(Duration::from_millis(1));
                }

                service_clone.flush_thread_local();
            }));
        }

        thread::sleep(Duration::from_secs(5));
        stop.store(true, Ordering::Relaxed);

        for handle in handles {
            handle.join().unwrap();
        }

        let rps = metrics_service.rps();
        println!("{}", rps);

        assert!(rps > 0.0);
        assert!((rps as u32) < (THREADS as u32 * 1000));
        assert!((rps as u32) > (THREADS as u32 * 1000) / 2);
    }
}
