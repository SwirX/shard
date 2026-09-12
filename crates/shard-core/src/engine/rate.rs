//! Token-bucket transfer throttle shared across a worker pool.
//!
//! Every worker acquires a proportional share of the rate for the bytes it
//! just flushed. A shared linear-scheduling discipline spaces flushes so the
//! *aggregate* flow never exceeds the configured cap, with only the very
//! first flush allowed to start immediately. Sleeping through
//! `Controller::delay` keeps throttled downloads pause- and cancel-aware.

use super::control::Controller;
use super::error::{DownloadError, DownloadResult};
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Instant;

#[derive(Debug)]
pub struct RateLimiter {
    inner: Arc<RateState>,
}

#[derive(Debug)]
struct RateState {
    bytes_per_second: u64,
    anchor: Instant,
    /// End of the last granted burst, as seconds since `anchor`. Negative
    /// slack is never allowed to build up: borrowing is repaid by sleeping.
    next_allowed: Mutex<f64>,
}

impl Clone for RateLimiter {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl RateLimiter {
    pub fn new(bytes_per_second: u64) -> Self {
        Self {
            inner: Arc::new(RateState {
                bytes_per_second,
                anchor: Instant::now(),
                next_allowed: Mutex::new(0.0),
            }),
        }
    }

    /// Zero means "no limit"; callers may then skip acquire entirely.
    pub fn bytes_per_second(&self) -> u64 {
        self.inner.bytes_per_second
    }

    /// Charges `bytes` against the shared schedule and sleeps until the
    /// transfer of that byte count is permitted to have happened.
    pub async fn acquire(&self, bytes: u64, controller: &Controller) -> DownloadResult<()> {
        if self.inner.bytes_per_second == 0 {
            return Ok(());
        }
        let wait = {
            let mut next = self.inner.next_allowed.lock().map_err(lock_poisoned)?;
            let now = self.inner.anchor.elapsed().as_secs_f64();
            let start = now.max(*next);
            *next = start + bytes as f64 / self.inner.bytes_per_second as f64;
            (start + bytes as f64 / self.inner.bytes_per_second as f64 - now).max(0.0)
        };
        if wait > 0.0 {
            controller
                .delay(std::time::Duration::from_secs_f64(wait))
                .await?;
        }
        Ok(())
    }
}

/// Merges a per-download cap and a shared bucket into the tighter of the two.
/// Zero caps count as unlimited and fall away; when both are unlimited no
/// limiter survives. Ties resolve to the per-download limiter.
pub fn choose_stricter(
    per_download: Option<RateLimiter>,
    shared: Option<RateLimiter>,
) -> Option<RateLimiter> {
    let mut candidates = [per_download, shared]
        .into_iter()
        .flatten()
        .filter(|limiter| limiter.bytes_per_second() > 0)
        .collect::<Vec<_>>();
    candidates.sort_by_key(RateLimiter::bytes_per_second);
    candidates.into_iter().next()
}

fn lock_poisoned<T: std::fmt::Debug>(_e: std::sync::PoisonError<T>) -> DownloadError {
    DownloadError::Io(std::io::Error::other("rate limiter lock poisoned"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn unlimited_limiter_never_sleeps() {
        let limiter = RateLimiter::new(0);
        let controller = Controller::default();
        let started = Instant::now();
        for _ in 0..10 {
            limiter.acquire(1024, &controller).await.unwrap();
        }
        assert!(started.elapsed() < Duration::from_millis(100));
    }

    #[test]
    fn stricter_limiter_wins_merging_caps() {
        let tight = RateLimiter::new(1024);
        let loose = RateLimiter::new(2048);
        let unlimited = RateLimiter::new(0);
        let composed = choose_stricter(Some(loose.clone()), Some(tight.clone()));
        assert_eq!(composed.unwrap().bytes_per_second(), 1024);
        let per_download_wins_ties = choose_stricter(Some(loose.clone()), Some(loose.clone()));
        assert_eq!(per_download_wins_ties.unwrap().bytes_per_second(), 2048);
        let unlimited_drops_out = choose_stricter(Some(unlimited.clone()), None);
        assert!(unlimited_drops_out.is_none());
        let unlimited_falls_back_to_bounded = choose_stricter(Some(unlimited), Some(loose.clone()));
        assert_eq!(
            unlimited_falls_back_to_bounded.unwrap().bytes_per_second(),
            2048
        );
        assert!(choose_stricter(None, None).is_none());
    }

    #[tokio::test]
    async fn spacing_repays_the_first_free_flush() {
        let limiter = RateLimiter::new(1000);
        let controller = Controller::default();
        limiter.acquire(1000, &controller).await.unwrap();
        let started = Instant::now();
        limiter.acquire(1000, &controller).await.unwrap();
        let elapsed = started.elapsed();
        assert!(
            elapsed >= Duration::from_millis(850) && elapsed < Duration::from_millis(1500),
            "the second kilobyte must wait ~1s at 1000 B/s, waited {elapsed:?}"
        );
    }

    #[tokio::test]
    async fn cumulative_flow_converges_on_the_rate() {
        let limiter = RateLimiter::new(1000);
        let controller = Controller::default();
        let started = Instant::now();
        for _ in 0..4 {
            limiter.acquire(1000, &controller).await.unwrap();
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed >= Duration::from_millis(2800) && elapsed < Duration::from_millis(4500),
            "4 KiB at 1000 B/s should take about 3s, took {elapsed:?}"
        );
    }

    #[tokio::test]
    async fn cancel_interrupts_a_throttle_sleep() {
        let limiter = RateLimiter::new(1000);
        let controller = Controller::default();
        limiter.acquire(1000, &controller).await.unwrap();
        let sleeper = tokio::spawn({
            let limiter = limiter.clone();
            let controller = controller.clone();
            async move { limiter.acquire(100_000, &controller).await }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        controller.cancel();
        let result = tokio::time::timeout(Duration::from_secs(1), sleeper)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(result, Err(DownloadError::Canceled)));
    }
}
