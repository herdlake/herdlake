//! A sliding-window limit on API calls. Cloudflare allows 1200 calls per
//! five minutes per account, so every D1 source of an account takes its
//! calls from one shared budget.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use tokio::time::Instant;

/// Cloudflare's global API limit.
const ACCOUNT_CALLS: f64 = 1200.0;
const ACCOUNT_WINDOW: Duration = Duration::from_secs(300);

#[derive(Debug)]
pub struct ApiBudget {
    max_calls: u32,
    window: Duration,
    /// When each call in the current window was taken, oldest first.
    taken: Mutex<VecDeque<Instant>>,
    used: AtomicU32,
}

impl ApiBudget {
    /// At most `max_calls` (at least 1) calls in any `window`.
    pub fn new(max_calls: u32, window: Duration) -> Self {
        Self {
            max_calls: max_calls.max(1),
            window,
            taken: Mutex::new(VecDeque::new()),
            used: AtomicU32::new(0),
        }
    }

    /// `share` of Cloudflare's per-account limit.
    pub fn for_share(share: f64) -> Self {
        Self::new((ACCOUNT_CALLS * share) as u32, ACCOUNT_WINDOW)
    }

    pub fn max_calls(&self) -> u32 {
        self.max_calls
    }

    /// The sustained call rate the budget allows.
    pub fn per_second(&self) -> f64 {
        f64::from(self.max_calls) / self.window.as_secs_f64()
    }

    /// Waits until a call fits in the window, then records it.
    pub async fn take(&self) {
        loop {
            let wait_until = {
                let mut taken = self.taken.lock().unwrap_or_else(|e| e.into_inner());
                let now = Instant::now();
                while taken
                    .front()
                    .is_some_and(|t| now.duration_since(*t) >= self.window)
                {
                    taken.pop_front();
                }
                if taken.len() < self.max_calls as usize {
                    taken.push_back(now);
                    self.used.fetch_add(1, Ordering::Relaxed);
                    return;
                }
                taken[0] + self.window
            };
            tokio::time::sleep_until(wait_until).await;
        }
    }

    /// Calls taken since the budget was made.
    pub fn used(&self) -> u32 {
        self.used.load(Ordering::Relaxed)
    }
}

/// The budget shared by every D1 source of `account_id`. The first source
/// of an account sets its share.
pub(crate) fn for_account(account_id: &str, share: f64) -> Arc<ApiBudget> {
    static BUDGETS: OnceLock<Mutex<HashMap<String, Arc<ApiBudget>>>> = OnceLock::new();
    let mut budgets = BUDGETS
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    budgets
        .entry(account_id.to_owned())
        .or_insert_with(|| Arc::new(ApiBudget::for_share(share)))
        .clone()
}
