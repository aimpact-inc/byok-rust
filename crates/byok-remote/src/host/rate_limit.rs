//! Token buckets in front of everything that a stranger can ask for. The memory is bounded: a flood of
//! invented phone ids pushes out the oldest bucket and never grows the map.

use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::Mutex;

const EVICTION_SWEEP_EVERY_N_CALLS: u64 = 1000;
const LISTENER_BUCKET_KEY: &str = "listener";

/// Parameters for one bounded-memory token bucket.
#[derive(Clone, Copy, Debug)]
pub struct TokenBucketConfig {
    /// Sustained token refill rate per second (`> 0.0`, finite).
    pub messages_per_second: f64,
    /// Maximum token capacity (`>= 1.0`, finite).
    pub burst: f64,
    /// Hard cap on tracked keys to keep memory bounded under Sybil floods (`>= 1`).
    pub max_tracked_keys: usize,
}

/// Decision returned by [`TokenBucketRateLimiter::consume`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RateLimitResult {
    Allowed,
    Limited {
        retry_after_ms: u64,
        retry_after_seconds: u64,
    },
}

#[derive(Clone, Copy, Debug)]
struct Bucket {
    tokens: f64,
    last_refill_ms: u64,
}

#[derive(Debug)]
struct LimiterState {
    buckets: HashMap<String, Bucket>,
    calls_since_sweep: u64,
}

/// Bounded-memory token-bucket rate limiter.
pub struct TokenBucketRateLimiter {
    config: TokenBucketConfig,
    now: Arc<dyn Fn() -> u64 + Send + Sync>,
    state: Mutex<LimiterState>,
}

impl std::fmt::Debug for TokenBucketRateLimiter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TokenBucketRateLimiter")
            .field("config", &self.config)
            .field("tracked_count", &self.tracked_count())
            .finish()
    }
}

impl TokenBucketRateLimiter {
    /// Creates a new limiter with validated positive finite rates and an injectable clock (ms).
    pub fn new(config: TokenBucketConfig, now: Arc<dyn Fn() -> u64 + Send + Sync>) -> Self {
        assert!(
            config.messages_per_second.is_finite() && config.messages_per_second > 0.0,
            "TokenBucketRateLimiter: messages_per_second must be > 0"
        );
        assert!(
            config.burst.is_finite() && config.burst >= 1.0,
            "TokenBucketRateLimiter: burst must be >= 1"
        );
        assert!(
            config.max_tracked_keys >= 1,
            "TokenBucketRateLimiter: max_tracked_keys must be >= 1"
        );
        Self {
            config,
            now,
            state: Mutex::new(LimiterState {
                buckets: HashMap::new(),
                calls_since_sweep: 0,
            }),
        }
    }

    /// Attempts to consume `cost` tokens for `key`.
    pub fn consume(&self, key: &str, cost: f64) -> RateLimitResult {
        assert!(
            cost.is_finite() && cost > 0.0,
            "TokenBucketRateLimiter: cost must be > 0"
        );
        let now = (self.now)();
        let mut state = self.state.lock();
        self.evict_idle_if_due(&mut state, now);

        let bucket = match state.buckets.get_mut(key) {
            Some(existing) => {
                let elapsed_ms = now.saturating_sub(existing.last_refill_ms);
                if elapsed_ms > 0 {
                    let refill = (elapsed_ms as f64 / 1000.0) * self.config.messages_per_second;
                    existing.tokens = (existing.tokens + refill).min(self.config.burst);
                    existing.last_refill_ms = now;
                }
                existing
            }
            None => {
                self.evict_oldest_if_full(&mut state);
                state.buckets.entry(key.to_owned()).or_insert(Bucket {
                    tokens: self.config.burst,
                    last_refill_ms: now,
                })
            }
        };

        if bucket.tokens < cost {
            let deficit = cost - bucket.tokens;
            let raw_ms = ((deficit / self.config.messages_per_second) * 1000.0).ceil();
            let retry_after_ms = if raw_ms.is_finite() && raw_ms >= 1.0 {
                raw_ms as u64
            } else {
                1
            };
            let retry_after_seconds = retry_after_ms.div_ceil(1000).max(1);
            return RateLimitResult::Limited {
                retry_after_ms,
                retry_after_seconds,
            };
        }

        bucket.tokens -= cost;
        RateLimitResult::Allowed
    }

    /// Number of currently tracked bucket keys.
    pub fn tracked_count(&self) -> usize {
        self.state.lock().buckets.len()
    }

    fn evict_idle_if_due(&self, state: &mut LimiterState, now: u64) {
        state.calls_since_sweep = state.calls_since_sweep.saturating_add(1);
        if state.calls_since_sweep < EVICTION_SWEEP_EVERY_N_CALLS {
            return;
        }
        state.calls_since_sweep = 0;
        let rate = self.config.messages_per_second;
        let burst = self.config.burst;
        state.buckets.retain(|_, bucket| {
            let elapsed_ms = now.saturating_sub(bucket.last_refill_ms);
            bucket.tokens + (elapsed_ms as f64 / 1000.0) * rate < burst
        });
    }

    fn evict_oldest_if_full(&self, state: &mut LimiterState) {
        if state.buckets.len() < self.config.max_tracked_keys {
            return;
        }
        let oldest = state
            .buckets
            .iter()
            .min_by_key(|(_, b)| b.last_refill_ms)
            .map(|(k, _)| k.clone());
        if let Some(key) = oldest {
            state.buckets.remove(&key);
        }
    }
}

/// Optional overrides for [`MobileAdmissionLimiters`].
#[derive(Clone, Default)]
pub struct MobileAdmissionLimiterOptions {
    pub now: Option<Arc<dyn Fn() -> u64 + Send + Sync>>,
    pub pairing: Option<TokenBucketConfig>,
    pub handshake_listener: Option<TokenBucketConfig>,
    pub handshake_by_phone: Option<TokenBucketConfig>,
    pub authenticated_frames: Option<TokenBucketConfig>,
}

impl std::fmt::Debug for MobileAdmissionLimiterOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MobileAdmissionLimiterOptions")
            .field("pairing", &self.pairing)
            .field("handshake_listener", &self.handshake_listener)
            .field("handshake_by_phone", &self.handshake_by_phone)
            .field("authenticated_frames", &self.authenticated_frames)
            .finish()
    }
}

/// Mandatory admission and authenticated-frame rate limiters.
#[derive(Debug)]
pub struct MobileAdmissionLimiters {
    pairing: TokenBucketRateLimiter,
    handshake_listener: TokenBucketRateLimiter,
    handshake_by_phone: TokenBucketRateLimiter,
    authenticated_frames: TokenBucketRateLimiter,
}

impl Default for MobileAdmissionLimiters {
    fn default() -> Self {
        Self::new(MobileAdmissionLimiterOptions::default())
    }
}

impl MobileAdmissionLimiters {
    pub fn new(options: MobileAdmissionLimiterOptions) -> Self {
        let now: Arc<dyn Fn() -> u64 + Send + Sync> =
            options.now.unwrap_or_else(|| Arc::new(crate::now_unix_ms));

        let pairing_cfg = options.pairing.unwrap_or(TokenBucketConfig {
            messages_per_second: 0.5,
            burst: 5.0,
            max_tracked_keys: 1,
        });
        let hs_listener_cfg = options.handshake_listener.unwrap_or(TokenBucketConfig {
            messages_per_second: 10.0,
            burst: 30.0,
            max_tracked_keys: 1,
        });
        let hs_phone_cfg = options.handshake_by_phone.unwrap_or(TokenBucketConfig {
            messages_per_second: 1.0,
            burst: 5.0,
            max_tracked_keys: 1024,
        });
        let auth_frames_cfg = options.authenticated_frames.unwrap_or(TokenBucketConfig {
            messages_per_second: 60.0,
            burst: 120.0,
            max_tracked_keys: 1024,
        });

        Self {
            pairing: TokenBucketRateLimiter::new(
                TokenBucketConfig {
                    max_tracked_keys: 1,
                    ..pairing_cfg
                },
                Arc::clone(&now),
            ),
            handshake_listener: TokenBucketRateLimiter::new(
                TokenBucketConfig {
                    max_tracked_keys: 1,
                    ..hs_listener_cfg
                },
                Arc::clone(&now),
            ),
            handshake_by_phone: TokenBucketRateLimiter::new(hs_phone_cfg, Arc::clone(&now)),
            authenticated_frames: TokenBucketRateLimiter::new(auth_frames_cfg, now),
        }
    }

    pub fn consume_pairing_attempt(&self) -> RateLimitResult {
        self.pairing.consume(LISTENER_BUCKET_KEY, 1.0)
    }

    pub fn consume_handshake_upgrade(&self) -> RateLimitResult {
        self.handshake_listener.consume(LISTENER_BUCKET_KEY, 1.0)
    }

    pub fn consume_handshake_phone(&self, claimed_phone_id: &str) -> RateLimitResult {
        self.handshake_by_phone.consume(claimed_phone_id, 1.0)
    }

    /// `cost` is a part of one message. A message in chunks must not cost as much as many messages.
    pub fn consume_authenticated_frame(&self, phone_id: &str, cost: f64) -> RateLimitResult {
        self.authenticated_frames.consume(phone_id, cost)
    }
}
