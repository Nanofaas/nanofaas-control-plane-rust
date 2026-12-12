//! Bounded idempotency-key binding store (M2 Task 3a).
//!
//! The store binds an idempotency key to the execution that answers for it.
//! A binding is one of four states, each with its own retention:
//!
//! - **pending**: a request claimed the key and has not published it yet;
//!   retained for `max_lifetime` from the claim.
//! - **published**: bound to a live execution; retained for `max_lifetime`
//!   from publication, the same horizon as the execution itself.
//! - **abandoned**: published and then explicitly given up
//!   ([`IdempotencyStore::mark_reclaimable`]). Only this state may be
//!   re-claimed for a fresh execution; the absence of a record or outcome is
//!   never proof of abandonment.
//! - **terminal**: the execution completed. Retention is `terminal_ttl` from
//!   the first terminal transition, not from publication. The binding is the
//!   tombstone when the outcome payload is evicted; repeated terminal
//!   transitions and reads do not restart its expiry.
//!
//! Key identity is the pair `(function name, key)`, not the Java composition
//! `functionName + ":" + key`. The tuple is a deliberate compatibility
//! correction: the Java delimiter makes `("a:b", "c")` collide with
//! `("a", "b:c")`, which violates the approved unambiguous per-function
//! identity. Non-blank key contents are preserved exactly; Java's `isBlank`
//! header handling belongs to the HTTP integration, not this store.
//!
//! The number of bindings is bounded by `max_keys`; an entry owns exactly one
//! slot for its whole lifetime, and state transitions replace it in place.
//! Expiry is a monotonic deadline computed with checked arithmetic. An expired
//! entry is logically absent on every operation even before maintenance runs,
//! and [`IdempotencyStore::sweep`] releases the slots of entries nobody touched.
//! There is no expiry index or timer queue: a sweep scans the bounded map.
//!
//! The store has no internal synchronisation. Its methods take `&mut self`, so
//! the caller owns the one mutex that makes lookup, capacity reservation and
//! insertion atomic. Task 3b places it under `InvocationShared`'s existing
//! lock.

use std::collections::HashMap;
use std::time::{Duration, Instant};

/// The limits of one store. All values are validated at construction: the
/// configuration layer rejects zero limits, and the store never silently
/// substitutes a default.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IdempotencyStoreError {
    /// A zero limit, named like `ConfigError::InvalidLimit`.
    ZeroLimit(&'static str),
}

/// A publish that no longer matches a pending claim. The caller's token is
/// stale: the binding is absent, expired, or now owned by another claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ClaimPublishError {
    MissingOrStale,
}

/// What an admission found. Mirrors the Java `AcquireResult` states; the
/// execution id and the claim token are owned copies so the caller can mutate
/// the store again immediately.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum AcquireResult {
    /// The caller now owns a pending claim. The token must be published or
    /// abandoned exactly once.
    Claimed { token: String },
    /// The key is already bound. `terminal` distinguishes a live/abandoned
    /// binding from the terminal tombstone.
    Existing {
        execution_id: String,
        terminal: bool,
    },
    /// Another caller holds a pending claim.
    Pending,
    /// The key budget has no free slot for a new binding. Replays of existing
    /// bindings are served before this check.
    BudgetExhausted,
    /// `claim_if_matches` found no binding at all.
    Missing,
}

#[derive(Debug)]
enum Binding {
    Pending {
        token: String,
        expires_at: Option<Instant>,
    },
    Published {
        execution_id: String,
        expires_at: Option<Instant>,
    },
    Abandoned {
        execution_id: String,
        expires_at: Option<Instant>,
    },
    Terminal {
        execution_id: String,
        expires_at: Option<Instant>,
    },
}

impl Binding {
    fn expires_at(&self) -> Option<Instant> {
        match self {
            Self::Pending { expires_at, .. }
            | Self::Published { expires_at, .. }
            | Self::Abandoned { expires_at, .. }
            | Self::Terminal { expires_at, .. } => *expires_at,
        }
    }

    /// An unrepresentable deadline (`None`) never expires within the
    /// representable monotonic domain.
    fn is_expired(&self, now: Instant) -> bool {
        self.expires_at().is_some_and(|deadline| now >= deadline)
    }

    fn acquire_result(&self) -> AcquireResult {
        match self {
            Self::Pending { .. } => AcquireResult::Pending,
            Self::Published { execution_id, .. } | Self::Abandoned { execution_id, .. } => {
                AcquireResult::Existing {
                    execution_id: execution_id.clone(),
                    terminal: false,
                }
            }
            Self::Terminal { execution_id, .. } => AcquireResult::Existing {
                execution_id: execution_id.clone(),
                terminal: true,
            },
        }
    }
}

/// Bindings grouped by function name; the second level is the key. Nesting
/// keeps the identity an unambiguous pair and lets a replay hash the two parts
/// without allocating a composed string.
type BindingsByFunction = HashMap<String, HashMap<String, Binding>>;

/// A bounded, unsynchronised idempotency binding store.
///
/// Mutations take `&mut self`; the caller's mutex makes the existing-entry
/// lookup, the capacity check and the insertion one atomic step. `occupied`
/// counts entries, not state transitions, and includes entries whose deadline
/// passed but that no operation or sweep has released yet. Reads never sweep.
#[derive(Debug)]
pub(crate) struct IdempotencyStore {
    max_lifetime: Duration,
    terminal_ttl: Duration,
    max_keys: usize,
    occupied: usize,
    /// New keyed admissions refused because the key budget was exhausted. A
    /// plain unlabeled counter, never reset by `clear` (matching Java).
    rejections: u64,
    next_token: u64,
    entries: BindingsByFunction,
}

impl IdempotencyStore {
    pub(crate) fn new(
        max_lifetime: Duration,
        terminal_ttl: Duration,
        max_keys: usize,
    ) -> Result<Self, IdempotencyStoreError> {
        if max_lifetime.is_zero() {
            return Err(IdempotencyStoreError::ZeroLimit("max_lifetime"));
        }
        if terminal_ttl.is_zero() {
            return Err(IdempotencyStoreError::ZeroLimit("terminal_ttl"));
        }
        if max_keys == 0 {
            return Err(IdempotencyStoreError::ZeroLimit("max_keys"));
        }
        Ok(Self {
            max_lifetime,
            terminal_ttl,
            max_keys,
            occupied: 0,
            rejections: 0,
            next_token: 0,
            entries: HashMap::new(),
        })
    }

    /// The number of occupied slots, including expired entries not yet
    /// released by an operation or an explicit sweep. This is a pure read: it
    /// must stay truthful without running maintenance.
    pub(crate) fn occupied(&self) -> usize {
        self.occupied
    }

    /// New keyed admissions refused by the key budget. A pure read.
    pub(crate) fn rejections(&self) -> u64 {
        self.rejections
    }

    /// Claims a free key, replays an existing binding, or refuses a new key at
    /// saturation. The existing-entry lookup happens before the capacity
    /// check, so saturation never rejects a replay. An expired entry is
    /// logically absent and its slot is released before the new claim.
    pub(crate) fn acquire_or_get(
        &mut self,
        function: &str,
        key: &str,
        now: Instant,
    ) -> AcquireResult {
        if let Some(binding) = self.get(function, key) {
            if !binding.is_expired(now) {
                return binding.acquire_result();
            }
            self.remove(function, key);
        }
        if self.occupied >= self.max_keys {
            self.rejections = self.rejections.saturating_add(1);
            return AcquireResult::BudgetExhausted;
        }
        let token = self.insert_pending(function, key, now);
        AcquireResult::Claimed { token }
    }

    /// Re-claims a key whose binding was explicitly abandoned after
    /// publication. Only `Abandoned` with the expected execution id is
    /// reclaimable; a `Published` binding is still live or mid-transition, and
    /// its absent record/outcome is not proof of abandonment. Reclaiming
    /// replaces the binding in place, so no second slot is consumed.
    pub(crate) fn claim_if_matches(
        &mut self,
        function: &str,
        key: &str,
        expected_execution_id: &str,
        now: Instant,
    ) -> AcquireResult {
        let Some(binding) = self.get(function, key) else {
            return AcquireResult::Missing;
        };
        if binding.is_expired(now) {
            self.remove(function, key);
            return AcquireResult::Missing;
        }

        if matches!(binding, Binding::Abandoned { execution_id, .. } if execution_id == expected_execution_id)
        {
            let token = self.reclaim_in_place(function, key, now);
            AcquireResult::Claimed { token }
        } else {
            binding.acquire_result()
        }
    }

    /// Turns a pending claim into a published binding. The claim token must
    /// still own the key; a stale token is refused without touching a newer
    /// binding. Publication starts the live `max_lifetime` window.
    pub(crate) fn publish_claim(
        &mut self,
        function: &str,
        key: &str,
        claim_token: &str,
        execution_id: &str,
        now: Instant,
    ) -> Result<(), ClaimPublishError> {
        let Some(binding) = self.get(function, key) else {
            return Err(ClaimPublishError::MissingOrStale);
        };
        if binding.is_expired(now) {
            self.remove(function, key);
            return Err(ClaimPublishError::MissingOrStale);
        }
        let matches = matches!(binding, Binding::Pending { token, .. } if token == claim_token);
        if !matches {
            return Err(ClaimPublishError::MissingOrStale);
        }
        self.replace(
            function,
            key,
            Binding::Published {
                execution_id: execution_id.to_owned(),
                expires_at: deadline(now, self.max_lifetime),
            },
        );
        Ok(())
    }

    /// Removes a pending claim and releases its slot. A stale token, a
    /// non-pending binding or an expired entry is a no-op; only the current
    /// claim can be abandoned.
    pub(crate) fn abandon_claim(
        &mut self,
        function: &str,
        key: &str,
        claim_token: &str,
        now: Instant,
    ) -> bool {
        let Some(binding) = self.get(function, key) else {
            return false;
        };
        if binding.is_expired(now) {
            self.remove(function, key);
            return false;
        }
        if matches!(binding, Binding::Pending { token, .. } if token == claim_token) {
            self.remove(function, key);
            true
        } else {
            false
        }
    }

    /// Marks a published binding as explicitly reclaimable. Only a
    /// `Published` binding that still points at `expected_execution_id` moves;
    /// pending, abandoned, terminal, expired and replaced bindings are left
    /// alone. The same association keeps the same slot.
    pub(crate) fn mark_reclaimable(
        &mut self,
        function: &str,
        key: &str,
        expected_execution_id: &str,
        now: Instant,
    ) -> bool {
        let Some(binding) = self.get(function, key) else {
            return false;
        };
        if binding.is_expired(now) {
            self.remove(function, key);
            return false;
        }
        let matches = matches!(
            binding,
            Binding::Published { execution_id, .. } if execution_id == expected_execution_id
        );
        if matches {
            self.replace(
                function,
                key,
                Binding::Abandoned {
                    execution_id: expected_execution_id.to_owned(),
                    expires_at: deadline(now, self.max_lifetime),
                },
            );
            true
        } else {
            false
        }
    }

    /// Moves a published binding to the terminal tombstone. Retention starts
    /// here, at completion, not at publication. The transition is idempotent:
    /// a pending, abandoned, terminal, expired or replaced binding is a no-op,
    /// and a repeated terminal transition does not restart the ttl.
    pub(crate) fn mark_terminal(
        &mut self,
        function: &str,
        key: &str,
        expected_execution_id: &str,
        now: Instant,
    ) -> bool {
        let Some(binding) = self.get(function, key) else {
            return false;
        };
        if binding.is_expired(now) {
            self.remove(function, key);
            return false;
        }
        let matches = matches!(
            binding,
            Binding::Published { execution_id, .. } if execution_id == expected_execution_id
        );
        if matches {
            self.replace(
                function,
                key,
                Binding::Terminal {
                    execution_id: expected_execution_id.to_owned(),
                    expires_at: deadline(now, self.terminal_ttl),
                },
            );
            true
        } else {
            false
        }
    }

    /// Explicit maintenance: releases every slot whose deadline has passed,
    /// including entries no request touched. Returns the number released. The
    /// scan is bounded by `max_keys`; there is no expiry index or timer queue.
    pub(crate) fn sweep(&mut self, now: Instant) -> usize {
        let mut removed = 0;
        self.entries.retain(|_, keys| {
            let before = keys.len();
            keys.retain(|_, binding| !binding.is_expired(now));
            removed += before - keys.len();
            !keys.is_empty()
        });
        self.occupied = self
            .occupied
            .checked_sub(removed)
            .expect("every swept binding owns one occupied slot");
        removed
    }

    /// Empties the store and returns every slot to the budget. This is the
    /// shutdown/drain hook; it does not close the store permanently.
    pub(crate) fn clear(&mut self) {
        self.entries.clear();
        self.occupied = 0;
    }

    fn get(&self, function: &str, key: &str) -> Option<&Binding> {
        self.entries.get(function).and_then(|keys| keys.get(key))
    }

    fn insert_pending(&mut self, function: &str, key: &str, now: Instant) -> String {
        let token = self.next_token();
        self.entries.entry(function.to_owned()).or_default().insert(
            key.to_owned(),
            Binding::Pending {
                token: token.clone(),
                expires_at: deadline(now, self.max_lifetime),
            },
        );
        self.occupied += 1;
        token
    }

    fn reclaim_in_place(&mut self, function: &str, key: &str, now: Instant) -> String {
        let token = self.next_token();
        self.replace(
            function,
            key,
            Binding::Pending {
                token: token.clone(),
                expires_at: deadline(now, self.max_lifetime),
            },
        );
        token
    }

    fn replace(&mut self, function: &str, key: &str, binding: Binding) {
        let slot = self
            .entries
            .get_mut(function)
            .and_then(|keys| keys.get_mut(key))
            .expect("a binding being replaced exists");
        *slot = binding;
    }

    fn remove(&mut self, function: &str, key: &str) -> Option<Binding> {
        let (removed, empty) = {
            let keys = self.entries.get_mut(function)?;
            let removed = keys.remove(key);
            (removed, keys.is_empty())
        };
        if empty {
            self.entries.remove(function);
        }
        removed.inspect(|_| {
            self.occupied = self
                .occupied
                .checked_sub(1)
                .expect("every binding owns one occupied slot");
        })
    }

    fn next_token(&mut self) -> String {
        self.next_token = self
            .next_token
            .checked_add(1)
            .expect("claim token counter exhausted");
        format!("pending:{}", self.next_token)
    }
}

/// A deadline on the monotonic clock. The requested retention is capped at
/// Caffeine's variable-expiry horizon, matching the custom `Expiry` used by
/// the actual idempotency cache. An unrepresentable deadline is `None` and
/// never expires within the representable monotonic domain; the count cap
/// still bounds retained entries.
fn deadline(now: Instant, retention: Duration) -> Option<Instant> {
    now.checked_add(crate::caffeine_expiry::capped_variable_expiry(retention))
}

#[cfg(test)]
mod tests {
    use super::*;

    const MINUTE: Duration = Duration::from_secs(60);
    const LIVE: Duration = Duration::from_secs(30 * 60);
    const TTL: Duration = Duration::from_secs(5 * 60);

    fn store(max_keys: usize) -> IdempotencyStore {
        IdempotencyStore::new(LIVE, TTL, max_keys).expect("valid test limits")
    }

    fn bind(
        store: &mut IdempotencyStore,
        function: &str,
        key: &str,
        execution_id: &str,
        now: Instant,
    ) {
        let AcquireResult::Claimed { token } = store.acquire_or_get(function, key, now) else {
            panic!("expected a fresh claim for ({function}, {key})");
        };
        store
            .publish_claim(function, key, &token, execution_id, now)
            .expect("a pending claim with this token publishes");
    }

    #[test]
    fn claim_publish_and_terminal_follow_the_four_states() {
        let t0 = Instant::now();
        let mut store = store(4);

        let AcquireResult::Claimed { token } = store.acquire_or_get("fn", "k", t0) else {
            panic!("the first arrival owns the key");
        };
        assert_eq!(store.acquire_or_get("fn", "k", t0), AcquireResult::Pending);
        assert!(
            !store.mark_terminal("fn", "k", "exec-1", t0),
            "a pending claim is not a published execution"
        );
        assert_eq!(store.acquire_or_get("fn", "k", t0), AcquireResult::Pending);

        store
            .publish_claim("fn", "k", &token, "exec-1", t0)
            .expect("publish the claim");
        assert_eq!(
            store.acquire_or_get("fn", "k", t0),
            AcquireResult::Existing {
                execution_id: "exec-1".to_owned(),
                terminal: false,
            }
        );

        assert!(store.mark_terminal("fn", "k", "exec-1", t0 + MINUTE));
        assert_eq!(
            store.acquire_or_get("fn", "k", t0 + MINUTE),
            AcquireResult::Existing {
                execution_id: "exec-1".to_owned(),
                terminal: true,
            }
        );
        assert_eq!(store.occupied(), 1, "transitions keep one slot");
    }

    #[test]
    fn mark_terminal_ignores_pending_and_abandoned_bindings() {
        let t0 = Instant::now();
        let mut store = store(4);

        let AcquireResult::Claimed { token } = store.acquire_or_get("fn", "pending", t0) else {
            panic!("expected a claim");
        };
        assert!(!store.mark_terminal("fn", "pending", "exec-pending", t0));
        assert_eq!(
            store.acquire_or_get("fn", "pending", t0),
            AcquireResult::Pending
        );
        store
            .publish_claim("fn", "pending", &token, "exec-pending", t0)
            .expect("publish the pending claim");

        bind(&mut store, "fn", "abandoned", "exec-abandoned", t0);
        assert!(store.mark_reclaimable("fn", "abandoned", "exec-abandoned", t0));
        assert!(
            !store.mark_terminal("fn", "abandoned", "exec-abandoned", t0 + MINUTE),
            "an abandoned execution never completed"
        );
        let AcquireResult::Claimed { token } =
            store.claim_if_matches("fn", "abandoned", "exec-abandoned", t0 + MINUTE)
        else {
            panic!("an explicitly abandoned binding is reclaimable");
        };
        store
            .publish_claim("fn", "abandoned", &token, "exec-new", t0 + MINUTE)
            .expect("publish the reclaimed claim");
        assert_eq!(
            store.acquire_or_get("fn", "abandoned", t0 + MINUTE),
            AcquireResult::Existing {
                execution_id: "exec-new".to_owned(),
                terminal: false,
            }
        );
    }

    #[test]
    fn repeated_terminal_transitions_do_not_restart_the_ttl() {
        let t0 = Instant::now();
        let mut store = store(4);
        bind(&mut store, "fn", "k", "exec-1", t0);

        assert!(store.mark_terminal("fn", "k", "exec-1", t0 + MINUTE));
        assert!(
            !store.mark_terminal("fn", "k", "exec-1", t0 + 4 * MINUTE),
            "the terminal transition is idempotent"
        );

        let terminal = AcquireResult::Existing {
            execution_id: "exec-1".to_owned(),
            terminal: true,
        };
        assert_eq!(
            store.acquire_or_get("fn", "k", t0 + MINUTE + TTL - Duration::from_secs(1)),
            terminal,
            "the first terminal transition set the deadline"
        );
        assert!(
            matches!(
                store.acquire_or_get("fn", "k", t0 + MINUTE + TTL),
                AcquireResult::Claimed { .. }
            ),
            "a repeated terminal transition must not extend retention"
        );
        assert_eq!(store.occupied(), 1, "the expired slot is reused");
    }

    #[test]
    fn published_lifetime_is_max_lifetime_and_terminal_is_ttl_from_completion() {
        let t0 = Instant::now();
        let mut store = store(4);
        bind(&mut store, "fn", "k", "exec-1", t0);

        assert_eq!(
            store.acquire_or_get("fn", "k", t0 + 6 * MINUTE),
            AcquireResult::Existing {
                execution_id: "exec-1".to_owned(),
                terminal: false,
            },
            "a live binding outlives the terminal ttl"
        );

        assert!(store.mark_terminal("fn", "k", "exec-1", t0 + 29 * MINUTE));
        assert_eq!(
            store.acquire_or_get("fn", "k", t0 + 31 * MINUTE),
            AcquireResult::Existing {
                execution_id: "exec-1".to_owned(),
                terminal: true,
            },
            "terminal retention starts at completion"
        );
        assert!(
            matches!(
                store.acquire_or_get("fn", "k", t0 + 29 * MINUTE + TTL + Duration::from_secs(1)),
                AcquireResult::Claimed { .. }
            ),
            "the terminal binding is gone after ttl from completion"
        );
    }

    #[test]
    fn pending_retention_starts_at_the_claim() {
        let t0 = Instant::now();
        let mut store = store(2);
        let AcquireResult::Claimed { .. } = store.acquire_or_get("fn", "k", t0) else {
            panic!("expected a claim");
        };

        assert_eq!(
            store.acquire_or_get("fn", "k", t0 + LIVE - MINUTE),
            AcquireResult::Pending
        );
        assert!(
            matches!(
                store.acquire_or_get("fn", "k", t0 + LIVE + Duration::from_secs(1)),
                AcquireResult::Claimed { .. }
            ),
            "a pending claim expires at max_lifetime from the claim"
        );
    }

    #[test]
    fn published_retention_starts_at_publication() {
        let t0 = Instant::now();
        let mut store = store(2);
        let AcquireResult::Claimed { token } = store.acquire_or_get("fn", "k", t0) else {
            panic!("expected a claim");
        };
        store
            .publish_claim("fn", "k", &token, "exec-1", t0 + 10 * MINUTE)
            .expect("publish ten minutes after the claim");

        assert_eq!(
            store.acquire_or_get("fn", "k", t0 + 35 * MINUTE),
            AcquireResult::Existing {
                execution_id: "exec-1".to_owned(),
                terminal: false,
            },
            "the live window starts at publication, not at the claim"
        );
        assert!(
            matches!(
                store.acquire_or_get("fn", "k", t0 + 10 * MINUTE + LIVE + Duration::from_secs(1)),
                AcquireResult::Claimed { .. }
            ),
            "publication retention is max_lifetime from the transition"
        );
    }

    #[test]
    fn abandoned_retention_starts_at_the_abandon_transition() {
        let t0 = Instant::now();
        let mut store = store(2);
        bind(&mut store, "fn", "k", "exec-1", t0);
        assert!(store.mark_reclaimable("fn", "k", "exec-1", t0 + 20 * MINUTE));

        // Past the original publication deadline (30m), but inside the
        // abandoned window (20m + 30m = 50m).
        assert!(
            matches!(
                store.claim_if_matches("fn", "k", "exec-1", t0 + 45 * MINUTE),
                AcquireResult::Claimed { .. }
            ),
            "an abandoned binding retains max_lifetime from the abandon transition"
        );
    }

    #[test]
    fn saturation_rejects_new_keys_but_serves_replays() {
        let t0 = Instant::now();
        let mut store = store(1);
        bind(&mut store, "fn", "k1", "exec-1", t0);

        assert_eq!(
            store.acquire_or_get("fn", "k2", t0),
            AcquireResult::BudgetExhausted
        );
        assert_eq!(
            store.acquire_or_get("fn", "k1", t0),
            AcquireResult::Existing {
                execution_id: "exec-1".to_owned(),
                terminal: false,
            },
            "a replay never touches the budget"
        );

        assert!(store.mark_terminal("fn", "k1", "exec-1", t0 + MINUTE));
        assert_eq!(
            store.acquire_or_get("fn", "k1", t0 + MINUTE),
            AcquireResult::Existing {
                execution_id: "exec-1".to_owned(),
                terminal: true,
            }
        );
        assert_eq!(
            store.acquire_or_get("fn", "k3", t0 + MINUTE),
            AcquireResult::BudgetExhausted
        );
        assert_eq!(store.occupied(), 1);
    }

    #[test]
    fn function_and_key_form_an_unambiguous_pair() {
        let t0 = Instant::now();
        let mut store = store(4);

        // Java composes "a:b" + ":" + "c" and "a" + ":" + "b:c" to the same
        // string; the tuple identity deliberately keeps them distinct.
        bind(&mut store, "a:b", "c", "exec-1", t0);
        bind(&mut store, "a", "b:c", "exec-2", t0);

        assert_eq!(
            store.acquire_or_get("a:b", "c", t0),
            AcquireResult::Existing {
                execution_id: "exec-1".to_owned(),
                terminal: false,
            }
        );
        assert_eq!(
            store.acquire_or_get("a", "b:c", t0),
            AcquireResult::Existing {
                execution_id: "exec-2".to_owned(),
                terminal: false,
            }
        );
        assert_eq!(store.occupied(), 2);
    }

    #[test]
    fn stale_tokens_cannot_publish_or_release_a_newer_claim() {
        let t0 = Instant::now();
        let mut store = store(1);

        let AcquireResult::Claimed { token: first } = store.acquire_or_get("fn", "k", t0) else {
            panic!("expected a claim");
        };
        assert!(store.abandon_claim("fn", "k", &first, t0));

        let AcquireResult::Claimed { token: second } = store.acquire_or_get("fn", "k", t0) else {
            panic!("the released slot admits a new claim");
        };
        assert!(
            !store.abandon_claim("fn", "k", &first, t0),
            "a stale token cannot release the newer claim"
        );
        assert_eq!(store.acquire_or_get("fn", "k", t0), AcquireResult::Pending);
        assert_eq!(
            store.publish_claim("fn", "k", &first, "exec-old", t0),
            Err(ClaimPublishError::MissingOrStale)
        );
        assert_eq!(store.acquire_or_get("fn", "k", t0), AcquireResult::Pending);

        store
            .publish_claim("fn", "k", &second, "exec-new", t0)
            .expect("the current token publishes");
        assert_eq!(
            store.acquire_or_get("fn", "k", t0),
            AcquireResult::Existing {
                execution_id: "exec-new".to_owned(),
                terminal: false,
            }
        );
        assert_eq!(store.occupied(), 1);
    }

    #[test]
    fn stale_execution_ids_cannot_retombstone_or_reclaim_a_newer_binding() {
        let t0 = Instant::now();
        let mut store = store(2);

        bind(&mut store, "fn", "k", "exec-1", t0);
        assert!(store.mark_reclaimable("fn", "k", "exec-1", t0));
        let AcquireResult::Claimed { token } = store.claim_if_matches("fn", "k", "exec-1", t0)
        else {
            panic!("the abandoned binding is reclaimable");
        };
        store
            .publish_claim("fn", "k", &token, "exec-2", t0)
            .expect("publish the reclaimed execution");

        assert!(!store.mark_terminal("fn", "k", "exec-1", t0 + MINUTE));
        assert!(!store.mark_reclaimable("fn", "k", "exec-1", t0 + MINUTE));
        assert_eq!(
            store.claim_if_matches("fn", "k", "exec-1", t0 + MINUTE),
            AcquireResult::Existing {
                execution_id: "exec-2".to_owned(),
                terminal: false,
            },
            "a mismatched id cannot claim the newer binding"
        );
        assert_eq!(
            store.acquire_or_get("fn", "k", t0 + MINUTE),
            AcquireResult::Existing {
                execution_id: "exec-2".to_owned(),
                terminal: false,
            }
        );
        assert_eq!(store.occupied(), 1);
    }

    #[test]
    fn a_published_binding_is_not_reclaimable_without_explicit_abandonment() {
        let t0 = Instant::now();
        let mut store = store(1);
        bind(&mut store, "fn", "k", "exec-1", t0);

        assert_eq!(
            store.claim_if_matches("fn", "k", "exec-1", t0),
            AcquireResult::Existing {
                execution_id: "exec-1".to_owned(),
                terminal: false,
            },
            "absence of a record is not proof of abandonment"
        );
        assert_eq!(store.occupied(), 1);

        assert!(store.mark_reclaimable("fn", "k", "exec-1", t0 + MINUTE));
        let AcquireResult::Claimed { token } =
            store.claim_if_matches("fn", "k", "exec-1", t0 + MINUTE)
        else {
            panic!("an explicitly abandoned binding is reclaimable");
        };
        store
            .publish_claim("fn", "k", &token, "exec-2", t0 + MINUTE)
            .expect("publish the reclaim");
        assert_eq!(store.occupied(), 1);
        assert!(store.mark_terminal("fn", "k", "exec-2", t0 + MINUTE));
        assert_eq!(
            store.occupied(),
            1,
            "replacement never consumes a second slot"
        );
    }

    #[test]
    fn abandoned_binding_is_reclaimed_in_place_without_a_second_slot() {
        let t0 = Instant::now();
        let mut store = store(1);
        bind(&mut store, "fn", "k", "exec-1", t0);
        assert_eq!(store.occupied(), 1);

        assert!(store.mark_reclaimable("fn", "k", "exec-1", t0));
        assert_eq!(store.occupied(), 1, "abandoning keeps the same association");

        let AcquireResult::Claimed { token } = store.claim_if_matches("fn", "k", "exec-1", t0)
        else {
            panic!("expected a reclaim");
        };
        assert_eq!(
            store.occupied(),
            1,
            "reclaiming does not reserve a second slot"
        );

        store
            .publish_claim("fn", "k", &token, "exec-2", t0)
            .expect("publish the reclaim");
        assert_eq!(store.occupied(), 1);
        assert!(store.mark_terminal("fn", "k", "exec-2", t0));
        assert_eq!(store.occupied(), 1);
    }

    #[test]
    fn claim_if_matches_reports_a_missing_binding() {
        let t0 = Instant::now();
        let mut store = store(2);
        assert_eq!(
            store.claim_if_matches("fn", "k", "exec-1", t0),
            AcquireResult::Missing
        );
        assert_eq!(store.occupied(), 0);
    }

    #[test]
    fn expired_binding_is_logically_absent_before_sweep() {
        let t0 = Instant::now();
        let mut store = store(1);
        bind(&mut store, "fn", "k", "exec-old", t0);

        let later = t0 + LIVE + Duration::from_secs(1);
        let AcquireResult::Claimed { token } = store.acquire_or_get("fn", "k", later) else {
            panic!("an expired binding must be logically absent");
        };
        assert_eq!(store.occupied(), 1, "the expired slot is reused");
        assert!(!store.abandon_claim("fn", "k", "pending:stale", later));
        assert!(!store.mark_terminal("fn", "k", "exec-old", later));
        assert!(!store.mark_reclaimable("fn", "k", "exec-old", later));
        assert_eq!(
            store.acquire_or_get("fn", "k", later),
            AcquireResult::Pending
        );

        store
            .publish_claim("fn", "k", &token, "exec-new", later)
            .expect("publish the fresh claim");
        assert_eq!(
            store.acquire_or_get("fn", "k", later),
            AcquireResult::Existing {
                execution_id: "exec-new".to_owned(),
                terminal: false,
            }
        );
        assert_eq!(store.occupied(), 1);
    }

    #[test]
    fn late_abandon_of_an_expired_claim_does_not_release_the_fresh_claim() {
        let t0 = Instant::now();
        let mut store = store(1);
        let AcquireResult::Claimed { token: old } = store.acquire_or_get("fn", "k", t0) else {
            panic!("expected a claim");
        };

        let later = t0 + LIVE + Duration::from_secs(1);
        let AcquireResult::Claimed { token: fresh } = store.acquire_or_get("fn", "k", later) else {
            panic!("the expired claim is logically absent");
        };
        assert!(
            !store.abandon_claim("fn", "k", &old, later),
            "a late release of the expired claim must not debit the fresh one"
        );
        assert_eq!(
            store.acquire_or_get("fn", "k", later),
            AcquireResult::Pending
        );
        store
            .publish_claim("fn", "k", &fresh, "exec-new", later)
            .expect("the fresh claim publishes");
        assert_eq!(store.occupied(), 1);
    }

    #[test]
    fn reads_do_not_sweep_and_explicit_maintenance_releases_untouched_expiry() {
        let t0 = Instant::now();
        let mut store = store(1);
        let AcquireResult::Claimed { .. } = store.acquire_or_get("fn", "k", t0) else {
            panic!("expected a claim");
        };

        let later = t0 + LIVE + Duration::from_secs(1);
        assert_eq!(
            store.occupied(),
            1,
            "an occupancy read must not run maintenance"
        );
        assert_eq!(store.occupied(), 1, "the read is side-effect free");
        assert_eq!(
            store.sweep(later),
            1,
            "maintenance releases the untouched slot"
        );
        assert_eq!(store.occupied(), 0);
        assert_eq!(store.sweep(later), 0, "sweeping again finds nothing");

        let AcquireResult::Claimed { .. } = store.acquire_or_get("fn", "fresh", later) else {
            panic!("a released slot admits a fresh claim");
        };
        assert_eq!(store.occupied(), 1);
    }

    #[test]
    fn terminal_tombstone_is_not_reclaimable_without_an_outcome() {
        let t0 = Instant::now();
        let mut store = store(2);
        bind(&mut store, "fn", "k", "exec-1", t0);
        assert!(store.mark_terminal("fn", "k", "exec-1", t0 + MINUTE));

        // The store has no outcome input: the terminal binding itself is the
        // tombstone that prevents a re-invocation.
        assert_eq!(
            store.claim_if_matches("fn", "k", "exec-1", t0 + MINUTE),
            AcquireResult::Existing {
                execution_id: "exec-1".to_owned(),
                terminal: true,
            }
        );
        assert!(!store.mark_reclaimable("fn", "k", "exec-1", t0 + MINUTE));
        assert_eq!(
            store.acquire_or_get("fn", "k", t0 + MINUTE + TTL - Duration::from_secs(1)),
            AcquireResult::Existing {
                execution_id: "exec-1".to_owned(),
                terminal: true,
            }
        );
        assert_eq!(store.occupied(), 1);
    }

    #[test]
    fn clear_releases_every_slot_and_admits_a_fresh_claim() {
        let t0 = Instant::now();
        let mut store = store(2);
        bind(&mut store, "fn", "k1", "exec-1", t0);
        bind(&mut store, "fn", "k2", "exec-2", t0);
        assert_eq!(store.occupied(), 2);

        store.clear();
        assert_eq!(store.occupied(), 0);

        let AcquireResult::Claimed { .. } = store.acquire_or_get("fn", "k1", t0) else {
            panic!("clear does not close the store");
        };
        assert_eq!(store.occupied(), 1);
    }

    #[test]
    fn a_huge_lifetime_is_capped_at_the_caffeine_variable_horizon() {
        let t0 = Instant::now();
        let mut store = IdempotencyStore::new(Duration::from_secs(u64::MAX), TTL, 1)
            .expect("a huge but positive lifetime is accepted");
        let AcquireResult::Claimed { .. } = store.acquire_or_get("fn", "k", t0) else {
            panic!("expected a claim");
        };

        // The actual Caffeine variable-expiry cache caps the duration at
        // `Long.MAX_VALUE >> 1` nanoseconds; a 100-year advance is still
        // inside that horizon.
        let hundred_years = t0 + Duration::from_secs(100 * 365 * 24 * 60 * 60);
        assert_eq!(store.sweep(hundred_years), 0);
        assert_eq!(store.occupied(), 1);

        let past_horizon = t0
            .checked_add(crate::caffeine_expiry::MAXIMUM_VARIABLE_EXPIRY)
            .and_then(|deadline| deadline.checked_add(Duration::from_secs(1)))
            .expect("the capped horizon is representable");
        assert_eq!(store.sweep(past_horizon), 1);
        assert_eq!(store.occupied(), 0);
    }

    #[test]
    fn rejects_zero_limits() {
        assert!(matches!(
            IdempotencyStore::new(Duration::ZERO, TTL, 1),
            Err(IdempotencyStoreError::ZeroLimit("max_lifetime"))
        ));
        assert!(matches!(
            IdempotencyStore::new(LIVE, Duration::ZERO, 1),
            Err(IdempotencyStoreError::ZeroLimit("terminal_ttl"))
        ));
        assert!(matches!(
            IdempotencyStore::new(LIVE, TTL, 0),
            Err(IdempotencyStoreError::ZeroLimit("max_keys"))
        ));
    }

    #[test]
    fn caller_mutex_allows_exactly_one_owner_for_a_shared_key() {
        use std::sync::{Arc, Barrier, Mutex};
        use std::thread;

        let t0 = Instant::now();
        let store = Arc::new(Mutex::new(store(1)));
        let barrier = Arc::new(Barrier::new(16));
        let mut handles = Vec::new();
        for _ in 0..16 {
            let store = Arc::clone(&store);
            let barrier = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                barrier.wait();
                store
                    .lock()
                    .expect("test mutex")
                    .acquire_or_get("fn", "same-key", t0)
            }));
        }
        let results: Vec<AcquireResult> = handles
            .into_iter()
            .map(|handle| handle.join().expect("claim thread"))
            .collect();

        assert_eq!(
            results
                .iter()
                .filter(|result| matches!(result, AcquireResult::Claimed { .. }))
                .count(),
            1,
            "one key has exactly one owner"
        );
        assert_eq!(
            results
                .iter()
                .filter(|result| matches!(result, AcquireResult::Pending))
                .count(),
            15
        );
        assert_eq!(store.lock().expect("test mutex").occupied(), 1);
    }

    #[test]
    fn concurrent_abandon_and_expiry_return_each_key_slot_once() {
        use std::sync::{Barrier, Mutex};
        use std::thread;

        const KEYS: usize = 8;
        let now = Instant::now();
        let expired_at = now + LIVE + Duration::from_secs(1);
        let mut keys = store(KEYS);
        let old_claims: Vec<_> = (0..KEYS)
            .map(|index| {
                let key = format!("old-{index}");
                let AcquireResult::Claimed { token } = keys.acquire_or_get("fn", &key, now) else {
                    panic!("all slots must fit");
                };
                (key, token)
            })
            .collect();
        let keys = Mutex::new(keys);
        let start = Barrier::new(2);
        let released = thread::scope(|scope| {
            let abandon = scope.spawn(|| {
                start.wait();
                old_claims
                    .iter()
                    .take(KEYS / 2)
                    .filter(|(key, token)| {
                        keys.lock().unwrap().abandon_claim("fn", key, token, now)
                    })
                    .count()
            });
            start.wait();
            let swept = keys.lock().unwrap().sweep(expired_at);
            swept + abandon.join().unwrap()
        });

        let mut keys = keys.into_inner().unwrap();
        assert_eq!(released, KEYS);
        assert_eq!(keys.occupied(), 0);
        assert_eq!(keys.sweep(expired_at), 0);
        for index in 0..KEYS {
            assert!(matches!(
                keys.acquire_or_get("fn", &format!("fresh-{index}"), expired_at),
                AcquireResult::Claimed { .. }
            ));
        }
        assert_eq!(
            keys.acquire_or_get("fn", "one-too-many", expired_at),
            AcquireResult::BudgetExhausted
        );
    }

    #[test]
    fn caller_mutex_keeps_distinct_keys_at_the_exact_cap() {
        use std::sync::{Arc, Barrier, Mutex};
        use std::thread;

        let t0 = Instant::now();
        let store = Arc::new(Mutex::new(store(1)));
        let barrier = Arc::new(Barrier::new(16));
        let mut handles = Vec::new();
        for index in 0..16 {
            let store = Arc::clone(&store);
            let barrier = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                barrier.wait();
                store
                    .lock()
                    .expect("test mutex")
                    .acquire_or_get("fn", &format!("key-{index}"), t0)
            }));
        }
        let results: Vec<AcquireResult> = handles
            .into_iter()
            .map(|handle| handle.join().expect("claim thread"))
            .collect();

        assert_eq!(
            results
                .iter()
                .filter(|result| matches!(result, AcquireResult::Claimed { .. }))
                .count(),
            1,
            "only one distinct key fits the exact cap"
        );
        assert_eq!(
            results
                .iter()
                .filter(|result| matches!(result, AcquireResult::BudgetExhausted))
                .count(),
            15
        );
        assert_eq!(store.lock().expect("test mutex").occupied(), 1);
    }
}

#[cfg(test)]
#[path = "../../../tests/support/idempotency_review.rs"]
mod independent_review;
