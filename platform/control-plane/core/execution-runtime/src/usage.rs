//! What the replicas of a function use, as a provider reports it.

use std::time::SystemTime;
#[cfg(feature = "container-runtime")]
use {
    std::sync::Arc,
    tokio::{sync::Semaphore, task::JoinSet},
};

/// Each one is a request to the runtime.
#[cfg(feature = "container-runtime")]
const AT_A_TIME: usize = 16;

/// What one replica has used.
#[derive(Debug, Clone, PartialEq)]
pub struct ReplicaUsage {
    /// Changes when the replica is replaced, not when it restarts.
    pub replica_id: String,
    /// When it was measured, which may be well before it was asked for.
    pub at: SystemTime,
    /// Since the replica started: it goes back to zero at a restart.
    pub cpu_seconds: f64,
    /// In use, without the file cache the kernel can drop at once.
    pub memory_bytes: u64,
}

/// What the replicas of a function use.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct FunctionUsage {
    /// The ones that were read.
    pub replicas: Vec<ReplicaUsage>,
    /// Why some are missing, for a person to read. `None` when every one was read, even if
    /// there is none.
    pub missing: Option<String>,
}

impl FunctionUsage {
    pub fn unavailable(reason: impl Into<String>) -> Self {
        Self {
            replicas: Vec::new(),
            missing: Some(reason.into()),
        }
    }

    /// Reads the replicas of `runtime`, each with its name for a person, and returns at
    /// `deadline` with what is known by then.
    #[cfg(feature = "container-runtime")]
    pub async fn read<R>(
        runtime: &str,
        replicas: impl IntoIterator<Item = (String, R)>,
        deadline: tokio::time::Instant,
    ) -> Self
    where
        R: Future<Output = Result<ReplicaUsage, String>> + Send + 'static,
    {
        let turns = Arc::new(Semaphore::new(AT_A_TIME));
        let mut readings = JoinSet::new();
        for (name, replica) in replicas {
            let turns = Arc::clone(&turns);
            readings.spawn(async move {
                let reading = tokio::time::timeout_at(deadline, async {
                    let _turn = turns.acquire().await;
                    replica.await
                });
                let read = reading.await;
                read.unwrap_or_else(|_| Err("no answer in time".to_owned()))
                    .map_err(|reason| (name, reason))
            });
        }
        let mut usage = Self::default();
        while let Some(reading) = readings.join_next().await {
            match reading {
                Ok(Ok(replica)) => usage.replicas.push(replica),
                Ok(Err((name, reason))) => {
                    usage.missing = Some(format!(
                        "{runtime} does not report the usage of container '{name}': {reason}"
                    ));
                }
                Err(panic) => usage.missing = Some(panic.to_string()),
            }
        }
        usage
    }
}

#[cfg(all(test, feature = "container-runtime"))]
mod tests {
    use super::*;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use tokio::time::{Duration, Instant, sleep};

    #[tokio::test]
    async fn many_replicas_are_read_a_few_together_and_all_of_them() {
        let (running, most) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let replicas = (0..40).map(|index| {
            let (running, most) = (Arc::clone(&running), Arc::clone(&most));
            let id = format!("replica-{index}");
            let reading = async move {
                most.fetch_max(running.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
                sleep(Duration::from_millis(10)).await;
                running.fetch_sub(1, Ordering::SeqCst);
                Ok(ReplicaUsage {
                    replica_id: index.to_string(),
                    at: SystemTime::UNIX_EPOCH,
                    cpu_seconds: 1.0,
                    memory_bytes: 1,
                })
            };
            (id, reading)
        });
        let deadline = Instant::now() + Duration::from_secs(1);
        let usage = FunctionUsage::read("Docker", replicas, deadline).await;
        assert_eq!((usage.replicas.len(), usage.missing), (40, None));
        assert_eq!(most.load(Ordering::SeqCst), 16);
    }
}
