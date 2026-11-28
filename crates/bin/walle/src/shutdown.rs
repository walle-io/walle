//! Stopping the process: signals, and the deadline a stop must meet.

use std::time::Duration;

use tokio::time::error::Elapsed;
use tokio_util::sync::CancellationToken;
use walle_core::health::Readiness;

/// Drives `work` to completion. Once `shutdown` fires, `work` has `timeout` left; the deadline is
/// not armed before that, so a healthy run is never cut short.
pub async fn run_until_deadline<F: Future<Output = R>, R>(
    work: F,
    shutdown: &CancellationToken,
    timeout: Duration,
) -> Result<R, Elapsed> {
    let mut work = std::pin::pin!(work);
    tokio::select! {
        result = &mut work => return Ok(result),
        () = shutdown.cancelled() => {}
    }
    tokio::time::timeout(timeout, work).await
}

/// On the first SIGTERM or SIGINT: report not ready, log and cancel `shutdown`. On a second one:
/// log and exit with status 130 at once.
pub async fn signals(shutdown: CancellationToken, readiness: Readiness) {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let (Ok(mut term), Ok(mut int)) = (
            signal(SignalKind::terminate()),
            signal(SignalKind::interrupt()),
        ) else {
            tracing::error!("cannot install signal handlers");
            return;
        };
        tokio::select! {
            _ = term.recv() => tracing::info!("SIGTERM received, shutting down"),
            _ = int.recv() => tracing::info!("SIGINT received, shutting down"),
        }
        readiness.set_shutting_down();
        shutdown.cancel();
        tokio::select! {
            _ = term.recv() => {}
            _ = int.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
        tracing::info!("interrupt received, shutting down");
        readiness.set_shutting_down();
        shutdown.cancel();
        let _ = tokio::signal::ctrl_c().await;
    }
    tracing::warn!("second signal, exiting now");
    std::process::exit(130);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::pending;
    use tokio::time::{Instant, sleep};

    const HOUR: Duration = Duration::from_secs(3600);

    #[tokio::test(start_paused = true)]
    async fn deadline_not_armed_before_shutdown() {
        let shutdown = CancellationToken::new();
        let result = run_until_deadline(
            async {
                sleep(HOUR).await;
                7
            },
            &shutdown,
            Duration::from_secs(5),
        )
        .await;
        assert_eq!(result.ok(), Some(7));
    }

    #[tokio::test(start_paused = true)]
    async fn deadline_counts_from_shutdown() {
        let shutdown = CancellationToken::new();
        let start = Instant::now();
        let token = shutdown.clone();
        tokio::spawn(async move {
            sleep(Duration::from_secs(10)).await;
            token.cancel();
        });
        let result = run_until_deadline(pending::<()>(), &shutdown, Duration::from_secs(5)).await;
        assert!(result.is_err());
        assert_eq!(start.elapsed(), Duration::from_secs(15));
    }

    #[tokio::test(start_paused = true)]
    async fn work_finishing_in_time_wins() {
        let shutdown = CancellationToken::new();
        let token = shutdown.clone();
        tokio::spawn(async move {
            sleep(Duration::from_secs(10)).await;
            token.cancel();
        });
        let start = Instant::now();
        let result = run_until_deadline(
            async {
                sleep(Duration::from_secs(13)).await;
                "done"
            },
            &shutdown,
            Duration::from_secs(5),
        )
        .await;
        assert_eq!(result.ok(), Some("done"));
        assert_eq!(start.elapsed(), Duration::from_secs(13));
    }
}
