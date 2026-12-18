use std::time::Duration;

use tokio::signal::unix::{SignalKind, signal};

pub const STOPPING_AT_MOST: Duration = Duration::from_secs(8);
pub const ENDED_LATE: i32 = 3;

pub fn within(grace: Duration) -> std::io::Result<()> {
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    tokio::spawn(async move {
        tokio::select! {
            _ = terminate.recv() => {}
            _ = interrupt.recv() => {}
        }
        std::thread::spawn(move || {
            std::thread::sleep(grace);
            tracing::error!(
                seconds = grace.as_secs_f64(),
                "still running this long after the signal to stop: ending now"
            );
            std::process::exit(ENDED_LATE);
        });
        // A second signal ends it at once: whoever sent it does not wait
        // for the push the first began.
        tokio::select! {
            _ = terminate.recv() => {}
            _ = interrupt.recv() => {}
        }
        tracing::warn!("a second signal to stop: ending now");
        std::process::exit(ENDED_LATE);
    });
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::process::Command;
    use std::time::{Duration, Instant};

    use super::{ENDED_LATE, within};

    const CHILD: &str = "VIRTAX_ENDING_CHILD";

    #[test]
    #[ignore = "run by a_stop_ends_the_process_even_while_a_blocking_task_never_returns, in a process of its own"]
    fn child_whose_blocking_task_never_returns() {
        if std::env::var_os(CHILD).is_none() {
            return;
        }
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("a runtime");
        runtime.block_on(async {
            within(Duration::from_millis(500)).expect("the signals");
            let stuck = tokio::task::spawn_blocking(|| {
                loop {
                    std::thread::sleep(Duration::from_millis(10));
                }
            });
            tokio::time::sleep(Duration::from_millis(100)).await;
            // SAFETY: raise sends a signal to this process and touches no memory.
            unsafe { libc::raise(libc::SIGTERM) };
            let _ = stuck.await;
        });
    }

    #[test]
    fn a_stop_ends_the_process_even_while_a_blocking_task_never_returns() {
        let started = Instant::now();
        let ended = Command::new(std::env::current_exe().expect("the test binary"))
            .args([
                "--exact",
                "ending::tests::child_whose_blocking_task_never_returns",
                "--ignored",
                "--test-threads=1",
            ])
            .env(CHILD, "1")
            .output()
            .expect("the child runs");
        let took = started.elapsed();
        assert_eq!(
            ended.status.code(),
            Some(ENDED_LATE),
            "{}",
            String::from_utf8_lossy(&ended.stderr)
        );
        assert!(took < Duration::from_secs(5), "ended after {took:?}");
    }

    const TWICE: &str = "VIRTAX_ENDING_TWICE";

    #[test]
    #[ignore = "run by a_second_signal_ends_the_process_at_once, in a process of its own"]
    fn child_signalled_twice_with_a_long_grace() {
        if std::env::var_os(TWICE).is_none() {
            return;
        }
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("a runtime");
        runtime.block_on(async {
            within(Duration::from_secs(60)).expect("the signals");
            tokio::time::sleep(Duration::from_millis(100)).await;
            // SAFETY: raise sends a signal to this process and touches no memory.
            unsafe { libc::raise(libc::SIGTERM) };
            tokio::time::sleep(Duration::from_millis(200)).await;
            // SAFETY: as above.
            unsafe { libc::raise(libc::SIGINT) };
            tokio::time::sleep(Duration::from_secs(60)).await;
        });
    }

    /// A stop that would wait out a long grace (a long push) ends at once on
    /// a second signal.
    #[test]
    fn a_second_signal_ends_the_process_at_once() {
        let started = Instant::now();
        let ended = Command::new(std::env::current_exe().expect("the test binary"))
            .args([
                "--exact",
                "ending::tests::child_signalled_twice_with_a_long_grace",
                "--ignored",
                "--test-threads=1",
            ])
            .env(TWICE, "1")
            .output()
            .expect("the child runs");
        let took = started.elapsed();
        assert_eq!(
            ended.status.code(),
            Some(ENDED_LATE),
            "{}",
            String::from_utf8_lossy(&ended.stderr)
        );
        assert!(took < Duration::from_secs(5), "ended after {took:?}");
    }
}
