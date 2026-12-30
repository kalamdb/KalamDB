//! Exercise the same limiter paths used by active subscriptions and Ping/Pong.
//! For timings run this test alone with nextest --no-capture.
use std::{
    sync::Barrier,
    thread,
    time::{Duration, Instant},
};

use kalamdb_commons::UserId;
use kalamdb_configs::RateLimitSettings;
use kalamdb_live::ConnectionId;

use super::RateLimiter;

const WORKERS: usize = 4;
const ITERATIONS: usize = 5_000;

fn concurrent_run(controls: bool) -> Duration {
    let limiter = RateLimiter::with_config(&RateLimitSettings {
        max_messages_per_sec: ITERATIONS as u32 + 1,
        max_control_frames_per_sec: 16,
        ..Default::default()
    });
    let ready = Barrier::new(WORKERS);
    thread::scope(|scope| {
        let mut workers = Vec::new();
        for n in 0..WORKERS {
            let ready = &ready;
            let limiter = &limiter;
            workers.push(scope.spawn(move || {
                let user = UserId::new(format!("subscriber-{n}"));
                let id = ConnectionId::new(format!("connection-{n}"));
                limiter.increment_subscription(&user);
                ready.wait();
                let started = Instant::now();
                let mut allowed = 0;
                for _ in 0..ITERATIONS {
                    if controls {
                        allowed += usize::from(limiter.check_control_frame_rate(&id));
                    }
                    assert!(limiter.check_message_rate(&id));
                    assert!(limiter.check_subscription_limit(&user));
                }
                let elapsed = started.elapsed();
                assert_eq!(limiter.get_user_stats(&user).1, 1);
                limiter.decrement_subscription(&user);
                assert_eq!(limiter.get_user_stats(&user).1, 0);
                limiter.cleanup_connection(&id);
                if controls {
                    assert!((1..ITERATIONS).contains(&allowed));
                }
                elapsed
            }));
        }
        workers.into_iter().map(|worker| worker.join().unwrap()).max().unwrap()
    })
}

#[test]
fn concurrent_subscription_and_control_traffic() {
    let mut normal = Vec::new();
    let mut mixed = Vec::new();
    for n in 0..5 {
        for controls in [n % 2 == 0, n % 2 != 0] {
            let time = concurrent_run(controls);
            if controls {
                mixed.push(time)
            } else {
                normal.push(time)
            }
        }
    }
    normal.sort();
    mixed.sort();
    eprintln!("{} subscription and message checks on {WORKERS} threads, median without Ping/Pong {:?}, with one control per message {:?}", WORKERS * ITERATIONS, normal[2], mixed[2]);
}
