use std::{
    ops::{Deref, DerefMut},
    sync::{
        Mutex, MutexGuard,
        atomic::{AtomicU64, Ordering},
    },
    time::Instant,
};

use super::hub::Operation;

const NAMES: [&str; 6] = [
    "publication",
    "subscription",
    "poll",
    "catalog",
    "disconnect",
    "connect",
];
const STAGES: [&str; 4] = ["projection", "current_view", "fanout", "shared_encode"];

#[derive(Default)]
pub(crate) struct Profile {
    counts: [AtomicU64; 6],
    times: Mutex<[Vec<u64>; 16]>,
}

impl Profile {
    pub(crate) fn lock<'a, T>(&'a self, mutex: &'a Mutex<T>, operation: Operation) -> Guard<'a, T> {
        let index = operation as usize;
        let sample = self.counts[index]
            .fetch_add(1, Ordering::Relaxed)
            .is_multiple_of(127);
        let begin = sample.then(Instant::now);
        let guard = mutex.lock().expect("gateway state poisoned");
        let timing = begin.map(|begin| {
            let acquired = Instant::now();
            (
                2 * index,
                acquired,
                acquired.duration_since(begin).as_nanos() as u64,
            )
        });
        Guard {
            state: Some(guard),
            profile: self,
            timing,
            points: [0; 4],
        }
    }

    pub(crate) fn take(&self) -> Vec<(String, Vec<u64>)> {
        let mut values = self.times.lock().unwrap();
        let mut report = Vec::with_capacity(16);
        for (index, name) in NAMES.into_iter().enumerate() {
            report.push((
                format!("{name}_acquire"),
                std::mem::take(&mut values[2 * index]),
            ));
            report.push((
                format!("{name}_hold"),
                std::mem::take(&mut values[2 * index + 1]),
            ));
        }
        for (index, name) in STAGES.into_iter().enumerate() {
            report.push((name.to_owned(), std::mem::take(&mut values[index + 12])));
        }
        report
    }
}

pub(crate) struct Guard<'a, T> {
    state: Option<MutexGuard<'a, T>>,
    profile: &'a Profile,
    timing: Option<(usize, Instant, u64)>,
    points: [u64; 4],
}

impl<T> Guard<'_, T> {
    pub(crate) fn sampled(&self) -> bool {
        self.timing.is_some()
    }
    pub(crate) fn points(&mut self, stages: [u64; 4]) {
        self.points = stages;
    }
}
impl<T> Deref for Guard<'_, T> {
    type Target = T;
    fn deref(&self) -> &T {
        self.state.as_deref().unwrap()
    }
}
impl<T> DerefMut for Guard<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        self.state.as_deref_mut().unwrap()
    }
}
impl<T> Drop for Guard<'_, T> {
    fn drop(&mut self) {
        let hold = self
            .timing
            .map(|(index, at, wait)| (index, at.elapsed().as_nanos() as u64, wait));
        drop(self.state.take());
        if let Some((index, hold, wait)) = hold {
            let mut stats = self.profile.times.lock().unwrap();
            if stats[index].len() < 16_384 {
                stats[index].push(wait);
                stats[index + 1].push(hold);
                if index == 0 {
                    for (offset, value) in self.points.into_iter().enumerate() {
                        if value != 0 {
                            stats[12 + offset].push(value);
                        }
                    }
                }
            }
        }
    }
}

#[cfg(feature = "gateway-profile")]
pub(crate) fn elapsed(start: Option<Instant>) -> u64 {
    start.map_or(0, |at| at.elapsed().as_nanos() as u64)
}
