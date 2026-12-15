//! Bounded synchronous worker pool executing cancellable read queries off connection threads.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};

pub(crate) type TaskFn = Box<dyn FnOnce() + Send + 'static>;
type PoolState = Arc<(Mutex<(VecDeque<TaskFn>, bool)>, Condvar)>;

#[derive(Clone)]
pub(crate) struct WorkerPool {
    state: PoolState,
    joins: Arc<Mutex<Vec<JoinHandle<()>>>>,
    active_count: Arc<AtomicUsize>,
    max_queued: usize,
}

impl WorkerPool {
    pub(crate) fn spawn(size: usize) -> Self {
        let n = size.max(2);
        let max_queued = n.saturating_mul(16).max(32);
        let state = Arc::new((
            Mutex::new((VecDeque::<TaskFn>::new(), false)),
            Condvar::new(),
        ));
        let active_count = Arc::new(AtomicUsize::new(0));
        let mut joins = Vec::with_capacity(n);
        for idx in 0..n {
            let st = Arc::clone(&state);
            let act = Arc::clone(&active_count);
            if let Ok(j) = thread::Builder::new()
                .name(format!("rsvu-worker-{idx}"))
                .spawn(move || {
                    loop {
                        let task = {
                            let (lock, cvar) = &*st;
                            let Ok(mut guard) = lock.lock() else {
                                return;
                            };
                            while guard.0.is_empty() && !guard.1 {
                                let Ok(next) = cvar.wait(guard) else {
                                    return;
                                };
                                guard = next;
                            }
                            if let Some(t) = guard.0.pop_front() {
                                t
                            } else {
                                if guard.1 {
                                    return;
                                }
                                continue;
                            }
                        };
                        act.fetch_add(1, Ordering::Relaxed);
                        task();
                        act.fetch_sub(1, Ordering::Relaxed);
                    }
                })
            {
                joins.push(j);
            }
        }
        Self {
            state,
            joins: Arc::new(Mutex::new(joins)),
            active_count,
            max_queued,
        }
    }

    pub(crate) fn submit(&self, task: TaskFn) -> bool {
        let (lock, cvar) = &*self.state;
        if let Ok(mut guard) = lock.lock()
            && !guard.1
            && guard.0.len() < self.max_queued
        {
            guard.0.push_back(task);
            cvar.notify_one();
            return true;
        }
        false
    }

    pub(crate) fn shutdown_and_join(&self) {
        let (lock, cvar) = &*self.state;
        if let Ok(mut guard) = lock.lock() {
            guard.1 = true;
            cvar.notify_all();
        }
        if let Ok(mut joins) = self.joins.lock() {
            for j in joins.drain(..) {
                let _ = j.join();
            }
        }
        let _ = self.active_count.load(Ordering::Relaxed);
    }
}
