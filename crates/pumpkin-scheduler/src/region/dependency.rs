//! Detects cycles between operations that need additional regions.
//!
//! An operation in region A can call a plugin that needs region B. If another
//! operation in B is already waiting for A, neither can finish. Before recording
//! the new dependency, follow the existing dependencies from B. Reaching A or
//! any other region held by the caller would close a cycle.
//!
//! A group can already hold several regions when it has to wait for the next
//! one. Each of those regions contributes to the dependency. Dropping the
//! request removes its entries, including when the caller cancels the wait.

use std::{
    collections::HashMap,
    future::{Future, poll_fn},
    sync::{Arc, Mutex, Weak},
    task::{Poll, Waker},
};

use super::{AsyncMutex, RegionContext, RegionOwner, RegionReservation};
use crate::{RegionDomainId, SchedulerError};

struct WaitEdge {
    identity: Weak<()>,
    source: Weak<()>,
    session: Weak<RegionReservation>,
    target: Weak<()>,
}

static REGION_WAITS: Mutex<Vec<WaitEdge>> = Mutex::new(Vec::new());

/// Keeps a request's dependencies in the graph for the lifetime of the request.
///
/// A callback returning to a region held by its caller can reuse the existing
/// reservation without adding a dependency.
pub(super) struct RegionDependency(Arc<()>);

impl RegionDependency {
    pub(super) fn new<S>(
        source: &RegionContext,
        target: &RegionOwner<S>,
    ) -> Result<Self, SchedulerError> {
        Self::for_contexts(std::iter::once(source), target)
    }

    pub(super) fn for_contexts<'a, S>(
        sources: impl Iterator<Item = &'a RegionContext>,
        target: &RegionOwner<S>,
    ) -> Result<Self, SchedulerError> {
        Self::register(sources, &Arc::downgrade(&target.identity), target.route.id)
    }

    fn register<'a>(
        sources: impl Iterator<Item = &'a RegionContext>,
        target: &Weak<()>,
        id: RegionDomainId,
    ) -> Result<Self, SchedulerError> {
        // A nested callback can inherit the same region from both its caller and the group.
        let mut held = HashMap::with_capacity(sources.size_hint().0);
        for source in sources {
            if source.inner.session.strong_count() == 0 {
                return Err(SchedulerError::InactiveRegionContext);
            }
            let chain = std::iter::successors(Some(source), |ctx| ctx.inner.parent.as_ref());
            for context in chain.take(usize::from(source.inner.held_parents) + 1) {
                for owner in std::iter::once(context).chain(context.inner.owners.iter()) {
                    if owner.inner.session.strong_count() != 0 {
                        held.entry(owner.inner.owner.as_ptr()).or_insert(owner);
                    }
                }
            }
        }
        let mut waits = REGION_WAITS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        waits.retain(|edge| edge.identity.strong_count() != 0 && edge.session.strong_count() != 0);
        if let Some(from) = cycle_source(waits.iter(), target, &held) {
            return Err(SchedulerError::RegionDependencyCycle { from, to: id });
        }
        let identity = Arc::new(());
        for source in held.into_values() {
            waits.push(WaitEdge {
                identity: Arc::downgrade(&identity),
                source: source.inner.owner.clone(),
                session: source.inner.session.clone(),
                target: target.clone(),
            });
        }
        Ok(Self(identity))
    }
}

fn cycle_source<'a>(
    waits: impl Iterator<Item = &'a WaitEdge>,
    target: &Weak<()>,
    held: &HashMap<*const (), &RegionContext>,
) -> Option<RegionDomainId> {
    let target = target.as_ptr();
    if let Some(source) = held.get(&target) {
        return Some(source.inner.route.id);
    }
    // Weak references in the locked wait list keep these addresses unique
    // for the duration of the search, even if a reservation ends meanwhile.
    let mut outgoing = HashMap::<_, Vec<_>>::with_capacity(waits.size_hint().0);
    for edge in waits {
        outgoing
            .entry(edge.source.as_ptr())
            .or_default()
            .push(edge.target.as_ptr());
    }
    let mut pending = outgoing.remove(&target)?;
    while let Some(owner) = pending.pop() {
        if let Some(source) = held.get(&owner) {
            return Some(source.inner.route.id);
        }
        // Consume each list once even when several paths reach this owner.
        if let Some(next) = outgoing.remove(&owner) {
            pending.extend(next);
        }
    }
    None
}

impl Drop for RegionDependency {
    fn drop(&mut self) {
        let identity = Arc::downgrade(&self.0);
        REGION_WAITS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .retain(|edge| !Weak::ptr_eq(&edge.identity, &identity));
    }
}

#[cfg(test)]
#[tokio::test]
async fn cycle_detection_scans_the_wait_list_once_for_a_chain() -> Result<(), SchedulerError> {
    use std::cell::Cell;

    let owners: Vec<_> = (0..33)
        .map(|id| {
            RegionOwner::new(
                crate::RegionRoute {
                    id: RegionDomainId::new(id),
                    generation: 1,
                },
                (),
            )
        })
        .collect();
    let sessions =
        futures::future::try_join_all(owners.iter().map(|owner| owner.begin(owner.route())))
            .await?;
    let _dependencies = sessions
        .iter()
        .zip(&owners[1..])
        .map(|(session, next)| RegionDependency::new(&session.context(), next))
        .collect::<Result<Vec<_>, _>>()?;

    let last = sessions[owners.len() - 1].context();
    let held = HashMap::from([(last.inner.owner.as_ptr(), &last)]);
    let waits = REGION_WAITS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let scans = Cell::new(0);
    let edges = waits.iter().inspect(|_| scans.set(scans.get() + 1));
    let from = cycle_source(edges, &Arc::downgrade(&owners[0].identity), &held);
    let edge_count = waits.len();
    drop(waits);
    assert_eq!(from, Some(last.route().id));
    assert_eq!(scans.get(), edge_count);
    Ok(())
}

struct TaskWait {
    target: Weak<()>,
    id: RegionDomainId,
    callback: Option<Weak<AsyncMutex<()>>>,
    state: Mutex<WaitState>,
}

#[derive(Default)]
struct WaitState {
    waiter: Option<(RegionContext, RegionDependency)>,
    admission: Option<Waker>,
    closed: bool,
}

impl TaskWait {
    fn lock(&self) -> std::sync::MutexGuard<'_, WaitState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// The task removes the edge on completion, even if the handle is never polled again.
pub(super) struct PendingRegionTask(Arc<TaskWait>);

impl PendingRegionTask {
    pub(super) fn new<S>(
        owner: &RegionOwner<S>,
        callback: Option<&RegionContext>,
    ) -> (Self, RegionWait) {
        let task = Arc::new(TaskWait {
            target: Arc::downgrade(&owner.identity),
            id: owner.route.id,
            callback: callback.map(|context| Arc::downgrade(&context.inner.execution)),
            state: Mutex::new(WaitState::default()),
        });
        (Self(task.clone()), RegionWait(task))
    }

    pub(super) fn check_start(&self) -> Result<(), SchedulerError> {
        if self.0.lock().closed {
            return Err(SchedulerError::Stopped);
        }
        Ok(())
    }

    // A failed wait must also wake a task parked on a busy owner so that it
    // can release its queue slot and byte permit without running the mutation.
    pub(super) async fn admit<T>(
        &self,
        admission: impl Future<Output = Result<T, SchedulerError>>,
    ) -> Result<T, SchedulerError> {
        let mut admission = std::pin::pin!(admission);
        poll_fn(|cx| {
            let mut state = self.0.lock();
            if state.closed {
                return Poll::Ready(Err(SchedulerError::Stopped));
            }
            state.admission = Some(cx.waker().clone());
            drop(state);
            let result = std::task::ready!(admission.as_mut().poll(cx));
            let mut state = self.0.lock();
            state.admission = None;
            if state.closed {
                return Poll::Ready(Err(SchedulerError::Stopped));
            }
            Poll::Ready(result)
        })
        .await
    }
}

impl Drop for PendingRegionTask {
    fn drop(&mut self) {
        let mut state = self.0.lock();
        state.closed = true;
        state.admission = None;
        state.waiter = None;
    }
}

/// Only a pending handle creates a wait. It may be awaited by a different
/// operation than the one that submitted the job.
#[derive(Clone)]
pub struct RegionWait(Arc<TaskWait>);

impl RegionWait {
    pub fn register(&self) -> Result<(), SchedulerError> {
        let mut state = self.0.lock();
        if state.closed {
            return Ok(());
        }
        let Some(source) = RegionContext::current() else {
            state.waiter = None;
            return Ok(());
        };
        if state
            .waiter
            .as_ref()
            .is_some_and(|(previous, _)| Arc::ptr_eq(&previous.inner, &source.inner))
        {
            return Ok(());
        }
        state.waiter = None;
        // Reentrant callbacks share the caller's execution permit and can run
        // as soon as this poll yields, without taking another reservation.
        if self
            .0
            .callback
            .as_ref()
            .is_some_and(|execution| execution.as_ptr() == Arc::as_ptr(&source.inner.execution))
        {
            return Ok(());
        }
        match RegionDependency::register(std::iter::once(&source), &self.0.target, self.0.id) {
            Ok(edge) => {
                state.waiter = Some((source, edge));
                Ok(())
            }
            Err(error) => {
                state.closed = true;
                let admission = state.admission.take();
                drop(state);
                if let Some(waker) = admission {
                    waker.wake();
                }
                Err(error)
            }
        }
    }
}

impl Drop for RegionWait {
    fn drop(&mut self) {
        self.0.lock().waiter = None;
    }
}
