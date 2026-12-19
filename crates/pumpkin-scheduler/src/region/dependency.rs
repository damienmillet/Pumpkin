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
            for context in source.held_contexts() {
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
        let mut pending = vec![target.clone()];
        let mut visited = Vec::new();
        while let Some(owner) = pending.pop() {
            if let Some(source) = held.get(&owner.as_ptr()) {
                return Err(SchedulerError::RegionDependencyCycle {
                    from: source.inner.route.id,
                    to: id,
                });
            }
            if visited.iter().any(|seen| Weak::ptr_eq(seen, &owner)) {
                continue;
            }
            for edge in waits
                .iter()
                .filter(|edge| Weak::ptr_eq(&edge.source, &owner))
            {
                pending.push(edge.target.clone());
            }
            visited.push(owner);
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

impl Drop for RegionDependency {
    fn drop(&mut self) {
        let identity = Arc::downgrade(&self.0);
        REGION_WAITS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .retain(|edge| !Weak::ptr_eq(&edge.identity, &identity));
    }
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

#[cfg(test)]
mod tests {
    use std::{sync::Arc, task::Poll};

    use super::{REGION_WAITS, RegionOwner, SchedulerError};
    use crate::{RegionDomainId, RegionRoute};

    fn owner(id: u64) -> RegionOwner<()> {
        RegionOwner::new(
            RegionRoute {
                id: RegionDomainId::new(id),
                generation: 1,
            },
            (),
        )
    }

    fn waits_for(target: &RegionOwner<()>) -> usize {
        REGION_WAITS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .filter(|edge| edge.target.as_ptr() == Arc::as_ptr(&target.identity))
            .count()
    }

    #[tokio::test]
    async fn a_blocked_group_tracks_every_held_owner_until_it_resumes() -> Result<(), SchedulerError>
    {
        // Skip sorting so the group locks both free regions before it has to wait.
        let owners = [owner(1), owner(2), owner(3)];
        let target = &owners[2];
        let busy = target.begin(target.route()).await?;
        let mut group = std::pin::pin!(RegionOwner::acquire_group(&owners));
        assert!(futures::poll!(&mut group).is_pending());
        assert_eq!(waits_for(target), 2);

        for held in &owners[..2] {
            let reverse = busy
                .context()
                .scope(held.run(held.route(), |_| async { Ok(()) }));
            assert!(matches!(
                futures::poll!(std::pin::pin!(reverse)),
                Poll::Ready(Err(SchedulerError::RegionDependencyCycle { .. }))
            ));
        }
        drop(busy);
        let operations = group.await?;
        assert_eq!(operations.len(), owners.len());
        assert_eq!(waits_for(target), 0);
        Ok(())
    }

    #[tokio::test]
    async fn a_transfer_detects_a_callback_waiting_for_its_first_region()
    -> Result<(), SchedulerError> {
        let mut owners = [owner(1), owner(2)];
        owners.sort_unstable_by_key(|owner| Arc::as_ptr(&owner.identity));
        let [first, second] = owners;
        let busy = second.begin(second.route()).await?;
        let mut pair = std::pin::pin!(second.begin_pair(&first));
        assert!(futures::poll!(&mut pair).is_pending());
        let reverse = busy
            .context()
            .scope(first.run(first.route(), |_| async { Ok(()) }));
        assert!(matches!(
            futures::poll!(std::pin::pin!(reverse)),
            Poll::Ready(Err(SchedulerError::RegionDependencyCycle { .. }))
        ));
        drop(busy);
        let (a, b) = pair.await?;
        assert_eq!(a.context().route(), second.route());
        assert_eq!(b.context().route(), first.route());
        assert_eq!(waits_for(&second), 0);
        Ok(())
    }

    #[tokio::test]
    async fn cancelling_a_nested_group_removes_the_wait_for_its_parent()
    -> Result<(), SchedulerError> {
        let parent = owner(1);
        let session = parent.begin(parent.route()).await?;
        let owners = [owner(2), owner(3)];
        let target = &owners[1];
        let _busy = target.begin(target.route()).await?;
        let mut group = Box::pin(session.context().scope(RegionOwner::acquire_group(&owners)));
        assert!(futures::poll!(&mut group).is_pending());
        // The parent is also reachable through the first acquired region.
        assert_eq!(waits_for(target), 2);
        drop(group);
        assert_eq!(waits_for(target), 0);
        assert_eq!(waits_for(&owners[0]), 0);
        Ok(())
    }
}
