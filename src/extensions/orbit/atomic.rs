//! `claviron:orbit/atomic` — an Orbital as a JavaScript value.
//!
//! The JavaScript handle holds the id and, once used, the number of the
//! Orbital this isolate opened for it ([`OrbitalHandles`]). The id is parsed
//! and checked against the fleet's table once per handle, not per read or
//! write. A value crosses the boundary as its 64 bits in a BigInt, whatever
//! its type, so an integer keeps its high bits and a float keeps its exact
//! bit pattern; the script turns the word into the value its kind spells.

use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use claviron::orbit::atomic::{Kind, Orbital, OrbitalId, Orbitals};
use deno_core::{OpState, op2};
use deno_error::JsErrorBox;

use super::{OrbitContext, js_error};

/// The Orbitals this isolate's script holds open, by the number its
/// `Orbital` keeps. One is opened where its handle is first used and dropped
/// when the script lets the handle go; the shared value itself stays.
#[derive(Default)]
pub(crate) struct OrbitalHandles {
    last: AtomicU32,
    open: Mutex<HashMap<u32, Value>>,
}

impl OrbitalHandles {
    fn bind(
        &self,
        value: Value,
    ) -> u32 {
        let mut open =
            self.open.lock().unwrap_or_else(|error| error.into_inner());
        // Zero is the script's "not opened yet"; a number still open is not
        // handed out again.
        let handle = loop {
            let next =
                self.last.fetch_add(1, Ordering::Relaxed).wrapping_add(1);
            if next != 0 && !open.contains_key(&next) {
                break next;
            }
        };
        open.insert(handle, value);
        handle
    }

    fn with<T>(
        &self,
        handle: u32,
        operation: impl FnOnce(&Value) -> Result<T, JsErrorBox>,
    ) -> Result<T, JsErrorBox> {
        let open = self.open.lock().unwrap_or_else(|error| error.into_inner());
        let value = open
            .get(&handle)
            .ok_or_else(|| failure("this handle is not open"))?;
        operation(value)
    }

    fn unbind(
        &self,
        handle: u32,
    ) {
        self.open
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(&handle);
    }
}

/// The Orbitals a script is parked on, so a stopping isolate can tell them
/// so.
///
/// A wait parks a blocking-pool thread in the kernel until another process
/// writes. That is right until this process is the one going away: the
/// write is never coming, the thread never returns, and the runtime cannot
/// finish its own drop while its blocking pool still holds a thread.
///
/// Waking is the answer, not a deadline. [`Self::interrupt`] sets the word
/// every waiter watches and then notifies each Orbital — the same
/// set-then-wake the write path uses. The script's own error path then
/// runs, and that is what stopping waits for: no new work is accepted, but
/// work already running still finishes.
#[derive(Default)]
pub(crate) struct OrbitalWaits {
    interrupted: AtomicBool,
    parked: Mutex<HashMap<u64, Value>>,
    next: AtomicU64,
}

impl OrbitalWaits {
    /// Announce a wait before it parks, so stopping can find its Orbital.
    fn register(
        &self,
        value: Value,
    ) -> u64 {
        let handle = self.next.fetch_add(1, Ordering::Relaxed);
        self.parked
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .insert(handle, value);
        handle
    }

    fn finish(
        &self,
        handle: u64,
    ) {
        self.parked
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(&handle);
    }

    /// End every parked wait: set the word first, then wake, so a waiter
    /// already parked is released and one not yet parked reads the word.
    pub(crate) fn interrupt(&self) {
        self.interrupted.store(true, Ordering::SeqCst);
        for value in self
            .parked
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .values()
        {
            value.notify();
        }
    }
}

fn failure(error: impl std::fmt::Display) -> JsErrorBox {
    JsErrorBox::generic(format!("Orbital: {error}"))
}

fn orbitals(state: &OpState) -> Result<Arc<Orbitals>, JsErrorBox> {
    state.borrow::<OrbitContext>().orbitals().map_err(js_error)
}

fn handles(state: &OpState) -> Arc<OrbitalHandles> {
    state.borrow::<OrbitContext>().orbital_handles()
}

/// One Orbital of whichever type its id names. Every operation takes and
/// returns the value's 64 bits.
#[derive(Clone)]
pub(super) enum Value {
    I64(Orbital<i64>),
    U64(Orbital<u64>),
    F64(Orbital<f64>),
    Bool(Orbital<bool>),
}

impl Value {
    pub(super) fn allocate(
        orbitals: &Orbitals,
        kind: &str,
        word: u64,
    ) -> Result<Self, JsErrorBox> {
        match kind {
            "i64" => orbitals.allocate(word as i64).map(Self::I64),
            "u64" => orbitals.allocate(word).map(Self::U64),
            "f64" => orbitals.allocate(f64::from_bits(word)).map(Self::F64),
            "bool" => orbitals.allocate(word != 0).map(Self::Bool),
            other => return Err(failure(format!("unknown kind {other}"))),
        }
        .map_err(failure)
    }

    /// The id says which type the value is, so this is one open.
    fn open(
        orbitals: &Orbitals,
        id: &str,
    ) -> Result<Self, JsErrorBox> {
        let id: OrbitalId = id.parse().map_err(failure)?;
        match id.kind() {
            Kind::I64 => orbitals.open(id).map(Self::I64),
            Kind::U64 => orbitals.open(id).map(Self::U64),
            Kind::F64 => orbitals.open(id).map(Self::F64),
            Kind::Bool => orbitals.open(id).map(Self::Bool),
        }
        .map_err(failure)
    }

    fn id(&self) -> OrbitalId {
        match self {
            Self::I64(orbital) => orbital.id(),
            Self::U64(orbital) => orbital.id(),
            Self::F64(orbital) => orbital.id(),
            Self::Bool(orbital) => orbital.id(),
        }
    }

    pub(super) fn load(&self) -> u64 {
        match self {
            Self::I64(orbital) => orbital.load() as u64,
            Self::U64(orbital) => orbital.load(),
            Self::F64(orbital) => orbital.load().to_bits(),
            Self::Bool(orbital) => u64::from(orbital.load()),
        }
    }

    pub(super) fn store(
        &self,
        word: u64,
    ) {
        match self {
            Self::I64(orbital) => orbital.store(word as i64),
            Self::U64(orbital) => orbital.store(word),
            Self::F64(orbital) => orbital.store(f64::from_bits(word)),
            Self::Bool(orbital) => orbital.store(word != 0),
        }
    }

    /// Atomic add; the value after comes back. The table returns the value
    /// before, so the sum is redone here exactly as the table did it:
    /// integers wrap.
    fn add(
        &self,
        by: u64,
    ) -> Result<u64, JsErrorBox> {
        Ok(match self {
            Self::I64(orbital) => {
                let by = by as i64;
                orbital.fetch_add(by).wrapping_add(by) as u64
            }
            Self::U64(orbital) => orbital.fetch_add(by).wrapping_add(by),
            Self::F64(orbital) => {
                let by = f64::from_bits(by);
                (orbital.fetch_add(by) + by).to_bits()
            }
            Self::Bool(_) => {
                return Err(failure("a bool has no arithmetic"));
            }
        })
    }

    /// Store `new` only if the value is still `current`. The value that was
    /// there comes back either way; it is `current` exactly when the store
    /// happened.
    fn compare_exchange(
        &self,
        current: u64,
        new: u64,
    ) -> u64 {
        match self {
            Self::I64(orbital) => {
                match orbital.compare_exchange(current as i64, new as i64) {
                    Ok(was) | Err(was) => was as u64,
                }
            }
            Self::U64(orbital) => {
                match orbital.compare_exchange(current, new) {
                    Ok(was) | Err(was) => was,
                }
            }
            Self::F64(orbital) => {
                match orbital.compare_exchange(
                    f64::from_bits(current),
                    f64::from_bits(new),
                ) {
                    Ok(was) | Err(was) => was.to_bits(),
                }
            }
            Self::Bool(orbital) => {
                match orbital.compare_exchange(current != 0, new != 0) {
                    Ok(was) | Err(was) => u64::from(was),
                }
            }
        }
    }

    /// Parks until the value is no longer `current`, or `interrupt` is set
    /// and the Orbital is notified. Blocks; called off the isolate thread.
    /// `Ok(None)` is the interrupt, never a clock.
    fn wait_until(
        &self,
        current: u64,
        interrupt: &AtomicBool,
    ) -> Result<Option<u64>, JsErrorBox> {
        match self {
            Self::I64(orbital) => orbital
                .wait_until(current as i64, interrupt)
                .map(|value| value.map(|value| value as u64)),
            Self::U64(orbital) => orbital.wait_until(current, interrupt),
            Self::F64(orbital) => orbital
                .wait_until(f64::from_bits(current), interrupt)
                .map(|value| value.map(f64::to_bits)),
            Self::Bool(orbital) => orbital
                .wait_until(current != 0, interrupt)
                .map(|value| value.map(u64::from)),
        }
        .map_err(failure)
    }

    /// Wake whoever is parked on this value without writing to it. On its
    /// own this changes nothing — the waiter finds the value where it was
    /// and parks again — so it is only meaningful after the word the waiter
    /// also watches has been set.
    fn notify(&self) {
        match self {
            Self::I64(orbital) => orbital.notify(),
            Self::U64(orbital) => orbital.notify(),
            Self::F64(orbital) => orbital.notify(),
            Self::Bool(orbital) => orbital.notify(),
        }
    }
}

/// Park on `value` off the isolate thread until it leaves `current`.
///
/// The wait is registered before it parks, so stopping knows which
/// Orbitals to notify. Nothing here measures time: the thread parks until
/// the kernel releases it, and stopping releases it by setting the word the
/// waiter also watches and then notifying the Orbital. `Ok(None)` is that
/// interrupt.
pub(super) async fn wait(
    waits: Arc<OrbitalWaits>,
    value: Value,
    current: u64,
) -> Result<Option<u64>, JsErrorBox> {
    let parked = waits.register(value.clone());
    let waiting = Arc::clone(&waits);
    let outcome = tokio::task::spawn_blocking(move || {
        value.wait_until(current, &waiting.interrupted)
    })
    .await;
    waits.finish(parked);
    outcome.map_err(|error| failure(format!("wait interrupted: {error}")))?
}

/// Declare a value and return its id. The slot is taken for the life of the
/// fleet's table.
#[op2]
#[string]
pub(super) fn op_claviron_orbit_atomic_allocate(
    state: &OpState,
    #[string] kind: &str,
    #[bigint] word: u64,
) -> Result<String, JsErrorBox> {
    let orbitals = orbitals(state)?;
    Value::allocate(&orbitals, kind, word).map(|value| value.id().to_string())
}

/// Open the Orbital `id` names for this isolate and return the number its
/// handle keeps.
#[op2(fast)]
pub(super) fn op_claviron_orbit_atomic_open(
    state: &OpState,
    #[string] id: &str,
) -> Result<u32, JsErrorBox> {
    let orbitals = orbitals(state)?;
    let value = Value::open(&orbitals, id)?;
    Ok(handles(state).bind(value))
}

/// Drop a handle the script let go. The value stays in the table; dropping
/// one already dropped is nothing.
#[op2(fast)]
pub(super) fn op_claviron_orbit_atomic_close(
    state: &OpState,
    handle: u32,
) {
    handles(state).unbind(handle);
}

#[op2(fast)]
#[bigint]
pub(super) fn op_claviron_orbit_atomic_load(
    state: &OpState,
    handle: u32,
) -> Result<u64, JsErrorBox> {
    handles(state).with(handle, |value| Ok(value.load()))
}

#[op2(fast)]
pub(super) fn op_claviron_orbit_atomic_store(
    state: &OpState,
    handle: u32,
    #[bigint] word: u64,
) -> Result<(), JsErrorBox> {
    handles(state).with(handle, |value| {
        value.store(word);
        Ok(())
    })
}

#[op2(fast)]
#[bigint]
pub(super) fn op_claviron_orbit_atomic_add(
    state: &OpState,
    handle: u32,
    #[bigint] by: u64,
) -> Result<u64, JsErrorBox> {
    handles(state).with(handle, |value| value.add(by))
}

#[op2(fast)]
#[bigint]
pub(super) fn op_claviron_orbit_atomic_compare_exchange(
    state: &OpState,
    handle: u32,
    #[bigint] current: u64,
    #[bigint] new: u64,
) -> Result<u64, JsErrorBox> {
    handles(state)
        .with(handle, |value| Ok(value.compare_exchange(current, new)))
}

/// Resolves with the value once it is no longer `current`, so the isolate
/// keeps running while one script awaits a write from another process. This
/// isolate going away ends the wait with an error: a script cannot be left
/// parked on a write that will never come because the process is stopping.
#[op2]
#[bigint]
pub(super) async fn op_claviron_orbit_atomic_wait(
    state: Rc<RefCell<OpState>>,
    handle: u32,
    #[bigint] current: u64,
) -> Result<u64, JsErrorBox> {
    let (value, waits) = {
        let state = state.borrow();
        let context = state.borrow::<OrbitContext>();
        (
            context
                .orbital_handles()
                .with(handle, |value| Ok(value.clone()))?,
            context.orbital_waits(),
        )
    };
    wait(waits, value, current).await?.ok_or_else(|| {
        failure("wait ended: this JavaScript runtime is stopping")
    })
}
