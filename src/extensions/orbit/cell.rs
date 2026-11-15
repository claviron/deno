//! `claviron:orbit/cell` — a typed fleet cell as a JavaScript value.
//!
//! The JavaScript handle holds the id and, once used, the number of the cell
//! this isolate opened for it ([`CellHandles`]). Opening is a tag-and-generation
//! check under the table's fleet-wide lock, so it happens once per handle, not
//! per read or write; a released cell still fails as stale in every isolate
//! that holds it. Values cross the boundary as strings: an int cell is a BigInt
//! in JavaScript, and a string carries it without losing the high bits.

use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

use claviron::orbit::cell::{CellId, Claim, Orbital, TextId};
use claviron::orbit::{Cells, Text};
use deno_core::{OpState, op2};
use deno_error::JsErrorBox;
use serde::{Deserialize, Serialize};

use super::{OrbitContext, js_error};

#[derive(Debug, Deserialize)]
pub(super) struct AllocateRequest {
    kind: String,
    value: String,
}

#[derive(Debug, Deserialize)]
pub(super) struct IdRequest {
    id: String,
}

/// What one bounded claim did. `took` false is the whole answer: nothing was
/// added because nothing was left.
#[derive(Debug, Serialize)]
pub(super) struct ClaimReply {
    took: bool,
    taken: String,
    after: String,
}

/// The cells this isolate's script holds open, by the number its `Orbital`
/// keeps. A cell is opened where its handle is first used and closed when
/// the script releases it or lets the handle go; every read and write in
/// between uses the open cell as it is. Opening takes the cell table's
/// fleet-wide lock, so opening per operation would put every write in the
/// fleet through that lock in turn.
#[derive(Default)]
pub(crate) struct CellHandles {
    last: AtomicU32,
    open: Mutex<HashMap<u32, Cell>>,
}

impl CellHandles {
    fn bind(
        &self,
        cell: Cell,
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
        open.insert(handle, cell);
        handle
    }

    fn with<T>(
        &self,
        handle: u32,
        operation: impl FnOnce(&Cell) -> Result<T, JsErrorBox>,
    ) -> Result<T, JsErrorBox> {
        let open = self.open.lock().unwrap_or_else(|error| error.into_inner());
        let cell = open
            .get(&handle)
            .ok_or_else(|| failure("this cell handle was closed"))?;
        operation(cell)
    }

    fn unbind(
        &self,
        handle: u32,
    ) -> Option<Cell> {
        self.open
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(&handle)
    }
}

fn failure(error: impl std::fmt::Display) -> JsErrorBox {
    JsErrorBox::generic(format!("Orbital: {error}"))
}

fn parse<T: std::str::FromStr>(
    value: &str,
    message: &str,
) -> Result<T, JsErrorBox> {
    value.parse().map_err(|_| failure(message))
}

fn cells(state: &OpState) -> Result<Arc<Cells>, JsErrorBox> {
    state.borrow::<OrbitContext>().cells().map_err(js_error)
}

enum Cell {
    Int(Orbital<i64>),
    Float(Orbital<f64>),
    Bool(Orbital<bool>),
    Text(Text),
}

impl Cell {
    fn allocate(
        cells: &Cells,
        kind: &str,
        value: &str,
    ) -> Result<Self, JsErrorBox> {
        Ok(match kind {
            "int" => Self::Int(
                cells
                    .allocate(parse::<i64>(
                        value,
                        "an int cell takes an integer",
                    )?)
                    .map_err(failure)?,
            ),
            "float" => Self::Float(
                cells
                    .allocate(parse::<f64>(
                        value,
                        "a float cell takes a number",
                    )?)
                    .map_err(failure)?,
            ),
            "bool" => Self::Bool(
                cells
                    .allocate(parse::<bool>(
                        value,
                        "a bool cell takes a boolean",
                    )?)
                    .map_err(failure)?,
            ),
            "string" => {
                Self::Text(cells.allocate_text(value).map_err(failure)?)
            }
            other => return Err(failure(format!("unknown cell kind {other}"))),
        })
    }

    fn open(
        cells: &Cells,
        id: &str,
    ) -> Result<Self, JsErrorBox> {
        if let Some(rest) = id.strip_prefix("cell:") {
            // The scalar id does not say which type; the cell does.
            let cell_id: CellId =
                format!("cell:{rest}").parse().map_err(failure)?;
            return cells
                .open::<i64>(cell_id)
                .map(Self::Int)
                .or_else(|_| cells.open::<f64>(cell_id).map(Self::Float))
                .or_else(|_| cells.open::<bool>(cell_id).map(Self::Bool))
                .map_err(failure);
        }
        let text_id: TextId = id.parse().map_err(failure)?;
        cells.open_text(text_id).map(Self::Text).map_err(failure)
    }

    fn kind(&self) -> &'static str {
        match self {
            Self::Int(_) => "int",
            Self::Float(_) => "float",
            Self::Bool(_) => "bool",
            Self::Text(_) => "string",
        }
    }

    fn id(&self) -> String {
        match self {
            Self::Int(cell) => cell.id().to_string(),
            Self::Float(cell) => cell.id().to_string(),
            Self::Bool(cell) => cell.id().to_string(),
            Self::Text(cell) => cell.id().to_string(),
        }
    }

    fn load(&self) -> Result<String, JsErrorBox> {
        Ok(match self {
            Self::Int(cell) => cell.load().map_err(failure)?.to_string(),
            Self::Float(cell) => cell.load().map_err(failure)?.to_string(),
            Self::Bool(cell) => cell.load().map_err(failure)?.to_string(),
            Self::Text(cell) => cell.load().map_err(failure)?,
        })
    }

    fn store(
        &self,
        value: &str,
    ) -> Result<(), JsErrorBox> {
        match self {
            Self::Int(cell) => {
                cell.store(parse(value, "an int cell takes an integer")?)
            }
            Self::Float(cell) => {
                cell.store(parse(value, "a float cell takes a number")?)
            }
            Self::Bool(cell) => {
                cell.store(parse(value, "a bool cell takes a boolean")?)
            }
            Self::Text(cell) => cell.store(value),
        }
        .map_err(failure)
    }

    /// Atomic on the cell; the value after comes back.
    fn add(
        &self,
        by: &str,
    ) -> Result<String, JsErrorBox> {
        match self {
            Self::Int(cell) => cell
                .fetch_add(parse(by, "an int cell takes an integer")?)
                .map(|value| value.to_string()),
            Self::Float(cell) => cell
                .fetch_add(parse(by, "a float cell takes a number")?)
                .map(|value| value.to_string()),
            Self::Bool(_) => {
                return Err(failure("a bool cell has no arithmetic"));
            }
            Self::Text(_) => {
                return Err(failure(
                    "a string cell has no arithmetic; use append()",
                ));
            }
        }
        .map_err(failure)
    }

    /// Take up to `by` while the value stays at or under `limit`, in one
    /// swap. The point is that N callers racing this never pass the limit,
    /// which `add` followed by a test cannot promise.
    fn add_until(
        &self,
        by: &str,
        limit: &str,
    ) -> Result<ClaimReply, JsErrorBox> {
        let Self::Int(cell) = self else {
            return Err(failure("only an int cell can be claimed from"));
        };
        let by = parse(by, "a claim takes an integer")?;
        let limit = parse(limit, "a limit takes an integer")?;
        match cell.add_until(by, limit).map_err(failure)? {
            Claim::Took { taken, after } => Ok(ClaimReply {
                took: true,
                taken: taken.to_string(),
                after: after.to_string(),
            }),
            Claim::Exhausted => Ok(ClaimReply {
                took: false,
                taken: "0".into(),
                after: limit.to_string(),
            }),
        }
    }

    fn append(
        &self,
        text: &str,
    ) -> Result<String, JsErrorBox> {
        let Self::Text(cell) = self else {
            return Err(failure("only a string cell can be appended to"));
        };
        cell.append(text).map_err(failure)?;
        cell.load().map_err(failure)
    }

    fn version(&self) -> Result<u64, JsErrorBox> {
        match self {
            Self::Int(cell) => cell.version().map(u64::from),
            Self::Float(cell) => cell.version().map(u64::from),
            Self::Bool(cell) => cell.version().map(u64::from),
            Self::Text(cell) => cell.version(),
        }
        .map_err(failure)
    }

    /// Parks until the cell is written or `interrupt` is set and the cell
    /// is woken. Blocks; called off the isolate thread. `Ok(None)` is the
    /// interrupt, never a clock.
    fn wait_changed_until(
        &self,
        since: u64,
        interrupt: &AtomicBool,
    ) -> Result<Option<u64>, JsErrorBox> {
        let scalar = || {
            u32::try_from(since).map_err(|_| {
                failure("a scalar revision must fit an unsigned 32-bit integer")
            })
        };
        match self {
            Self::Int(cell) => cell
                .wait_changed_until(scalar()?, interrupt)
                .map(|value| value.map(u64::from)),
            Self::Float(cell) => cell
                .wait_changed_until(scalar()?, interrupt)
                .map(|value| value.map(u64::from)),
            Self::Bool(cell) => cell
                .wait_changed_until(scalar()?, interrupt)
                .map(|value| value.map(u64::from)),
            Self::Text(cell) => cell.wait_changed_until(since, interrupt),
        }
        .map_err(failure)
    }

    /// Wake whoever is parked on this cell without writing to it.
    fn wake_waiters(&self) -> Result<(), JsErrorBox> {
        match self {
            Self::Int(cell) => cell.wake_waiters(),
            Self::Float(cell) => cell.wake_waiters(),
            Self::Bool(cell) => cell.wake_waiters(),
            Self::Text(cell) => cell.wake_waiters(),
        }
        .map_err(failure)
    }

    fn release(self) -> Result<(), JsErrorBox> {
        match self {
            Self::Int(cell) => cell.release(),
            Self::Float(cell) => cell.release(),
            Self::Bool(cell) => cell.release(),
            Self::Text(cell) => cell.release(),
        }
        .map_err(failure)
    }
}

#[op2]
#[string]
pub(super) fn op_claviron_orbit_cell_allocate(
    state: &OpState,
    #[serde] request: AllocateRequest,
) -> Result<String, JsErrorBox> {
    let cells = cells(state)?;
    Cell::allocate(&cells, &request.kind, &request.value).map(|cell| cell.id())
}

#[op2]
#[string]
pub(super) fn op_claviron_orbit_cell_open(
    state: &OpState,
    #[serde] request: IdRequest,
) -> Result<String, JsErrorBox> {
    let cells = cells(state)?;
    Cell::open(&cells, &request.id).map(|cell| cell.kind().to_owned())
}

fn handles(state: &OpState) -> Arc<CellHandles> {
    state.borrow::<OrbitContext>().cell_handles()
}

/// Open the cell `id` names for this isolate and return the number its
/// handle keeps; the open is the one structural lock this handle takes.
#[op2(fast)]
pub(super) fn op_claviron_orbit_cell_bind(
    state: &OpState,
    #[string] id: &str,
) -> Result<u32, JsErrorBox> {
    let cells = cells(state)?;
    let cell = Cell::open(&cells, id)?;
    Ok(handles(state).bind(cell))
}

/// Close a handle the script let go. Closing one already closed is nothing.
#[op2(fast)]
pub(super) fn op_claviron_orbit_cell_unbind(
    state: &OpState,
    handle: u32,
) {
    drop(handles(state).unbind(handle));
}

#[op2]
#[string]
pub(super) fn op_claviron_orbit_cell_get(
    state: &OpState,
    handle: u32,
) -> Result<String, JsErrorBox> {
    handles(state).with(handle, Cell::load)
}

#[op2(fast)]
pub(super) fn op_claviron_orbit_cell_set(
    state: &OpState,
    handle: u32,
    #[string] value: &str,
) -> Result<(), JsErrorBox> {
    handles(state).with(handle, |cell| cell.store(value))
}

#[op2]
#[string]
pub(super) fn op_claviron_orbit_cell_add(
    state: &OpState,
    handle: u32,
    #[string] by: &str,
) -> Result<String, JsErrorBox> {
    handles(state).with(handle, |cell| cell.add(by))
}

#[op2]
#[serde]
pub(super) fn op_claviron_orbit_cell_add_until(
    state: &OpState,
    handle: u32,
    #[string] by: &str,
    #[string] limit: &str,
) -> Result<ClaimReply, JsErrorBox> {
    handles(state).with(handle, |cell| cell.add_until(by, limit))
}

#[op2]
#[string]
pub(super) fn op_claviron_orbit_cell_append(
    state: &OpState,
    handle: u32,
    #[string] text: &str,
) -> Result<String, JsErrorBox> {
    handles(state).with(handle, |cell| cell.append(text))
}

#[derive(Debug, Deserialize)]
pub(super) struct WaitRequest {
    id: String,
    since: String,
}

#[op2]
#[string]
pub(super) fn op_claviron_orbit_cell_version(
    state: &OpState,
    handle: u32,
) -> Result<String, JsErrorBox> {
    handles(state)
        .with(handle, |cell| cell.version().map(|value| value.to_string()))
}

/// Wake whoever is parked on this cell without writing to it. On its own
/// this changes nothing — the waiter re-checks the count, finds it where it
/// was and parks again — so it is only meaningful after the word the waiter
/// also watches has been set.
pub(super) fn wake_waiters(
    cells: &Cells,
    id: &str,
) {
    if let Ok(cell) = Cell::open(cells, id) {
        let _ = cell.wake_waiters();
    }
}

/// Parks a blocking-pool thread on the cell's change count, so the isolate
/// keeps running while one script awaits a write from another process. A
/// released cell ends the wait with an error, and so does this isolate
/// going away: a script cannot be left parked on a write that will never
/// come because the process is shutting down.
///
/// The wait is registered before it parks, so shutdown knows which cells
/// to wake. Nothing here measures time — the thread parks until the
/// kernel releases it, and shutdown releases it by setting the word the
/// waiter also watches and then waking the cell.
#[op2]
#[string]
pub(super) async fn op_claviron_orbit_cell_wait_changed(
    state: Rc<RefCell<OpState>>,
    #[serde] request: WaitRequest,
) -> Result<String, JsErrorBox> {
    let since = parse::<u64>(
        &request.since,
        "a revision must fit an unsigned 64-bit integer",
    )?;
    let (cells, waits) = {
        let state = state.borrow();
        (cells(&state)?.clone(), state.borrow::<OrbitContext>().cell_waits())
    };

    let parked = waits.register(cells.clone(), request.id.clone());
    let id = request.id.clone();
    let waiting = Arc::clone(&waits);
    let outcome = tokio::task::spawn_blocking(move || {
        Cell::open(&cells, &id)?
            .wait_changed_until(since, waiting.interrupted())
    })
    .await;
    waits.finish(parked);

    match outcome
        .map_err(|error| failure(format!("wait interrupted: {error}")))??
    {
        Some(changes) => Ok(changes.to_string()),
        None => {
            Err(failure("cell wait ended: this JavaScript runtime is stopping"))
        }
    }
}

/// Retire the cell for every handle in every process, and close this one.
#[op2(fast)]
pub(super) fn op_claviron_orbit_cell_release(
    state: &OpState,
    handle: u32,
) -> Result<(), JsErrorBox> {
    handles(state)
        .unbind(handle)
        .ok_or_else(|| failure("this cell handle was closed"))?
        .release()
}
