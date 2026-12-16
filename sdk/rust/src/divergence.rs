//! Divergence (ADR 0084, sdk/go/divergence.go): a drive's replay that is
//! about to make a call with an effect it did not make before, while a call
//! with an effect it made then, in the same branch of parallel (or under
//! it), was not reached first, is stopped before the call is made.

use crate::context::Context;
use crate::error::{DivergedError, Error};
use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, MutexGuard};

#[derive(Default)]
struct State {
    reached: HashSet<String>,
    /// Run id -> lane, once read.
    recorded: Option<HashMap<String, String>>,
    err: Option<Error>,
}

/// Checks one drive of a workflow. Its record, the calls with an effect the
/// workflow made before, is read once, when the drive first makes a call
/// with an effect.
#[derive(Default)]
pub(crate) struct Divergence(Mutex<State>);

impl Divergence {
    pub(crate) fn new() -> Divergence {
        Divergence::default()
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Notes that the drive made call id (found or new).
    pub(crate) fn reach(&self, id: &str) {
        self.lock().reached.insert(id.to_string());
    }

    /// The drive's divergence, once found: every later call, and the drive's
    /// end, report it, even if the workflow caught it.
    pub(crate) fn diverged(&self) -> Result<(), Error> {
        match &self.lock().err {
            Some(e) => Err(e.clone()),
            None => Ok(()),
        }
    }

    /// Makes err the drive's, unless it has one already (which it returns):
    /// a request reached that is not the drive's (ADR 0099) stops it as a
    /// divergence does.
    pub(crate) fn fix(&self, err: Error) -> Error {
        self.lock().err.get_or_insert(err).clone()
    }

    /// Called before c makes call id, which has an effect: Diverged if the
    /// call is new and something recorded in its lane was not reached first.
    pub(crate) async fn check(&self, c: &Context, id: &str) -> Result<(), Error> {
        let loaded = {
            let s = self.lock();
            if let Some(e) = &s.err {
                return Err(e.clone());
            }
            s.recorded.is_some()
        };
        if !loaded {
            let k = c.inner();
            let kids = k.children_info(c.id()).await?;
            let recorded: HashMap<String, String> = kids
                .iter()
                .filter(|r| k.has_effect(r))
                .filter_map(|r| call_lane(c.id(), &r.run_id).map(|l| (r.run_id.clone(), l)))
                .collect();
            let mut s = self.lock();
            if s.recorded.is_none() {
                s.recorded = Some(recorded);
            }
        }
        let mut s = self.lock();
        if let Some(e) = &s.err {
            return Err(e.clone());
        }
        let lane = c.lane().to_string();
        let st = &mut *s;
        let recorded = st.recorded.as_mut().expect("read above");
        if recorded.contains_key(id) {
            return Ok(()); // recorded: reached now
        }
        let mut unreached: Vec<String> = recorded
            .iter()
            .filter(|(rid, l)| !st.reached.contains(*rid) && under_lane(l, &lane))
            .map(|(rid, _)| rid.clone())
            .collect();
        if unreached.is_empty() {
            recorded.insert(id.to_string(), lane); // made by this drive from here on
            return Ok(());
        }
        unreached.sort();
        let e = Error::Diverged(DivergedError {
            workflow: c.id().to_string(),
            new: id.to_string(),
            unreached,
        });
        st.err = Some(e.clone());
        Err(e)
    }
}

/// The lane of call id that workflow made, from the id's form
/// (<workflow>/<24 hex>.<n> or <workflow>/<24 hex>.<lane>.<n>); None for a
/// run not made by the workflow's calls (one attached from outside).
pub(crate) fn call_lane(workflow: &str, id: &str) -> Option<String> {
    let rest = id.strip_prefix(workflow)?.strip_prefix('/')?;
    let b = rest.as_bytes();
    if b.len() < 26 || b[24] != b'.' {
        return None;
    }
    if !b[..24]
        .iter()
        .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(c))
    {
        return None;
    }
    let tail = &rest[25..];
    Some(match tail.rfind('.') {
        None => String::new(),
        Some(i) => tail[..i].to_string(),
    })
}

/// Whether lane is `parent` or a branch under it.
pub(crate) fn under_lane(lane: &str, parent: &str) -> bool {
    parent.is_empty() || lane == parent || lane.starts_with(&format!("{parent}."))
}
