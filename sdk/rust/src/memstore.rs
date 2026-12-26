//! MemStore keeps runs in memory (sdk/go/memstore.go): for tests, and for
//! runs that need not outlive the process. One lock for everything: a
//! transaction's function only computes.

use crate::error::Error;
use crate::store::{
    check_parent, check_parent_generation, children_unsettled, creation_order_exhausted,
    done_status, run_row_before, BoxFuture, LeaseRow, RunFn, RunRow, Store, TimerRow,
    MAX_CREATION_ORDER,
};
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::Ordering;
use std::sync::{Mutex, MutexGuard};

#[derive(Default)]
struct Mem {
    runs: HashMap<String, RunRow>,
    events: HashMap<String, Vec<Vec<u8>>>,
    timers: HashMap<String, BTreeMap<u32, TimerRow>>,
    leases: HashMap<String, BTreeMap<u32, LeaseRow>>,
    order: i64,
}

/// An in-memory store.
#[derive(Default)]
pub struct MemStore {
    mu: Mutex<Mem>,
}

/// A run as MemStore holds it (tests): its row, how many events it has,
/// its leases and timers.
#[derive(Debug, Clone, PartialEq)]
pub struct MemRun {
    pub row: RunRow,
    pub events: usize,
    pub leases: BTreeMap<u32, LeaseRow>,
    pub timers: BTreeMap<u32, TimerRow>,
}

impl MemStore {
    pub fn new() -> MemStore {
        MemStore::default()
    }

    fn lock(&self) -> MutexGuard<'_, Mem> {
        self.mu.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// A run's recorded events (tests).
    pub fn events(&self, id: &str) -> Vec<Vec<u8>> {
        self.lock().events.get(id).cloned().unwrap_or_default()
    }

    /// Every run, as held now, by id (tests, and the models' replay).
    pub fn snapshot(&self) -> BTreeMap<String, MemRun> {
        let m = self.lock();
        m.runs
            .iter()
            .map(|(id, r)| {
                (
                    id.clone(),
                    MemRun {
                        row: r.clone(),
                        events: m.events.get(id).map_or(0, Vec::len),
                        leases: m.leases.get(id).cloned().unwrap_or_default(),
                        timers: m.timers.get(id).cloned().unwrap_or_default(),
                    },
                )
            })
            .collect()
    }

    /// Writes a lease as it is (tests: as an earlier version or a stopped
    /// process left it).
    #[doc(hidden)]
    pub fn put_lease(&self, l: LeaseRow) {
        self.lock()
            .leases
            .entry(l.run.clone())
            .or_default()
            .insert(l.act, l);
    }

    /// Makes runs `ids`, their timers and leases, as a version before
    /// generations left them (tests, ADR 0097).
    #[doc(hidden)]
    pub fn strip_generations(&self, ids: &[&str]) {
        let mut m = self.lock();
        for id in ids {
            if let Some(r) = m.runs.get_mut(*id) {
                r.generation.clear();
                r.parent_generation.clear();
            }
            if let Some(ts) = m.timers.get_mut(*id) {
                for t in ts.values_mut() {
                    t.generation.clear();
                }
            }
            if let Some(ls) = m.leases.get_mut(*id) {
                for l in ls.values_mut() {
                    l.generation.clear();
                }
            }
        }
    }

    /// Changes run `id`'s row in place (tests: as an older or a broken writer
    /// left it); whether there is one.
    #[doc(hidden)]
    pub fn edit_run(&self, id: &str, f: impl FnOnce(&mut RunRow)) -> bool {
        match self.lock().runs.get_mut(id) {
            Some(r) => {
                f(r);
                true
            }
            None => false,
        }
    }

    /// Writes a run's row as it is (tests: a row another process wrote).
    #[doc(hidden)]
    pub fn put_run(&self, row: RunRow) {
        self.lock().runs.insert(row.id.clone(), row);
    }

    /// Removes run `id`, its events, timers and leases, whatever its state
    /// (tests: a run of the id made again by another process).
    #[doc(hidden)]
    pub fn remove_run(&self, id: &str) {
        let mut m = self.lock();
        m.runs.remove(id);
        m.events.remove(id);
        m.timers.remove(id);
        m.leases.remove(id);
    }

    fn with_run_now(&self, id: &str, f: &mut RunFn<'_>) -> Result<(), Error> {
        let mut m = self.lock();
        let before = m.runs.get(id).cloned();
        let Some(ch) = f(before.as_ref())? else {
            return Ok(());
        };
        let (mut parent_gen, mut parent_read) = (String::new(), false);
        if !ch.guard_parent.is_empty() {
            check_parent(m.runs.get(&ch.guard_parent), &ch.guard_parent, id)?;
        }
        if let Some(row) = &ch.row {
            if !ch.guard_parent_generation.is_empty() {
                check_parent_generation(
                    m.runs.get(&row.parent),
                    &row.parent,
                    &ch.guard_parent_generation,
                )?;
            }
            if before.is_none()
                && !row.parent.is_empty()
                && (!ch.guard_parent.is_empty() || !ch.guard_parent_generation.is_empty())
            {
                if let Some(p) = m.runs.get(&row.parent) {
                    parent_gen = p.generation.clone();
                    parent_read = true;
                }
            }
        }
        if ch.guard_tree_settled {
            fn unfinished(m: &Mem, parent: &str) -> bool {
                m.runs.values().any(|row| {
                    row.parent == parent && (!done_status(&row.status) || unfinished(m, &row.id))
                })
            }
            if unfinished(&m, id) {
                return Err(children_unsettled());
            }
        }
        if let Some(row) = &ch.row {
            if before.is_none()
                && (!row.parent.is_empty() || !row.workflow.is_empty())
                && m.order >= MAX_CREATION_ORDER
            {
                return Err(creation_order_exhausted());
            }
        }
        m.events
            .entry(id.to_string())
            .or_default()
            .extend(ch.events.iter().cloned());
        if let Some(row) = &ch.row {
            let mut r = row.clone();
            r.seq = m.events.get(id).map_or(0, Vec::len) as i64;
            if let Some(b) = &before {
                r.creation_order = b.creation_order;
                r.created_at = b.created_at;
                r.input = b.input.clone();
                r.parent = b.parent.clone();
                r.workflow = b.workflow.clone();
                r.meta = b.meta.clone();
                r.parent_generation = b.parent_generation.clone();
                r.input_digest_version = b.input_digest_version;
                r.input_digest = b.input_digest.clone();
                if !b.generation.is_empty() {
                    r.generation = b.generation.clone();
                }
            } else if parent_read {
                r.parent_generation = parent_gen;
            }
            if before.is_none() && (!r.parent.is_empty() || !r.workflow.is_empty()) {
                m.order += 1;
                r.creation_order = m.order;
            }
            let gen = r.generation.clone();
            m.runs.insert(id.to_string(), r);
            if ch.adopt_generation && !gen.is_empty() {
                if let Some(ts) = m.timers.get_mut(id) {
                    for t in ts.values_mut().filter(|t| t.generation.is_empty()) {
                        t.generation = gen.clone();
                    }
                }
                if let Some(ls) = m.leases.get_mut(id) {
                    for l in ls.values_mut().filter(|l| l.generation.is_empty()) {
                        l.generation = gen.clone();
                    }
                }
                for c in m.runs.values_mut() {
                    if c.parent == id && c.parent_generation.is_empty() {
                        c.parent_generation = gen.clone();
                    }
                }
            }
        }
        let read = ch.read_by.as_ref().is_some_and(|by| {
            m.leases
                .get(&by.run)
                .and_then(|ls| ls.get(&0))
                .is_some_and(|cur| cur.owner == by.owner && cur.generation == by.generation)
        });
        ch.read.store(read, Ordering::SeqCst);
        if ch.clear {
            m.timers.remove(id);
            m.leases.remove(id);
        }
        for t in &ch.delete_timers {
            if let Some(ts) = m.timers.get_mut(id) {
                if ts.get(t).is_some_and(|x| x.generation == ch.generation) {
                    ts.remove(t);
                }
            }
        }
        for t in &ch.set_timers {
            m.timers
                .entry(t.run.clone())
                .or_default()
                .insert(t.timer, t.clone());
        }
        for a in &ch.end_leases {
            if let Some(ls) = m.leases.get_mut(id) {
                if ls.get(a).is_some_and(|l| l.generation == ch.generation) {
                    ls.remove(a);
                }
            }
        }
        for l in &ch.set_leases {
            if l.act == 0 && l.run != id {
                let by = ch.read_by.as_ref().filter(|_| read);
                if by.is_none() {
                    MemStore::drive_on(&mut m, l);
                }
                MemStore::note_held(&mut m, l, by.map_or("", |by| &by.run));
                continue;
            }
            let ls = m.leases.entry(l.run.clone()).or_default();
            // A lease of another generation is not replaced (ADR 0097).
            if ls
                .get(&l.act)
                .is_some_and(|old| old.generation != l.generation)
            {
                continue;
            }
            ls.insert(l.act, l.clone());
        }
        Ok(())
    }

    /// Leaves that workflow l.run is to be driven on in its drive lease,
    /// unless it is held (`Changes::set_leases`).
    fn drive_on(m: &mut Mem, l: &LeaseRow) {
        let ls = m.leases.entry(l.run.clone()).or_default();
        let mut l = LeaseRow {
            owner: String::new(),
            attempt: 0,
            ..l.clone()
        };
        if let Some(cur) = ls.get(&0) {
            if !cur.owner.is_empty() || cur.generation != l.generation {
                return;
            }
            l.until = l.until.min(cur.until);
        }
        ls.insert(0, l);
    }

    /// Notes that a run settled in the drive leases held on workflow l.run
    /// and above it, but in that of workflow but.
    fn note_held(m: &mut Mem, l: &LeaseRow, but: &str) {
        let mut run = l.run.clone();
        while !run.is_empty() {
            if let Some(cur) = m.leases.get_mut(&run).and_then(|ls| ls.get_mut(&0)) {
                let other = run == l.run && cur.generation != l.generation;
                if !cur.owner.is_empty() && run != but && !other {
                    cur.attempt = l.attempt;
                }
            }
            run = m.runs.get(&run).map_or(String::new(), |r| r.parent.clone());
        }
    }

    fn set_until(m: &mut Mem, owner: &str, until: i64, of: impl Fn(&LeaseRow) -> bool) {
        for ls in m.leases.values_mut() {
            for l in ls.values_mut() {
                if l.owner == owner && of(l) {
                    l.until = until;
                }
            }
        }
    }
}

impl Store for MemStore {
    fn init(&self) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async { Ok(()) })
    }

    fn close(&self) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async { Ok(()) })
    }

    fn with_run<'a>(
        &'a self,
        id: &'a str,
        f: &'a mut RunFn<'_>,
    ) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move { self.with_run_now(id, f) })
    }

    fn get<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Result<Option<RunRow>, Error>> {
        Box::pin(async move { Ok(self.lock().runs.get(id).cloned()) })
    }

    fn children<'a>(&'a self, parent: &'a str) -> BoxFuture<'a, Result<Vec<RunRow>, Error>> {
        Box::pin(async move {
            let m = self.lock();
            let mut out: Vec<RunRow> = m
                .runs
                .values()
                .filter(|r| r.parent == parent)
                .cloned()
                .collect();
            out.sort_by(run_row_before);
            Ok(out)
        })
    }

    fn due_timers(&self, now: i64, limit: usize) -> BoxFuture<'_, Result<Vec<TimerRow>, Error>> {
        Box::pin(async move {
            let m = self.lock();
            let mut out: Vec<TimerRow> = m
                .timers
                .values()
                .flat_map(|ts| ts.values())
                .filter(|t| t.at <= now)
                .cloned()
                .collect();
            out.sort_by_key(|t| t.at);
            out.truncate(limit);
            Ok(out)
        })
    }

    fn expired_leases(
        &self,
        now: i64,
        limit: usize,
    ) -> BoxFuture<'_, Result<Vec<LeaseRow>, Error>> {
        Box::pin(async move {
            let m = self.lock();
            let mut out: Vec<LeaseRow> = m
                .leases
                .values()
                .flat_map(|ls| ls.values())
                .filter(|l| l.until < now)
                .cloned()
                .collect();
            out.sort_by_key(|l| l.until);
            out.truncate(limit);
            Ok(out)
        })
    }

    fn recoverable<'a>(
        &'a self,
        run: &'a str,
        now: i64,
    ) -> BoxFuture<'a, Result<(Vec<LeaseRow>, Vec<TimerRow>), Error>> {
        Box::pin(async move {
            let m = self.lock();
            let mut leases: Vec<LeaseRow> = m
                .leases
                .get(run)
                .into_iter()
                .flat_map(|ls| ls.values())
                .filter(|l| l.act != 0 && l.until < now)
                .cloned()
                .collect();
            let mut timers: Vec<TimerRow> = m
                .timers
                .get(run)
                .into_iter()
                .flat_map(|ts| ts.values())
                .filter(|t| t.at <= now)
                .cloned()
                .collect();
            leases.sort_by_key(|l| l.until);
            timers.sort_by_key(|t| t.at);
            Ok((leases, timers))
        })
    }

    fn renew_leases<'a>(
        &'a self,
        owner: &'a str,
        until: i64,
        drives: &'a [String],
    ) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            let held = |l: &LeaseRow| l.act != 0 || drives.contains(&l.run);
            MemStore::set_until(&mut self.lock(), owner, until, held);
            Ok(())
        })
    }

    fn expire_leases<'a>(&'a self, owner: &'a str, now: i64) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            MemStore::set_until(&mut self.lock(), owner, now - 1, |_| true);
            Ok(())
        })
    }

    fn hand_over(&self, l: LeaseRow) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async move {
            let mut m = self.lock();
            if let Some(cur) = m.leases.get_mut(&l.run).and_then(|ls| ls.get_mut(&l.act)) {
                if cur.attempt == l.attempt && cur.generation == l.generation {
                    *cur = l;
                }
            }
            Ok(())
        })
    }

    fn next_wake(&self) -> BoxFuture<'_, Result<Option<i64>, Error>> {
        Box::pin(async move {
            let m = self.lock();
            let timers = m.timers.values().flat_map(|ts| ts.values()).map(|t| t.at);
            let leases = m
                .leases
                .values()
                .flat_map(|ls| ls.values())
                .map(|l| l.until);
            Ok(timers.chain(leases).min())
        })
    }

    fn remove_finished(&self, cutoff: i64, limit: usize) -> BoxFuture<'_, Result<usize, Error>> {
        Box::pin(async move {
            let mut m = self.lock();
            let mut roots: Vec<(i64, String)> = m
                .runs
                .values()
                .filter(|r| done_status(&r.status) && r.updated_at < cutoff)
                .filter(|r| r.parent.is_empty() || !m.runs.contains_key(&r.parent))
                .map(|r| (r.updated_at, r.id.clone()))
                .collect();
            roots.sort();
            roots.truncate(limit);
            for (_, root) in &roots {
                let mut tree = vec![root.clone()];
                let mut i = 0;
                while i < tree.len() {
                    let kids: Vec<String> = m
                        .runs
                        .values()
                        .filter(|r| r.parent == tree[i])
                        .map(|r| r.id.clone())
                        .collect();
                    tree.extend(kids);
                    i += 1;
                }
                for id in &tree {
                    m.runs.remove(id);
                    m.events.remove(id);
                    m.timers.remove(id);
                    m.leases.remove(id);
                }
            }
            Ok(roots.len())
        })
    }

    fn claim_drive(&self, l: LeaseRow, now: i64) -> BoxFuture<'_, Result<bool, Error>> {
        Box::pin(async move {
            let mut m = self.lock();
            match m.runs.get(&l.run) {
                Some(run) if run.generation == l.generation => {}
                _ => return Ok(false),
            }
            if let Some(cur) = m.leases.get(&l.run).and_then(|ls| ls.get(&0)) {
                let held = cur.until >= now && !(cur.owner.is_empty() && cur.attempt == 0);
                if cur.owner != l.owner && held && cur.generation == l.generation {
                    return Ok(false);
                }
            }
            let mut l = l;
            l.act = 0;
            m.leases.entry(l.run.clone()).or_default().insert(0, l);
            Ok(true)
        })
    }

    fn end_drive(&self, l: LeaseRow, now: i64, resume: bool) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async move {
            let mut m = self.lock();
            let Some(ls) = m.leases.get_mut(&l.run) else {
                return Ok(());
            };
            let Some(cur) = ls.get_mut(&0) else {
                return Ok(());
            };
            if cur.owner != l.owner || cur.generation != l.generation {
                return Ok(());
            }
            let settled = cur.attempt != l.attempt; // during the drive (ADR 0107)
            if settled {
                cur.attempt = 0;
            }
            if resume || settled {
                cur.until = now - 1;
                cur.owner.clear();
            } else {
                ls.remove(&0);
            }
            Ok(())
        })
    }
}
