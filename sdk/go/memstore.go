package kairo

import (
	"context"
	"encoding/json"
	"slices"
	"sort"
	"sync"
)

// MemStore keeps runs in memory: for tests, and for runs that need not
// outlive the process. One lock for everything: a transaction's function
// only computes.
type MemStore struct {
	mu     sync.Mutex
	runs   map[string]*RunRow
	events map[string][]json.RawMessage
	timers map[string]map[uint32]TimerRow
	leases map[string]map[uint32]LeaseRow
	order  int64
}

// NewMemStore returns an empty in-memory store.
func NewMemStore() *MemStore {
	return &MemStore{runs: map[string]*RunRow{}, events: map[string][]json.RawMessage{},
		timers: map[string]map[uint32]TimerRow{}, leases: map[string]map[uint32]LeaseRow{}}
}

func (m *MemStore) Init(context.Context) error { return nil }
func (m *MemStore) Close() error               { return nil }

func copyRow(r *RunRow) *RunRow {
	if r == nil {
		return nil
	}
	c := *r
	c.State = append([]byte(nil), r.State...)
	return &c
}

func (m *MemStore) WithRun(_ context.Context, id string, fn func(*RunRow) (*Changes, error)) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	before := copyRow(m.runs[id])
	ch, err := fn(before)
	if err != nil || ch == nil {
		return err
	}
	parentGen, parentRead := "", false
	if ch.GuardParent != "" {
		if err := checkParent(m.runs[ch.GuardParent], ch.GuardParent, id); err != nil {
			return err
		}
	}
	if ch.GuardParentGeneration != "" && ch.Row != nil {
		if err := checkParentGeneration(m.runs[ch.Row.Parent], ch.Row.Parent, ch.GuardParentGeneration); err != nil {
			return err
		}
	}
	if before == nil && ch.Row != nil && ch.Row.Parent != "" && (ch.GuardParent != "" || ch.GuardParentGeneration != "") {
		if p := m.runs[ch.Row.Parent]; p != nil {
			parentGen, parentRead = p.Generation, true
		}
	}
	if ch.GuardTreeSettled {
		var unfinished func(string) bool
		unfinished = func(parent string) bool {
			for _, row := range m.runs {
				if row.Parent != parent {
					continue
				}
				if !doneStatus[row.Status] || unfinished(row.ID) {
					return true
				}
			}
			return false
		}
		if unfinished(id) {
			return errChildrenUnsettled
		}
	}
	m.events[id] = append(m.events[id], ch.Events...)
	if ch.Row != nil {
		r := copyRow(ch.Row)
		r.Seq = int64(len(m.events[id]))
		if before != nil {
			r.CreationOrder, r.CreatedAt, r.Input, r.Parent, r.Workflow, r.Meta = before.CreationOrder, before.CreatedAt, before.Input, before.Parent, before.Workflow, before.Meta
			r.ParentGeneration, r.InputDigestVersion, r.InputDigest = before.ParentGeneration, before.InputDigestVersion, before.InputDigest
			if before.Generation != "" {
				r.Generation = before.Generation
			}
		} else if parentRead {
			r.ParentGeneration = parentGen
		}
		if before == nil && (r.Parent != "" || r.Workflow != "") {
			if m.order >= maxCreationOrder {
				return errCreationOrderExhausted
			}
			m.order++
			r.CreationOrder = m.order
		}
		m.runs[id] = r
		if ch.AdoptGeneration && r.Generation != "" {
			for k, t := range m.timers[id] {
				if t.Generation == "" {
					t.Generation = r.Generation
					m.timers[id][k] = t
				}
			}
			for k, l := range m.leases[id] {
				if l.Generation == "" {
					l.Generation = r.Generation
					m.leases[id][k] = l
				}
			}
			for _, c := range m.runs {
				if c.Parent == id && c.ParentGeneration == "" {
					c.ParentGeneration = r.Generation
				}
			}
		}
	}
	if ch.ReadBy != nil {
		cur, ok := m.leases[ch.ReadBy.Run][0]
		ch.Read = ok && cur.Owner == ch.ReadBy.Owner && cur.Generation == ch.ReadBy.Generation
	}
	if ch.Clear {
		delete(m.timers, id)
		delete(m.leases, id)
	}
	for _, t := range ch.DeleteTimers {
		if x, ok := m.timers[id][t]; ok && x.Generation == ch.Generation {
			delete(m.timers[id], t)
		}
	}
	for _, t := range ch.SetTimers {
		if m.timers[t.Run] == nil {
			m.timers[t.Run] = map[uint32]TimerRow{}
		}
		m.timers[t.Run][t.Timer] = t
	}
	for _, a := range ch.EndLeases {
		if l, ok := m.leases[id][a]; ok && l.Generation == ch.Generation {
			delete(m.leases[id], a)
		}
	}
	for _, l := range ch.SetLeases {
		if l.Act == 0 && l.Run != id {
			if ch.Read {
				m.noteHeld(l, ch.ReadBy.Run)
			} else {
				m.driveOn(l)
			}
			continue
		}
		if m.leases[l.Run] == nil {
			m.leases[l.Run] = map[uint32]LeaseRow{}
		}
		// A lease of another generation is not replaced (ADR 0097).
		if old, ok := m.leases[l.Run][l.Act]; ok && old.Generation != l.Generation {
			continue
		}
		m.leases[l.Run][l.Act] = l
	}
	return nil
}

// driveOn leaves that workflow l.Run is to be driven on in its drive lease,
// and in those held above it (Changes.SetLeases).
func (m *MemStore) driveOn(l LeaseRow) {
	if cur, ok := m.leases[l.Run][0]; !ok || cur.Owner == "" && cur.Generation == l.Generation {
		if m.leases[l.Run] == nil {
			m.leases[l.Run] = map[uint32]LeaseRow{}
		}
		until := l.Until
		if ok {
			until = min(until, cur.Until)
		}
		m.leases[l.Run][0] = LeaseRow{Run: l.Run, Until: until, Generation: l.Generation}
	}
	m.noteHeld(l, "")
}

// noteHeld notes in the drive leases held on workflow l.Run and above it,
// but but's, that a run settled.
func (m *MemStore) noteHeld(l LeaseRow, but string) {
	for run := l.Run; run != ""; {
		if cur, ok := m.leases[run][0]; ok && cur.Owner != "" && run != but {
			cur.Attempt = l.Attempt
			m.leases[run][0] = cur
		}
		row := m.runs[run]
		if row == nil {
			return
		}
		run = row.Parent
	}
}

func (m *MemStore) Get(_ context.Context, id string) (*RunRow, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return copyRow(m.runs[id]), nil
}

func (m *MemStore) Children(_ context.Context, parent string) ([]RunRow, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []RunRow
	for _, r := range m.runs {
		if r.Parent == parent {
			out = append(out, *copyRow(r))
		}
	}
	sort.Slice(out, func(i, j int) bool { return runRowBefore(&out[i], &out[j]) })
	return out, nil
}

func (m *MemStore) DueTimers(_ context.Context, now int64, limit int) ([]TimerRow, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []TimerRow
	for _, ts := range m.timers {
		for _, t := range ts {
			if t.At <= now {
				out = append(out, t)
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].At < out[j].At })
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (m *MemStore) ExpiredLeases(_ context.Context, now int64, limit int) ([]LeaseRow, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []LeaseRow
	for _, ls := range m.leases {
		for _, l := range ls {
			if l.Until < now {
				out = append(out, l)
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Until < out[j].Until })
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (m *MemStore) Recoverable(_ context.Context, run string, now int64) ([]LeaseRow, []TimerRow, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var leases []LeaseRow
	for _, l := range m.leases[run] {
		if l.Act != 0 && l.Until < now {
			leases = append(leases, l)
		}
	}
	var timers []TimerRow
	for _, t := range m.timers[run] {
		if t.At <= now {
			timers = append(timers, t)
		}
	}
	sort.Slice(leases, func(i, j int) bool { return leases[i].Until < leases[j].Until })
	sort.Slice(timers, func(i, j int) bool { return timers[i].At < timers[j].At })
	return leases, timers, nil
}

func (m *MemStore) setUntil(owner string, until int64, of func(LeaseRow) bool) {
	for run, ls := range m.leases {
		for act, l := range ls {
			if l.Owner == owner && of(l) {
				l.Until = until
				m.leases[run][act] = l
			}
		}
	}
}

func (m *MemStore) RenewLeases(_ context.Context, owner string, until int64, drives []string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.setUntil(owner, until, func(l LeaseRow) bool { return l.Act != 0 || slices.Contains(drives, l.Run) })
	return nil
}

func (m *MemStore) ExpireLeases(_ context.Context, owner string, now int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.setUntil(owner, now-1, func(LeaseRow) bool { return true })
	return nil
}

func (m *MemStore) HandOver(_ context.Context, l LeaseRow) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if cur, ok := m.leases[l.Run][l.Act]; ok && cur.Attempt == l.Attempt && cur.Generation == l.Generation {
		m.leases[l.Run][l.Act] = l
	}
	return nil
}

func (m *MemStore) NextWake(context.Context) (int64, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var at int64
	ok := false
	for _, ts := range m.timers {
		for _, t := range ts {
			if !ok || t.At < at {
				at, ok = t.At, true
			}
		}
	}
	for _, ls := range m.leases {
		for _, l := range ls {
			if !ok || l.Until < at {
				at, ok = l.Until, true
			}
		}
	}
	return at, ok, nil
}

func (m *MemStore) RemoveFinished(_ context.Context, cutoff int64, limit int) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var roots []*RunRow
	for _, r := range m.runs {
		if !doneStatus[r.Status] || r.UpdatedAt >= cutoff {
			continue
		}
		if r.Parent != "" && m.runs[r.Parent] != nil {
			continue
		}
		roots = append(roots, r)
	}
	sort.Slice(roots, func(i, j int) bool { return roots[i].UpdatedAt < roots[j].UpdatedAt })
	if len(roots) > limit {
		roots = roots[:limit]
	}
	for _, root := range roots {
		tree := []string{root.ID}
		for i := 0; i < len(tree); i++ {
			for id, r := range m.runs {
				if r.Parent == tree[i] {
					tree = append(tree, id)
				}
			}
		}
		for _, id := range tree {
			delete(m.runs, id)
			delete(m.events, id)
			delete(m.timers, id)
			delete(m.leases, id)
		}
	}
	return len(roots), nil
}

func (m *MemStore) ClaimDrive(_ context.Context, l LeaseRow, now int64) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if run := m.runs[l.Run]; run == nil || run.Generation != l.Generation {
		return false, nil
	}
	if cur, ok := m.leases[l.Run][0]; ok && cur.Owner != l.Owner && cur.Until >= now && cur.Generation == l.Generation && (cur.Owner != "" || cur.Attempt != 0) {
		return false, nil
	}
	if m.leases[l.Run] == nil {
		m.leases[l.Run] = map[uint32]LeaseRow{}
	}
	l.Act = 0
	m.leases[l.Run][0] = l
	return true, nil
}

func (m *MemStore) EndDrive(_ context.Context, l LeaseRow, now int64, resume bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	run := l.Run
	cur, ok := m.leases[run][0]
	if !ok || cur.Owner != l.Owner || cur.Generation != l.Generation {
		return nil
	}
	settled := cur.Attempt != l.Attempt // during the drive (ADR 0107)
	if settled {
		cur.Attempt = 0
	}
	if resume || settled {
		cur.Until, cur.Owner = now-1, ""
		m.leases[run][0] = cur
	} else {
		delete(m.leases[run], 0)
	}
	return nil
}

func (m *MemStore) List(_ context.Context, f ListFilter) ([]RunRow, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []RunRow
	for _, r := range m.runs {
		if r.Parent != "" || (f.Workflow != "" && r.Workflow != f.Workflow) || (f.Status != "" && r.Status != f.Status) ||
			(f.Since != 0 && r.CreatedAt < f.Since) || (f.Until != 0 && r.CreatedAt >= f.Until) {
			continue
		}
		out = append(out, *copyRow(r))
	}
	sort.Slice(out, func(i, j int) bool { return runRowBefore(&out[i], &out[j]) })
	if f.After != "" {
		a := m.runs[f.After]
		if a == nil {
			return []RunRow{}, nil
		}
		i := sort.Search(len(out), func(i int) bool { return runRowBefore(a, &out[i]) })
		out = out[i:]
	}
	if f.Limit > 0 && len(out) > f.Limit {
		out = out[:f.Limit]
	}
	return out, nil
}

// Tree returns run id and every run under it, each with its events (ADR
// 0088): the root first, then the others in creation order. Under the
// store's lock, so the runs and their events agree.
func (m *MemStore) Tree(_ context.Context, id string) ([]TreeRun, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	root := m.runs[id]
	if root == nil {
		return nil, nil
	}
	kids := map[string][]string{}
	for rid, r := range m.runs {
		if r.Parent != "" {
			kids[r.Parent] = append(kids[r.Parent], rid)
		}
	}
	seen := map[string]bool{id: true}
	var under []RunRow
	for queue := []string{id}; len(queue) > 0; queue = queue[1:] {
		for _, k := range kids[queue[0]] {
			if !seen[k] {
				seen[k] = true
				under = append(under, *copyRow(m.runs[k]))
				queue = append(queue, k)
			}
		}
	}
	sort.Slice(under, func(i, j int) bool { return runRowBefore(&under[i], &under[j]) })
	out := make([]TreeRun, 0, 1+len(under))
	out = append(out, TreeRun{Run: *copyRow(root)})
	for _, r := range under {
		out = append(out, TreeRun{Run: r})
	}
	for i := range out {
		out[i].Events = append([]json.RawMessage(nil), m.events[out[i].Run.ID]...)
	}
	return out, nil
}

func runRowBefore(a, b *RunRow) bool {
	if a.CreationOrder == 0 || b.CreationOrder == 0 {
		if a.CreationOrder != b.CreationOrder {
			return a.CreationOrder == 0
		}
		if a.CreatedAt != b.CreatedAt {
			return a.CreatedAt < b.CreatedAt
		}
		return a.ID < b.ID
	}
	return a.CreationOrder < b.CreationOrder
}

// Events returns a run's recorded events (tests).
func (m *MemStore) Events(id string) []json.RawMessage {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]json.RawMessage(nil), m.events[id]...)
}
