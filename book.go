package main

import (
	"sort"
	"time"
)

// The complete ID inventory and the set of IDs with metadata are separate.
// In particular, falling out of Bitcoin's first projection is not an eviction.
type entryKey struct {
	sender string
	nonce  uint64
}
type edit struct {
	at int64
	id string
}
type book struct {
	eth                 bool
	at, baseline, floor int64
	ids                 map[string]bool
	rows                map[string]Tx
	senders             map[entryKey]string
	queued              int
	edits               []edit
	full                *poolResponse
}

func newBook(eth bool, s *Snapshot, at int64) *book {
	b := &book{eth: eth, at: at, baseline: at, floor: at, queued: s.Queued,
		ids: make(map[string]bool, len(s.IDs)), rows: map[string]Tx{}, senders: map[entryKey]string{}}
	for _, id := range s.IDs {
		b.ids[id] = true
	}
	for _, tx := range s.Pending {
		b.put(tx)
	}
	b.edits = nil
	return b
}
func (b *book) begin() {
	b.full = nil
	b.at = max(b.at+1, time.Now().UnixMilli())
	// Slow clients can always recover with a fresh full inventory.
	if len(b.edits) > 12000 {
		b.floor = b.at
		b.edits = nil
	}
}
func (b *book) mark(id string) { b.full = nil; b.edits = append(b.edits, edit{b.at, id}) }
func (b *book) remove(id string) {
	if !b.ids[id] {
		return
	}
	if tx, ok := b.rows[id]; b.eth && ok {
		delete(b.senders, nonceKey(tx))
	}
	delete(b.ids, id)
	delete(b.rows, id)
	b.mark(id)
}
func (b *book) put(t Tx) {
	if b.eth {
		key := nonceKey(t)
		if old := b.senders[key]; old != "" && old != t.ID {
			b.remove(old)
		}
		b.senders[key] = t.ID
	}
	b.ids[t.ID] = true
	b.rows[t.ID] = t
	b.mark(t.ID)
}
func (b *book) packet(since int64, stream bool) *Snapshot {
	s := b.copyPacket(since, stream)
	sortPending(s)
	return s
}

func (b *book) copyPacket(since int64, stream bool) *Snapshot {
	s := &Snapshot{At: b.at, Stream: stream, SnapshotAt: b.baseline, Queued: b.queued, Total: len(b.ids)}
	if !b.eth {
		count := len(b.rows)
		s.Detailed = &count
	}
	if since >= b.floor && since < b.at {
		s.Base = since
		changed := map[string]bool{}
		for i := len(b.edits) - 1; i >= 0 && b.edits[i].at > since; i-- {
			id := b.edits[i].id
			if changed[id] {
				continue
			}
			changed[id] = true
			if !b.ids[id] {
				s.Removed = append(s.Removed, id)
				continue
			}
			if !b.eth {
				s.IDs = append(s.IDs, id)
			}
			if t, ok := b.rows[id]; ok {
				s.Pending = append(s.Pending, t)
			} else {
				s.Outside = append(s.Outside, id)
			}
		}
	} else {
		if !b.eth {
			s.IDs = make([]string, 0, len(b.ids))
			for id := range b.ids {
				s.IDs = append(s.IDs, id)
			}
		}
		s.Pending = make([]Tx, 0, len(b.rows))
		for _, t := range b.rows {
			s.Pending = append(s.Pending, t)
		}
	}
	return s
}

func sortPending(s *Snapshot) {
	sort.Slice(s.Pending, func(i, j int) bool {
		a, z := s.Pending[i], s.Pending[j]
		if a.Fee != z.Fee {
			return a.Fee > z.Fee
		}
		return a.ID < z.ID
	})
}

// Preserve client cursors across routine full-ID audits. Reconnects still
// seed a new book because the missed sequence cannot be trusted.
func (b *book) auditBitcoin(ids map[string]bool) {
	b.begin()
	b.baseline = b.at
	for id := range b.ids {
		if !ids[id] {
			b.remove(id)
		}
	}
	for id := range ids {
		if !b.ids[id] {
			b.ids[id] = true
			b.mark(id)
		}
	}
}
