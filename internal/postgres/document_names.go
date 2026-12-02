package postgres

import (
	"errors"
	"fmt"
	"strconv"
	"sync"

	"github.com/jackc/pglogrepl"
)

// ErrNameMapLost means the replication slot exists but the saved map of
// collection names does not: the slot's backlog would be labelled with the
// names of today, and a rename in between would send one collection's changes
// out as another's.
var ErrNameMapLost = errors.New("documentdb: the replication slot exists but its saved collection-name map is missing; " +
	"drop the slot to start again from the current catalog")

// CollectionName is the database and collection a data table holds.
type CollectionName struct {
	Database   string `json:"database"`
	Collection string `json:"collection"`
}

// nameChange is one catalog change, remembered with the position of the
// transaction it came in so the map can be reproduced at any acked position.
type nameChange struct {
	lsn        pglogrepl.LSN
	id         int64
	remove     bool
	database   string
	collection string
	renameFrom string // set for a rename: the collection's old name
}

// NameMap holds the collection each data table belongs to. It moves in stream
// order, so a change is named as it was when it was written; MapAt gives the
// map as of an acked position, which is what is saved.
type NameMap struct {
	mu      sync.RWMutex
	base    map[int64]CollectionName
	current map[int64]CollectionName
	changes []nameChange
}

func NewNameMap() *NameMap {
	return &NameMap{base: map[int64]CollectionName{}, current: map[int64]CollectionName{}}
}

func newNameMapFrom(known map[int64]CollectionName) *NameMap {
	m := NewNameMap()
	for id, name := range known {
		m.base[id] = name
		m.current[id] = name
	}
	return m
}

func (m *NameMap) Name(id int64) (database, collection string, ok bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	name, ok := m.current[id]
	return name.Database, name.Collection, ok
}

// Set names a collection from a catalog insert, or an update that carries its id.
func (m *NameMap) Set(lsn pglogrepl.LSN, id int64, database, collection string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.current[id] = CollectionName{database, collection}
	m.changes = append(m.changes, nameChange{lsn: lsn, id: id, database: database, collection: collection})
}

// Rename follows a collection whose old name is all a catalog update's old
// image carries (the catalog's key is its names, not its id).
func (m *NameMap) Rename(lsn pglogrepl.LSN, database, from, to string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for id, name := range m.current {
		if name.Database == database && name.Collection == from {
			m.current[id] = CollectionName{database, to}
		}
	}
	m.changes = append(m.changes, nameChange{lsn: lsn, database: database, renameFrom: from, collection: to})
}

// RemoveByName forgets a dropped collection; a catalog delete carries only its names.
func (m *NameMap) RemoveByName(lsn pglogrepl.LSN, database, collection string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for id, name := range m.current {
		if name.Database == database && name.Collection == collection {
			delete(m.current, id)
		}
	}
	m.changes = append(m.changes, nameChange{lsn: lsn, remove: true, database: database, collection: collection})
}

// MapAt is the map with every change up to and including lsn applied.
func (m *NameMap) MapAt(lsn pglogrepl.LSN) map[int64]CollectionName {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make(map[int64]CollectionName, len(m.base))
	for id, name := range m.base {
		out[id] = name
	}
	for _, change := range m.changes {
		if change.lsn > lsn {
			break
		}
		applyChange(out, change)
	}
	return out
}

func applyChange(into map[int64]CollectionName, change nameChange) {
	switch {
	case change.remove:
		dropNamed(into, change.database, change.collection)
	case change.renameFrom != "":
		for id, name := range into {
			if name.Database == change.database && name.Collection == change.renameFrom {
				into[id] = CollectionName{change.database, change.collection}
			}
		}
	default:
		into[change.id] = CollectionName{change.database, change.collection}
	}
}

func dropNamed(from map[int64]CollectionName, database, collection string) {
	for id, name := range from {
		if name.Database == database && name.Collection == collection {
			delete(from, id)
		}
	}
}

// PendingAt is whether a change at or before lsn is not yet part of a saved map.
func (m *NameMap) PendingAt(lsn pglogrepl.LSN) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.changes) > 0 && m.changes[0].lsn <= lsn
}

// Compact makes the map as of lsn the base and forgets the changes behind it,
// once that position is saved.
func (m *NameMap) Compact(lsn pglogrepl.LSN) {
	base := m.MapAt(lsn)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.base = base
	kept := m.changes[:0]
	for _, change := range m.changes {
		if change.lsn > lsn {
			kept = append(kept, change)
		}
	}
	m.changes = kept
}

// NamesState is what is saved: the map and the position it is as of, in one
// value so they cannot disagree.
type NamesState struct {
	LSN         string                    `json:"lsn"`
	Collections map[string]CollectionName `json:"collections"`
}

func StateOf(lsn pglogrepl.LSN, names map[int64]CollectionName) NamesState {
	state := NamesState{LSN: lsn.String(), Collections: make(map[string]CollectionName, len(names))}
	for id, name := range names {
		state.Collections[strconv.FormatInt(id, 10)] = name
	}
	return state
}

func (s NamesState) known() (map[int64]CollectionName, error) {
	out := make(map[int64]CollectionName, len(s.Collections))
	for key, name := range s.Collections {
		id, err := strconv.ParseInt(key, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("documentdb: saved collection id %q: %w", key, err)
		}
		out[id] = name
	}
	return out, nil
}

// NameStore keeps the saved NamesState.
type NameStore interface {
	// Load returns nil, nil when nothing was saved.
	Load() (*NamesState, error)
	Save(state NamesState) error
}

// StartNames returns the map to stream from. A slot that already exists is
// resumed from its saved map only; a map that is missing or unreadable stops
// the start, because reading the catalog now would label the backlog with
// today's names. A new slot starts from the catalog as of the slot's own
// snapshot (fresh), saved at once with its position.
func StartNames(slotExisted bool, store NameStore, fresh func() (map[int64]CollectionName, pglogrepl.LSN, error)) (*NameMap, error) {
	if slotExisted {
		state, err := store.Load()
		if err != nil {
			return nil, fmt.Errorf("documentdb: reading the saved collection-name map: %w", err)
		}
		if state == nil {
			return nil, ErrNameMapLost
		}
		known, err := state.known()
		if err != nil {
			return nil, err
		}
		return newNameMapFrom(known), nil
	}
	known, lsn, err := fresh()
	if err != nil {
		return nil, fmt.Errorf("documentdb: reading the catalog at the slot's snapshot: %w", err)
	}
	if err := store.Save(StateOf(lsn, known)); err != nil {
		return nil, fmt.Errorf("documentdb: saving the collection-name map: %w", err)
	}
	return newNameMapFrom(known), nil
}
