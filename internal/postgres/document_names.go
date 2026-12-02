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

// changeKind says what a catalog change did to the map.
type changeKind string

const (
	changeSet    changeKind = "set"
	changeRename changeKind = "rename"
	changeRemove changeKind = "remove"
)

// nameChange is one catalog change, remembered with the position of the
// transaction it came in so the map can be reproduced as of any position.
type nameChange struct {
	lsn        pglogrepl.LSN
	kind       changeKind
	id         int64
	database   string
	collection string
	renameFrom string
}

// NameMap holds the collection each data table belongs to. It moves in stream
// order, so a change is named as it was when it was written. It keeps every
// catalog change after a base position, so that it can be put back to the
// position the slot resumes from (Rewind) and saved as of the position
// confirmed to Postgres.
type NameMap struct {
	mu        sync.RWMutex
	baseLSN   pglogrepl.LSN
	base      map[int64]CollectionName
	current   map[int64]CollectionName
	changes   []nameChange
	persisted pglogrepl.LSN // changes at or before this are in the saved state
	unsaved   bool          // the base itself is not in the saved state
}

func NewNameMap() *NameMap {
	return &NameMap{base: map[int64]CollectionName{}, current: map[int64]CollectionName{}}
}

func (m *NameMap) Name(id int64) (database, collection string, ok bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	name, ok := m.current[id]
	return name.Database, name.Collection, ok
}

// Set names a collection from a catalog insert, or an update that carries its id.
func (m *NameMap) Set(lsn pglogrepl.LSN, id int64, database, collection string) {
	m.record(nameChange{lsn: lsn, kind: changeSet, id: id, database: database, collection: collection})
}

// Rename follows a collection whose old name is all a catalog update's old
// image carries (the catalog's key is its names, not its id).
func (m *NameMap) Rename(lsn pglogrepl.LSN, database, from, to string) {
	m.record(nameChange{lsn: lsn, kind: changeRename, database: database, renameFrom: from, collection: to})
}

// RemoveByName forgets a dropped collection; a catalog delete carries only its names.
func (m *NameMap) RemoveByName(lsn pglogrepl.LSN, database, collection string) {
	m.record(nameChange{lsn: lsn, kind: changeRemove, database: database, collection: collection})
}

func (m *NameMap) record(change nameChange) {
	m.mu.Lock()
	defer m.mu.Unlock()
	applyChange(m.current, change)
	m.changes = append(m.changes, change)
}

func applyChange(into map[int64]CollectionName, change nameChange) {
	switch change.kind {
	case changeRemove:
		for id, name := range into {
			if name.Database == change.database && name.Collection == change.collection {
				delete(into, id)
			}
		}
	case changeRename:
		for id, name := range into {
			if name.Database == change.database && name.Collection == change.renameFrom {
				into[id] = CollectionName{change.database, change.collection}
			}
		}
	default:
		into[change.id] = CollectionName{change.database, change.collection}
	}
}

// MapAt is the map with every change up to and including lsn applied.
func (m *NameMap) MapAt(lsn pglogrepl.LSN) map[int64]CollectionName {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.mapAt(lsn)
}

func (m *NameMap) mapAt(lsn pglogrepl.LSN) map[int64]CollectionName {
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

// Rewind puts the map as of lsn, the position the stream resumes after: the
// changes behind it are in the map, the ones after it will arrive again.
func (m *NameMap) Rewind(lsn pglogrepl.LSN) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.current = m.mapAt(lsn)
	kept := m.changes[:0]
	for _, change := range m.changes {
		if change.lsn <= lsn {
			kept = append(kept, change)
		}
	}
	m.changes = kept
}

// Reset replaces everything with the catalog as read at lsn, for a slot that
// was created anew.
func (m *NameMap) Reset(lsn pglogrepl.LSN, known map[int64]CollectionName) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.baseLSN, m.persisted, m.changes, m.unsaved = lsn, lsn, nil, false
	m.base = copyNames(known)
	m.current = copyNames(known)
}

func copyNames(from map[int64]CollectionName) map[int64]CollectionName {
	out := make(map[int64]CollectionName, len(from))
	for id, name := range from {
		out[id] = name
	}
	return out
}

// Unsaved marks the base as missing from the saved state, so the next save
// writes it even with no change to carry.
func (m *NameMap) Unsaved() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.unsaved = true
}

// PendingAt is whether a change at or before lsn is not yet in the saved state.
func (m *NameMap) PendingAt(lsn pglogrepl.LSN) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.unsaved {
		return true
	}
	for _, change := range m.changes {
		if change.lsn > lsn {
			return false
		}
		if change.lsn > m.persisted {
			return true
		}
	}
	return false
}

// StateAt is what to save when lsn is about to be confirmed: the base moved up
// to keep (a position Postgres holds on disk, so a restart can never resume
// from before it), and every change from there up to lsn.
func (m *NameMap) StateAt(lsn, keep pglogrepl.LSN) NamesState {
	m.mu.RLock()
	defer m.mu.RUnlock()
	keep = min(max(keep, m.baseLSN), lsn)
	state := NamesState{LSN: keep.String(), Collections: namesToState(m.mapAt(keep))}
	for _, change := range m.changes {
		if change.lsn > keep && change.lsn <= lsn {
			state.Changes = append(state.Changes, storedChange(change))
		}
	}
	return state
}

// Saved records that state was written: its base becomes the map's base.
func (m *NameMap) Saved(state NamesState, lsn pglogrepl.LSN) {
	keep, err := pglogrepl.ParseLSN(state.LSN)
	if err != nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.base = m.mapAt(keep)
	m.baseLSN = keep
	kept := m.changes[:0]
	for _, change := range m.changes {
		if change.lsn > keep {
			kept = append(kept, change)
		}
	}
	m.changes = kept
	m.persisted = max(m.persisted, lsn)
	m.unsaved = false
}

// StoredChange is a catalog change as saved.
type StoredChange struct {
	LSN        string     `json:"lsn"`
	Kind       changeKind `json:"kind"`
	ID         int64      `json:"id,omitempty"`
	Database   string     `json:"database"`
	Collection string     `json:"collection"`
	From       string     `json:"from,omitempty"`
}

func storedChange(change nameChange) StoredChange {
	return StoredChange{LSN: change.lsn.String(), Kind: change.kind, ID: change.id,
		Database: change.database, Collection: change.collection, From: change.renameFrom}
}

func (s StoredChange) change() (nameChange, error) {
	lsn, err := pglogrepl.ParseLSN(s.LSN)
	if err != nil {
		return nameChange{}, fmt.Errorf("documentdb: saved change position %q: %w", s.LSN, err)
	}
	return nameChange{lsn: lsn, kind: s.Kind, id: s.ID, database: s.Database, collection: s.Collection, renameFrom: s.From}, nil
}

// NamesState is what is saved, as one value: the map as of LSN and the catalog
// changes after it, up to the position last confirmed to Postgres.
type NamesState struct {
	LSN         string                    `json:"lsn"`
	Collections map[string]CollectionName `json:"collections"`
	Changes     []StoredChange            `json:"changes,omitempty"`
}

func namesToState(names map[int64]CollectionName) map[string]CollectionName {
	out := make(map[string]CollectionName, len(names))
	for id, name := range names {
		out[strconv.FormatInt(id, 10)] = name
	}
	return out
}

func StateOf(lsn pglogrepl.LSN, names map[int64]CollectionName) NamesState {
	return NamesState{LSN: lsn.String(), Collections: namesToState(names)}
}

// mapFrom rebuilds the map a state describes; its base is the state's own.
func (s NamesState) mapFrom() (*NameMap, error) {
	base, err := pglogrepl.ParseLSN(s.LSN)
	if err != nil {
		return nil, fmt.Errorf("documentdb: saved map position %q: %w", s.LSN, err)
	}
	m := NewNameMap()
	for key, name := range s.Collections {
		id, err := strconv.ParseInt(key, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("documentdb: saved collection id %q: %w", key, err)
		}
		m.base[id] = name
	}
	m.baseLSN, m.persisted = base, base
	for _, stored := range s.Changes {
		change, err := stored.change()
		if err != nil {
			return nil, err
		}
		m.changes = append(m.changes, change)
		m.persisted = max(m.persisted, change.lsn)
	}
	m.current = m.mapAt(m.persisted)
	return m, nil
}

// NameStore keeps the saved NamesState.
type NameStore interface {
	// Load returns nil, nil when nothing was saved.
	Load() (*NamesState, error)
	Save(state NamesState) error
}

// ErrNameMapAheadOfSlot means the saved map starts after the position the slot
// resumes from, so it cannot name what the slot will send again.
var ErrNameMapAheadOfSlot = errors.New("documentdb: the saved collection-name map starts after the replication slot's position; " +
	"the slot is not the one the map was saved for. Drop the slot to start again from the current catalog")

// StartNames returns the map to stream from. A slot that already exists is
// resumed from its saved map only, put back to the slot's confirmed position;
// a map that is missing, unreadable or ahead of the slot stops the start,
// because reading the catalog now would label the backlog with today's names.
// A new slot starts from the catalog as of the slot's own snapshot (fresh),
// saved at once with its position.
func StartNames(slotExisted bool, store NameStore, confirmed func() (pglogrepl.LSN, error),
	fresh func() (map[int64]CollectionName, pglogrepl.LSN, error)) (*NameMap, error) {
	if slotExisted {
		return resumeNames(store, confirmed)
	}
	known, lsn, err := fresh()
	if err != nil {
		return nil, fmt.Errorf("documentdb: reading the catalog at the slot's snapshot: %w", err)
	}
	if err := store.Save(StateOf(lsn, known)); err != nil {
		return nil, fmt.Errorf("documentdb: saving the collection-name map: %w", err)
	}
	m := NewNameMap()
	m.Reset(lsn, known)
	return m, nil
}

func resumeNames(store NameStore, confirmed func() (pglogrepl.LSN, error)) (*NameMap, error) {
	state, err := store.Load()
	if err != nil {
		return nil, fmt.Errorf("documentdb: reading the saved collection-name map: %w", err)
	}
	if state == nil {
		return nil, ErrNameMapLost
	}
	m, err := state.mapFrom()
	if err != nil {
		return nil, err
	}
	at, err := confirmed()
	if err != nil {
		return nil, fmt.Errorf("documentdb: reading the slot's confirmed position: %w", err)
	}
	if m.baseLSN > at {
		return nil, ErrNameMapAheadOfSlot
	}
	m.Rewind(at)
	return m, nil
}
