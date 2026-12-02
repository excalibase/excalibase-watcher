package postgres

import (
	"context"
	"errors"
	"testing"

	"github.com/nats-io/nats.go/jetstream"
)

type memoryKV struct {
	jetstream.KeyValue
	data map[string][]byte
}

type memoryEntry struct {
	jetstream.KeyValueEntry
	value []byte
}

func (e memoryEntry) Value() []byte { return e.value }

func (m *memoryKV) Get(_ context.Context, key string) (jetstream.KeyValueEntry, error) {
	value, ok := m.data[key]
	if !ok {
		return nil, jetstream.ErrKeyNotFound
	}
	return memoryEntry{value: value}, nil
}

func (m *memoryKV) Put(_ context.Context, key string, value []byte) (uint64, error) {
	m.data[key] = value
	return 1, nil
}

type memoryJS struct {
	jetstream.JetStream
	kv      *memoryKV
	created []int
	errs    []error
}

func (m *memoryJS) KeyValue(context.Context, string) (jetstream.KeyValue, error) {
	if len(m.created) == 0 {
		return nil, jetstream.ErrBucketNotFound
	}
	return m.kv, nil
}

func (m *memoryJS) CreateKeyValue(_ context.Context, cfg jetstream.KeyValueConfig) (jetstream.KeyValue, error) {
	m.created = append(m.created, cfg.Replicas)
	if len(m.errs) > 0 {
		err := m.errs[0]
		m.errs = m.errs[1:]
		if err != nil {
			return nil, err
		}
	}
	return m.kv, nil
}

func newMemoryJS() *memoryJS {
	return &memoryJS{kv: &memoryKV{data: map[string][]byte{}}}
}

func TestTheNameMapIsSavedAndLoadedAsOneValue(t *testing.T) {
	js := newMemoryJS()
	store, err := NewKVNameStore(context.Background(), js, "NAMES", "k", 3)
	if err != nil {
		t.Fatal(err)
	}
	if state, err := store.Load(); state != nil || err != nil {
		t.Fatalf("empty store: %v %v", state, err)
	}
	want := StateOf(0x16, map[int64]CollectionName{5: {"shop", "orders"}})

	if err := store.Save(want); err != nil {
		t.Fatal(err)
	}
	got, err := store.Load()

	if err != nil || got == nil || got.LSN != "0/16" || got.Collections["5"].Collection != "orders" {
		t.Fatalf("got %+v, %v", got, err)
	}
	if len(js.kv.data) != 1 {
		t.Fatalf("map and position are %d keys, want one value", len(js.kv.data))
	}
}

func TestACorruptSavedMapIsAnErrorNotAnEmptyMap(t *testing.T) {
	js := newMemoryJS()
	store, _ := NewKVNameStore(context.Background(), js, "NAMES", "k", 1)
	js.kv.data["k"] = []byte("{not json")

	state, err := store.Load()

	if err == nil || state != nil {
		t.Fatalf("state = %+v, err = %v", state, err)
	}
}

func TestTheBucketFallsBackToOneReplicaOnASingleServer(t *testing.T) {
	js := newMemoryJS()
	js.errs = []error{&jetstream.APIError{ErrorCode: 10074}}

	if _, err := NewKVNameStore(context.Background(), js, "NAMES", "k", 3); err != nil {
		t.Fatal(err)
	}

	if len(js.created) != 2 || js.created[0] != 3 || js.created[1] != 1 {
		t.Fatalf("created with replicas %v, want [3 1]", js.created)
	}
}

func TestOtherBucketErrorsAreNotHidden(t *testing.T) {
	js := newMemoryJS()
	js.errs = []error{errors.New("insufficient resources")}

	if _, err := NewKVNameStore(context.Background(), js, "NAMES", "k", 3); err == nil {
		t.Fatal("a create error was swallowed")
	}
}
