package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

const (
	namesKVTimeout = 10 * time.Second
	// JetStream's answer when there is a single server and several replicas
	// were asked for.
	jsReplicasNotClustered jetstream.ErrorCode = 10074
)

// KVNameStore keeps the name map in a JetStream key-value bucket, as one value
// under one key: the map and the position it is as of cannot disagree.
type KVNameStore struct {
	bucket jetstream.KeyValue
	key    string
}

// NamesKey names a watcher's key from what tells watchers apart in a bucket.
func NamesKey(subjectPrefix, slot string) string {
	return "documentdb." + subjectPrefix + "." + slot
}

func NewKVNameStore(ctx context.Context, js jetstream.JetStream, bucket, key string, replicas int) (*KVNameStore, error) {
	kv, err := js.KeyValue(ctx, bucket)
	if errors.Is(err, jetstream.ErrBucketNotFound) {
		kv, err = createNamesBucket(ctx, js, bucket, replicas)
		if errors.Is(err, jetstream.ErrBucketExists) {
			kv, err = js.KeyValue(ctx, bucket)
		}
	}
	if err != nil {
		return nil, fmt.Errorf("opening names bucket %q: %w", bucket, err)
	}
	return &KVNameStore{bucket: kv, key: key}, nil
}

func createNamesBucket(ctx context.Context, js jetstream.JetStream, bucket string, replicas int) (jetstream.KeyValue, error) {
	create := func(replicas int) (jetstream.KeyValue, error) {
		return js.CreateKeyValue(ctx, jetstream.KeyValueConfig{
			Bucket:      bucket,
			Description: "excalibase-watcher DocumentDB collection names",
			Storage:     jetstream.FileStorage,
			Replicas:    replicas,
		})
	}
	kv, err := create(replicas)
	var apiErr *jetstream.APIError
	if replicas > 1 && errors.As(err, &apiErr) && apiErr.ErrorCode == jsReplicasNotClustered {
		slog.Warn("documentdb: the NATS cluster is too small for the names bucket's replicas; the map is kept on ONE server",
			"bucket", bucket, "wanted", replicas)
		return create(1)
	}
	return kv, err
}

func (s *KVNameStore) Save(state NamesState) error {
	data, err := json.Marshal(state)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), namesKVTimeout)
	defer cancel()
	_, err = s.bucket.Put(ctx, s.key, data)
	return err
}

func (s *KVNameStore) Load() (*NamesState, error) {
	ctx, cancel := context.WithTimeout(context.Background(), namesKVTimeout)
	defer cancel()
	entry, err := s.bucket.Get(ctx, s.key)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var state NamesState
	if err := json.Unmarshal(entry.Value(), &state); err != nil {
		return nil, fmt.Errorf("reading names key %s: %w", s.key, err)
	}
	return &state, nil
}
