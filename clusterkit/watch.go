package clusterkit

import (
	"context"
	"fmt"
	"time"

	etcd "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
)

func WatchClusterNodes(ctx context.Context, rev int64) Iter[int64] {
	key := fmt.Sprintf("%s/cluster/nodes", namespace)
	return WatchUpdates(ctx, rev, key, false)
}

func WatchAssigns(ctx context.Context, rev int64) Iter[int64] {
	key := fmt.Sprintf("%s/assign/", namespace)
	return WatchUpdates(ctx, rev, key, true)
}

type WatchOptions struct {
	// StartRevision specifies the first etcd revision to watch. Set it to
	// WatchUpdate.Revision + 1 to resume watching after a previous update. A value
	// of 0 starts watching at the server's current revision.
	StartRevision int64
	Prefix        bool
	// Debounce batches events arriving within this quiet window into one
	// WatchUpdate; <= 0 yields each non-empty response immediately. Continuous
	// events can delay delivery.
	Debounce time.Duration
}

// WatchUpdate holds batched events and the last event's Kv.ModRevision.
type WatchUpdate struct {
	Events   []*etcd.Event
	Revision int64
}

// Watch yields WatchUpdates for key (or keys prefixed by key when opts.Prefix
// is set) starting at opts.StartRevision, batched according to opts.Debounce.
// Iteration starts the watch; ctx cancellation or an error discards any pending
// batch. The caller must check Iter.Error after iteration ends.
func Watch(ctx context.Context, key string, opts WatchOptions) Iter[WatchUpdate] {
	return NewIter(func(yield func(WatchUpdate) bool) error {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()

		ctx = etcd.WithRequireLeader(ctx)
		watchOpts := []etcd.OpOption{etcd.WithRev(opts.StartRevision)}
		if opts.Prefix {
			watchOpts = append(watchOpts, etcd.WithPrefix())
		}

		timer := time.AfterFunc(timeout, cancel)
		watch := client.Watch(ctx, key, watchOpts...)
		session, err := concurrency.NewSession(client,
			concurrency.WithContext(ctx),
			concurrency.WithTTL(3),
		)
		timer.Stop()
		if err != nil {
			return fmt.Errorf("failed to watch etcd: %w", err)
		}
		defer session.Close()

		debounce := time.NewTimer(opts.Debounce)
		debounce.Stop()
		defer debounce.Stop()
		var update WatchUpdate
		for {
			select {
			case <-ctx.Done():
				return nil

			case <-session.Done():
				return fmt.Errorf("etcd session closed")

			case item, ok := <-watch:
				if !ok {
					return fmt.Errorf("etcd watch channel closed")
				}
				if item.Err() != nil {
					return fmt.Errorf("failed to watch etcd: %w", item.Err())
				}
				if len(item.Events) == 0 {
					continue
				}
				update.Revision = item.Events[len(item.Events)-1].Kv.ModRevision
				if opts.Debounce <= 0 {
					update.Events = item.Events
					if !yield(update) {
						return nil
					}
					continue
				}
				update.Events = append(update.Events, item.Events...)

				// Etcd may split one logical update across transactions due to op limits.
				debounce.Reset(opts.Debounce)

			case <-debounce.C:
				if !yield(update) {
					return nil
				}
				update = WatchUpdate{}
			}
		}
	})
}

// WatchUpdates yields the last event's Kv.ModRevision of each 1s-debounced
// batch for key (or key prefix when prefix is true) starting at rev + 1.
func WatchUpdates(ctx context.Context, rev int64, key string, prefix bool) Iter[int64] {
	return NewIter(func(yield func(int64) bool) error {
		it := Watch(ctx, key, WatchOptions{
			StartRevision: rev + 1,
			Prefix:        prefix,
			Debounce:      time.Second,
		})
		for update := range it.Range() {
			if !yield(update.Revision) {
				break
			}
		}
		return it.Error()
	})
}

// WatchEvents yields each unbatched event for key (or key prefix when prefix is
// true) starting at rev + 1.
func WatchEvents(ctx context.Context, rev int64, key string, prefix bool) Iter[*etcd.Event] {
	return NewIter(func(yield func(*etcd.Event) bool) error {
		it := Watch(ctx, key, WatchOptions{
			StartRevision: rev + 1,
			Prefix:        prefix,
		})
		for update := range it.Range() {
			for _, event := range update.Events {
				if !yield(event) {
					return nil
				}
			}
		}
		return it.Error()
	})
}
