// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package store

import (
	"context"
	"sync/atomic"

	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/status"

	"github.com/thanos-io/thanos/pkg/gate"
)

const (
	DefaultMetadataConcurrency      = 20
	DefaultMetadataBlockConcurrency = 32
)

// WithMetadataConcurrency limits LabelNames and LabelValues requests and their
// combined block reads. Both limits must be positive.
func WithMetadataConcurrency(requests, blocks int) BucketStoreOption {
	return func(s *BucketStore) {
		s.metadataConcurrency = requests
		s.metadataBlockConcurrency = blocks
	}
}

func startMetadataOperation(ctx context.Context, g gate.Gate) error {
	if err := ctx.Err(); err != nil {
		return status.FromContextError(err).Err()
	}
	if err := g.Start(ctx); err != nil {
		return status.FromContextError(err).Err()
	}
	// A gate can acquire a free slot while cancellation is also ready.
	if err := ctx.Err(); err != nil {
		g.Done()
		return status.FromContextError(err).Err()
	}
	return nil
}

// runMetadataBlockJobs uses a bounded number of workers, with a shared gate
// across both metadata RPCs. Queued blocks never open files or create OS threads.
// Callers pin the selected block readers under s.mtx, then release s.mtx before
// waiting here. This keeps block removal safe without blocking Info or syncing
// behind a slow metadata query.
func (s *BucketStore) runMetadataBlockJobs(ctx context.Context, g *errgroup.Group, jobs []func() error) error {
	var next atomic.Uint64
	for range min(len(jobs), s.metadataBlockConcurrency) {
		g.Go(func() error {
			for {
				i := next.Add(1) - 1
				if i >= uint64(len(jobs)) {
					return nil
				}
				if err := startMetadataOperation(ctx, s.metadataBlockGate); err != nil {
					return err
				}
				err := jobs[i]()
				s.metadataBlockGate.Done()
				if err != nil {
					return err
				}
			}
		})
	}
	return g.Wait()
}
