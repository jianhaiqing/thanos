// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package store

import (
	"context"
	"encoding/binary"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/efficientgo/core/testutil"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/thanos-io/thanos/pkg/block/indexheader"
	"github.com/thanos-io/thanos/pkg/block/metadata"
	"github.com/thanos-io/thanos/pkg/gate"
	"github.com/thanos-io/thanos/pkg/store/storepb"
)

type metadataReadTracker struct {
	mu                     sync.Mutex
	active, maximum, calls int
	started                chan struct{}
	release                chan struct{}
	err                    error
}

func (r *metadataReadTracker) read() error {
	r.mu.Lock()
	r.active++
	r.calls++
	r.maximum = max(r.maximum, r.active)
	r.mu.Unlock()
	r.started <- struct{}{}
	<-r.release
	r.mu.Lock()
	r.active--
	r.mu.Unlock()
	return r.err
}

type metadataBlockingReader struct {
	indexheader.Reader
	tracker *metadataReadTracker
}

func (r *metadataBlockingReader) LabelNames() ([]string, error) {
	return []string{"job"}, r.tracker.read()
}

func (r *metadataBlockingReader) LabelValues(string) ([]string, error) {
	return []string{"test-value"}, r.tracker.read()
}

func (r *metadataBlockingReader) Close() error { return nil }

func newMetadataConcurrencyTestStore(t *testing.T, requests, blocks, count int) (*BucketStore, *metadataReadTracker, func()) {
	t.Helper()
	s, err := NewBucketStore(nil, nil, t.TempDir(), NewChunksLimiterFactory(0), NewSeriesLimiterFactory(0), NewBytesLimiterFactory(0), NewGapBasedPartitioner(PartitionerMaxGapSize), 1, DefaultPostingOffsetInMemorySampling, true, false, 0, WithMetadataConcurrency(requests, blocks))
	testutil.Ok(t, err)
	r := &metadataReadTracker{started: make(chan struct{}, count*8), release: make(chan struct{})}
	var once sync.Once
	release := func() { once.Do(func() { close(r.release) }) }
	t.Cleanup(func() { release(); testutil.Ok(t, s.Close()) })
	for i := range count {
		var id ulid.ULID
		binary.BigEndian.PutUint32(id[12:], uint32(i+1))
		s.blocks[id] = &bucketBlock{
			meta:              &metadata.Meta{BlockMeta: tsdb.BlockMeta{ULID: id, MinTime: 0, MaxTime: 1000}},
			extLset:           labels.FromStrings("cluster", "test"),
			indexHeaderReader: &metadataBlockingReader{tracker: r},
		}
	}
	return s, r, release
}

func callMetadata(ctx context.Context, s *BucketStore, names bool) error {
	if names {
		resp, err := s.LabelNames(ctx, &storepb.LabelNamesRequest{Start: 0, End: 1000})
		if err == nil && (len(resp.Names) != 2 || resp.Names[0] != "cluster" || resp.Names[1] != "job") {
			return errors.New("incorrect label names")
		}
		return err
	}
	resp, err := s.LabelValues(ctx, &storepb.LabelValuesRequest{Label: "job", Start: 0, End: 1000})
	if err == nil && (len(resp.Values) != 1 || resp.Values[0] != "test-value") {
		return errors.New("incorrect label values")
	}
	return err
}

func waitMetadataRead(t *testing.T, started <-chan struct{}) {
	t.Helper()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("metadata read did not start")
	}
}

func waitMetadataResult(t *testing.T, results <-chan error) error {
	t.Helper()
	select {
	case err := <-results:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("metadata request did not finish")
		return nil
	}
}

func assertMetadataReadersReleased(t *testing.T, s *BucketStore) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		for _, b := range s.blocks {
			b.pendingReaders.Wait()
		}
		close(done)
	}()
	waitMetadataRead(t, done)
}

func TestBucketStoreMetadataConcurrencyShared(t *testing.T) {
	s, tracker, release := newMetadataConcurrencyTestStore(t, 4, 3, 20)
	results := make(chan error, 4)
	for i := range 4 {
		go func() { results <- callMetadata(context.Background(), s, i%2 == 0) }()
	}
	for range 3 {
		waitMetadataRead(t, tracker.started)
	}
	select {
	case <-tracker.started:
		t.Error("LabelNames and LabelValues exceeded the shared block-read limit")
	case <-time.After(100 * time.Millisecond):
	}
	// Slow block reads must not hold the store map lock and block syncing/Info.
	if s.mtx.TryLock() {
		s.mtx.Unlock()
	} else {
		t.Error("metadata reads hold the store map lock")
	}
	release()
	for range 4 {
		testutil.Ok(t, waitMetadataResult(t, results))
	}
	testutil.Equals(t, 80, tracker.calls)
	testutil.Assert(t, tracker.maximum <= 3, "maximum concurrent reads: %d", tracker.maximum)
	assertMetadataReadersReleased(t, s)
}

func TestBucketStoreMetadataCancellationStopsQueuedBlocks(t *testing.T) {
	for _, names := range []bool{false, true} {
		t.Run(map[bool]string{false: "values", true: "names"}[names], func(t *testing.T) {
			s, tracker, release := newMetadataConcurrencyTestStore(t, 2, 2, 12000)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			results := make(chan error, 1)
			go func() { results <- callMetadata(ctx, s, names) }()
			for range 2 {
				waitMetadataRead(t, tracker.started)
			}
			cancel()
			release()
			testutil.Equals(t, codes.Canceled, status.Code(waitMetadataResult(t, results)))
			testutil.Equals(t, 2, tracker.calls)
			assertMetadataReadersReleased(t, s)
			// Cancellation must return both query and block gate permits.
			testutil.Ok(t, callMetadata(context.Background(), s, names))
		})
	}
}

type notifyingMetadataGate struct {
	gate.Gate
	started chan struct{}
}

func (g *notifyingMetadataGate) Start(ctx context.Context) error {
	g.started <- struct{}{}
	return g.Gate.Start(ctx)
}

func TestBucketStoreMetadataRequestGateCancellation(t *testing.T) {
	s, tracker, release := newMetadataConcurrencyTestStore(t, 1, 1, 8)
	g := &notifyingMetadataGate{Gate: s.metadataQueryGate, started: make(chan struct{}, 2)}
	s.metadataQueryGate = g
	first := make(chan error, 1)
	go func() { first <- callMetadata(context.Background(), s, true) }()
	waitMetadataRead(t, g.started)
	waitMetadataRead(t, tracker.started)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	second := make(chan error, 1)
	go func() { second <- callMetadata(ctx, s, false) }()
	waitMetadataRead(t, g.started)
	cancel()
	testutil.Equals(t, codes.Canceled, status.Code(waitMetadataResult(t, second)))
	release()
	testutil.Ok(t, waitMetadataResult(t, first))
	testutil.Equals(t, 8, tracker.calls)
	assertMetadataReadersReleased(t, s)
}

func TestBucketStoreMetadataReadErrorReleasesReaders(t *testing.T) {
	s, tracker, release := newMetadataConcurrencyTestStore(t, 1, 1, 32)
	tracker.err = errors.New("index header unavailable")
	release()
	testutil.Equals(t, codes.Internal, status.Code(callMetadata(context.Background(), s, false)))
	testutil.Equals(t, 1, tracker.calls)
	assertMetadataReadersReleased(t, s)
	tracker.err = nil
	testutil.Ok(t, callMetadata(context.Background(), s, true))
}

func TestBucketStoreMetadataConcurrencyValidation(t *testing.T) {
	for _, limits := range [][2]int{{0, 1}, {1, 0}, {-1, 1}, {1, -1}} {
		_, err := NewBucketStore(nil, nil, t.TempDir(), nil, nil, nil, nil, 1, 32, false, false, 0, WithMetadataConcurrency(limits[0], limits[1]))
		testutil.NotOk(t, err)
	}
}
