// Copyright The Prometheus Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package tsdb

import (
	"context"
	"testing"

	prom_testutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunks"
)

// TestChunkSnapshot_KeepsOutOfOrderSamplesOfDuplicateSeriesRecords covers a series that the head
// garbage collected and an out-of-order sample created again under a new reference, whose series
// record duplicates the first one in the WAL. A WAL replay maps the new reference onto the first
// one, and the WBL holds the out-of-order sample under the new reference. A chunk snapshot only
// stores the series under the reference of the head, so a restart from the snapshot, which doesn't
// replay the WAL before it, must not lose the out-of-order sample.
func TestChunkSnapshot_KeepsOutOfOrderSamplesOfDuplicateSeriesRecords(t *testing.T) {
	const chunkRange = 1000
	ctx := context.Background()
	opts := DefaultOptions()
	opts.MinBlockDuration = chunkRange
	opts.MaxBlockDuration = chunkRange
	opts.OutOfOrderTimeWindow = 10 * chunkRange
	// The first process stops without a snapshot, as after a crash.
	opts.EnableMemorySnapshotOnShutdown = false

	db := newTestDB(t, withOpts(opts))
	db.DisableCompactions()
	s := labels.FromStrings("series", "s")
	other := labels.FromStrings("series", "other")

	app := db.AppenderV2(ctx)
	firstRef, err := app.Append(0, s, 0, 10, 1, nil, nil, storage.AOptions{})
	require.NoError(t, err)
	_, err = app.Append(0, other, 0, 10, 1, nil, nil, storage.AOptions{})
	require.NoError(t, err)
	_, err = app.Append(0, other, 0, 3*chunkRange, 1, nil, nil, storage.AOptions{})
	require.NoError(t, err)
	require.NoError(t, app.Commit())

	// The head compaction writes the in-order data of s to a block, and the head GC removes s.
	require.NoError(t, db.Compact(ctx))
	require.Nil(t, db.head.series.getByHash(s.Hash(), s), "s must be garbage collected")

	// An out-of-order sample creates s again, under a new reference.
	app = db.AppenderV2(ctx)
	secondRef, err := app.Append(0, s, 0, 20, 2, nil, nil, storage.AOptions{})
	require.NoError(t, err)
	require.NoError(t, app.Commit())
	require.NotEqual(t, firstRef, secondRef)

	dir := db.Dir()
	require.NoError(t, db.Close())

	querySamples := func(db *DB) map[string][]chunks.Sample {
		q, err := db.Querier(0, 10*chunkRange)
		require.NoError(t, err)
		return query(t, q, labels.MustNewMatcher(labels.MatchEqual, "series", "s"))
	}
	expected := map[string][]chunks.Sample{s.String(): {sample{t: 10, f: 1}, sample{t: 20, f: 2}}}

	// The second process replays the whole WAL, and stops with a snapshot.
	opts.EnableMemorySnapshotOnShutdown = true
	db, err = Open(dir, nil, nil, opts, nil)
	require.NoError(t, err)
	require.Equal(t, expected, querySamples(db))
	require.NoError(t, db.Close())

	// The third process starts from the snapshot, if there is one.
	db, err = Open(dir, nil, nil, opts, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	for _, kind := range []string{"series", "samples", "mmap_markers"} {
		require.Zero(t, prom_testutil.ToFloat64(db.head.metrics.wblReplayUnknownRefsTotal.WithLabelValues(kind)), kind)
	}
	require.Equal(t, expected, querySamples(db))
}
