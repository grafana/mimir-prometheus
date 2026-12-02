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
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/record"
	"github.com/prometheus/prometheus/util/compression"
)

// TestChunkSnapshot_DoesNotReuseSeriesRefs covers series that the head garbage collected before a
// chunk snapshot, with references higher than those of every series in the snapshot. Their series
// records are still in the WAL. A restart from the snapshot must not give their references to new
// series: a WAL replay would then find two series records with the same reference.
func TestChunkSnapshot_DoesNotReuseSeriesRefs(t *testing.T) {
	const chunkRange = 1000
	ctx := context.Background()
	opts := DefaultOptions()
	opts.MinBlockDuration = chunkRange
	opts.MaxBlockDuration = chunkRange
	opts.EnableMemorySnapshotOnShutdown = true

	db := newTestDB(t, withOpts(opts))
	db.DisableCompactions()
	kept := labels.FromStrings("series", "kept")
	gced := []labels.Labels{labels.FromStrings("series", "gced1"), labels.FromStrings("series", "gced2")}

	app := db.AppenderV2(ctx)
	_, err := app.Append(0, kept, 0, 10, 1, nil, nil, storage.AOptions{})
	require.NoError(t, err)
	_, err = app.Append(0, kept, 0, 3*chunkRange, 1, nil, nil, storage.AOptions{})
	require.NoError(t, err)
	var maxGCedRef storage.SeriesRef
	for _, lset := range gced {
		maxGCedRef, err = app.Append(0, lset, 0, 10, 1, nil, nil, storage.AOptions{})
		require.NoError(t, err)
	}
	require.NoError(t, app.Commit())

	// The head compaction writes the data before chunkRange to a block, and the head GC removes the
	// series that have no data after it.
	require.NoError(t, db.Compact(ctx))
	for _, lset := range gced {
		require.Nil(t, db.head.series.getByHash(lset.Hash(), lset))
	}
	dir := db.Dir()
	require.NoError(t, db.Close())
	snapshots, err := filepath.Glob(filepath.Join(dir, chunkSnapshotPrefix+"*"))
	require.NoError(t, err)
	require.NotEmpty(t, snapshots, "the head must have written a chunk snapshot")

	// Restart from the snapshot, and create a new series.
	db, err = Open(dir, nil, nil, opts, nil)
	require.NoError(t, err)
	newSeries := labels.FromStrings("series", "new")
	app = db.AppenderV2(ctx)
	newRef, err := app.Append(0, newSeries, 0, 3*chunkRange+1, 2, nil, nil, storage.AOptions{})
	require.NoError(t, err)
	require.NoError(t, app.Commit())
	require.Greater(t, newRef, maxGCedRef, "the reference of a garbage collected series must not be reused")

	// A full WAL replay must find the new series and its sample.
	opts.EnableMemorySnapshotOnShutdown = false
	require.NoError(t, db.Close())
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), chunkSnapshotPrefix) {
			require.NoError(t, os.RemoveAll(filepath.Join(dir, e.Name())))
		}
	}
	db, err = Open(dir, nil, nil, opts, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	q, err := db.Querier(0, 10*chunkRange)
	require.NoError(t, err)
	require.Equal(t, map[string][]chunks.Sample{newSeries.String(): {sample{t: 3*chunkRange + 1, f: 2}}},
		query(t, q, labels.MustNewMatcher(labels.MatchEqual, "series", "new")))
}

// TestHead_WALReplayOfReusedSeriesRefKeepsTheNewSeries covers a WAL with two series records of
// different series under the same reference, as versions that reused references after a restart
// from a chunk snapshot wrote. The garbage collection of the first series must not remove the
// second one.
func TestHead_WALReplayOfReusedSeriesRefKeepsTheNewSeries(t *testing.T) {
	head, w := newTestHead(t, 1000, compression.None, false)
	old := labels.FromStrings("series", "old")
	reused := labels.FromStrings("series", "new")
	populateTestWL(t, w, []any{
		[]record.RefSeries{{Ref: 1, Labels: old}},
		[]record.RefSeries{{Ref: 1, Labels: reused}},
		[]record.RefSample{{Ref: 1, T: 100, V: 1}},
	}, nil, false)
	require.NoError(t, head.Init(math.MinInt64))

	s := head.series.getByHash(reused.Hash(), reused)
	require.NotNil(t, s)
	require.Same(t, s, head.series.getByID(1))
	q, err := NewBlockQuerier(head, math.MinInt64, math.MaxInt64)
	require.NoError(t, err)
	require.Equal(t, map[string][]chunks.Sample{reused.String(): {sample{t: 100, f: 1}}},
		query(t, q, labels.MustNewMatcher(labels.MatchRegexp, "series", ".+")))
}
