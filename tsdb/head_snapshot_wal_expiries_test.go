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
	"os"
	"path/filepath"
	"strings"
	"testing"

	prom_testutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunks"
)

// TestChunkSnapshot_KeepsWALExpiries covers a duplicate series record, which WAL replay maps onto
// the series an earlier record declared, and whose record WAL checkpoints keep through its WAL
// expiry while the WAL holds its samples. A restart from a chunk snapshot doesn't replay the WAL
// before the snapshot, so the snapshot must keep the expiry: otherwise the next checkpoint drops
// the record and keeps its samples, which the next WAL replay finds as unknown series references.
func TestChunkSnapshot_KeepsWALExpiries(t *testing.T) {
	const chunkRange = 1000
	ctx := context.Background()
	opts := DefaultOptions()
	opts.MinBlockDuration = chunkRange
	opts.MaxBlockDuration = chunkRange
	opts.EnableMemorySnapshotOnShutdown = true

	db := newTestDB(t, withOpts(opts))
	db.DisableCompactions()
	recreated := labels.FromStrings("series", "recreated")
	other := labels.FromStrings("series", "other")
	app := db.AppenderV2(ctx)
	firstRef, err := app.Append(0, recreated, 0, 10, 1, nil, nil, storage.AOptions{})
	require.NoError(t, err)
	for _, ts := range []int64{10, 3 * chunkRange, 6 * chunkRange} {
		_, err := app.Append(0, other, 0, ts, 1, nil, nil, storage.AOptions{})
		require.NoError(t, err)
	}
	require.NoError(t, app.Commit())
	require.NoError(t, db.Compact(ctx))
	require.Nil(t, db.head.series.getByHash(recreated.Hash(), recreated))

	// The series gets a sample again, under a new reference, and the process crashes.
	const sampleTime = 6*chunkRange + 100
	app = db.AppenderV2(ctx)
	secondRef, err := app.Append(0, recreated, 0, sampleTime, 1, nil, nil, storage.AOptions{})
	require.NoError(t, err)
	require.NoError(t, app.Commit())
	require.NotEqual(t, firstRef, secondRef)
	dir := db.Dir()
	db.head.opts.EnableMemorySnapshotOnShutdown = false
	require.NoError(t, db.Close())

	// The second process replays the WAL, which maps the second reference onto the first, and
	// stops with a snapshot.
	db, err = Open(dir, nil, nil, opts, nil)
	require.NoError(t, err)
	_, ok := db.head.getWALExpiry(chunks.HeadSeriesRef(secondRef))
	require.True(t, ok, "WAL replay must keep the duplicate record through an expiry")
	require.NoError(t, db.Close())

	// The third process starts from the snapshot, checkpoints the WAL below the sample, and crashes.
	db, err = Open(dir, nil, nil, opts, nil)
	require.NoError(t, err)
	db.DisableCompactions()
	for range 10 {
		db.head.lastWALTruncationTime.Store(0)
		require.NoError(t, db.head.truncateWAL(sampleTime-50))
	}
	db.head.opts.EnableMemorySnapshotOnShutdown = false
	require.NoError(t, db.Close())

	// The next process replays the WAL alone.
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
	for _, kind := range []string{"series", "samples"} {
		require.Zero(t, prom_testutil.ToFloat64(db.head.metrics.walReplayUnknownRefsTotal.WithLabelValues(kind)), kind)
	}
}
