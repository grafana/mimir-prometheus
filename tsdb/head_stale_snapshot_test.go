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
	"github.com/prometheus/prometheus/tsdb/record"
	"github.com/prometheus/prometheus/tsdb/wlog"
)

// TestChunkSnapshot_StaleSnapshotDoesNotDeclareSeriesMissingFromTheWAL covers a chunk snapshot that
// a process loads and then outlives without writing another one, as when it crashes, after a WAL
// checkpoint dropped the series record of a series in the snapshot, and the series got a sample
// again under a new reference. A restart must not load the stale snapshot: the replay of the WAL
// would map the new reference onto the snapshot's, so that the series is in the head under a
// reference that no series record in the WAL declares, and the WAL replay that follows the next
// restart without a snapshot would find its samples as unknown series references.
func TestChunkSnapshot_StaleSnapshotDoesNotDeclareSeriesMissingFromTheWAL(t *testing.T) {
	const chunkRange = 1000
	ctx := context.Background()
	opts := DefaultOptions()
	opts.MinBlockDuration = chunkRange
	opts.MaxBlockDuration = chunkRange
	opts.EnableMemorySnapshotOnShutdown = true

	db := newTestDB(t, withOpts(opts))
	db.DisableCompactions()
	dropped := labels.FromStrings("series", "dropped")
	other := labels.FromStrings("series", "other")
	app := db.AppenderV2(ctx)
	_, err := app.Append(0, dropped, 0, 10, 1, nil, nil, storage.AOptions{})
	require.NoError(t, err)
	_, err = app.Append(0, other, 0, 10, 1, nil, nil, storage.AOptions{})
	require.NoError(t, err)
	require.NoError(t, app.Commit())
	dir := db.Dir()
	require.NoError(t, db.Close())

	// The second process loads the snapshot, garbage collects the series, and a WAL checkpoint drops
	// its series record. It crashes, without writing a snapshot.
	db, err = Open(dir, nil, nil, opts, nil)
	require.NoError(t, err)
	db.DisableCompactions()
	app = db.AppenderV2(ctx)
	for _, ts := range []int64{3 * chunkRange, 6 * chunkRange} {
		_, err := app.Append(0, other, 0, ts, 1, nil, nil, storage.AOptions{})
		require.NoError(t, err)
	}
	require.NoError(t, app.Commit())
	require.NoError(t, db.Compact(ctx))
	require.Nil(t, db.head.series.getByHash(dropped.Hash(), dropped))
	for range 10 {
		db.head.lastWALTruncationTime.Store(0)
		require.NoError(t, db.head.truncateWAL(6*chunkRange+100))
	}
	checkpoint, _, err := wlog.LastCheckpoint(db.head.wal.Dir())
	require.NoError(t, err)
	for _, rec := range readTestWAL(t, checkpoint) {
		if series, ok := rec.([]record.RefSeries); ok {
			for _, s := range series {
				require.False(t, labels.Equal(dropped, s.Labels), "the checkpoint must drop the series record")
			}
		}
	}
	// The series gets a sample again, under a new reference.
	app = db.AppenderV2(ctx)
	_, err = app.Append(0, dropped, 0, 6*chunkRange+200, 1, nil, nil, storage.AOptions{})
	require.NoError(t, err)
	require.NoError(t, app.Commit())
	db.head.opts.EnableMemorySnapshotOnShutdown = false
	require.NoError(t, db.Close())

	// The third process writes a sample of the series, and crashes too.
	db, err = Open(dir, nil, nil, opts, nil)
	require.NoError(t, err)
	db.DisableCompactions()
	app = db.AppenderV2(ctx)
	_, err = app.Append(0, dropped, 0, 7*chunkRange, 1, nil, nil, storage.AOptions{})
	require.NoError(t, err)
	require.NoError(t, app.Commit())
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
