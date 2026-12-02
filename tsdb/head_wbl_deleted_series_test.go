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
	"github.com/prometheus/prometheus/tsdb/record"
	"github.com/prometheus/prometheus/tsdb/wlog"
)

// TestWBLReplay_FindsSeriesGarbageCollectedAfterOOOCompaction covers a series with only
// out-of-order data, which the out-of-order compaction writes to a block and the head GC then
// deletes. The compaction cuts the WBL before it m-maps the out-of-order head chunks, so a sample
// appended in between is in the block and in the WBL segment that the compaction keeps. A restart
// must find the series of that record: after a WAL checkpoint, or from a chunk snapshot.
func TestWBLReplay_FindsSeriesGarbageCollectedAfterOOOCompaction(t *testing.T) {
	for name, snapshot := range map[string]bool{"WAL checkpoint": false, "chunk snapshot": true} {
		t.Run(name, func(t *testing.T) {
			const chunkRange = 1000
			ctx := context.Background()
			opts := DefaultOptions()
			opts.MinBlockDuration = chunkRange
			opts.MaxBlockDuration = chunkRange
			opts.OutOfOrderTimeWindow = 10 * chunkRange
			opts.EnableMemorySnapshotOnShutdown = snapshot

			db := newTestDB(t, withOpts(opts))
			db.DisableCompactions()
			ooo := labels.FromStrings("series", "ooo")
			other := labels.FromStrings("series", "other")

			app := db.AppenderV2(ctx)
			_, err := app.Append(0, other, 0, 10, 1, nil, nil, storage.AOptions{})
			require.NoError(t, err)
			_, err = app.Append(0, other, 0, 3*chunkRange, 1, nil, nil, storage.AOptions{})
			require.NoError(t, err)
			require.NoError(t, app.Commit())
			require.NoError(t, db.Compact(ctx))

			app = db.AppenderV2(ctx)
			oooRef, err := app.Append(0, ooo, 0, 500, 1, nil, nil, storage.AOptions{})
			require.NoError(t, err)
			require.NoError(t, app.Commit())

			require.NoError(t, db.CompactOOOHead(ctx))
			require.Nil(t, db.head.series.getByHash(ooo.Hash(), ooo), "the head GC must delete the series")

			// The record of a sample appended between the WBL cut and the m-mapping of its chunk.
			var enc record.Encoder
			require.NoError(t, db.head.wbl.Log(enc.Samples([]record.RefSample{{Ref: chunks.HeadSeriesRef(oooRef), T: 500, V: 1}}, nil)))

			if !snapshot {
				// WAL checkpoints with a mint past the series' expiry, until one covers its series record.
				_, firstCheckpoint, err := wlog.LastCheckpoint(db.head.wal.Dir())
				if err != nil {
					firstCheckpoint = -1
				}
				for i := 0; i < 10; i++ {
					db.head.lastWALTruncationTime.Store(0)
					require.NoError(t, db.head.truncateWAL(5*chunkRange))
				}
				_, lastCheckpoint, err := wlog.LastCheckpoint(db.head.wal.Dir())
				require.NoError(t, err)
				require.Greater(t, lastCheckpoint, firstCheckpoint)
			}

			dir := db.Dir()
			require.NoError(t, db.Close())
			db, err = Open(dir, nil, nil, opts, nil)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, db.Close()) })
			for _, kind := range []string{"series", "samples", "mmap_markers"} {
				require.Zero(t, prom_testutil.ToFloat64(db.head.metrics.wblReplayUnknownRefsTotal.WithLabelValues(kind)), kind)
			}
		})
	}
}
