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
	"github.com/prometheus/prometheus/tsdb/wlog"
)

// TestWALCheckpoint_KeepsSeriesRecordOfGarbageCollectedOOOSeries covers a series with only an
// out-of-order sample, which the out-of-order compaction writes to a block and the head GC then
// deletes, while another series with only out-of-order data stays in the head, so that the lowest
// in-order time of the head's series is undefined. The WAL holds the deleted series' sample, so a
// WAL checkpoint with a mint at or below the sample's timestamp must keep its series record too.
func TestWALCheckpoint_KeepsSeriesRecordOfGarbageCollectedOOOSeries(t *testing.T) {
	const chunkRange = 1000
	ctx := context.Background()
	opts := DefaultOptions()
	opts.MinBlockDuration = chunkRange
	opts.MaxBlockDuration = chunkRange
	opts.OutOfOrderTimeWindow = 10 * chunkRange

	db := newTestDB(t, withOpts(opts))
	db.DisableCompactions()
	other := labels.FromStrings("series", "other")
	compacted := labels.FromStrings("series", "compacted")
	kept := labels.FromStrings("series", "kept")

	app := db.AppenderV2(ctx)
	for _, ts := range []int64{10, 3 * chunkRange, 6 * chunkRange} {
		_, err := app.Append(0, other, 0, ts, 1, nil, nil, storage.AOptions{})
		require.NoError(t, err)
	}
	require.NoError(t, app.Commit())
	require.NoError(t, db.Compact(ctx))
	require.Greater(t, db.head.MinTime(), int64(5*chunkRange+300))

	// Out of order, since it's below the appendable window of the head.
	const sampleTime = 5*chunkRange + 200
	app = db.AppenderV2(ctx)
	compactedRef, err := app.Append(0, compacted, 0, sampleTime, 1, nil, nil, storage.AOptions{})
	require.NoError(t, err)
	require.NoError(t, app.Commit())

	// A series created while the out-of-order compaction runs keeps only out-of-order data in the head.
	db.compactOOOHeadTestingCallback = func() {
		app := db.AppenderV2(ctx)
		_, err := app.Append(0, kept, 0, sampleTime+100, 1, nil, nil, storage.AOptions{})
		require.NoError(t, err)
		require.NoError(t, app.Commit())
	}
	require.NoError(t, db.CompactOOOHead(ctx))
	require.Nil(t, db.head.series.getByHash(compacted.Hash(), compacted), "the head GC must delete the compacted series")
	require.NotNil(t, db.head.series.getByHash(kept.Hash(), kept))

	// The next out-of-order compaction truncates the WBL segments that could hold records of the
	// deleted series, but the WAL still holds its sample.
	require.NoError(t, db.CompactOOOHead(ctx))
	require.NotContains(t, db.head.wblDeletedSeries, chunks.HeadSeriesRef(compactedRef))

	// WAL checkpoints with a mint below the sample, until one covers the series record.
	_, firstCheckpoint, err := wlog.LastCheckpoint(db.head.wal.Dir())
	if err != nil {
		firstCheckpoint = -1
	}
	for range 10 {
		db.head.lastWALTruncationTime.Store(0)
		require.NoError(t, db.head.truncateWAL(sampleTime-100))
	}
	_, lastCheckpoint, err := wlog.LastCheckpoint(db.head.wal.Dir())
	require.NoError(t, err)
	require.Greater(t, lastCheckpoint, firstCheckpoint)

	dir := db.Dir()
	require.NoError(t, db.Close())
	db, err = Open(dir, nil, nil, opts, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	for _, kind := range []string{"series", "samples"} {
		require.Zero(t, prom_testutil.ToFloat64(db.head.metrics.walReplayUnknownRefsTotal.WithLabelValues(kind)), kind)
	}
}

// TestWALCheckpoint_KeepsSeriesRecordOfSeriesDeletedAfterItsOOOChunks covers a series with an
// out-of-order sample newer than its in-order data, as when a sample ahead of the clock moved the
// head's max time forward. The out-of-order compaction removes the series' out-of-order chunks, but
// the series stays in the head for its in-order data, until a later head truncation deletes it. The
// WAL holds its out-of-order sample, so a WAL checkpoint with a mint at or below the sample's
// timestamp must keep its series record.
func TestWALCheckpoint_KeepsSeriesRecordOfSeriesDeletedAfterItsOOOChunks(t *testing.T) {
	const chunkRange = 1000
	ctx := context.Background()
	opts := DefaultOptions()
	opts.MinBlockDuration = chunkRange
	opts.MaxBlockDuration = chunkRange
	opts.OutOfOrderTimeWindow = 10 * chunkRange

	db := newTestDB(t, withOpts(opts))
	db.DisableCompactions()
	other := labels.FromStrings("series", "other")
	deleted := labels.FromStrings("series", "deleted")
	kept := labels.FromStrings("series", "kept")

	app := db.AppenderV2(ctx)
	for _, ts := range []int64{10, 3 * chunkRange, 6 * chunkRange} {
		_, err := app.Append(0, other, 0, ts, 1, nil, nil, storage.AOptions{})
		require.NoError(t, err)
	}
	require.NoError(t, app.Commit())
	require.NoError(t, db.Compact(ctx))
	headMint := db.head.MinTime()

	// In-order data of the series, then a sample of another series far ahead.
	app = db.AppenderV2(ctx)
	deletedRef, err := app.Append(0, deleted, 0, headMint+100, 1, nil, nil, storage.AOptions{})
	require.NoError(t, err)
	_, err = app.Append(0, other, 0, 9*chunkRange, 1, nil, nil, storage.AOptions{})
	require.NoError(t, err)
	require.NoError(t, app.Commit())

	// An out-of-order sample of the series, newer than its in-order data.
	const oooTime = 7 * chunkRange
	app = db.AppenderV2(ctx)
	_, err = app.Append(deletedRef, deleted, 0, oooTime, 1, nil, nil, storage.AOptions{})
	require.NoError(t, err)
	require.NoError(t, app.Commit())

	// The out-of-order compaction removes the series' out-of-order chunks. A series created
	// meanwhile keeps only out-of-order data in the head.
	db.compactOOOHeadTestingCallback = func() {
		app := db.AppenderV2(ctx)
		_, err := app.Append(0, kept, 0, oooTime+100, 1, nil, nil, storage.AOptions{})
		require.NoError(t, err)
		require.NoError(t, app.Commit())
	}
	require.NoError(t, db.CompactOOOHead(ctx))
	s := db.head.series.getByID(chunks.HeadSeriesRef(deletedRef))
	require.NotNil(t, s, "the series must stay in the head for its in-order data")
	require.Nil(t, s.ooo)

	// A head truncation, as an early compaction does, deletes the series, and WAL checkpoints with
	// a mint below the out-of-order sample follow.
	require.NoError(t, db.head.truncateMemory(oooTime-500))
	require.Nil(t, db.head.series.getByID(chunks.HeadSeriesRef(deletedRef)))
	_, firstCheckpoint, err := wlog.LastCheckpoint(db.head.wal.Dir())
	if err != nil {
		firstCheckpoint = -1
	}
	for range 10 {
		db.head.lastWALTruncationTime.Store(0)
		require.NoError(t, db.head.truncateWAL(oooTime-500))
	}
	_, lastCheckpoint, err := wlog.LastCheckpoint(db.head.wal.Dir())
	require.NoError(t, err)
	require.Greater(t, lastCheckpoint, firstCheckpoint)

	dir := db.Dir()
	require.NoError(t, db.Close())
	db, err = Open(dir, nil, nil, opts, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	for _, kind := range []string{"series", "samples"} {
		require.Zero(t, prom_testutil.ToFloat64(db.head.metrics.walReplayUnknownRefsTotal.WithLabelValues(kind)), kind)
	}
}
