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

// TestHeadAppender_SamplesOfSeriesCreatedByAnotherAppenderSurviveReplay covers two appenders that
// append to the same new series concurrently: the first creates the series, the second finds it
// in the head and commits first. The series record is only written by the appender that created
// the series, when it commits, so the second appender's samples precede the record in the WAL.
// WAL replay must still attribute them to the series.
func TestHeadAppender_SamplesOfSeriesCreatedByAnotherAppenderSurviveReplay(t *testing.T) {
	for _, creatorCommits := range []bool{true, false} {
		name := "creator commits after the other appender"
		if !creatorCommits {
			name = "creator rolls back after the other appender"
		}
		t.Run(name, func(t *testing.T) {
			db := newTestDB(t)
			db.DisableCompactions()
			lset := labels.FromStrings("__name__", "metric", "series", "1")

			creator := db.AppenderV2(context.Background())
			_, err := creator.Append(0, lset, 0, 100, 1, nil, nil, storage.AOptions{})
			require.NoError(t, err)

			other := db.AppenderV2(context.Background())
			_, err = other.Append(0, lset, 0, 200, 2, nil, nil, storage.AOptions{})
			require.NoError(t, err)
			require.NoError(t, other.Commit())

			if creatorCommits {
				require.NoError(t, creator.Commit())
			} else {
				require.NoError(t, creator.Rollback())
			}

			opts := db.opts
			require.NoError(t, db.Close())
			reopened, err := Open(db.Dir(), nil, nil, opts, nil)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, reopened.Close()) })

			for _, kind := range []string{"samples", "series", "found_series"} {
				require.Zero(t, prom_testutil.ToFloat64(reopened.head.metrics.walReplayUnknownRefsTotal.WithLabelValues(kind)), kind)
			}

			q, err := reopened.Querier(0, 1000)
			require.NoError(t, err)
			got := query(t, q, labels.MustNewMatcher(labels.MatchEqual, "series", "1"))
			require.Equal(t, map[string][]chunks.Sample{lset.String(): {sample{t: 200, f: 2}}}, got,
				"the other appender's committed sample must survive the replay")
		})
	}
}
