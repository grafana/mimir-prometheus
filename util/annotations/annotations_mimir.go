// Copyright Grafana Labs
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

package annotations

// This file has the parts of this package that are only in mimir-prometheus. They are
// in their own file, so that syncs from upstream conflict with them as little as possible.

import (
	"errors"

	"github.com/prometheus/prometheus/promql/parser/posrange"
)

// Error is an annotation that can be serialized and rebuilt, for example in another
// process. All kinds of annotations in this package implement it, and code outside this
// package can define its own kinds that merge and render like the ones in this package.
type Error interface {
	annoError
	// GetPosition returns the position of the expression that caused the annotation.
	// A negative Start means that the position is unknown, for example because the
	// annotation was rebuilt from a serialized form that did not include it. Render
	// then shows no position.
	GetPosition() posrange.PositionRange
}

var (
	_ Error = (*annoErr)(nil)
	_ Error = (*histogramQuantileForcedMonotonicityErr)(nil)
	_ Error = (*startTimeOverlapErr)(nil)
)

func (e *annoErr) GetPosition() posrange.PositionRange {
	return e.PositionRange
}

func (e *histogramQuantileForcedMonotonicityErr) GetPosition() posrange.PositionRange {
	return e.PositionRange
}

func (e *startTimeOverlapErr) GetPosition() posrange.PositionRange {
	return e.PositionRange
}

// HistogramQuantileForcedMonotonicityDetails holds what a histogram_quantile forced
// monotonicity annotation has accumulated by merging. It is exported so that the
// annotation can be serialized and rebuilt without losing these details.
type HistogramQuantileForcedMonotonicityDetails struct {
	MinTs, MaxTs                  int64
	MinBucket, MaxBucket, MaxDiff float64
	// Count is the number of times the annotation was merged with another one.
	Count int
}

// GetHistogramQuantileForcedMonotonicityDetails returns the details of err, or false
// if err is not a histogram_quantile forced monotonicity annotation.
func GetHistogramQuantileForcedMonotonicityDetails(err error) (HistogramQuantileForcedMonotonicityDetails, bool) {
	var e *histogramQuantileForcedMonotonicityErr
	if !errors.As(err, &e) {
		return HistogramQuantileForcedMonotonicityDetails{}, false
	}
	return HistogramQuantileForcedMonotonicityDetails{
		MinTs:     e.minTs,
		MaxTs:     e.maxTs,
		MinBucket: e.minBucket,
		MaxBucket: e.maxBucket,
		MaxDiff:   e.maxDiff,
		Count:     e.count,
	}, true
}

// NewHistogramQuantileForcedMonotonicityInfoWithDetails rebuilds a histogram_quantile
// forced monotonicity annotation. err must have the same message as the original
// annotation's Error(), and must wrap HistogramQuantileForcedMonotonicityInfo.
func NewHistogramQuantileForcedMonotonicityInfoWithDetails(err error, pos posrange.PositionRange, details HistogramQuantileForcedMonotonicityDetails) error {
	return &histogramQuantileForcedMonotonicityErr{
		PositionRange: pos,
		Err:           err,
		minTs:         details.MinTs,
		maxTs:         details.MaxTs,
		minBucket:     details.MinBucket,
		maxBucket:     details.MaxBucket,
		maxDiff:       details.MaxDiff,
		count:         details.Count,
	}
}
