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

import (
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/prometheus/prometheus/promql/parser/posrange"
)

// TestAllAnnotationKindsImplementError checks that each kind of annotation in this package
// implements Error, so that kinds that an upstream sync adds can be serialized too.
func TestAllAnnotationKindsImplementError(t *testing.T) {
	files, err := filepath.Glob("*.go")
	require.NoError(t, err)
	methods := map[string]map[string]bool{}
	fset := token.NewFileSet()
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, name, nil, 0)
		require.NoError(t, err)
		for _, decl := range f.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Recv == nil {
				continue
			}
			recv := fn.Recv.List[0].Type
			if star, ok := recv.(*ast.StarExpr); ok {
				recv = star.X
			}
			ident, ok := recv.(*ast.Ident)
			if !ok {
				continue
			}
			if methods[ident.Name] == nil {
				methods[ident.Name] = map[string]bool{}
			}
			methods[ident.Name][fn.Name.Name] = true
		}
	}

	errorType := reflect.TypeFor[Error]()
	kinds := 0
	for typeName, m := range methods {
		// Only kinds of annotations have both of these methods.
		if !m["Render"] || !m["Merge"] {
			continue
		}
		kinds++
		for method := range errorType.Methods() {
			require.Truef(t, m[method.Name], "%s doesn't have the method %s of Error", typeName, method.Name)
		}
	}
	require.GreaterOrEqual(t, kinds, 3)
}

func TestHistogramQuantileForcedMonotonicityDetails(t *testing.T) {
	pos := posrange.PositionRange{Start: 3, End: 8}
	query := "lorem ipsum dolor sit amet"

	var annos Annotations
	annos.Add(NewHistogramQuantileForcedMonotonicityInfo("series_1", pos, 1735084800000, 5, 50, 5.5))
	annos.Add(NewHistogramQuantileForcedMonotonicityInfo("series_1", pos, 1703462400000, 10, 100, 10))
	require.Len(t, annos, 1)
	orig := annos.AsErrors()[0]

	details, ok := GetHistogramQuantileForcedMonotonicityDetails(orig)
	require.True(t, ok)
	require.Equal(t, HistogramQuantileForcedMonotonicityDetails{MinTs: 1703462400000, MaxTs: 1735084800000, MinBucket: 5, MaxBucket: 100, MaxDiff: 10, Count: 1}, details)

	_, ok = GetHistogramQuantileForcedMonotonicityDetails(NewHistogramIgnoredInAggregationInfo("sum", pos))
	require.False(t, ok)

	// An annotation rebuilt from its message, position and details renders and merges like the original.
	var origErr Error
	require.ErrorAs(t, orig, &origErr)
	require.Equal(t, pos, origErr.GetPosition())
	rebuilt := NewHistogramQuantileForcedMonotonicityInfoWithDetails(errors.Unwrap(orig), origErr.GetPosition(), details)
	require.ErrorIs(t, rebuilt, HistogramQuantileForcedMonotonicityInfo)
	require.Equal(t, orig.Error(), rebuilt.Error())
	var rebuiltErr Error
	require.ErrorAs(t, rebuilt, &rebuiltErr)
	require.Equal(t, origErr.Render(query), rebuiltErr.Render(query))

	annos.Add(rebuilt)
	require.Len(t, annos, 1)
	_, infos := annos.AsStrings(query, 0, 0)
	require.Equal(t, []string{`PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile) for metric name "series_1", from buckets 5 to 100, with a max diff of 10, over 4 samples from 2023-12-25T00:00:00Z to 2024-12-25T00:00:00Z (1:4)`}, infos)

	// An unknown position is not rendered.
	unknownPos := NewHistogramQuantileForcedMonotonicityInfoWithDetails(errors.Unwrap(orig), posrange.PositionRange{Start: -1, End: -1}, details)
	var unknownPosErr Error
	require.ErrorAs(t, unknownPos, &unknownPosErr)
	require.Equal(t, `PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile) for metric name "series_1", from buckets 5 to 100, with a max diff of 10, over 2 samples from 2023-12-25T00:00:00Z to 2024-12-25T00:00:00Z`, unknownPosErr.Render(query))
}

// testMimirCustomError is like testCustomError, but also implements Error, which the
// upstream test type doesn't.
type testMimirCustomError struct {
	PositionRange   posrange.PositionRange
	Err             error
	Min             []float64
	Max             []float64
	Count           int
	detailsStripped bool
}

func (e *testMimirCustomError) Error() string {
	return e.Err.Error()
}

func (e *testMimirCustomError) Render(query string) string {
	if query == "" || e.detailsStripped {
		return e.Err.Error() + renderPosition(e.PositionRange, query)
	}
	return fmt.Sprintf("%s, %d instances with smallest %g and biggest %g", e.Err, e.Count+1, e.Min[0], e.Max[0]) + renderPosition(e.PositionRange, query)
}

func (e *testMimirCustomError) Unwrap() error {
	return e.Err
}

func (e *testMimirCustomError) GetPosition() posrange.PositionRange {
	return e.PositionRange
}

func (e *testMimirCustomError) WithoutDetails() error {
	stripped := *e
	stripped.detailsStripped = true
	return &stripped
}

func (e *testMimirCustomError) Merge(other error) error {
	o := &testMimirCustomError{}
	ok := errors.As(other, &o)
	if !ok {
		return e.WithoutDetails() // See Error.
	}
	if e.Err.Error() != o.Err.Error() || len(e.Min) != len(o.Min) || len(e.Max) != len(o.Max) {
		return e
	}
	if e.detailsStripped || o.detailsStripped {
		return o.WithoutDetails()
	}
	merged := &testMimirCustomError{
		PositionRange: o.PositionRange,
		Err:           o.Err,
		Min:           slices.Clone(o.Min),
		Max:           slices.Clone(o.Max),
		Count:         o.Count + e.Count + 1,
	}
	for i, aMin := range e.Min {
		merged.Min[i] = min(merged.Min[i], aMin)
	}
	for i, aMax := range e.Max {
		merged.Max[i] = max(merged.Max[i], aMax)
	}
	return merged
}

func newTestMimirCustomWarning(q float64, pos posrange.PositionRange, smallest, largest float64) error {
	testCustomWarning := fmt.Errorf("%w: custom value set to", PromQLWarning)
	return &testMimirCustomError{
		PositionRange: pos,
		Err:           fmt.Errorf("%w %g", testCustomWarning, q),
		Min:           []float64{smallest},
		Max:           []float64{largest},
	}
}

func TestAnnotations_WithoutDetails(t *testing.T) {
	pos := posrange.PositionRange{Start: 3, End: 8}
	query := "lorem ipsum dolor sit amet"
	hqInfo := `PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile) for metric name "series_1" (1:4)`

	var annos Annotations
	annos.Add(NewInvalidRatioWarning(1.1, 100, pos))
	annos.Add(newTestMimirCustomWarning(1.5, pos, 12, 14))
	annos.Add(newTestMimirCustomWarning(1.5, pos, 10, 20))
	annos.Add(NewStartTimeOverlapWarning("test_metric", pos))
	annos.Add(NewStartTimeOverlapWarning("test_metric", pos))
	annos.Add(NewHistogramQuantileForcedMonotonicityInfo("series_1", pos, 1735084800000, 5, 50, 5.5))
	annos.Add(NewHistogramQuantileForcedMonotonicityInfo("series_1", pos, 1703462400000, 10, 100, 10))

	annos.WithoutDetails()
	expectedWarnings := []string{
		"PromQL warning: ratio value should be between -1 and 1, got 1.1, capping to 100 (1:4)",
		"PromQL warning: custom value set to 1.5 (1:4)",
		`PromQL warning: sample has start time that overlaps with previous sample timestamp for metric "test_metric" (1:4)`,
	}
	warnings, infos := annos.AsStrings(query, 0, 0)
	require.ElementsMatch(t, expectedWarnings, warnings)
	require.Equal(t, []string{hqInfo}, infos)

	// Annotations merged with annotations without details also have no details.
	annos.Add(NewHistogramQuantileForcedMonotonicityInfo("series_1", pos, 1733011200000, 2.5, 75, 7.5))
	annos.Add(NewStartTimeOverlapWarning("test_metric", pos))
	annos.Add(newTestMimirCustomWarning(1.5, pos, 5, 15))
	warnings, infos = annos.AsStrings(query, 0, 0)
	require.ElementsMatch(t, expectedWarnings, warnings)
	require.Equal(t, []string{hqInfo}, infos)

	var withDetails Annotations
	withDetails.Add(NewHistogramQuantileForcedMonotonicityInfo("series_1", pos, 1733011200000, 2.5, 75, 7.5))
	withDetails.Add(NewStartTimeOverlapWarning("test_metric", pos))
	withDetails.Add(NewStartTimeOverlapWarning("test_metric", pos))
	withDetails.Add(newTestMimirCustomWarning(1.5, pos, 5, 15))
	withDetails.Merge(annos)
	warnings, infos = withDetails.AsStrings(query, 0, 0)
	require.ElementsMatch(t, expectedWarnings, warnings)
	require.Equal(t, []string{hqInfo}, infos)
}

func TestAnnotations_MergeWithAnotherTypeOfTheSameAnnotation(t *testing.T) {
	pos := posrange.PositionRange{Start: 3, End: 8}
	query := "lorem ipsum dolor sit amet"

	testCases := map[string]struct {
		withDetails func() error
		expected    string
	}{
		"histogram_quantile forced monotonicity": {
			withDetails: func() error {
				return NewHistogramQuantileForcedMonotonicityInfo("series_1", pos, 1735084800000, 5, 50, 5.5)
			},
			expected: `PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile) for metric name "series_1" (1:4)`,
		},
		"start time overlap": {
			withDetails: func() error { return NewStartTimeOverlapWarning("test_metric", pos) },
			expected:    `PromQL warning: sample has start time that overlaps with previous sample timestamp for metric "test_metric" (1:4)`,
		},
		"kind defined outside this package": {
			withDetails: func() error { return newTestMimirCustomWarning(1.5, pos, 12, 14) },
			expected:    "PromQL warning: custom value set to 1.5 (1:4)",
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			// The same annotation, but of another type, for example rebuilt from its message by a
			// process that doesn't know its type. Its details are not known.
			withoutType := &annoErr{PositionRange: pos, Err: errors.New(tc.withDetails().Error())}

			var annos Annotations
			annos.Add(withoutType)
			annos.Add(tc.withDetails())
			annos.Add(tc.withDetails())

			warnings, infos := annos.AsStrings(query, 0, 0)
			require.Equal(t, []string{tc.expected}, append(warnings, infos...))
		})
	}
}

func TestAnnotations_MergeKeepsKnownPosition(t *testing.T) {
	pos := posrange.PositionRange{Start: 3, End: 8}
	unknown := posrange.PositionRange{Start: -1, End: -1}
	query := "lorem ipsum dolor sit amet"

	testCases := map[string]struct {
		annotation func(pos posrange.PositionRange) error
		expected   string
	}{
		"histogram_quantile forced monotonicity": {
			annotation: func(pos posrange.PositionRange) error {
				return NewHistogramQuantileForcedMonotonicityInfo("series_1", pos, 1735084800000, 5, 50, 5.5)
			},
			expected: `PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile) for metric name "series_1", from buckets 5 to 50, with a max diff of 5.5, over 2 samples from 2024-12-25T00:00:00Z to 2024-12-25T00:00:00Z (1:4)`,
		},
		"histogram_quantile forced monotonicity without details": {
			annotation: func(pos posrange.PositionRange) error {
				anno, _ := errors.AsType[Error](NewHistogramQuantileForcedMonotonicityInfo("series_1", pos, 1735084800000, 5, 50, 5.5))
				return anno.WithoutDetails()
			},
			expected: `PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile) for metric name "series_1" (1:4)`,
		},
		"start time overlap": {
			annotation: func(pos posrange.PositionRange) error { return NewStartTimeOverlapWarning("test_metric", pos) },
			expected:   `PromQL warning: sample has start time that overlaps with previous sample timestamp for metric "test_metric" (2 occurrences) (1:4)`,
		},
	}

	for name, tc := range testCases {
		for _, order := range []string{"unknown position first", "known position first"} {
			t.Run(name+", "+order, func(t *testing.T) {
				// For example, an annotation from a cache that doesn't store positions.
				parts := []error{tc.annotation(unknown), tc.annotation(pos)}
				if order == "known position first" {
					slices.Reverse(parts)
				}

				var annos Annotations
				for _, part := range parts {
					annos.Add(part)
				}

				warnings, infos := annos.AsStrings(query, 0, 0)
				require.Equal(t, []string{tc.expected}, append(warnings, infos...))
			})
		}
	}
}

func TestAnnotations_MergeSameAnnotationsMoreThanOnce(t *testing.T) {
	pos := posrange.PositionRange{Start: 3, End: 8}
	query := "lorem ipsum dolor sit amet"

	// The annotations of an expression that is evaluated once and used three times.
	var shared Annotations
	shared.Add(newTestMimirCustomWarning(1.5, pos, 12, 14))
	shared.Add(NewStartTimeOverlapWarning("test_metric", pos))
	shared.Add(NewHistogramQuantileForcedMonotonicityInfo("series_1", pos, 1735084800000, 5, 50, 5.5))
	sharedWarnings, sharedInfos := shared.AsStrings(query, 0, 0)

	var total Annotations
	for range 3 {
		total.Merge(shared)
	}

	warnings, infos := total.AsStrings(query, 0, 0)
	require.ElementsMatch(t, []string{
		"PromQL warning: custom value set to 1.5, 3 instances with smallest 12 and biggest 14 (1:4)",
		`PromQL warning: sample has start time that overlaps with previous sample timestamp for metric "test_metric" (3 occurrences) (1:4)`,
	}, warnings)
	require.Equal(t, []string{
		`PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile) for metric name "series_1", from buckets 5 to 50, with a max diff of 5.5, over 3 samples from 2024-12-25T00:00:00Z to 2024-12-25T00:00:00Z (1:4)`,
	}, infos)

	// Merging doesn't change the shared annotations.
	warnings, infos = shared.AsStrings(query, 0, 0)
	require.ElementsMatch(t, sharedWarnings, warnings)
	require.Equal(t, sharedInfos, infos)
}
