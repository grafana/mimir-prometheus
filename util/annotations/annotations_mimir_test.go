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
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"reflect"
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
