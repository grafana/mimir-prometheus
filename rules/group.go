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

package rules

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"
	"time"
	"unique"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/model"
	"github.com/prometheus/common/promslog"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.uber.org/atomic"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/metadata"
	"github.com/prometheus/prometheus/model/timestamp"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/schema"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
)

type trackedSeries struct {
	labels   labels.Labels
	metadata unique.Handle[metadata.Metadata]
}

// Group is a set of rules that have a logical relation.
type Group struct {
	name                  string
	file                  string
	interval              time.Duration
	queryOffset           *time.Duration
	limit                 int
	rules                 []Rule
	sourceTenants         []string
	seriesInPreviousEval  []map[string]trackedSeries // One per Rule.
	staleSeries           map[string]trackedSeries
	recordingRules        map[string][]int
	alertingRules         map[string][]int
	opts                  *ManagerOptions
	mtx                   sync.Mutex
	evaluationTime        time.Duration // Time it took to evaluate the group.
	evaluationRuleTimeSum time.Duration // Sum of time it took to evaluate each rule in the group.
	lastEvaluation        time.Time     // Wall-clock time of most recent evaluation.
	lastEvalTimestamp     time.Time     // Time slot used for most recent evaluation.

	shouldRestore bool

	markStale   bool
	done        chan struct{}
	terminated  chan struct{}
	managerDone chan struct{}

	logger *slog.Logger

	metrics *Metrics

	// Rule group evaluation iteration function,
	// defaults to DefaultEvalIterationFunc.
	evalIterationFunc GroupEvalIterationFunc

	operatorControllableErrorClassifier OperatorControllableErrorClassifier

	appOpts                       storage.AOptions
	alignEvaluationTimeOnInterval bool
}

// GroupEvalIterationFunc is used to implement and extend rule group
// evaluation iteration logic. It is configured in Group.evalIterationFunc,
// and periodically invoked at each group evaluation interval to
// evaluate the rules in the group at that point in time.
// DefaultEvalIterationFunc is the default implementation.
type GroupEvalIterationFunc func(ctx context.Context, g *Group, evalTimestamp time.Time)

type GroupOptions struct {
	Name, File                    string
	Interval                      time.Duration
	Limit                         int
	Rules                         []Rule
	SourceTenants                 []string
	ShouldRestore                 bool
	Opts                          *ManagerOptions
	QueryOffset                   *time.Duration
	done                          chan struct{}
	EvalIterationFunc             GroupEvalIterationFunc
	AlignEvaluationTimeOnInterval bool
}

// NewGroup makes a new Group with the given name, options, and rules.
func NewGroup(o GroupOptions) *Group {
	opts := o.Opts
	if opts == nil {
		opts = &ManagerOptions{}
	}
	metrics := opts.Metrics
	if metrics == nil {
		metrics = NewGroupMetrics(opts.Registerer)
	}

	key := GroupKey(o.File, o.Name)
	metrics.IterationsMissed.WithLabelValues(key)
	metrics.IterationsScheduled.WithLabelValues(key)
	metrics.EvalTotal.WithLabelValues(key)
	metrics.EvalFailures.WithLabelValues(key, "user")
	metrics.EvalFailures.WithLabelValues(key, "operator")
	metrics.GroupLastEvalTime.WithLabelValues(key)
	metrics.GroupLastDuration.WithLabelValues(key)
	metrics.GroupLastRuleDurationSum.WithLabelValues(key)
	metrics.GroupRules.WithLabelValues(key).Set(float64(len(o.Rules)))
	metrics.GroupSamples.WithLabelValues(key)
	metrics.GroupInterval.WithLabelValues(key).Set(o.Interval.Seconds())

	evalIterationFunc := o.EvalIterationFunc
	if evalIterationFunc == nil {
		evalIterationFunc = DefaultEvalIterationFunc
	}

	if opts.Logger == nil {
		opts.Logger = promslog.NewNopLogger()
	}

	// Alert rules always set alertname. Recording rules can produce either
	// reserved metric with arbitrary labels, including alertname.
	recordings, alerts := make(map[string][]int), make(map[string][]int)
	for i, rule := range o.Rules {
		index := recordings
		if _, ok := rule.(*AlertingRule); ok {
			index = alerts
		}
		index[rule.Name()] = append(index[rule.Name()], i)
	}

	return &Group{
		recordingRules:                      recordings,
		alertingRules:                       alerts,
		name:                                o.Name,
		file:                                o.File,
		interval:                            o.Interval,
		queryOffset:                         o.QueryOffset,
		limit:                               o.Limit,
		rules:                               o.Rules,
		shouldRestore:                       o.ShouldRestore,
		opts:                                opts,
		sourceTenants:                       o.SourceTenants,
		seriesInPreviousEval:                make([]map[string]trackedSeries, len(o.Rules)),
		done:                                make(chan struct{}),
		managerDone:                         o.done,
		terminated:                          make(chan struct{}),
		logger:                              opts.Logger.With("file", o.File, "group", o.Name),
		metrics:                             metrics,
		evalIterationFunc:                   evalIterationFunc,
		appOpts:                             storage.AOptions{RejectOutOfOrder: true},
		alignEvaluationTimeOnInterval:       o.AlignEvaluationTimeOnInterval,
		operatorControllableErrorClassifier: opts.OperatorControllableErrorClassifier,
	}
}

// Name returns the group name.
func (g *Group) Name() string { return g.name }

// File returns the group's file.
func (g *Group) File() string { return g.file }

// Rules returns the group's rules.
func (g *Group) Rules(matcherSets ...[]*labels.Matcher) []Rule {
	if len(matcherSets) == 0 {
		return g.rules
	}
	var rules []Rule
	for _, rule := range g.rules {
		if matchesMatcherSets(matcherSets, rule.Labels()) {
			rules = append(rules, rule)
		}
	}
	return rules
}

func matches(lbls labels.Labels, matchers ...*labels.Matcher) bool {
	for _, m := range matchers {
		if v := lbls.Get(m.Name); !m.Matches(v) {
			return false
		}
	}
	return true
}

// matchesMatcherSets ensures all matches in each matcher set are ANDed and the set of those is ORed.
func matchesMatcherSets(matcherSets [][]*labels.Matcher, lbls labels.Labels) bool {
	if len(matcherSets) == 0 {
		return true
	}

	var ok bool
	for _, matchers := range matcherSets {
		if matches(lbls, matchers...) {
			ok = true
		}
	}
	return ok
}

// Queryable returns the group's queryable.
func (g *Group) Queryable() storage.Queryable { return g.opts.Queryable }

// Context returns the group's context.
func (g *Group) Context() context.Context { return g.opts.Context }

// Interval returns the group's interval.
func (g *Group) Interval() time.Duration { return g.interval }

// Limit returns the group's limit.
func (g *Group) Limit() int { return g.limit }

// SourceTenants returns the source tenants for the group.
// If it's empty or nil, then the owning user/tenant is considered to be the source tenant.
func (g *Group) SourceTenants() []string { return g.sourceTenants }

func (g *Group) Logger() *slog.Logger { return g.logger }

func (g *Group) run(ctx context.Context) {
	defer close(g.terminated)

	// Wait an initial amount to have consistently slotted intervals.
	evalTimestamp := g.EvalTimestamp(time.Now().UnixNano()).Add(g.interval)
	select {
	case <-time.After(time.Until(evalTimestamp)):
	case <-g.done:
		return
	}

	ctx = promql.NewOriginContext(ctx, map[string]any{
		"ruleGroup": map[string]string{
			"file": g.File(),
			"name": g.Name(),
		},
	})

	// The assumption here is that since the ticker was started after having
	// waited for `evalTimestamp` to pass, the ticks will trigger soon
	// after each `evalTimestamp + N * g.interval` occurrence.
	tick := time.NewTicker(g.interval)
	defer tick.Stop()

	defer func() {
		if !g.markStale {
			return
		}
		go func(now time.Time) {
			for _, rule := range g.seriesInPreviousEval {
				g.queueStaleSeries(rule)
			}
			// That can be garbage collected at this point.
			g.seriesInPreviousEval = nil
			// Wait for 2 intervals to give the opportunity to renamed rules
			// to insert new series in the tsdb. At this point if there is a
			// renamed rule, it should already be started.
			select {
			case <-g.managerDone:
			case <-time.After(2 * g.interval):
				g.cleanupStaleSeries(ctx, now, g.QueryOffset(), g.staleSeries)
			}
		}(time.Now())
	}()

	g.evalIterationFunc(ctx, g, evalTimestamp)
	if g.shouldRestore {
		// If we have to restore, we wait for another Eval to finish.
		// The reason behind this is, during first eval (or before it)
		// we might not have enough data scraped, and recording rules would not
		// have updated the latest values, on which some alerts might depend.
		select {
		case <-g.done:
			return
		case <-tick.C:
			missed := (time.Since(evalTimestamp) / g.interval) - 1
			if missed > 0 {
				g.metrics.IterationsMissed.WithLabelValues(GroupKey(g.file, g.name)).Add(float64(missed))
				g.metrics.IterationsScheduled.WithLabelValues(GroupKey(g.file, g.name)).Add(float64(missed))
			}
			evalTimestamp = evalTimestamp.Add((missed + 1) * g.interval)
			g.evalIterationFunc(ctx, g, evalTimestamp)
		}

		g.RestoreForState(time.Now())
	}

	for {
		select {
		case <-g.done:
			return
		default:
			select {
			case <-g.done:
				return
			case <-tick.C:
				missed := (time.Since(evalTimestamp) / g.interval) - 1
				if missed > 0 {
					g.metrics.IterationsMissed.WithLabelValues(GroupKey(g.file, g.name)).Add(float64(missed))
					g.metrics.IterationsScheduled.WithLabelValues(GroupKey(g.file, g.name)).Add(float64(missed))
				}
				evalTimestamp = evalTimestamp.Add((missed + 1) * g.interval)

				g.evalIterationFunc(ctx, g, evalTimestamp)
			}
		}
	}
}

func (g *Group) stopAsync() {
	close(g.done)
}

func (g *Group) waitStopped() {
	<-g.terminated
}

func (g *Group) stop() {
	g.stopAsync()
	g.waitStopped()
}

func (g *Group) hash() uint64 {
	l := labels.New(
		labels.Label{Name: "name", Value: g.name},
		labels.Label{Name: "file", Value: g.file},
	)
	return l.Hash()
}

// AlertingRules returns the list of the group's alerting rules.
func (g *Group) AlertingRules() []*AlertingRule {
	g.mtx.Lock()
	defer g.mtx.Unlock()

	var alerts []*AlertingRule
	for _, rule := range g.rules {
		if alertingRule, ok := rule.(*AlertingRule); ok {
			alerts = append(alerts, alertingRule)
		}
	}
	slices.SortFunc(alerts, func(a, b *AlertingRule) int {
		if a.State() == b.State() {
			return strings.Compare(a.Name(), b.Name())
		}
		return int(b.State() - a.State())
	})
	return alerts
}

// HasAlertingRules returns true if the group contains at least one AlertingRule.
func (g *Group) HasAlertingRules() bool {
	g.mtx.Lock()
	defer g.mtx.Unlock()

	for _, rule := range g.rules {
		if _, ok := rule.(*AlertingRule); ok {
			return true
		}
	}
	return false
}

// GetEvaluationTime returns the time in seconds it took to evaluate the rule group.
func (g *Group) GetEvaluationTime() time.Duration {
	g.mtx.Lock()
	defer g.mtx.Unlock()
	return g.evaluationTime
}

// setEvaluationTime sets the time in seconds the last evaluation took.
func (g *Group) setEvaluationTime(dur time.Duration) {
	g.metrics.GroupLastDuration.WithLabelValues(GroupKey(g.file, g.name)).Set(dur.Seconds())

	g.mtx.Lock()
	defer g.mtx.Unlock()
	g.evaluationTime = dur
}

// GetRuleEvaluationTimeSum returns the sum of the time it took to evaluate each rule in the group irrespective of concurrency.
func (g *Group) GetRuleEvaluationTimeSum() time.Duration {
	g.mtx.Lock()
	defer g.mtx.Unlock()
	return g.evaluationRuleTimeSum
}

// updateRuleEvaluationTimeSum updates evaluationRuleTimeSum which is the sum of the time it took to evaluate each rule in the group irrespective of concurrency.
// It collects the times from the rules themselves.
func (g *Group) updateRuleEvaluationTimeSum() {
	var sum time.Duration
	for _, rule := range g.rules {
		sum += rule.GetEvaluationDuration()
	}

	g.metrics.GroupLastRuleDurationSum.WithLabelValues(GroupKey(g.file, g.name)).Set(sum.Seconds())

	g.mtx.Lock()
	defer g.mtx.Unlock()
	g.evaluationRuleTimeSum = sum
}

// GetLastEvaluation returns the time the last evaluation of the rule group took place.
func (g *Group) GetLastEvaluation() time.Time {
	g.mtx.Lock()
	defer g.mtx.Unlock()
	return g.lastEvaluation
}

// setLastEvaluation updates evaluationTimestamp to the timestamp of when the rule group was last evaluated.
func (g *Group) setLastEvaluation(ts time.Time) {
	g.metrics.GroupLastEvalTime.WithLabelValues(GroupKey(g.file, g.name)).Set(float64(ts.UnixNano()) / 1e9)

	g.mtx.Lock()
	defer g.mtx.Unlock()
	g.lastEvaluation = ts
}

// GetLastEvalTimestamp returns the timestamp of the last evaluation.
func (g *Group) GetLastEvalTimestamp() time.Time {
	g.mtx.Lock()
	defer g.mtx.Unlock()
	return g.lastEvalTimestamp
}

// setLastEvalTimestamp updates lastEvalTimestamp to the timestamp of the last evaluation.
func (g *Group) setLastEvalTimestamp(ts time.Time) {
	g.mtx.Lock()
	defer g.mtx.Unlock()
	g.lastEvalTimestamp = ts
}

// EvalTimestamp returns the immediately preceding consistently slotted evaluation time.
func (g *Group) EvalTimestamp(startTime int64) time.Time {
	var offset int64
	if !g.alignEvaluationTimeOnInterval {
		offset = int64(g.hash() % uint64(g.interval))
	}
	var (
		// This group's evaluation times differ from the perfect time intervals by `offset` nanoseconds.
		// But we can only use `% interval` to align with the interval. And `% interval` will always
		// align with the perfect time intervals, instead of this group's. Because of this we add
		// `offset` _after_ aligning with the perfect time interval.
		//
		// There can be cases where adding `offset` to the perfect evaluation time can yield a
		// timestamp in the future, which is not what EvalTimestamp should do.
		// So we subtract one `offset` to make sure that `now - (now % interval) + offset` gives an
		// evaluation time in the past.
		adjNow = startTime - offset

		// Adjust to perfect evaluation intervals.
		base = adjNow - (adjNow % int64(g.interval))

		// Add one offset to randomize the evaluation times of this group.
		next = base + offset
	)

	return time.Unix(0, next).UTC()
}

// CopyState copies the alerting rule and staleness related state from the given group.
//
// Match by rule kind, name and configured labels. Among duplicates, prefer
// unchanged definitions, then unchanged queries, then configuration order.
func (g *Group) CopyState(from *Group) {
	g.evaluationTime = from.evaluationTime
	g.lastEvaluation = from.lastEvaluation
	g.staleSeries = maps.Clone(from.staleSeries)

	type ruleKey struct {
		name, labels string
		alerting     bool
	}
	key := func(r Rule) ruleKey {
		_, alerting := r.(*AlertingRule)
		return ruleKey{r.Name(), r.Labels().String(), alerting}
	}
	type indexes struct{ old, next []int }
	byKey := make(map[ruleKey]*indexes, len(from.rules))
	for i, r := range from.rules {
		k := key(r)
		if byKey[k] == nil {
			byKey[k] = &indexes{}
		}
		byKey[k].old = append(byKey[k].old, i)
	}
	for i, r := range g.rules {
		if idx := byKey[key(r)]; idx != nil {
			idx.next = append(idx.next, i)
		}
	}

	for _, idx := range byKey {
		old, next := idx.old, idx.next
		if len(next) > 0 && (len(old) > 1 || len(next) > 1) {
			old, next = g.copyMatchingRules(from, old, next, Rule.String)
			old, next = g.copyMatchingRules(from, old, next, func(r Rule) string { return r.Query().String() })
		}
		for i, fi := range old {
			if i < len(next) {
				g.copyRuleState(from, fi, next[i])
			} else {
				g.queueStaleSeries(from.seriesInPreviousEval[fi])
			}
		}
	}
}

// copyMatchingRules returns the unmatched indexes in their original order.
// An earlier edit or insertion must not take a later rule's state.
func (g *Group) copyMatchingRules(from *Group, old, next []int, key func(Rule) string) ([]int, []int) {
	if len(old) == 0 || len(next) == 0 {
		return old, next
	}
	byDefinition := make(map[string][]int, len(old))
	for pos, fi := range old {
		definition := key(from.rules[fi])
		byDefinition[definition] = append(byDefinition[definition], pos)
	}
	unmatched := next[:0]
	for _, i := range next {
		definition := key(g.rules[i])
		positions := byDefinition[definition]
		if len(positions) == 0 {
			unmatched = append(unmatched, i)
			continue
		}
		pos := positions[0]
		byDefinition[definition] = positions[1:]
		g.copyRuleState(from, old[pos], i)
		old[pos] = -1
	}
	return slices.DeleteFunc(old, func(i int) bool { return i < 0 }), unmatched
}

func (g *Group) copyRuleState(from *Group, fi, i int) {
	g.seriesInPreviousEval[i] = from.seriesInPreviousEval[fi]
	ar, ok := g.rules[i].(*AlertingRule)
	if !ok {
		return
	}
	far := from.rules[fi].(*AlertingRule)
	// Readers may still hold the old rule. Its mutex cannot protect alerts
	// that the replacement rule updates under a different mutex.
	far.activeMtx.Lock()
	for fp, a := range far.active {
		copied := *a
		ar.active[fp] = &copied
	}
	far.activeMtx.Unlock()
	if far.Restored() {
		ar.SetRestored(true)
	}
}

func (g *Group) queueStaleSeries(series map[string]trackedSeries) {
	if g.staleSeries == nil && len(series) > 0 {
		g.staleSeries = make(map[string]trackedSeries, len(series))
	}
	maps.Copy(g.staleSeries, series)
}

func (g *Group) producers(ls labels.Labels) []int {
	name := ls.Get(labels.MetricName)
	recordings := g.recordingRules[name]
	if name != alertMetricName && name != alertForStateMetricName {
		return recordings
	}
	alertName := ls.Get(labels.AlertName)
	alerts := g.alertingRules[alertName]
	var matched []int
	for _, i := range recordings {
		// RecordingRule.evalWithMetadata unconditionally overwrites labels with rule.labels,
		// so a static alertname that differs from the target series cannot produce it.
		if rr, ok := g.rules[i].(*RecordingRule); ok {
			if configured := rr.labels.Get(labels.AlertName); configured != "" && configured != alertName {
				continue
			}
		}
		matched = append(matched, i)
	}
	if len(matched) == 0 {
		return alerts
	}
	if len(alerts) == 0 {
		return matched
	}
	return slices.Concat(matched, alerts)
}

// Eval runs a single evaluation cycle in which all rules are evaluated sequentially.
// Rules can be evaluated concurrently if the `concurrent-rule-eval` feature flag is enabled.
func (g *Group) Eval(ctx context.Context, ts time.Time) {
	var (
		samplesTotal    atomic.Float64
		ruleQueryOffset = g.QueryOffset()
	)
	ctrl := g.opts.RuleConcurrencyController
	if ctrl == nil {
		ctrl = sequentialRuleEvalController{}
	}
	batches := ctrl.SplitGroupIntoBatches(ctx, g)
	// Batches may run in a different order from the configuration.
	var order []int
	if len(batches) > 0 {
		order = make([]int, len(g.rules))
		pos := 0
		for _, batch := range batches {
			for _, i := range batch {
				order[i] = pos
				pos++
			}
		}
	}

	// Workers only publish losses after commit. Between batches, schedule
	// each marker at its last possible producer, before later readers run.
	lost := make([]map[string]trackedSeries, len(g.rules))
	pending := make(map[int]map[string]trackedSeries)
	schedule := func(series map[string]trackedSeries) {
		for key, prev := range series {
			last := -1
			for _, i := range g.producers(prev.labels) {
				if order == nil {
					last = max(last, i)
				} else if last < 0 || order[i] > order[last] {
					last = i
				}
			}
			if pending[last] == nil {
				pending[last] = make(map[string]trackedSeries)
			}
			pending[last][key] = prev
		}
	}
	schedule(g.staleSeries)
	g.staleSeries = nil
	finish := func(i int) {
		schedule(lost[i])
		lost[i] = nil
		if series := pending[i]; len(series) > 0 {
			g.cleanupStaleSeries(ctx, ts, ruleQueryOffset, series)
			delete(pending, i)
		}
	}
	// Removed outputs have no remaining producer.
	if series := pending[-1]; len(series) > 0 {
		g.cleanupStaleSeries(ctx, ts, ruleQueryOffset, series)
		delete(pending, -1)
	}
	defer func() {
		// Preserve committed losses if the group stops partway through a batch.
		for _, series := range lost {
			g.queueStaleSeries(series)
		}
		for _, series := range pending {
			g.queueStaleSeries(series)
		}
	}()
	eval := func(i int, rule Rule, cleanup func()) {
		if cleanup != nil {
			defer cleanup()
		}

		logger := g.logger.With("name", rule.Name(), "index", i)
		ctx, sp := otel.Tracer("").Start(ctx, "rule")
		sp.SetAttributes(
			attribute.String("group", g.Name()),
			attribute.String("name", rule.Name()),
			attribute.Stringer("query_offset", ruleQueryOffset),
			attribute.Int("index", i),
		)
		defer func(t time.Time) {
			sp.End()

			since := time.Since(t)
			g.metrics.EvalDuration.Observe(since.Seconds())
			g.metrics.EvalDurationHistogram.Observe(since.Seconds())
			rule.SetEvaluationDuration(since)
			rule.SetEvaluationTimestamp(t)
		}(time.Now())

		if sp.SpanContext().IsSampled() && sp.SpanContext().HasTraceID() {
			logger = logger.With("trace_id", sp.SpanContext().TraceID())
		}

		g.metrics.EvalTotal.WithLabelValues(GroupKey(g.File(), g.Name())).Inc()

		var (
			vector        promql.Vector
			metas         []metadata.Metadata
			ruleMeta      metadata.Metadata
			hasPerSampleM bool
			err           error
		)
		if rm, ok := rule.(ruleWithMetadata); ok && g.opts.AutoRecordingMetadata {
			hasPerSampleM = true
			vector, metas, err = rm.evalWithMetadata(
				ctx,
				ruleQueryOffset,
				ts,
				g.opts.QueryFunc,
				g.opts.ExternalURL,
				g.Limit(),
				g.opts.AppendMetadata,
				g.opts.EnableTypeAndUnitLabels,
			)
		} else {
			vector, err = rule.Eval(ctx, ruleQueryOffset, ts, g.opts.QueryFunc, g.opts.ExternalURL, g.Limit())
			ruleMeta = rule.Metadata()
		}
		if err != nil {
			rule.SetHealth(HealthBad)
			rule.SetLastError(err)
			sp.SetStatus(codes.Error, err.Error())
			g.incrementEvalFailures(err)

			// Canceled queries are intentional termination of queries. This normally
			// happens on shutdown and thus we skip logging of any errors here.
			if _, ok := errors.AsType[promql.ErrQueryCanceled](err); !ok {
				logger.Warn("Evaluating rule failed", "rule", rule, "err", err)
			}
			return
		}
		if !hasPerSampleM && g.opts.EnableTypeAndUnitLabels && len(vector) > 0 {
			sm := schema.Metadata{Type: ruleMeta.Type, Unit: ruleMeta.Unit}
			if !sm.IsTypeEmpty() || sm.Unit != "" {
				lb := labels.NewBuilder(labels.EmptyLabels())
				for idx := range vector {
					lb.Reset(vector[idx].Metric)
					sm.Name = vector[idx].Metric.Get(labels.MetricName)
					sm.SetToLabels(lb)
					vector[idx].Metric = lb.Labels()
				}
			}
		}
		rule.SetHealth(HealthGood)
		rule.SetLastError(nil)
		samplesTotal.Add(float64(len(vector)))
		sp.SetAttributes(attribute.Int("num_series", len(vector)))

		if ar, ok := rule.(*AlertingRule); ok {
			ar.sendAlerts(ctx, ts, g.opts.ResendDelay, g.interval, g.opts.NotifyFunc)
		}
		var (
			numOutOfOrder = 0
			numTooOld     = 0
			numDuplicates = 0
		)

		// The appender can block on storage and for simple queries it can
		// be the majority of trace duration. Trace it using dedicated span
		// so it's clear from the trace where did all the duration go.
		_, appenderSp := otel.Tracer("").Start(ctx, "newAppender")
		app := g.opts.AppendableV2.AppenderV2(ctx)
		appenderSp.End()
		var candidates map[string]trackedSeries
		seriesReturned := make(map[string]trackedSeries, len(g.seriesInPreviousEval[i]))
		defer func() {
			_, commitSp := otel.Tracer("").Start(ctx, "ruleCommit")
			err := app.Commit()
			if err != nil {
				commitSp.RecordError(err)
				commitSp.SetStatus(codes.Error, err.Error())
			}
			commitSp.End()
			if err != nil {
				rule.SetHealth(HealthBad)
				rule.SetLastError(err)
				sp.SetStatus(codes.Error, err.Error())
				g.incrementEvalFailures(err)

				logger.Warn("Rule sample appending failed", "err", err)
				return
			}
			lost[i] = candidates
			g.seriesInPreviousEval[i] = seriesReturned
		}()

		// Trace the time to write the evaluation result samples into the
		// appender. This span ends before the commit span starts.
		_, appendSp := otel.Tracer("").Start(ctx, "ruleAppendResults")
		defer appendSp.End()

		var (
			ruleMetaHandle unique.Handle[metadata.Metadata]
			lastMeta       metadata.Metadata
			lastMetaHandle unique.Handle[metadata.Metadata]
		)
		if !hasPerSampleM && g.opts.AppendMetadata && !ruleMeta.IsEmpty() {
			ruleMetaHandle = unique.Make(ruleMeta)
		}

		for idx, s := range vector {
			appOpts := g.appOpts
			metaHandle := ruleMetaHandle
			if idx < len(metas) && !metas[idx].IsEmpty() {
				appOpts.Metadata = metas[idx]
				// Reuse the previous handle when consecutive samples share deduced metadata
				// to avoid hitting the global unique map on every sample.
				if metadata.IsZeroHandle(lastMetaHandle) || metas[idx] != lastMeta {
					lastMeta = metas[idx]
					lastMetaHandle = unique.Make(lastMeta)
				}
				metaHandle = lastMetaHandle
			} else if !metadata.IsZeroHandle(metaHandle) {
				appOpts.Metadata = metaHandle.Value()
			}
			_, err = app.Append(0, s.Metric, 0, s.T, s.F, nil, s.H, appOpts)

			if err != nil {
				rule.SetHealth(HealthBad)
				rule.SetLastError(err)
				sp.SetStatus(codes.Error, err.Error())
				unwrappedErr := errors.Unwrap(err)
				if unwrappedErr == nil {
					unwrappedErr = err
				}
				switch {
				case errors.Is(unwrappedErr, storage.ErrOutOfOrderSample):
					numOutOfOrder++
					logger.Debug("Rule evaluation result discarded", "err", err, "sample", s)
				case errors.Is(unwrappedErr, storage.ErrTooOldSample):
					numTooOld++
					logger.Debug("Rule evaluation result discarded", "err", err, "sample", s)
				case errors.Is(unwrappedErr, storage.ErrDuplicateSampleForTimestamp):
					numDuplicates++
					logger.Debug("Rule evaluation result discarded", "err", err, "sample", s)
				default:
					logger.Warn("Rule evaluation result discarded", "err", err, "sample", s)
				}
			} else {
				buf := [1024]byte{}
				seriesReturned[string(s.Metric.Bytes(buf[:]))] = trackedSeries{
					labels:   s.Metric,
					metadata: metaHandle,
				}
			}
		}
		if numOutOfOrder > 0 {
			logger.Warn("Error on ingesting out-of-order result from rule evaluation", "num_dropped", numOutOfOrder)
		}
		if numTooOld > 0 {
			logger.Warn("Error on ingesting too old result from rule evaluation", "num_dropped", numTooOld)
		}
		if numDuplicates > 0 {
			logger.Warn("Error on ingesting results from rule evaluation with different value but same timestamp", "num_dropped", numDuplicates)
		}

		for metric, prev := range g.seriesInPreviousEval[i] {
			if _, ok := seriesReturned[metric]; ok {
				continue
			}
			if len(g.producers(prev.labels)) > 1 {
				if candidates == nil {
					candidates = make(map[string]trackedSeries)
				}
				candidates[metric] = prev
				continue
			}
			if _, queued := pending[i][metric]; queued {
				continue
			}
			if err := g.appendStale(app, prev, ts.Add(-ruleQueryOffset)); err != nil {
				logger.Warn("Adding stale sample failed", "sample", prev.labels.String(), "err", err)
				seriesReturned[metric] = prev
			}
		}
	}

	var wg sync.WaitGroup
	if len(batches) == 0 {
		// Sequential evaluation when batches aren't set.
		// This is the behaviour without a defined RuleConcurrencyController
		for i, rule := range g.rules {
			// Check if the group has been stopped.
			select {
			case <-g.done:
				return
			default:
			}
			eval(i, rule, nil)
			finish(i)
		}
	} else {
		// Concurrent evaluation.
		for _, batch := range batches {
			for _, ruleIndex := range batch {
				// Check if the group has been stopped.
				select {
				case <-g.done:
					wg.Wait()
					return
				default:
				}
				rule := g.rules[ruleIndex]
				if len(batch) > 1 && ctrl.Allow(ctx, g, rule) {
					wg.Add(1)

					go eval(ruleIndex, rule, func() {
						wg.Done()
						ctrl.Done(ctx)
					})
				} else {
					eval(ruleIndex, rule, nil)
				}
			}
			// It is important that we finish processing any rules in this current batch - before we move into the next one.
			wg.Wait()
			for _, i := range batch {
				finish(i)
			}
		}
	}

	g.metrics.GroupSamples.WithLabelValues(GroupKey(g.File(), g.Name())).Set(samplesTotal.Load())
}

func (g *Group) incrementEvalFailures(err error) {
	reason := "user"
	if g.operatorControllableErrorClassifier != nil && g.operatorControllableErrorClassifier.IsOperatorControllable(err) {
		reason = "operator"
	}
	g.metrics.EvalFailures.WithLabelValues(GroupKey(g.File(), g.Name()), reason).Inc()
}

func (g *Group) QueryOffset() time.Duration {
	if g.queryOffset != nil {
		return *g.queryOffset
	}

	if g.opts.DefaultRuleQueryOffset != nil {
		return g.opts.DefaultRuleQueryOffset()
	}

	return time.Duration(0)
}

func (g *Group) appendStale(app storage.AppenderV2, s trackedSeries, ts time.Time) error {
	opts := g.appOpts
	if !metadata.IsZeroHandle(s.metadata) {
		opts.Metadata = s.metadata.Value()
	}
	_, err := app.Append(0, s.labels, 0, timestamp.FromTime(ts), math.Float64frombits(value.StaleNaN), nil, nil, opts)
	// Non-retryable storage rejections: sample is out of bounds, too old,
	// out of order, or duplicates an existing timestamp (e.g. from another rule).
	if errors.Is(err, storage.ErrOutOfBounds) ||
		errors.Is(err, storage.ErrOutOfOrderSample) ||
		errors.Is(err, storage.ErrTooOldSample) ||
		errors.Is(err, storage.ErrDuplicateSampleForTimestamp) {
		return nil
	}
	return err
}

func (g *Group) cleanupStaleSeries(ctx context.Context, ts time.Time, queryOffset time.Duration, series map[string]trackedSeries) {
	// Failed rules retain their previous output. A group being removed
	// has already released all its output maps.
	if g.seriesInPreviousEval != nil {
		for key, prev := range series {
			for _, i := range g.producers(prev.labels) {
				if _, live := g.seriesInPreviousEval[i][key]; live {
					delete(series, key)
					break
				}
			}
		}
	}
	if len(series) == 0 {
		return
	}
	var retry map[string]trackedSeries
	app := g.opts.AppendableV2.AppenderV2(ctx)
	ts = ts.Add(-queryOffset)
	for key, s := range series {
		if err := g.appendStale(app, s, ts); err != nil {
			g.logger.Warn("Adding stale sample failed", "sample", s.labels, "err", err)
			if retry == nil {
				retry = make(map[string]trackedSeries)
			}
			retry[key] = s
		}
	}
	if err := app.Commit(); err != nil {
		g.logger.Warn("Stale sample appending failed", "err", err)
		retry = series
	}
	g.queueStaleSeries(retry)
}

// RestoreForState restores the 'for' state of the alerts
// by looking up last ActiveAt from storage.
func (g *Group) RestoreForState(ts time.Time) {
	defer func() {
		totalRestoreTimeSeconds := time.Since(ts).Seconds()
		g.metrics.GroupLastRestoreDuration.WithLabelValues(GroupKey(g.file, g.name)).Set(totalRestoreTimeSeconds)
		g.logger.Debug("'for' state restoration completed", "duration_seconds", totalRestoreTimeSeconds)
		g.shouldRestore = false
	}()
	maxtMS := int64(model.TimeFromUnixNano(ts.UnixNano()))
	// We allow restoration only if alerts were active before after certain time.
	mint := ts.Add(-g.opts.OutageTolerance)
	mintMS := int64(model.TimeFromUnixNano(mint.UnixNano()))
	q, err := g.opts.Queryable.Querier(mintMS, maxtMS)
	if err != nil {
		g.logger.Error("Failed to get Querier", "err", err)
		return
	}
	defer func() {
		if err := q.Close(); err != nil {
			g.logger.Error("Failed to close Querier", "err", err)
		}
	}()

	for _, rule := range g.Rules() {
		alertRule, ok := rule.(*AlertingRule)
		if !ok || alertRule.Restored() {
			continue
		}

		alertHoldDuration := alertRule.HoldDuration()

		sset, err := alertRule.QueryForStateSeries(g.opts.Context, q)
		if err != nil {
			g.logger.Error(
				"Failed to restore 'for' state",
				labels.AlertName, alertRule.Name(),
				"stage", "Select",
				"err", err,
			)
			// Even if we failed to query the `ALERT_FOR_STATE` series, we currently have no way to retry the restore process.
			// So the best we can do is mark the rule as restored and let it eventually fire.
			alertRule.SetRestored(true)
			continue
		}

		// Multiple ALERTS_FOR_STATE series can map to the same alert labels within
		// OutageTolerance across schema-label transitions (e.g. toggling type-and-unit-labels).
		seriesByLabels := make(map[string][]storage.Series, alertRule.ActiveAlertsCount())
		for sset.Next() {
			key := sset.At().Labels().DropReserved(schema.IsMetadataLabel).String()
			seriesByLabels[key] = append(seriesByLabels[key], sset.At())
		}
		if err := sset.Err(); err != nil {
			g.logger.Error(
				"Failed to restore 'for' state",
				labels.AlertName, alertRule.Name(),
				"stage", "SeriesSet",
				"err", err,
			)
			alertRule.SetRestored(true)
			continue
		}

		// No results for this alert rule.
		if len(seriesByLabels) == 0 {
			g.logger.Debug("No series found to restore the 'for' state of the alert rule", labels.AlertName, alertRule.Name())
			alertRule.SetRestored(true)
			continue
		}

		alertRule.ForEachActiveAlert(func(a *Alert) {
			seriesList, ok := seriesByLabels[a.Labels.String()]
			if !ok {
				return
			}
			// Pick the most recent sample across all matching ALERTS_FOR_STATE series.
			var (
				t     int64
				v     float64
				found bool
				it    chunkenc.Iterator
			)
			for _, s := range seriesList {
				it = s.Iterator(it)
				var seriesT int64
				var seriesV float64
				var seriesFound bool
				for it.Next() == chunkenc.ValFloat {
					seriesT, seriesV = it.At()
					seriesFound = true
				}
				if it.Err() != nil {
					g.logger.Error("Failed to restore 'for' state",
						labels.AlertName, alertRule.Name(), "stage", "Iterator", "err", it.Err())
					return
				}
				// Prefer a non-stale sample on exact timestamp ties, which happen when an old
				// series is marked stale on the same eval timestamp a replacement starts.
				if seriesFound && (!found || seriesT > t || (seriesT == t && value.IsStaleNaN(v) && !value.IsStaleNaN(seriesV))) {
					t, v = seriesT, seriesV
					found = true
				}
			}
			if !found || value.IsStaleNaN(v) { // Alert was not active.
				return
			}

			downAt := time.Unix(t/1000, 0).UTC()
			restoredActiveAt := time.Unix(int64(v), 0).UTC()
			timeSpentPending := downAt.Sub(restoredActiveAt)
			timeRemainingPending := alertHoldDuration - timeSpentPending

			switch {
			case timeRemainingPending <= 0:
				// The alert was firing before the outage. Retain ActiveAt so the
				// next Eval can transition it to firing with its evaluation timestamp.
			case alertHoldDuration < g.opts.ForGracePeriod:
				// Pending alerts with a hold duration shorter than the grace period
				// should restart their hold duration rather than wait for the grace period.
				return
			case timeRemainingPending < g.opts.ForGracePeriod:
				// (new) restoredActiveAt = (ts + m.opts.ForGracePeriod) - alertHoldDuration
				//                            /* new firing time */      /* moving back by hold duration */
				//
				// Proof of correctness:
				// firingTime = restoredActiveAt.Add(alertHoldDuration)
				//            = ts + m.opts.ForGracePeriod - alertHoldDuration + alertHoldDuration
				//            = ts + m.opts.ForGracePeriod
				//
				// Time remaining to fire = firingTime.Sub(ts)
				//                        = (ts + m.opts.ForGracePeriod) - ts
				//                        = m.opts.ForGracePeriod
				restoredActiveAt = ts.Add(g.opts.ForGracePeriod).Add(-alertHoldDuration)
			default:
				// By shifting ActiveAt to the future (ActiveAt + some_duration),
				// the total pending time from the original ActiveAt
				// would be `alertHoldDuration + some_duration`.
				// Here, some_duration = downDuration.
				downDuration := ts.Sub(downAt)
				restoredActiveAt = restoredActiveAt.Add(downDuration)
			}

			a.ActiveAt = restoredActiveAt
			g.logger.Debug("'for' state restored",
				labels.AlertName, alertRule.Name(), "restored_time", a.ActiveAt.Format(time.RFC850),
				"labels", a.Labels.String())
		})

		alertRule.SetRestored(true)
	}
}

// Equals return if two groups are the same.
func (g *Group) Equals(ng *Group) bool {
	if g.name != ng.name {
		return false
	}

	if g.file != ng.file {
		return false
	}

	if g.interval != ng.interval {
		return false
	}

	if g.limit != ng.limit {
		return false
	}

	if ((g.queryOffset == nil) != (ng.queryOffset == nil)) || (g.queryOffset != nil && ng.queryOffset != nil && *g.queryOffset != *ng.queryOffset) {
		return false
	}

	if len(g.rules) != len(ng.rules) {
		return false
	}

	if g.alignEvaluationTimeOnInterval != ng.alignEvaluationTimeOnInterval {
		return false
	}

	for i, gr := range g.rules {
		if gr.String() != ng.rules[i].String() {
			return false
		}
	}
	{
		// compare source tenants
		if len(g.sourceTenants) != len(ng.sourceTenants) {
			return false
		}

		copyAndSort := func(x []string) []string {
			copied := make([]string, len(x))
			copy(copied, x)
			slices.Sort(copied)
			return copied
		}

		ngSourceTenantsCopy := copyAndSort(ng.sourceTenants)
		gSourceTenantsCopy := copyAndSort(g.sourceTenants)

		for i := range ngSourceTenantsCopy {
			if gSourceTenantsCopy[i] != ngSourceTenantsCopy[i] {
				return false
			}
		}
	}

	return true
}

// GroupKey group names need not be unique across filenames.
func GroupKey(file, name string) string {
	return file + ";" + name
}

// Constants for instrumentation.
const namespace = "prometheus"

// Metrics for rule evaluation.
type Metrics struct {
	EvalDuration               prometheus.Summary
	EvalDurationHistogram      prometheus.Histogram
	IterationDuration          prometheus.Summary
	IterationDurationHistogram prometheus.Histogram
	IterationsMissed           *prometheus.CounterVec
	IterationsScheduled        *prometheus.CounterVec
	EvalTotal                  *prometheus.CounterVec
	EvalFailures               *prometheus.CounterVec
	GroupInterval              *prometheus.GaugeVec
	GroupLastEvalTime          *prometheus.GaugeVec
	GroupLastDuration          *prometheus.GaugeVec
	GroupLastRuleDurationSum   *prometheus.GaugeVec
	GroupLastRestoreDuration   *prometheus.GaugeVec
	GroupRules                 *prometheus.GaugeVec
	GroupSamples               *prometheus.GaugeVec
}

// NewGroupMetrics creates a new instance of Metrics and registers it with the provided registerer,
// if not nil.
func NewGroupMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		EvalDuration: prometheus.NewSummary(
			prometheus.SummaryOpts{
				Namespace:  namespace,
				Name:       "rule_evaluation_duration_seconds",
				Help:       "The duration for a rule to execute.",
				Objectives: map[float64]float64{0.5: 0.05, 0.9: 0.01, 0.99: 0.001},
			},
		),
		EvalDurationHistogram: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace:                       namespace,
			Name:                            "rule_evaluation_duration_histogram_seconds",
			Help:                            "The duration for a rule to execute.",
			Buckets:                         []float64{.01, .1, 1, 10},
			NativeHistogramBucketFactor:     1.1,
			NativeHistogramMaxBucketNumber:  100,
			NativeHistogramMinResetDuration: 1 * time.Hour,
		}),
		IterationDuration: prometheus.NewSummary(prometheus.SummaryOpts{
			Namespace:  namespace,
			Name:       "rule_group_duration_seconds",
			Help:       "The duration of rule group evaluations.",
			Objectives: map[float64]float64{0.01: 0.001, 0.05: 0.005, 0.5: 0.05, 0.90: 0.01, 0.99: 0.001},
		}),
		IterationDurationHistogram: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace:                       namespace,
			Name:                            "rule_group_duration_histogram_seconds",
			Help:                            "The duration of rule group evaluations.",
			Buckets:                         []float64{.01, .1, 1, 10},
			NativeHistogramBucketFactor:     1.1,
			NativeHistogramMaxBucketNumber:  100,
			NativeHistogramMinResetDuration: 1 * time.Hour,
		}),
		IterationsMissed: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: namespace,
				Name:      "rule_group_iterations_missed_total",
				Help:      "The total number of rule group evaluations missed due to slow rule group evaluation.",
			},
			[]string{"rule_group"},
		),
		IterationsScheduled: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: namespace,
				Name:      "rule_group_iterations_total",
				Help:      "The total number of scheduled rule group evaluations, whether executed or missed.",
			},
			[]string{"rule_group"},
		),
		EvalTotal: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: namespace,
				Name:      "rule_evaluations_total",
				Help:      "The total number of rule evaluations.",
			},
			[]string{"rule_group"},
		),
		EvalFailures: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: namespace,
				Name:      "rule_evaluation_failures_total",
				Help:      "The total number of rule evaluation failures.",
			},
			[]string{"rule_group", "reason"},
		),
		GroupInterval: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Namespace: namespace,
				Name:      "rule_group_interval_seconds",
				Help:      "The interval of a rule group.",
			},
			[]string{"rule_group"},
		),
		GroupLastEvalTime: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Namespace: namespace,
				Name:      "rule_group_last_evaluation_timestamp_seconds",
				Help:      "The timestamp of the last rule group evaluation in seconds.",
			},
			[]string{"rule_group"},
		),
		GroupLastDuration: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Namespace: namespace,
				Name:      "rule_group_last_duration_seconds",
				Help:      "The duration of the last rule group evaluation.",
			},
			[]string{"rule_group"},
		),
		GroupLastRuleDurationSum: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Namespace: namespace,
				Name:      "rule_group_last_rule_duration_sum_seconds",
				Help:      "The sum of time in seconds it took to evaluate each rule in the group regardless of concurrency. This should be higher than the group duration if rules are evaluated concurrently.",
			},
			[]string{"rule_group"},
		),
		GroupLastRestoreDuration: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Namespace: namespace,
				Name:      "rule_group_last_restore_duration_seconds",
				Help:      "The duration of the last alert rules alerts restoration using the `ALERTS_FOR_STATE` series.",
			},
			[]string{"rule_group"},
		),
		GroupRules: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Namespace: namespace,
				Name:      "rule_group_rules",
				Help:      "The number of rules.",
			},
			[]string{"rule_group"},
		),
		GroupSamples: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Namespace: namespace,
				Name:      "rule_group_last_evaluation_samples",
				Help:      "The number of samples returned during the last rule group evaluation.",
			},
			[]string{"rule_group"},
		),
	}

	if reg != nil {
		reg.MustRegister(
			m.EvalDuration,
			m.EvalDurationHistogram,
			m.IterationDuration,
			m.IterationDurationHistogram,
			m.IterationsMissed,
			m.IterationsScheduled,
			m.EvalTotal,
			m.EvalFailures,
			m.GroupInterval,
			m.GroupLastEvalTime,
			m.GroupLastDuration,
			m.GroupLastRuleDurationSum,
			m.GroupLastRestoreDuration,
			m.GroupRules,
			m.GroupSamples,
		)
	}

	return m
}

// dependencyMap is a data-structure which contains the relationships between rules within a group.
// It is used to describe the dependency associations between rules in a group whereby one rule uses the
// output metric produced by another rule in its expression (i.e. as its "input").
type dependencyMap map[Rule][]Rule

// dependents returns the rules which use the output of the given rule as one of their inputs.
func (m dependencyMap) dependents(r Rule) []Rule {
	return m[r]
}

// dependencies returns the rules on which the given rule is dependent for input.
func (m dependencyMap) dependencies(r Rule) []Rule {
	if len(m) == 0 {
		return []Rule{}
	}

	var dependencies []Rule
	for rule, dependents := range m {
		if slices.Contains(dependents, r) {
			dependencies = append(dependencies, rule)
		}
	}

	return dependencies
}

// isIndependent determines whether the given rule is not dependent on another rule for its input, nor is any other rule
// dependent on its output.
func (m dependencyMap) isIndependent(r Rule) bool {
	if m == nil {
		return false
	}

	return len(m.dependents(r)) == 0 && len(m.dependencies(r)) == 0
}

// buildDependencyMap builds a data-structure which contains the relationships between rules within a group.
//
// Both Alert and RecordingRule can have dependents and dependencies. Alert can have dependents if another rule,
// with in the group, queries ALERTS or ALERTS_FOR_NAME metrics.
//
// There is a class of rule expressions which are considered "indeterminate", because either relationships cannot be
// inferred, or concurrent evaluation of rules depending on these series would produce undefined/unexpected behaviour:
//   - wildcard queriers like {cluster="prod1"} which would match every series with that label selector
//
// Rules which are independent can run concurrently with no side-effects.
func buildDependencyMap(rules []Rule) dependencyMap {
	dependencies := make(dependencyMap)

	if len(rules) <= 1 {
		// No relationships if group has 1 or fewer rules.
		return dependencies
	}

	var indeterminate bool

	for _, rule := range rules {
		if indeterminate {
			break
		}

		parser.Inspect(rule.Query(), func(node parser.Node, _ []parser.Node) error {
			if n, ok := node.(*parser.VectorSelector); ok {
				// Find the name matcher for the rule.
				var nameMatcher *labels.Matcher
				if n.Name != "" {
					nameMatcher = labels.MustNewMatcher(labels.MatchEqual, model.MetricNameLabel, n.Name)
				} else {
					for _, m := range n.LabelMatchers {
						if m.Name == model.MetricNameLabel {
							nameMatcher = m
							break
						}
					}
				}

				// A wildcard metric expression means we cannot reliably determine if this rule depends on any other,
				// which means we cannot safely run any rules concurrently.
				if nameMatcher == nil {
					indeterminate = true
					return nil
				}

				// Check if the vector selector is querying "meta-metrics" like ALERTS and ALERTS_FOR_STATE and, if so,
				// find out the "alertname" label matcher (it could be missing).
				nameMatchesAlerts := nameMatcher.Matches(alertMetricName) || nameMatcher.Matches(alertForStateMetricName)
				var alertsNameMatcher *labels.Matcher
				if nameMatchesAlerts {
					for _, m := range n.LabelMatchers {
						if m.Name == labels.AlertName {
							alertsNameMatcher = m
							break
						}
					}
				}

				// Find the other rules that this rule depends on.
				for _, other := range rules {
					// Rules are defined in order in a rule group. Once we find our rule we can stop searching
					// because next rules can't be considered dependencies of this rule by specification, given
					// they are defined later in the group. The next rules can still query this rule, but they're
					// just not strict dependencies to honor.
					if other == rule {
						break
					}

					otherName := other.Name()

					// If this rule vector selector matches the other rule name, then it's a dependency.
					if nameMatcher.Matches(otherName) {
						dependencies[other] = append(dependencies[other], rule)
						continue
					}

					// If this rule vector selector is querying the alerts meta-metrics and the other rule
					// is an alerting rule, then we check if the "alertname" matches. If it does, then it's a dependency.
					if _, otherIsAlertingRule := other.(*AlertingRule); nameMatchesAlerts && otherIsAlertingRule {
						if alertsNameMatcher == nil || alertsNameMatcher.Matches(otherName) {
							dependencies[other] = append(dependencies[other], rule)
						}
					}
				}
			}
			return nil
		})
	}

	if indeterminate {
		return nil
	}

	return dependencies
}
