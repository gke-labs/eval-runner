// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package controller

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/affinity"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/forge"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/gke-labs/eval-runner/pkg/forge/syncer"
	"github.com/gke-labs/eval-runner/pkg/pooling"
	"github.com/gke-labs/eval-runner/pkg/scheduler"
	"github.com/gke-labs/eval-runner/pkg/stats"
	"github.com/go-logr/logr"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// DefaultHeadTopUpTriggerDebounce is the default coalescing window for reactive
// head top-up triggers fired when tracked-branch baseline Runs finish.
const DefaultHeadTopUpTriggerDebounce = 2 * time.Second

// HeadTopUpRunnerOptions configures a HeadTopUpRunner.
type HeadTopUpRunnerOptions struct {
	Client          client.Client
	Namespace       string
	Logger          logr.Logger
	Config          ClusterConfig
	ArtifactSink    artifacts.Store
	ChangedFiles    func(ctx context.Context, repositoryURL, baseCommit, headCommit string) ([]string, error)
	InitialDelay    time.Duration
	TriggerDebounce time.Duration
}

// HeadTopUpRunner periodically and reactively creates bounded top-up runs at the current head
// of each tracked branch so head scores converge toward the true score.
type HeadTopUpRunner struct {
	client          client.Client
	namespace       string
	logger          logr.Logger
	artifactSink    artifacts.Store
	changedFiles    func(ctx context.Context, repositoryURL, baseCommit, headCommit string) ([]string, error)
	mu              sync.RWMutex
	cfg             ClusterConfig
	rearmCh         chan struct{}
	triggerCh       chan struct{}
	initialDelay    time.Duration
	triggerDebounce time.Duration
}

// NewHeadTopUpRunner constructs a HeadTopUpRunner.
func NewHeadTopUpRunner(opts HeadTopUpRunnerOptions) *HeadTopUpRunner {
	triggerDebounce := opts.TriggerDebounce
	if triggerDebounce <= 0 {
		triggerDebounce = DefaultHeadTopUpTriggerDebounce
	}
	return &HeadTopUpRunner{
		client:          opts.Client,
		namespace:       opts.Namespace,
		logger:          opts.Logger,
		artifactSink:    opts.ArtifactSink,
		changedFiles:    opts.ChangedFiles,
		cfg:             opts.Config,
		rearmCh:         make(chan struct{}, 1),
		triggerCh:       make(chan struct{}, 1),
		initialDelay:    opts.InitialDelay,
		triggerDebounce: triggerDebounce,
	}
}

// Trigger schedules a debounced top-up pass without blocking the caller.
func (r *HeadTopUpRunner) Trigger() {
	if r == nil || r.triggerCh == nil {
		return
	}
	select {
	case r.triggerCh <- struct{}{}:
	default:
	}
}

// UpdateConfig updates the active configuration for the runner.
// Rearms the ticker only if HeadTopUpInterval actually changed.
func (r *HeadTopUpRunner) UpdateConfig(cfg ClusterConfig) {
	r.mu.Lock()
	intervalChanged := r.cfg.HeadTopUpInterval != cfg.HeadTopUpInterval
	r.cfg = cfg
	r.mu.Unlock()

	if intervalChanged {
		select {
		case r.rearmCh <- struct{}{}:
		default:
		}
	}
}

func (r *HeadTopUpRunner) headTopUpInterval() time.Duration {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.cfg.HeadTopUpInterval
}

func stopTimer(timer **time.Timer, ch *<-chan time.Time) {
	if *timer != nil {
		(*timer).Stop()
		*timer, *ch = nil, nil
	}
}

func resetTicker(ticker **time.Ticker, ch *<-chan time.Time, interval time.Duration) {
	if *ticker != nil {
		(*ticker).Stop()
		*ticker, *ch = nil, nil
	}
	if interval > 0 {
		*ticker = time.NewTicker(interval)
		*ch = (*ticker).C
	}
}

// Start implements manager.Runnable.
func (r *HeadTopUpRunner) Start(ctx context.Context) error {
	var ticker *time.Ticker
	var tickerCh, initialCh, debounceCh <-chan time.Time
	var initialTimer, debounceTimer *time.Timer
	defer func() {
		stopTimer(&debounceTimer, &debounceCh)
		stopTimer(&initialTimer, &initialCh)
		resetTicker(&ticker, &tickerCh, 0)
	}()

	if r.headTopUpInterval() > 0 {
		delay := r.initialDelay
		if delay <= 0 {
			delay = time.Minute
		}
		initialTimer = time.NewTimer(delay)
		initialCh = initialTimer.C
	}
	runPass := func() {
		stopTimer(&debounceTimer, &debounceCh)
		if _, err := r.RunTopUpPass(ctx); err != nil {
			r.logger.V(1).Info("head top-up check encountered error", "error", err)
		}
	}

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-r.rearmCh:
			stopTimer(&initialTimer, &initialCh)
			interval := r.headTopUpInterval()
			resetTicker(&ticker, &tickerCh, interval)
			if interval <= 0 {
				stopTimer(&debounceTimer, &debounceCh)
			}
		case <-initialCh:
			initialTimer, initialCh = nil, nil
			runPass()
			if ticker == nil {
				resetTicker(&ticker, &tickerCh, r.headTopUpInterval())
			}
		case <-tickerCh:
			runPass()
		case <-r.triggerCh:
			if r.headTopUpInterval() <= 0 {
				stopTimer(&debounceTimer, &debounceCh)
			} else if debounceTimer == nil {
				debounceTimer = time.NewTimer(r.triggerDebounce)
				debounceCh = debounceTimer.C
			}
		case <-debounceCh:
			debounceTimer, debounceCh = nil, nil
			runPass()
		}
	}
}

type repoBranchTarget struct {
	repoConfig *syncer.RepoConfig
	targetRepo string
	branch     string
	model      string
}

// RunTopUpPass evaluates all tracked branch heads and spawns top-up runs where needed.
// Returns the list of created top-up Runs.
func (r *HeadTopUpRunner) RunTopUpPass(ctx context.Context) ([]*v1alpha1.Run, error) {
	r.mu.RLock()
	cfg := r.cfg
	r.mu.RUnlock()

	if cfg.HeadTopUpInterval <= 0 {
		return nil, nil
	}

	var runList v1alpha1.RunList
	listOpts := []client.ListOption{client.InNamespace(r.namespace)}
	if err := r.client.List(ctx, &runList, listOpts...); err != nil {
		return nil, fmt.Errorf("failed to list runs: %w", err)
	}

	allRuns := make([]*v1alpha1.Run, len(runList.Items))
	existingRunNames := make(map[string]bool)
	for i := range runList.Items {
		allRuns[i] = &runList.Items[i]
		existingRunNames[runList.Items[i].Name] = true
	}

	targets := r.determineTargets(cfg, allRuns)

	var created []*v1alpha1.Run

	// Note: A race with the forge consumer (e.g. a push advancing branch head between List and Create)
	// may top up a just-superseded head once; this is benign and self-correcting on the next pass.
	for _, target := range targets {
		matchedRuns := r.filterRunsForTarget(allRuns, target)
		if len(matchedRuns) == 0 {
			continue
		}

		runsBySHA := make(map[string][]*v1alpha1.Run)
		for _, run := range matchedRuns {
			sha := pooling.RunCommitSHA(run)
			if sha == "" {
				continue
			}
			runsBySHA[sha] = append(runsBySHA[sha], run)
		}
		if len(runsBySHA) == 0 {
			continue
		}

		headCommit := r.findNewestHeadCommit(runsBySHA)
		if headCommit == "" {
			continue
		}

		commitRuns := runsBySHA[headCommit]

		// Condition 5: Do not run while a Run at that commit is still Pending/Discovering/Running.
		if hasInFlightRun(commitRuns) {
			r.logger.V(1).Info("skipping head top-up: run in-flight at commit", "commit", headCommit, "branch", target.branch)
			continue
		}

		// Stop only if the last two runs at this commit failed and contributed zero scored samples.
		sortedCommitRuns := sortRunsDescending(commitRuns)
		if hasConsecutiveZeroSampleFailures(sortedCommitRuns) {
			r.logger.Info("skipping head top-up: latest run failed at commit", "commit", headCommit, "branch", target.branch, "run", sortedCommitRuns[0].Name)
			continue
		}

		var candidateRuns []*v1alpha1.Run
		for _, run := range commitRuns {
			if run.Status.Phase == v1alpha1.RunPhaseCompleted || run.Status.Phase == v1alpha1.RunPhaseFailed {
				candidateRuns = append(candidateRuns, run)
			}
		}
		if len(candidateRuns) == 0 {
			// No completed or failed runs at head yet
			continue
		}

		pool := pooling.PoolCommitRuns(candidateRuns, headCommit)
		if pool.TotalSamples == 0 {
			r.logger.Info("skipping head top-up: zero completed samples across completed runs", "commit", headCommit, "branch", target.branch)
			continue
		}

		targetCIHalfWidth := cfg.HeadTargetCIHalfWidth
		if targetCIHalfWidth <= 0 {
			targetCIHalfWidth = DefaultHeadTargetCIHalfWidth
		}

		// Stop Condition C (fast path): USD budget already reached (including prior-commit confirmation Runs for this head).
		spentUSD := pool.TotalCostUSD
		for _, run := range matchedRuns {
			if pooling.RunCommitSHA(run) != headCommit && regressionConfirmHead(run) == headCommit &&
				run.Status.CostUSD != nil && *run.Status.CostUSD > 0 {
				spentUSD += *run.Status.CostUSD
			}
		}
		if cfg.DefaultBudgetUSD != nil && *cfg.DefaultBudgetUSD > 0 && spentUSD >= *cfg.DefaultBudgetUSD {
			r.logger.V(1).Info("skipping head top-up: budget reached",
				"commit", headCommit, "branch", target.branch, "spent", spentUSD, "budget", *cfg.DefaultBudgetUSD)
			continue
		}

		// Create one more Run at headCommit: name base-<sha7>-<n>.
		seedRun := findSeedRun(commitRuns)
		if seedRun == nil {
			continue
		}

		_, nextRunName := findNextRunName(seedRun, existingRunNames)

		batchSize := cfg.DefaultBatchSize
		if batchSize <= 0 {
			batchSize = 8
		}

		model := cmp.Or(seedRun.Spec.Model, cfg.Model.DefaultModel)
		selectionInput := topUpSelectionInput{
			cfg:               cfg,
			target:            target,
			model:             model,
			batchSize:         batchSize,
			targetCIHalfWidth: targetCIHalfWidth,
			nextRunName:       nextRunName,
			headCommit:        headCommit,
			pool:              pool,
			allRuns:           allRuns,
			matchedRuns:       matchedRuns,
			commitRuns:        sortedCommitRuns,
			seedRun:           seedRun,
			cappedEvals:       cappedEvalsForPool(pool, cfg.HeadMaxSamplesPerEval),
		}
		manifest := r.loadManifestForRuns(ctx, sortedCommitRuns)

		type runBatch struct {
			commit, confirmHead string
			runs                []*v1alpha1.Run
			seed                *v1alpha1.Run
			pool, fallbackPool  *pooling.CommitObservationPool
			evals               []string
			evalSubset          *v1alpha1.EvalSubsetSpec
			batchSize           int
		}
		var batches []runBatch
		if plan := planRegressionConfirmation(selectionInput, manifest, runsBySHA); len(plan.headEvals) > 0 || len(plan.priorEvals) > 0 {
			if len(plan.headEvals) > 0 {
				batches = append(batches, runBatch{
					commit: headCommit, runs: candidateRuns, seed: seedRun, pool: pool,
					evals: plan.headEvals, batchSize: plan.headBatchSize,
				})
			}
			if len(plan.priorEvals) > 0 {
				batches = append(batches, runBatch{
					commit: plan.priorCommit, confirmHead: headCommit, runs: plan.priorRuns, seed: findSeedRun(plan.priorRuns),
					pool: plan.priorPool, fallbackPool: pool, evals: plan.priorEvals, batchSize: plan.priorBatchSize,
				})
			}
		} else {
			selectedTasks, evalSubset, skipReason := r.resolveTopUpSelection(ctx, selectionInput, manifest)
			if skipReason != "" {
				r.logger.V(1).Info("skipping head top-up: "+skipReason,
					"commit", headCommit, "branch", target.branch, "targetCIHalfWidth", targetCIHalfWidth, "cap", cfg.HeadMaxSamplesPerEval)
				continue
			}
			batches = append(batches, runBatch{
				commit: headCommit, runs: candidateRuns, seed: seedRun, pool: pool,
				evals: selectedTasks, evalSubset: evalSubset, batchSize: batchSize,
			})
		}

		for _, batch := range batches {
			if batch.seed == nil {
				continue
			}
			var projectedDelta float64
			if cfg.DefaultBudgetUSD != nil && *cfg.DefaultBudgetUSD > 0 {
				if averageCostPerSample := cmp.Or(poolAverageCostPerSample(batch.pool), poolAverageCostPerSample(batch.fallbackPool)); averageCostPerSample > 0 {
					numTasks := max(len(batch.pool.SamplesPerEval), 1)
					if len(batch.evals) > 0 {
						numTasks = len(batch.evals)
					} else if batch.evalSubset != nil && batch.evalSubset.MaxEvals != nil && *batch.evalSubset.MaxEvals > 0 {
						numTasks = min(numTasks, *batch.evalSubset.MaxEvals)
					}
					projectedDelta = float64(batch.batchSize*numTasks) * averageCostPerSample
					if spentUSD+projectedDelta > *cfg.DefaultBudgetUSD {
						r.logger.V(1).Info("skipping head top-up: projected cost exceeds budget",
							"commit", batch.commit, "branch", target.branch, "projected", spentUSD+projectedDelta, "budget", *cfg.DefaultBudgetUSD)
						continue
					}
				}
			}

			nextIndex, runName := findNextRunName(batch.seed, existingRunNames)
			batchModel := cmp.Or(batch.seed.Spec.Model, cfg.Model.DefaultModel)
			cohort := cmp.Or(batch.seed.Spec.Cohort, cfg.DefaultCohort, "default")
			var progressRuns []*v1alpha1.Run
			for _, run := range batch.runs {
				if run.Status.Phase == v1alpha1.RunPhaseCompleted || (run.Status.Phase == v1alpha1.RunPhaseFailed && runScoredSamples(run) > 0) {
					progressRuns = append(progressRuns, run)
				}
			}
			nextSampleRange := determineNextSampleRange(findLatestCompletedRun(progressRuns), batch.batchSize)

			labels := maps.Clone(batch.seed.Labels)
			if labels == nil {
				labels = make(map[string]string, 1)
			}
			labels[consumer.LabelTopUp] = strconv.Itoa(nextIndex)
			annotations := maps.Clone(batch.seed.Annotations)
			if batch.confirmHead != "" {
				if annotations == nil {
					annotations = make(map[string]string, 1)
				}
				annotations[AnnotationRegressionConfirmHead] = batch.confirmHead
			} else {
				delete(annotations, AnnotationRegressionConfirmHead)
			}

			newRun := &v1alpha1.Run{
				ObjectMeta: metav1.ObjectMeta{Name: runName, Namespace: r.namespace, Labels: labels, Annotations: annotations},
				Spec: v1alpha1.RunSpec{
					Repo: batch.seed.Spec.Repo, Model: batchModel, Cohort: cohort,
					Evals: batch.evals, EvalSubset: batch.evalSubset, SampleRange: nextSampleRange,
				},
			}
			if err := r.client.Create(ctx, newRun); err != nil {
				if apierrors.IsAlreadyExists(err) {
					continue
				}
				return created, fmt.Errorf("failed to create top-up run %s: %w", runName, err)
			}

			existingRunNames[runName] = true
			spentUSD += projectedDelta
			created = append(created, newRun)
			r.logger.Info("created head top-up run", "name", runName, "commit", batch.commit, "branch", target.branch,
				"model", batchModel, "topUp", nextIndex, "confirmHead", batch.confirmHead,
				"sampleRange", fmt.Sprintf("%d..%d", nextSampleRange.Start, nextSampleRange.End), "selectedTasks", len(batch.evals))
		}
	}

	return created, nil
}

func poolAverageCostPerSample(pool *pooling.CommitObservationPool) float64 {
	if pool == nil || pool.TotalCostUSD <= 0 || pool.TotalSamples <= 0 {
		return 0
	}
	return pool.TotalCostUSD / float64(pool.TotalSamples)
}

// defaultAutoTopUpMinSuiteSize is the minimum discovered suite size before HeadTopUpRunner
// automatically focuses top-up Runs onto high-signal stratified subsets when no manifest,
// explicit evalSubset, or headTopUpMaxEvals is available.
const defaultAutoTopUpMinSuiteSize = 12

const (
	defaultTopUpPerSampleSeconds              = 4.0
	defaultUnmeasuredSetupSeconds             = 60.0
	priorCommitDecay                          = 0.8
	maxEffectivePriorSamples                  = 48.0
	defaultRegressionConfirmMaxSamplesPerEval = 32
	suspectedRegressionMinProbability         = 0.85
)

type topUpSelectionInput struct {
	cfg               ClusterConfig
	target            repoBranchTarget
	model             string
	batchSize         int
	targetCIHalfWidth float64
	nextRunName       string
	headCommit        string
	pool              *pooling.CommitObservationPool
	allRuns           []*v1alpha1.Run
	matchedRuns       []*v1alpha1.Run
	commitRuns        []*v1alpha1.Run
	seedRun           *v1alpha1.Run
	cappedEvals       map[string]bool
}

type evalPrior struct {
	samples   float64
	successes float64
}

type voiCandidate struct {
	eval          v1alpha1.ManifestEval
	headSamples   int
	headSuccesses int
	prior         evalPrior
	executionCost float64
	setupCost     float64
	setupMeasured bool
	resetCost     float64
}

type priorCommitPool struct {
	sha        string
	commitTime time.Time
	pool       *pooling.CommitObservationPool
}

func cappedEvalsForPool(pool *pooling.CommitObservationPool, maxSamplesPerEval int) map[string]bool {
	if pool == nil || maxSamplesPerEval <= 0 {
		return nil
	}
	capped := make(map[string]bool)
	for evalID, count := range pool.SamplesPerEval {
		if count >= maxSamplesPerEval {
			capped[evalID] = true
		}
	}
	if len(capped) == 0 {
		return nil
	}
	return capped
}

func filterManifestEvals(manifest *v1alpha1.Manifest, allowed []string, capped map[string]bool) {
	if manifest == nil || (len(allowed) == 0 && len(capped) == 0) {
		return
	}
	drop := func(eval v1alpha1.ManifestEval) bool {
		return capped[eval.ID] || (len(allowed) > 0 && !slices.Contains(allowed, eval.ID))
	}
	manifest.Evals = slices.DeleteFunc(manifest.Evals, drop)
	for i := range manifest.EvalSets {
		manifest.EvalSets[i].Evals = slices.DeleteFunc(manifest.EvalSets[i].Evals, drop)
	}
}

func collectUncappedEvalIDs(commitRuns []*v1alpha1.Run, capped map[string]bool) []string {
	seen := make(map[string]bool)
	var ids []string
	for _, run := range commitRuns {
		for _, eval := range run.Status.Evals {
			if eval.ID != "" && !seen[eval.ID] && !capped[eval.ID] {
				seen[eval.ID] = true
				ids = append(ids, eval.ID)
			}
		}
	}
	sort.Strings(ids)
	return ids
}

func configuredTopUpMaxEvals(input topUpSelectionInput) int {
	if input.target.repoConfig != nil && input.target.repoConfig.EvalSubset != nil &&
		input.target.repoConfig.EvalSubset.MaxEvals != nil && *input.target.repoConfig.EvalSubset.MaxEvals > 0 {
		return *input.target.repoConfig.EvalSubset.MaxEvals
	}
	if input.cfg.HeadTopUpMaxEvals > 0 {
		return input.cfg.HeadTopUpMaxEvals
	}
	if input.seedRun != nil && input.seedRun.Spec.EvalSubset != nil &&
		input.seedRun.Spec.EvalSubset.MaxEvals != nil && *input.seedRun.Spec.EvalSubset.MaxEvals > 0 {
		return *input.seedRun.Spec.EvalSubset.MaxEvals
	}
	return 0
}

func expectedFailEvals(manifest *v1alpha1.Manifest, runs []*v1alpha1.Run) map[string]bool {
	skipped := make(map[string]bool)
	markManifestEvals := func(evals []v1alpha1.ManifestEval) {
		for _, eval := range evals {
			if eval.ExpectedFail && eval.ID != "" {
				skipped[eval.ID] = true
			}
		}
	}
	if manifest != nil {
		markManifestEvals(manifest.Evals)
		for _, evalSet := range manifest.EvalSets {
			markManifestEvals(evalSet.Evals)
		}
	}
	for _, run := range runs {
		for _, eval := range run.Status.Evals {
			if eval.ExpectedFail && eval.ID != "" {
				skipped[eval.ID] = true
			}
		}
	}
	return skipped
}

func posteriorRegressionProbability(headCounts, priorCounts []stats.EvalCounts, headSamples, priorSamples int) float64 {
	sumSuccesses := func(counts []stats.EvalCounts, limit int) int {
		total := 0
		for _, count := range counts {
			total += count.Successes
		}
		return min(max(total, 0), limit)
	}
	headMean := float64(sumSuccesses(headCounts, headSamples)+1) / float64(headSamples+2)
	priorMean := float64(sumSuccesses(priorCounts, priorSamples)+1) / float64(priorSamples+2)
	standardError := math.Sqrt(headMean*(1.0-headMean)/float64(headSamples+3) + priorMean*(1.0-priorMean)/float64(priorSamples+3))
	if standardError <= 0 {
		return 0.5
	}
	return stats.NormalCDF((priorMean - headMean) / standardError)
}

type regressionConfirmPlan struct {
	headEvals, priorEvals         []string
	headBatchSize, priorBatchSize int
	priorCommit                   string
	priorPool                     *pooling.CommitObservationPool
	priorRuns                     []*v1alpha1.Run
}

func hasConsecutiveZeroSampleFailures(sortedRuns []*v1alpha1.Run) bool {
	if len(sortedRuns) < 2 {
		return false
	}
	first, second := sortedRuns[0], sortedRuns[1]
	return first.Status.Phase == v1alpha1.RunPhaseFailed && second.Status.Phase == v1alpha1.RunPhaseFailed &&
		runScoredSamples(first) == 0 && runScoredSamples(second) == 0
}

func isCommitEligibleForScheduling(runs []*v1alpha1.Run) bool {
	if len(runs) == 0 || hasInFlightRun(runs) || hasConsecutiveZeroSampleFailures(sortRunsDescending(runs)) {
		return false
	}
	seed := findSeedRun(runs)
	return seed != nil && seed.Spec.Repo.URL != ""
}

func planRegressionConfirmation(input topUpSelectionInput, manifest *v1alpha1.Manifest, runsBySHA map[string][]*v1alpha1.Run) regressionConfirmPlan {
	if input.pool == nil {
		return regressionConfirmPlan{}
	}
	var priorCommit priorCommitPool
	for _, commit := range recentPriorCommits(input.matchedRuns, input.headCommit) {
		if commit.pool != nil && commit.pool.TotalSamples > 0 {
			priorCommit = commit
			break
		}
	}
	if priorCommit.pool == nil {
		return regressionConfirmPlan{}
	}
	priorRuns := runsBySHA[priorCommit.sha]
	priorEligible := isCommitEligibleForScheduling(priorRuns)

	confirmationCap := defaultRegressionConfirmMaxSamplesPerEval
	if input.cfg.HeadMaxSamplesPerEval > 0 {
		confirmationCap = min(confirmationCap, input.cfg.HeadMaxSamplesPerEval)
	}
	expectedFail := expectedFailEvals(manifest, input.commitRuns)

	type suspectedEval struct {
		id                    string
		regressionProbability float64
		delta                 float64
		needsHead, needsPrior bool
	}
	var suspected []suspectedEval
	for evalID, headCounts := range input.pool.EvalCounts {
		priorCounts := priorCommit.pool.EvalCounts[evalID]
		headSamples, priorSamples := input.pool.SamplesPerEval[evalID], priorCommit.pool.SamplesPerEval[evalID]
		needsHead := headSamples < confirmationCap
		canSamplePrior := priorEligible && priorSamples < confirmationCap
		if len(priorCounts) == 0 || headSamples <= 0 || priorSamples <= 0 || (!needsHead && !canSamplePrior) ||
			expectedFail[evalID] || (len(input.seedRun.Spec.Evals) > 0 && !slices.Contains(input.seedRun.Spec.Evals, evalID)) {
			continue
		}
		headEstimate := stats.PooledWilson(headCounts, stats.DefaultConfidence)
		priorEstimate := stats.PooledWilson(priorCounts, stats.DefaultConfidence)
		delta := stats.DifferenceUnpaired(headEstimate, priorEstimate, stats.DefaultConfidence)
		if delta.CI.Upper < 0 || delta.CI.Lower > 0 ||
			(delta.CI.Lower >= -stats.DefaultEquivalenceMargin && delta.CI.Upper <= stats.DefaultEquivalenceMargin) ||
			delta.Delta >= -stats.DefaultEquivalenceMargin {
			continue
		}
		regressionProbability := posteriorRegressionProbability(headCounts, priorCounts, headSamples, priorSamples)
		if regressionProbability < suspectedRegressionMinProbability {
			continue
		}
		headUpperError := headEstimate.CI.Upper - headEstimate.Point
		priorLowerError := priorEstimate.Point - priorEstimate.CI.Lower
		if needsPrior := canSamplePrior && (!needsHead || priorLowerError > headUpperError); needsHead || needsPrior {
			suspected = append(suspected, suspectedEval{evalID, regressionProbability, delta.Delta, needsHead, needsPrior})
		}
	}
	if len(suspected) == 0 {
		return regressionConfirmPlan{}
	}

	slices.SortFunc(suspected, func(a, b suspectedEval) int {
		return cmp.Or(cmp.Compare(b.regressionProbability, a.regressionProbability), cmp.Compare(a.delta, b.delta), strings.Compare(a.id, b.id))
	})
	maxEvals := configuredTopUpMaxEvals(input)
	collectSide := func(want func(suspectedEval) bool, samples map[string]int) ([]string, int) {
		var ids []string
		clampedBatch := max(input.batchSize, 1)
		for _, candidate := range suspected {
			if !want(candidate) || (maxEvals > 0 && len(ids) >= maxEvals) {
				continue
			}
			ids = append(ids, candidate.id)
			if remaining := confirmationCap - samples[candidate.id]; remaining > 0 && remaining < clampedBatch {
				clampedBatch = remaining
			}
		}
		return ids, clampedBatch
	}
	headEvals, headBatchSize := collectSide(func(s suspectedEval) bool { return s.needsHead }, input.pool.SamplesPerEval)
	priorEvals, priorBatchSize := collectSide(func(s suspectedEval) bool { return s.needsPrior }, priorCommit.pool.SamplesPerEval)
	return regressionConfirmPlan{
		headEvals: headEvals, headBatchSize: headBatchSize,
		priorCommit: priorCommit.sha, priorPool: priorCommit.pool, priorRuns: priorRuns,
		priorEvals: priorEvals, priorBatchSize: priorBatchSize,
	}
}

func (r *HeadTopUpRunner) resolveTopUpSelection(ctx context.Context, input topUpSelectionInput, manifest *v1alpha1.Manifest) ([]string, *v1alpha1.EvalSubsetSpec, string) {
	if manifest != nil {
		if len(input.seedRun.Spec.Evals) > 0 {
			filterManifestEvals(manifest, input.seedRun.Spec.Evals, nil)
		}
		selected, skipReason := r.selectEvalsByVOI(ctx, input, manifest, configuredTopUpMaxEvals(input))
		return selected, nil, skipReason
	}

	// Fallback Stop Condition A when no manifest is available: overall pooled CI half-width reached.
	if input.pool != nil && input.pool.OverallCIHalfWidth() <= input.targetCIHalfWidth {
		return nil, nil, "target CI half-width reached"
	}

	if len(input.seedRun.Spec.Evals) > 0 {
		eligible := slices.DeleteFunc(slices.Clone(input.seedRun.Spec.Evals), func(id string) bool { return input.cappedEvals[id] })
		if len(eligible) == 0 {
			return nil, nil, "all eligible evals reached sample cap"
		}
		return eligible, nil, ""
	}

	var evalSubset *v1alpha1.EvalSubsetSpec
	var cachedHistory *pooling.HistoryEstimate
	loadHistory := func() *pooling.HistoryEstimate {
		if cachedHistory == nil {
			cachedHistory = estimateTopUpHistory(input.allRuns, input.target, input.seedRun, input.model)
		}
		return cachedHistory
	}

	switch {
	case input.target.repoConfig != nil && input.target.repoConfig.EvalSubset != nil &&
		input.target.repoConfig.EvalSubset.MaxEvals != nil && *input.target.repoConfig.EvalSubset.MaxEvals > 0:
		evalSubset = input.target.repoConfig.EvalSubset.DeepCopy()
	case input.cfg.HeadTopUpMaxEvals > 0:
		if history := loadHistory(); history != nil && history.RunCount > 0 {
			maxEvals := input.cfg.HeadTopUpMaxEvals
			evalSubset = &v1alpha1.EvalSubsetSpec{MaxEvals: &maxEvals}
		}
	case input.seedRun.Spec.EvalSubset != nil:
		evalSubset = input.seedRun.Spec.EvalSubset.DeepCopy()
	default:
		evalSubset = focusedEvalSubsetFromHistory(loadHistory())
	}

	if len(input.cappedEvals) > 0 {
		return r.selectUncappedEvals(input, evalSubset, loadHistory)
	}
	return nil, evalSubset, ""
}

func (r *HeadTopUpRunner) selectUncappedEvals(
	input topUpSelectionInput,
	evalSubset *v1alpha1.EvalSubsetSpec,
	loadHistory func() *pooling.HistoryEstimate,
) ([]string, *v1alpha1.EvalSubsetSpec, string) {
	uncapped := collectUncappedEvalIDs(input.commitRuns, input.cappedEvals)
	if len(uncapped) == 0 {
		return nil, nil, "all eligible evals reached sample cap"
	}
	if evalSubset != nil && evalSubset.MaxEvals != nil && *evalSubset.MaxEvals > 0 && *evalSubset.MaxEvals < len(uncapped) {
		subsetManifest := &v1alpha1.Manifest{Evals: make([]v1alpha1.ManifestEval, len(uncapped))}
		for i, id := range uncapped {
			subsetManifest.Evals[i] = v1alpha1.ManifestEval{ID: id}
		}
		options := stratifiedSelectionOptionsFromSpec(evalSubset, r.namespace, input.nextRunName, input.headCommit)
		if selection := pooling.SelectStratifiedEvals(subsetManifest, loadHistory(), options); len(selection.Evals) > 0 {
			return selection.Evals, nil, ""
		}
	}
	return uncapped, nil, ""
}

func estimateTopUpHistory(allRuns []*v1alpha1.Run, target repoBranchTarget, seedRun *v1alpha1.Run, model string) *pooling.HistoryEstimate {
	var repository forge.RepoRef
	if target.repoConfig != nil {
		repository = target.repoConfig.Ref
	} else if seedRun != nil {
		repository, _ = forge.ParseRepoURL(seedRun.Spec.Repo.URL)
	}
	runs := allRuns
	if repository.IsZero() && target.targetRepo != "" {
		runs = slices.DeleteFunc(slices.Clone(allRuns), func(run *v1alpha1.Run) bool {
			if run == nil || run.Labels == nil {
				return true
			}
			tRepo := run.Labels[consumer.LabelTargetRepo]
			if tRepo == "" {
				tRepo = run.Labels[consumer.LabelRepo]
			}
			return tRepo != target.targetRepo
		})
	}
	return pooling.EstimateHistory(runs, pooling.HistoryEstimateOptions{
		Repository: repository,
		Branch:     target.branch,
		Model:      model,
	})
}

func focusedEvalSubsetFromHistory(history *pooling.HistoryEstimate) *v1alpha1.EvalSubsetSpec {
	if history == nil || history.RunCount == 0 || len(history.Evals) < defaultAutoTopUpMinSuiteSize {
		return nil
	}
	highSignal, hasPassing, hasSaturatedFailing := 0, false, false
	for _, evalEst := range history.Evals {
		switch pooling.ClassifyEvalEstimateStratum(evalEst) {
		case pooling.EvalStratumPassing:
			hasPassing = true
		case pooling.EvalStratumSaturatedFailing:
			hasSaturatedFailing = true
		default:
			highSignal++
		}
	}
	activeSaturated := 0
	if hasPassing {
		activeSaturated++
	}
	if hasSaturatedFailing {
		activeSaturated++
	}
	if activeSaturated == 0 {
		return nil
	}
	totalEvals := len(history.Evals)
	minFloor := max(activeSaturated, int(math.Ceil(float64(totalEvals)*pooling.DefaultStratifiedPassingFraction)))
	maxEvals := max(minFloor, highSignal+activeSaturated, int(math.Ceil(float64(highSignal)/(1.0-pooling.DefaultStratifiedPassingFraction))))
	if maxEvals <= 0 || maxEvals >= totalEvals {
		return nil
	}
	return &v1alpha1.EvalSubsetSpec{MaxEvals: &maxEvals}
}

func (r *HeadTopUpRunner) selectEvalsByVOI(ctx context.Context, input topUpSelectionInput, manifest *v1alpha1.Manifest, maxEvals int) ([]string, string) {
	if manifest == nil || len(manifest.Evals) == 0 {
		return nil, "no positive-ROI evals remaining"
	}

	candidates := r.buildVOICandidates(ctx, input, manifest)
	candidateByID := make(map[string]voiCandidate, len(candidates))
	for _, candidate := range candidates {
		candidateByID[candidate.eval.ID] = candidate
	}

	openedEvalSets := make(map[string]bool)
	timeBudget := input.cfg.HeadTopUpTimeBudget.Seconds()
	elapsed, budgetBlocked := 0.0, false
	var selected []string

	for len(candidates) > 0 && (maxEvals <= 0 || len(selected) < maxEvals) {
		actions := make([]scheduler.Action, 0, len(candidates))
		for _, candidate := range candidates {
			actions = append(actions, candidate.toAction(input, openedEvalSets[candidate.eval.EvalSet]))
		}
		ranked := scheduler.Rank(actions).Ranked
		if len(ranked) == 0 {
			break
		}

		var picked *scheduler.ScoredAction
		var pickedBudgetCost float64
		for i := range ranked {
			candidate := candidateByID[ranked[i].Action.ID]
			budgetCost := ranked[i].MarginalCost
			if !ranked[i].Action.WarmSandbox && !candidate.setupMeasured {
				budgetCost = ranked[i].Action.ExecutionCost
			}
			if timeBudget <= 0 || elapsed+budgetCost <= timeBudget {
				picked, pickedBudgetCost = &ranked[i], budgetCost
				break
			}
		}
		if picked == nil {
			budgetBlocked = true
			break
		}

		selected = append(selected, picked.Action.ID)
		elapsed += pickedBudgetCost
		if evalSet := candidateByID[picked.Action.ID].eval.EvalSet; evalSet != "" {
			openedEvalSets[evalSet] = true
		}
		candidates = slices.DeleteFunc(candidates, func(candidate voiCandidate) bool { return candidate.eval.ID == picked.Action.ID })
	}

	if len(selected) == 0 {
		if budgetBlocked {
			return nil, "positive-ROI evals exceed headTopUpTimeBudget"
		}
		return nil, "no positive-ROI evals remaining"
	}
	return selected, ""
}

func (c voiCandidate) toAction(input topUpSelectionInput, warm bool) scheduler.Action {
	var observedRate *float64
	if totalSamples := float64(c.headSamples) + c.prior.samples; totalSamples > 0 {
		rate := min(max((float64(c.headSuccesses)+c.prior.successes)/totalSamples, 0), 1)
		observedRate = &rate
	}
	executionCost := c.executionCost
	if warm && c.eval.EvalSet != "" {
		executionCost += c.resetCost
	}
	return scheduler.Action{
		ID:                c.eval.ID,
		Kind:              scheduler.ActionEval,
		Origin:            scheduler.OriginBranchTopUp,
		ExistingSamples:   c.headSamples,
		PriorSamples:      c.prior.samples,
		AdditionalSamples: input.batchSize,
		SampleCap:         input.cfg.HeadMaxSamplesPerEval,
		ObservedRate:      observedRate,
		TargetCIHalfWidth: input.targetCIHalfWidth,
		ExecutionCost:     executionCost,
		SetupCost:         c.setupCost,
		WarmSandbox:       warm && c.eval.EvalSet != "",
	}
}

func (r *HeadTopUpRunner) buildVOICandidates(ctx context.Context, input topUpSelectionInput, manifest *v1alpha1.Manifest) []voiCandidate {
	evalSetByName := make(map[string]v1alpha1.ManifestEvalSet, len(manifest.EvalSets))
	for _, evalSet := range manifest.EvalSets {
		evalSetByName[evalSet.Name] = evalSet
	}

	history := estimateTopUpHistory(input.allRuns, input.target, input.seedRun, input.model)
	evalSetEstimateByName := make(map[string]pooling.EvalSetEstimate)
	if history != nil {
		for _, estimate := range history.EvalSets {
			evalSetEstimateByName[estimate.Name] = estimate
		}
	}
	fallbackPerSampleSeconds := suiteFallbackPerSampleSeconds(history)
	priors := r.priorObservationsByEval(ctx, input, manifest.Evals)

	candidates := make([]voiCandidate, 0, len(manifest.Evals))
	for _, eval := range manifest.Evals {
		var headSamples, headSuccesses int
		if input.pool != nil {
			headSamples = input.pool.SamplesPerEval[eval.ID]
			for _, counts := range input.pool.EvalCounts[eval.ID] {
				headSuccesses += counts.Successes
			}
		}
		prior := priors[eval.ID]
		if priorDivergesFromHead(headSamples, headSuccesses, prior) {
			prior = evalPrior{}
		}
		additionalSamples := max(input.batchSize, 1)
		if input.cfg.HeadMaxSamplesPerEval > 0 {
			additionalSamples = min(additionalSamples, max(input.cfg.HeadMaxSamplesPerEval-headSamples, 1))
		}
		executionCost, setupCost, setupMeasured, resetCost := candidateCosts(
			eval, history.Eval(eval.ID), evalSetByName, evalSetEstimateByName, fallbackPerSampleSeconds, additionalSamples,
		)
		candidates = append(candidates, voiCandidate{
			eval:          eval,
			headSamples:   headSamples,
			headSuccesses: headSuccesses,
			prior:         prior,
			executionCost: executionCost,
			setupCost:     setupCost,
			setupMeasured: setupMeasured,
			resetCost:     resetCost,
		})
	}
	return candidates
}

func suiteFallbackPerSampleSeconds(history *pooling.HistoryEstimate) float64 {
	if history != nil {
		var sampleDurations []float64
		for _, estimate := range history.Evals {
			if estimate.ExpectedSampleDurationSeconds > 0 && !math.IsInf(estimate.ExpectedSampleDurationSeconds, 0) {
				sampleDurations = append(sampleDurations, estimate.ExpectedSampleDurationSeconds)
			}
		}
		if len(sampleDurations) > 0 {
			return stats.Median(sampleDurations)
		}
	}
	return defaultTopUpPerSampleSeconds
}

func candidateCosts(
	eval v1alpha1.ManifestEval,
	evalEstimate pooling.EvalEstimate,
	evalSetByName map[string]v1alpha1.ManifestEvalSet,
	evalSetEstimateByName map[string]pooling.EvalSetEstimate,
	fallbackPerSampleSeconds float64,
	additionalSamples int,
) (executionCost, setupCost float64, setupMeasured bool, resetCost float64) {
	perSampleSeconds := evalEstimate.ExpectedSampleDurationSeconds
	if !(perSampleSeconds > 0) || math.IsInf(perSampleSeconds, 0) {
		perSampleSeconds = evalEstimate.ExpectedDurationSeconds
	}
	if !(perSampleSeconds > 0) || math.IsInf(perSampleSeconds, 0) {
		perSampleSeconds = fallbackPerSampleSeconds
	}
	executionCost = perSampleSeconds * float64(max(additionalSamples, 1))
	if eval.EvalSet == "" {
		return executionCost, 0, false, 0
	}
	evalSetEstimate := evalSetEstimateByName[eval.EvalSet]
	resetCost = evalSetEstimate.ExpectedResetDurationSeconds
	if measured := evalSetEstimate.ExpectedSetupDurationSeconds + evalSetEstimate.ExpectedTeardownDurationSeconds; measured > 0 {
		return executionCost, measured, true, resetCost
	}
	if evalSet, ok := evalSetByName[eval.EvalSet]; ok && len(evalSet.SetupCommand) > 0 {
		return executionCost, defaultUnmeasuredSetupSeconds, false, resetCost
	}
	return executionCost, 0, false, resetCost
}

func priorDivergesFromHead(headSamples, headSuccesses int, prior evalPrior) bool {
	if headSamples <= 0 || prior.samples <= 0 {
		return false
	}
	headEstimate := stats.Proportion(headSuccesses, headSamples, stats.DefaultConfidence)
	priorEstimate := stats.ProportionRate(prior.successes/prior.samples, max(int(math.Round(prior.samples)), 1), stats.DefaultConfidence)
	delta := stats.DifferenceUnpaired(headEstimate, priorEstimate, stats.DefaultConfidence)
	return delta.CI.Lower > 0 || delta.CI.Upper < 0
}

func recentPriorCommits(matchedRuns []*v1alpha1.Run, headCommit string) []priorCommitPool {
	runsBySHA := make(map[string][]*v1alpha1.Run)
	for _, run := range matchedRuns {
		if run == nil || (run.Status.Phase != v1alpha1.RunPhaseCompleted && run.Status.Phase != v1alpha1.RunPhaseFailed) ||
			strings.EqualFold(strings.TrimSpace(run.Annotations[discovery.AnnotationModelCacheMode]), "replay") {
			continue
		}
		if sha := pooling.RunCommitSHA(run); sha != "" && sha != headCommit {
			runsBySHA[sha] = append(runsBySHA[sha], run)
		}
	}
	commits := make([]priorCommitPool, 0, len(runsBySHA))
	for sha, runs := range runsBySHA {
		var latest time.Time
		for _, run := range commitRecencyRuns(runs) {
			if commitTime, _ := pooling.RunCommitTime(run); commitTime.After(latest) {
				latest = commitTime
			}
		}
		commits = append(commits, priorCommitPool{sha: sha, commitTime: latest, pool: pooling.PoolCommitRuns(runs, sha)})
	}
	slices.SortFunc(commits, func(a, b priorCommitPool) int {
		return cmp.Or(b.commitTime.Compare(a.commitTime), strings.Compare(b.sha, a.sha))
	})
	if len(commits) > pooling.DefaultHistoryMaxRuns {
		commits = commits[:pooling.DefaultHistoryMaxRuns]
	}
	return commits
}

func (r *HeadTopUpRunner) priorObservationsByEval(ctx context.Context, input topUpSelectionInput, evals []v1alpha1.ManifestEval) map[string]evalPrior {
	if r.changedFiles == nil || input.seedRun == nil || input.seedRun.Spec.Repo.URL == "" {
		return nil
	}
	commits := recentPriorCommits(input.matchedRuns, input.headCommit)
	if len(commits) == 0 {
		return nil
	}

	type diffEntry struct {
		files []string
		ok    bool
	}
	diffCache := make(map[string]diffEntry, len(commits))
	getDiff := func(baseCommit string) ([]string, bool) {
		if cached, seen := diffCache[baseCommit]; seen {
			return cached.files, cached.ok
		}
		diffCtx, cancel := context.WithTimeout(ctx, DefaultArtifactSinkTimeout)
		files, err := r.changedFiles(diffCtx, input.seedRun.Spec.Repo.URL, baseCommit, input.headCommit)
		cancel()
		if err != nil {
			r.logger.V(1).Info("failed to diff changed files for head top-up priors",
				"baseCommit", baseCommit, "headCommit", input.headCommit, "error", err)
			diffCache[baseCommit] = diffEntry{}
			return nil, false
		}
		diffCache[baseCommit] = diffEntry{files: files, ok: true}
		return files, true
	}

	priorCap := maxEffectivePriorSamples
	if input.cfg.HeadMaxSamplesPerEval > 0 {
		priorCap = min(priorCap, float64(input.cfg.HeadMaxSamplesPerEval))
	}
	priors := make(map[string]evalPrior, len(evals))
	for _, eval := range evals {
		var prior evalPrior
		for step, commit := range commits {
			samples := commit.pool.SamplesPerEval[eval.ID]
			if samples <= 0 {
				continue
			}
			files, ok := getDiff(commit.sha)
			if !ok || (len(files) > 0 && affinity.DetermineAffinity(eval.Paths, eval.Spec, files, false, false) != v1alpha1.ComparisonEvalAffinityUnmatched) {
				break
			}
			successes := 0
			for _, counts := range commit.pool.EvalCounts[eval.ID] {
				successes += counts.Successes
			}
			weight := math.Pow(priorCommitDecay, float64(step+1))
			prior.samples += float64(samples) * weight
			prior.successes += float64(successes) * weight
		}
		if prior.samples > priorCap && priorCap > 0 {
			scale := priorCap / prior.samples
			prior.samples = priorCap
			prior.successes *= scale
		}
		if prior.samples > 0 {
			priors[eval.ID] = prior
		}
	}
	return priors
}

func (r *HeadTopUpRunner) loadManifestForRuns(ctx context.Context, runs []*v1alpha1.Run) *v1alpha1.Manifest {
	if r.artifactSink == nil {
		return nil
	}
	for _, run := range runs {
		if run == nil || run.Status.Discovery == nil || run.Status.Discovery.ManifestPath == "" {
			continue
		}
		loadCtx, cancel := context.WithTimeout(ctx, DefaultArtifactSinkTimeout)
		data, err := artifacts.LoadWithTimeout(loadCtx, r.artifactSink, run.Status.Discovery.ManifestPath)
		cancel()
		if err != nil {
			r.logger.Info("warning: failed to load manifest for head top-up subset selection; trying older run", "run", run.Name, "error", err)
			continue
		}
		manifest, err := discovery.ParseManifest(data)
		if err != nil {
			r.logger.Info("warning: failed to parse manifest for head top-up subset selection; trying older run", "run", run.Name, "error", err)
			continue
		}
		return manifest
	}
	return nil
}

func (r *HeadTopUpRunner) determineTargets(cfg ClusterConfig, runs []*v1alpha1.Run) []repoBranchTarget {
	var targets []repoBranchTarget

	if len(cfg.Repositories) > 0 {
		for i := range cfg.Repositories {
			repo := &cfg.Repositories[i]
			branches := repo.Branches
			if len(branches) == 0 {
				branches = []string{"main"}
			}
			configuredModels := repo.ResolvedModels(cfg.Model.DefaultModel)
			for _, b := range branches {
				if len(configuredModels) > 0 {
					for _, m := range configuredModels {
						targets = append(targets, repoBranchTarget{
							repoConfig: repo,
							branch:     b,
							model:      m,
						})
					}
					continue
				}
				seenModels := make(map[string]bool)
				var discoveredModels []string
				for _, run := range runs {
					if !strings.HasPrefix(run.Name, "base-") || run.Labels == nil {
						continue
					}
					if !runMatchesBranch(run, b) || !runMatchesRepoConfig(run, *repo) {
						continue
					}
					if !seenModels[run.Spec.Model] {
						seenModels[run.Spec.Model] = true
						discoveredModels = append(discoveredModels, run.Spec.Model)
					}
				}
				sort.Strings(discoveredModels)
				for _, m := range discoveredModels {
					targets = append(targets, repoBranchTarget{
						repoConfig: repo,
						branch:     b,
						model:      m,
					})
				}
			}
		}
		return targets
	}

	// If no repositories are explicitly configured, discover targets from cluster base-* runs
	type targetKey struct {
		targetRepo string
		branch     string
		model      string
	}
	seen := make(map[targetKey]bool)
	for _, run := range runs {
		if !strings.HasPrefix(run.Name, "base-") || run.Labels == nil {
			continue
		}
		tRepo := run.Labels[consumer.LabelTargetRepo]
		if tRepo == "" {
			tRepo = run.Labels[consumer.LabelRepo]
		}
		branch := run.Labels[consumer.LabelBranch]
		if tRepo == "" || branch == "" {
			continue
		}
		key := targetKey{targetRepo: tRepo, branch: branch, model: run.Spec.Model}
		if !seen[key] {
			seen[key] = true
			targets = append(targets, repoBranchTarget{
				targetRepo: tRepo,
				branch:     branch,
				model:      run.Spec.Model,
			})
		}
	}

	return targets
}

func (r *HeadTopUpRunner) filterRunsForTarget(runs []*v1alpha1.Run, target repoBranchTarget) []*v1alpha1.Run {
	var matched []*v1alpha1.Run
	for _, run := range runs {
		if !strings.HasPrefix(run.Name, "base-") || run.Labels == nil {
			continue
		}

		if !runMatchesBranch(run, target.branch) {
			continue
		}

		if target.repoConfig != nil {
			if !runMatchesRepoConfig(run, *target.repoConfig) {
				continue
			}
		} else if target.targetRepo != "" {
			tRepo := run.Labels[consumer.LabelTargetRepo]
			if tRepo == "" {
				tRepo = run.Labels[consumer.LabelRepo]
			}
			if tRepo != target.targetRepo {
				continue
			}
		}

		if run.Spec.Model != target.model {
			continue
		}

		matched = append(matched, run)
	}
	return matched
}

func runMatchesBranch(run *v1alpha1.Run, branch string) bool {
	if run.Labels == nil {
		return false
	}
	lBranch := run.Labels[consumer.LabelBranch]
	return lBranch == branch || lBranch == consumer.SanitizeLabelValue(branch)
}

func runMatchesRepoConfig(run *v1alpha1.Run, r syncer.RepoConfig) bool {
	if run.Labels == nil {
		return false
	}
	lTarget := run.Labels[consumer.LabelTargetRepo]
	lRepo := run.Labels[consumer.LabelRepo]

	check := func(labelVal string) bool {
		if labelVal == "" {
			return false
		}
		if labelVal == consumer.SanitizeLabelValue(r.Name) ||
			labelVal == consumer.SanitizeLabelValue(r.Ref.String()) ||
			labelVal == consumer.SanitizeLabelValue(r.Ref.Owner+"/"+r.Ref.Name) ||
			(r.Ref.Owner == "-" && labelVal == consumer.SanitizeLabelValue(r.Ref.Name)) {
			return true
		}
		return false
	}

	if check(lTarget) || check(lRepo) {
		return true
	}
	if r.CloneURL != "" && run.Spec.Repo.URL == r.CloneURL {
		return true
	}
	return false
}

func runCommitTime(run *v1alpha1.Run, logger logr.Logger) time.Time {
	if run == nil {
		return time.Time{}
	}
	if run.Annotations != nil {
		if raw := run.Annotations[consumer.AnnotationCommitTime]; raw != "" {
			t, err := time.Parse(time.RFC3339, raw)
			if err != nil {
				if logger.GetSink() != nil {
					logger.V(1).Info("failed to parse commit time annotation, falling back to creation timestamp", "run", run.Name, "annotation", raw, "error", err)
				}
			} else {
				return t
			}
		}
	}
	return run.CreationTimestamp.Time
}

func commitRecencyRuns(runs []*v1alpha1.Run) []*v1alpha1.Run {
	if nonConfirm := slices.DeleteFunc(slices.Clone(runs), isPriorRegressionConfirmRun); len(nonConfirm) > 0 {
		return nonConfirm
	}
	return runs
}

func (r *HeadTopUpRunner) findNewestHeadCommit(runsBySHA map[string][]*v1alpha1.Run) string {
	type commitInfo struct {
		sha        string
		commitTime time.Time
		created    time.Time
	}

	var commits []commitInfo
	for sha, runs := range runsBySHA {
		var latestCTime time.Time
		var latestCreated time.Time
		for _, run := range commitRecencyRuns(runs) {
			ct := runCommitTime(run, r.logger)
			if ct.After(latestCTime) {
				latestCTime = ct
			}
			if run.CreationTimestamp.Time.After(latestCreated) {
				latestCreated = run.CreationTimestamp.Time
			}
		}
		commits = append(commits, commitInfo{
			sha:        sha,
			commitTime: latestCTime,
			created:    latestCreated,
		})
	}

	if len(commits) == 0 {
		return ""
	}

	sort.Slice(commits, func(i, j int) bool {
		if !commits[i].commitTime.Equal(commits[j].commitTime) {
			return commits[i].commitTime.After(commits[j].commitTime)
		}
		if !commits[i].created.Equal(commits[j].created) {
			return commits[i].created.After(commits[j].created)
		}
		return commits[i].sha > commits[j].sha
	})

	return commits[0].sha
}

func hasInFlightRun(runs []*v1alpha1.Run) bool {
	for _, run := range runs {
		switch run.Status.Phase {
		case "", v1alpha1.RunPhasePending, v1alpha1.RunPhaseDiscovering, v1alpha1.RunPhaseRunning:
			return true
		}
	}
	return false
}

func findSeedRun(runs []*v1alpha1.Run) *v1alpha1.Run {
	if len(runs) == 0 {
		return nil
	}

	// Look for a run without topup label or suffix
	for _, r := range runs {
		if r.Labels != nil && r.Labels[consumer.LabelTopUp] != "" {
			continue
		}
		return r
	}

	// Fallback to earliest run
	sorted := make([]*v1alpha1.Run, len(runs))
	copy(sorted, runs)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].CreationTimestamp.Before(&sorted[j].CreationTimestamp)
	})
	return sorted[0]
}

func runScoredSamples(run *v1alpha1.Run) int {
	if run == nil {
		return 0
	}
	total := 0
	for _, t := range run.Status.Evals {
		if t.ID == "" {
			continue
		}
		if tc, ok := pooling.ExtractEvalCounts(t); ok {
			total += tc.Samples
		}
	}
	return total
}

func sortRunsDescending(runs []*v1alpha1.Run) []*v1alpha1.Run {
	if len(runs) == 0 {
		return nil
	}
	sorted := make([]*v1alpha1.Run, len(runs))
	copy(sorted, runs)
	sort.Slice(sorted, func(i, j int) bool {
		idxI := runTopUpIndex(sorted[i])
		idxJ := runTopUpIndex(sorted[j])
		if idxI != idxJ {
			return idxI > idxJ
		}
		return sorted[i].CreationTimestamp.After(sorted[j].CreationTimestamp.Time)
	})
	return sorted
}

func findLatestCompletedRun(runs []*v1alpha1.Run) *v1alpha1.Run {
	sorted := sortRunsDescending(runs)
	if len(sorted) == 0 {
		return nil
	}
	return sorted[0]
}

func runTopUpIndex(run *v1alpha1.Run) int {
	if run == nil || run.Labels == nil {
		return 1
	}
	val := run.Labels[consumer.LabelTopUp]
	if val == "" {
		return 1
	}
	n, err := strconv.Atoi(val)
	if err != nil || n < 1 {
		return 1
	}
	return n
}

func findNextRunName(seedRun *v1alpha1.Run, existing map[string]bool) (int, string) {
	baseName := seedRun.Name
	for n := 2; ; n++ {
		candidate := fmt.Sprintf("%s-%d", baseName, n)
		if !existing[candidate] {
			return n, candidate
		}
	}
}

func determineNextSampleRange(prevRun *v1alpha1.Run, batchSize int) *v1alpha1.SampleRange {
	if prevRun == nil {
		return &v1alpha1.SampleRange{Start: 1, End: batchSize}
	}

	prevEnd := batchSize
	if prevRun.Spec.SampleRange != nil {
		prevEnd = prevRun.Spec.SampleRange.End
	}

	requestedSamples := batchSize
	if prevRun.Spec.SampleRange != nil {
		requestedSamples = prevRun.Spec.SampleRange.End - prevRun.Spec.SampleRange.Start + 1
	}

	datasetExhausted := false
	if len(prevRun.Status.Evals) > 0 {
		for _, t := range prevRun.Status.Evals {
			if t.PossibleSamples > 0 {
				if prevEnd >= t.PossibleSamples {
					datasetExhausted = true
					break
				}
			} else if t.Phase == v1alpha1.EvalPhaseCompleted && t.Samples < requestedSamples {
				datasetExhausted = true
				break
			}
		}
	}

	if datasetExhausted {
		return &v1alpha1.SampleRange{Start: 1, End: batchSize}
	}

	return &v1alpha1.SampleRange{
		Start: prevEnd + 1,
		End:   prevEnd + batchSize,
	}
}
