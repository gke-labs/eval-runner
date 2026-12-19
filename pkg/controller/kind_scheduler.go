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
	"context"
	"fmt"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/gke-labs/eval-runner/pkg/scheduler"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

// allowedKindSlots returns how many of freeSlots this Run's pending kind evals
// may claim without displacing strictly higher-ROI pending kind evals on other
// active Runs, plus a concise reason when any action is deferred.
func allowedKindSlots(ownActions []scheduler.Action, competingRanked []scheduler.ScoredAction, freeSlots int) (int, string) {
	freeSlots = max(freeSlots, 0)
	allowed := 0
	deferredReason := ""
	for _, own := range scheduler.Rank(ownActions).Ranked {
		higherOther := 0
		for _, competing := range competingRanked {
			if competing.ROI <= own.ROI {
				break
			}
			higherOther++
		}
		if higherOther+allowed < freeSlots {
			allowed++
			continue
		}
		if deferredReason == "" && higherOther > 0 {
			blocker := competingRanked[0]
			deferredReason = fmt.Sprintf("own=%s; waiting %s (%s)", own.Reason, blocker.Action.ID, blocker.Reason)
		}
	}
	return allowed, deferredReason
}

// reserveRankedKindEvalSlots reserves free kind slots for pending kind evals,
// deferring slots needed by strictly higher-ROI competing Runs while leaving
// behavior unchanged when no other Run has pending kind evals.
func (r *RunReconciler) reserveRankedKindEvalSlots(
	ctx context.Context, run *v1alpha1.Run, plan *evalSetPlan, availableSlots, maxKindSandboxes int,
) (int, func(), error) {
	pendingKindCount := countPendingKindEvals(run.Status.Evals, plan.manifestTasksByID)
	if pendingKindCount == 0 {
		return availableSlots, func() {}, nil
	}
	competingActions, err := r.collectCompetingKindEvalActions(ctx, run)
	if err != nil {
		return 0, nil, err
	}
	competingRanked := scheduler.Rank(competingActions).Ranked
	desiredKindSlots := min(availableSlots, pendingKindCount)
	var deferredReason string
	var grantedKindSlots, activeKindSandboxes int
	var release func()
	if len(competingRanked) == 0 {
		grantedKindSlots, activeKindSandboxes, release, err = r.reserveGlobalKindSlots(ctx, desiredKindSlots, maxKindSandboxes)
	} else {
		ownActions := r.collectPendingKindEvalActions(run, plan)
		desiredKindSlots = min(desiredKindSlots, len(ownActions))
		grantedKindSlots, activeKindSandboxes, release, err = r.reserveGlobalSlots(
			ctx, &r.reservedKindSlots, r.countActiveKindSandboxes, desiredKindSlots, maxKindSandboxes,
			func(remaining int) int {
				var allowed int
				allowed, deferredReason = allowedKindSlots(ownActions, competingRanked, remaining)
				return allowed
			},
		)
	}
	if err != nil {
		return 0, nil, err
	}
	logger := logf.FromContext(ctx)
	if deferredReason != "" {
		logger.V(1).Info("Deferring kind sandbox launch; higher-ROI competing kind work waiting",
			"run", run.Name, "grantedKindSlots", grantedKindSlots, "activeKindSandboxes", activeKindSandboxes,
			"maxParallelKindSandboxes", maxKindSandboxes, "reason", deferredReason)
	} else if grantedKindSlots == 0 && desiredKindSlots > 0 {
		logger.V(1).Info("Deferring kind sandbox launch; maxParallelKindSandboxes limit reached",
			"run", run.Name, "activeKindSandboxes", activeKindSandboxes, "maxParallelKindSandboxes", maxKindSandboxes)
	}
	return grantedKindSlots, release, nil
}

// collectCompetingKindEvalActions gathers pending kind eval actions from other
// active Running, non-superseded Runs with pending evals in the same namespace.
func (r *RunReconciler) collectCompetingKindEvalActions(ctx context.Context, run *v1alpha1.Run) ([]scheduler.Action, error) {
	var runList v1alpha1.RunList
	if err := r.runClient().List(ctx, &runList, client.InNamespace(run.Namespace)); err != nil {
		return nil, fmt.Errorf("listing active runs for kind-slot scheduling: %w", err)
	}
	logger := logf.FromContext(ctx)
	var actions []scheduler.Action
	for i := range runList.Items {
		candidate := &runList.Items[i]
		if (candidate.Name == run.Name && candidate.Namespace == run.Namespace) ||
			!candidate.DeletionTimestamp.IsZero() || candidate.Status.Phase != v1alpha1.RunPhaseRunning ||
			isRunSuperseded(candidate) || countPendingEvals(candidate.Status.Evals) == 0 {
			continue
		}
		manifest, err := r.getOrLoadManifest(ctx, candidate)
		if err != nil || manifest == nil {
			if err != nil {
				logger.V(1).Info("Skipping competing run in kind-slot scheduling; manifest unavailable",
					"run", run.Name, "competingRun", candidate.Name, "error", err)
			}
			continue
		}
		actions = append(actions, r.collectPendingKindEvalActions(candidate, buildEvalSetPlan(manifest))...)
	}
	return actions, nil
}

// collectPendingKindEvalActions builds cold scheduler actions for a Run's ready
// pending kind evals (pooled evalSets and standalone evals), bounded by the
// Run's remaining parallel slot budget.
func (r *RunReconciler) collectPendingKindEvalActions(run *v1alpha1.Run, plan *evalSetPlan) []scheduler.Action {
	evalSetPools := evalSetPoolsFromStatus(run.Status.EvalSetPools)
	runningStandalone := 0
	for _, evalStatus := range run.Status.Evals {
		if evalStatus.Phase == v1alpha1.EvalPhaseRunning && !plan.isPooledTask(evalStatus.ID) {
			runningStandalone++
		}
	}
	runAvailable := r.maxParallelEvals() - runningStandalone - evalSetPools.activeSandboxCount()
	if runAvailable <= 0 {
		return nil
	}
	prebuildPhases := prebuildPhaseByName(run.Status.Prebuilds)
	pendingReadyByEvalSet, readyEvalSetOrder := countReadyPendingTasksByTaskSet(run.Status.Evals, plan, prebuildPhases)
	maxSetupFailures := r.maxEvalSetSetupFailures()
	var candidates []scheduler.Action
	for _, evalSetName := range readyEvalSetOrder {
		evalSet := plan.taskSetsByName[evalSetName]
		if !evalSetRequiresDinD(evalSet) {
			continue
		}
		pool := evalSetPools.getOrCreatePool(evalSetName)
		needed := min(desiredAdditionalTaskSetSandboxes(evalSet, pool, pendingReadyByEvalSet[evalSetName], maxSetupFailures), runAvailable)
		setupCost := r.evalSetActionSetupCost(evalSet, pool)
		for _, evalStatus := range run.Status.Evals {
			if needed <= 0 {
				break
			}
			if evalStatus.Phase == v1alpha1.EvalPhasePending && plan.pooledTaskSetByTaskID[evalStatus.ID] == evalSetName &&
				isTaskPrebuildReady(evalStatus.ID, evalSetName, plan, prebuildPhases) {
				if manifestEval, exists := plan.manifestTasksByID[evalStatus.ID]; exists {
					candidates = append(candidates, r.buildEvalKindAction(run, evalStatus, manifestEval, setupCost))
					needed--
				}
			}
		}
	}
	for _, evalStatus := range run.Status.Evals {
		if evalStatus.Phase != v1alpha1.EvalPhasePending || plan.isPooledTask(evalStatus.ID) {
			continue
		}
		if manifestEval, exists := plan.manifestTasksByID[evalStatus.ID]; exists && taskRequiresDinD(manifestEval) &&
			arePrebuildsReady(plan.requiredPrebuildsByEvalID[evalStatus.ID], prebuildPhases) {
			candidates = append(candidates, r.buildEvalKindAction(run, evalStatus, manifestEval, 0))
		}
	}
	if len(candidates) <= runAvailable {
		return candidates
	}
	ranked := scheduler.Rank(candidates).Ranked
	capped := make([]scheduler.Action, 0, min(runAvailable, len(ranked)))
	for i := 0; i < len(ranked) && i < runAvailable; i++ {
		capped = append(capped, ranked[i].Action)
	}
	return capped
}

func (r *RunReconciler) buildEvalKindAction(run *v1alpha1.Run, evalStatus v1alpha1.EvalStatus, manifestEval v1alpha1.ManifestEval, setupCost float64) scheduler.Action {
	origin := scheduler.OriginBranchHead
	if run.Labels[consumer.LabelPR] != "" {
		origin = scheduler.OriginPullRequest
	} else if run.Labels[consumer.LabelTopUp] != "" {
		origin = scheduler.OriginBranchTopUp
	}
	sampleRange := evalStatus.SampleRange
	if sampleRange == nil {
		sampleRange = EffectiveSampleRange(run.Spec)
	}
	existing := max(evalStatus.Samples, evalStatus.SamplesDone)
	if sampleRange != nil && sampleRange.Start > 1 {
		existing += sampleRange.Start - 1
	}
	additional := 1
	if evalStatus.SamplesPlanned > 0 {
		additional = evalStatus.SamplesPlanned
	} else if sampleRange != nil && sampleRange.End >= sampleRange.Start {
		additional = sampleRange.End - sampleRange.Start + 1
	}
	perSampleCost := max(r.executionStepTimeout().Seconds(), 1)
	if manifestEval.TimeoutSeconds != nil && *manifestEval.TimeoutSeconds > 0 {
		perSampleCost = float64(*manifestEval.TimeoutSeconds)
	} else if manifestEval.Agent != nil && manifestEval.Agent.TimeoutSeconds != nil && *manifestEval.Agent.TimeoutSeconds > 0 {
		perSampleCost = float64(*manifestEval.Agent.TimeoutSeconds)
	}
	return scheduler.Action{
		ID:                fmt.Sprintf("%s/%s/eval/%s", run.Namespace, run.Name, evalStatus.ID),
		Kind:              scheduler.ActionEval,
		Origin:            origin,
		ExistingSamples:   existing,
		AdditionalSamples: max(additional, 1),
		ExecutionCost:     perSampleCost * float64(max(additional, 1)),
		SetupCost:         setupCost,
		Superseded:        isRunSuperseded(run),
	}
}

func (r *RunReconciler) evalSetActionSetupCost(evalSet v1alpha1.ManifestEvalSet, pool *evalSetPool) float64 {
	if pool != nil && pool.timing != nil && pool.timing.Setup != nil {
		if count := pool.timing.Setup.CompletedCount + pool.timing.Setup.FailedCount; count > 0 && pool.timing.Setup.TotalDurationMilliseconds > 0 {
			return float64(pool.timing.Setup.TotalDurationMilliseconds) / float64(count) / 1000.0
		}
	}
	if len(evalSet.SetupCommand) > 0 {
		return max(r.effectiveEvalSetSetupTimeout(evalSet).Seconds(), 0)
	}
	return 0
}
