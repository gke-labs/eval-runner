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
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/pki"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

const (
	// DefaultMaxEvalSetSetupFailures is the default maximum number of consecutive
	// warm sandbox boot/setup failures allowed for a taskSet before failing
	// remaining pending tasks in that set.
	DefaultMaxEvalSetSetupFailures = 3

	// minPendingTasksPerScaleOutSandboxWithSetup is the minimum number of remaining
	// ready pending tasks per sandbox required before booting additional warm
	// sandboxes beyond the first for a taskSet that declares setupCommand.
	minPendingTasksPerScaleOutSandboxWithSetup = 2

	// clearWorkspaceOutScript removes all contents inside /out and /logs/verifier
	// without unlinking either mountpoint inode itself so the SubPath volume mounts
	// stay bound on both pre- and post-rollout sandboxes.
	clearWorkspaceOutScript = `for dir in /out /logs/verifier; do mkdir -p "$dir" && for entry in "$dir"/* "$dir"/.[!.]* "$dir"/..?*; do [ -e "$entry" ] || [ -L "$entry" ] || continue; rm -rf -- "$entry"; done; done`
)

type runEvalSetPools struct {
	pools map[string]*evalSetPool
}

type evalSetPool struct {
	taskSetName              string
	nextSandboxSequence      int32
	consecutiveSetupFailures int32
	lastSetupFailureMessage  string
	timing                   *v1alpha1.EvalSetTimingSummary
	sandboxes                map[string]*warmSandbox
}

type evalSetStepTimingObservation struct {
	duration time.Duration
	failed   bool
}

type warmSandbox struct {
	sandboxID                   string
	sandboxName                 string
	state                       v1alpha1.EvalSetSandboxState
	createdAt                   *metav1.Time
	currentTaskID               string
	executionID                 string
	stepStartedAt               *metav1.Time
	resetCount                  int32
	lastErrorMessage            string
	servicePortalBoundPodUID    string
	servicePortalTokenExpiresAt time.Time
	gcpProject                  string
	gkeCluster                  string
	gkeClusterEndpoint          string
}

type evalSetPlan struct {
	manifest                  *v1alpha1.Manifest
	imageCatalog              *manifestImageCatalog
	taskSetsByName            map[string]v1alpha1.ManifestEvalSet
	manifestTasksByID         map[string]v1alpha1.ManifestEval
	pooledTaskSetByTaskID     map[string]string
	requiredPrebuildsByEvalID map[string][]string
}

type evalSetReconcileResult struct {
	activeWarmSandboxCount int
	earliestTokenExpiresAt time.Time
	hasStatusUpdates       bool
	stateChanged           bool
	waitingInGracePeriod   bool
	waitingForPod          bool
	pollingAsync           bool
	minGraceRemaining      time.Duration
	deadlineExceeded       bool
	err                    error
}

type warmSandboxAdvanceItem struct {
	taskSetName   string
	pool          *evalSetPool
	warm          *warmSandbox
	taskSet       v1alpha1.ManifestEvalSet
	taskSetExists bool
	shouldDrain   bool
}

type warmSandboxAdvanceOutcome struct {
	pool                *evalSetPool
	warm                *warmSandbox
	removeFromPool      bool
	setupFailureReason  string
	resetSetupFailures  bool
	setupTiming         *evalSetStepTimingObservation
	resetTiming         *evalSetStepTimingObservation
	teardownTiming      *evalSetStepTimingObservation
	busyTaskID          string
	busyTaskDecision    *runningTaskDecision
	completedTaskID     string
	completedTaskResult *taskExecutionResult
	completedTransition *completedWarmTaskTransition
	result              evalSetReconcileResult
	reconcileErr        error
}

type completedWarmTaskTransition struct {
	pool             *evalSetPool
	sandbox          *warmSandbox
	taskSet          v1alpha1.ManifestEvalSet
	kubernetesObject *sandboxv1beta1.Sandbox
	pod              *corev1.Pod
	markUnhealthy    bool
}

type evalSetEvalStartUpdate struct {
	executionID    string
	timeoutSeconds int
	resources      *v1alpha1.EvalResources
	failureMessage string
}

func clearWorkspaceOutCommand() []string {
	return []string{"/bin/sh", "-c", clearWorkspaceOutScript}
}

func buildEvalSetPlan(manifest *v1alpha1.Manifest) *evalSetPlan {
	imageCatalog := buildManifestImageCatalog(manifest)
	plan := &evalSetPlan{
		manifest:                  manifest,
		imageCatalog:              imageCatalog,
		taskSetsByName:            make(map[string]v1alpha1.ManifestEvalSet),
		manifestTasksByID:         make(map[string]v1alpha1.ManifestEval),
		pooledTaskSetByTaskID:     make(map[string]string),
		requiredPrebuildsByEvalID: evalPrebuildsByIDFromCatalog(manifest, imageCatalog),
	}
	if manifest == nil {
		return plan
	}
	for _, evalSet := range manifest.EvalSets {
		plan.taskSetsByName[evalSet.Name] = evalSet
	}
	for _, manifestEval := range manifest.Evals {
		plan.manifestTasksByID[manifestEval.ID] = manifestEval
		if manifestEval.EvalSet == "" {
			continue
		}
		evalSet, exists := plan.taskSetsByName[manifestEval.EvalSet]
		if !exists {
			continue
		}
		if isEvalEligibleForEvalSetPool(manifestEval, evalSet, imageCatalog) {
			plan.pooledTaskSetByTaskID[manifestEval.ID] = evalSet.Name
		}
	}
	return plan
}

func (plan *evalSetPlan) hasPooledTasks() bool {
	return plan != nil && len(plan.pooledTaskSetByTaskID) > 0
}

func (plan *evalSetPlan) isPooledTask(taskID string) bool {
	if plan == nil {
		return false
	}
	_, pooled := plan.pooledTaskSetByTaskID[taskID]
	return pooled
}

func isEvalEligibleForEvalSetPool(manifestEval v1alpha1.ManifestEval, evalSet v1alpha1.ManifestEvalSet, imageCatalog *manifestImageCatalog) bool {
	if strings.TrimSpace(evalSet.Image) == "" && evalSet.ImageBuild == nil {
		return false
	}
	if !isCommandOnlySandboxTask(&manifestEval) {
		return false
	}
	if manifestEval.Image != evalSet.Image {
		return false
	}
	if (manifestEval.ImageBuild == nil) != (evalSet.ImageBuild == nil) {
		return false
	}
	if manifestEval.ImageBuild != nil && evalSet.ImageBuild != nil {
		if discovery.ImageBuildSpecFingerprint(*manifestEval.ImageBuild) != discovery.ImageBuildSpecFingerprint(*evalSet.ImageBuild) {
			return false
		}
	}
	if imageCatalog != nil {
		if imageCatalog.evals[manifestEval.ID].primaryPrebuild != imageCatalog.evalSets[evalSet.Name].primaryPrebuild {
			return false
		}
	}
	// Eval-scoped imageBuilds require per-eval EVAL_IMAGES injection, so keep those evals standalone.
	if len(manifestEval.ImageBuilds) > 0 {
		return false
	}
	evalDocker := resourcesRequire(manifestEval.Resources, v1alpha1.ResourceTypeDocker)
	evalSetDocker := resourcesRequire(evalSet.Resources, v1alpha1.ResourceTypeDocker)
	if evalDocker != evalSetDocker {
		return false
	}
	evalKindCluster := taskRequiresKindCluster(manifestEval)
	evalSetKindCluster := evalSetRequiresKindCluster(evalSet)
	if evalKindCluster != evalSetKindCluster {
		return false
	}
	if taskRequiresGCPProject(manifestEval) != evalSetRequiresGCPProject(evalSet) {
		return false
	}
	if taskRequiresGKECluster(manifestEval) != evalSetRequiresGKECluster(evalSet) {
		return false
	}
	if !equality.Semantic.DeepEqual(discovery.EvalResourceLimits(manifestEval), discovery.EvalSetResourceLimits(evalSet)) {
		return false
	}
	if (evalDocker || evalKindCluster) && !equality.Semantic.DeepEqual(discovery.DockerResourceLimits(manifestEval), discovery.EvalSetDockerResourceLimits(evalSet)) {
		return false
	}
	if effectiveRepoCheckoutMode(manifestEval.RepoCheckout) != effectiveRepoCheckoutMode(evalSet.RepoCheckout) {
		return false
	}
	return true
}

func evalSetRequiresKindCluster(taskSet v1alpha1.ManifestEvalSet) bool {
	for _, manifestResource := range taskSet.Resources {
		if manifestResource.Type == v1alpha1.ResourceTypeKindCluster {
			return true
		}
	}
	return false
}

func evalSetRequiresGCPProject(taskSet v1alpha1.ManifestEvalSet) bool {
	for _, manifestResource := range taskSet.Resources {
		if manifestResource.Type == v1alpha1.ResourceTypeGCPProject {
			return true
		}
	}
	return false
}

func evalSetRequiresGKECluster(taskSet v1alpha1.ManifestEvalSet) bool {
	for _, manifestResource := range taskSet.Resources {
		if manifestResource.Type == v1alpha1.ResourceTypeGKECluster {
			return true
		}
	}
	return false
}

func warmSandboxEvalEnv(model string, warm *warmSandbox) map[string]string {
	if warm == nil {
		return evalModelEnv(model)
	}
	return evalProcessEnv(model, warm.gcpProject, warm.gkeCluster, warm.gkeClusterEndpoint)
}

func (r *RunReconciler) maxEvalSetSetupFailures() int {
	if r.MaxEvalSetSetupFailures > 0 {
		return r.MaxEvalSetSetupFailures
	}
	return DefaultMaxEvalSetSetupFailures
}

func (r *RunReconciler) effectiveEvalSetSetupTimeout(taskSet v1alpha1.ManifestEvalSet) time.Duration {
	if taskSet.SetupTimeoutSeconds != nil && *taskSet.SetupTimeoutSeconds > 0 {
		return time.Duration(*taskSet.SetupTimeoutSeconds) * time.Second
	}
	return r.executionStepTimeout()
}

func (r *RunReconciler) effectiveEvalSetResetTimeout(taskSet v1alpha1.ManifestEvalSet) time.Duration {
	if taskSet.ResetTimeoutSeconds != nil && *taskSet.ResetTimeoutSeconds > 0 {
		return time.Duration(*taskSet.ResetTimeoutSeconds) * time.Second
	}
	return r.executionStepTimeout()
}

func recordEvalSetStepTiming(step **v1alpha1.EvalSetStepTiming, duration time.Duration, failed bool) {
	durationMilliseconds := max(duration.Milliseconds(), 0)
	if *step == nil {
		*step = &v1alpha1.EvalSetStepTiming{}
	}
	if (*step).CompletedCount == 0 && (*step).FailedCount == 0 {
		(*step).MinDurationMilliseconds = durationMilliseconds
		(*step).MaxDurationMilliseconds = durationMilliseconds
	} else {
		if durationMilliseconds < (*step).MinDurationMilliseconds {
			(*step).MinDurationMilliseconds = durationMilliseconds
		}
		if durationMilliseconds > (*step).MaxDurationMilliseconds {
			(*step).MaxDurationMilliseconds = durationMilliseconds
		}
	}
	if failed {
		(*step).FailedCount++
	} else {
		(*step).CompletedCount++
	}
	(*step).TotalDurationMilliseconds += durationMilliseconds
}

func (pool *evalSetPool) recordSetupTiming(duration time.Duration, failed bool) {
	if pool.timing == nil {
		pool.timing = &v1alpha1.EvalSetTimingSummary{}
	}
	recordEvalSetStepTiming(&pool.timing.Setup, duration, failed)
}

func (pool *evalSetPool) recordResetTiming(duration time.Duration, failed bool) {
	if pool.timing == nil {
		pool.timing = &v1alpha1.EvalSetTimingSummary{}
	}
	recordEvalSetStepTiming(&pool.timing.Reset, duration, failed)
}

func (pool *evalSetPool) recordTeardownTiming(duration time.Duration, failed bool) {
	if pool.timing == nil {
		pool.timing = &v1alpha1.EvalSetTimingSummary{}
	}
	recordEvalSetStepTiming(&pool.timing.Teardown, duration, failed)
}

func applyWarmSandboxTimingOutcome(outcome warmSandboxAdvanceOutcome) {
	if outcome.setupTiming != nil {
		outcome.pool.recordSetupTiming(outcome.setupTiming.duration, outcome.setupTiming.failed)
	}
	if outcome.resetTiming != nil {
		outcome.pool.recordResetTiming(outcome.resetTiming.duration, outcome.resetTiming.failed)
	}
	if outcome.teardownTiming != nil {
		outcome.pool.recordTeardownTiming(outcome.teardownTiming.duration, outcome.teardownTiming.failed)
	}
}

func warmSandboxSetupDuration(warm *warmSandbox, now time.Time) time.Duration {
	if warm.createdAt != nil && !warm.createdAt.IsZero() {
		return max(now.Sub(warm.createdAt.Time), 0)
	}
	return warmSandboxStepDuration(warm, now)
}

func warmSandboxStepDuration(warm *warmSandbox, now time.Time) time.Duration {
	if warm.stepStartedAt != nil && !warm.stepStartedAt.IsZero() {
		return max(now.Sub(warm.stepStartedAt.Time), 0)
	}
	return 0
}

func evalSetPoolsFromStatus(statuses []v1alpha1.EvalSetPoolStatus) *runEvalSetPools {
	runPools := &runEvalSetPools{
		pools: make(map[string]*evalSetPool, len(statuses)),
	}
	for _, poolStatus := range statuses {
		pool := &evalSetPool{
			taskSetName:              poolStatus.Name,
			nextSandboxSequence:      poolStatus.NextSandboxSequence,
			consecutiveSetupFailures: poolStatus.ConsecutiveSetupFailures,
			lastSetupFailureMessage:  poolStatus.LastSetupFailureMessage,
			timing:                   poolStatus.Timing.DeepCopy(),
			sandboxes:                make(map[string]*warmSandbox, len(poolStatus.Sandboxes)),
		}
		for _, sandboxStatus := range poolStatus.Sandboxes {
			pool.sandboxes[sandboxStatus.SandboxID] = &warmSandbox{
				sandboxID:                sandboxStatus.SandboxID,
				sandboxName:              sandboxStatus.SandboxName,
				state:                    sandboxStatus.State,
				createdAt:                sandboxStatus.CreatedAt.DeepCopy(),
				currentTaskID:            sandboxStatus.CurrentEvalID,
				executionID:              sandboxStatus.ExecutionID,
				stepStartedAt:            sandboxStatus.StepStartedAt.DeepCopy(),
				resetCount:               sandboxStatus.ResetCount,
				lastErrorMessage:         sandboxStatus.LastErrorMessage,
				servicePortalBoundPodUID: sandboxStatus.ServicePortalBoundPodUID,
				gcpProject:               sandboxStatus.GCPProject,
				gkeCluster:               sandboxStatus.GKECluster,
				gkeClusterEndpoint:       sandboxStatus.GKEClusterEndpoint,
			}
		}
		runPools.pools[poolStatus.Name] = pool
	}
	return runPools
}

func (runPools *runEvalSetPools) toStatus() []v1alpha1.EvalSetPoolStatus {
	if runPools == nil || len(runPools.pools) == 0 {
		return nil
	}
	poolNames := runPools.sortedPoolNames()
	statuses := make([]v1alpha1.EvalSetPoolStatus, 0, len(poolNames))
	for _, taskSetName := range poolNames {
		pool := runPools.pools[taskSetName]
		if pool.nextSandboxSequence == 0 &&
			pool.consecutiveSetupFailures == 0 &&
			pool.lastSetupFailureMessage == "" &&
			pool.timing == nil &&
			len(pool.sandboxes) == 0 {
			continue
		}
		sandboxIDs := pool.sortedSandboxIDs()
		var sandboxes []v1alpha1.EvalSetSandboxStatus
		if len(sandboxIDs) > 0 {
			sandboxes = make([]v1alpha1.EvalSetSandboxStatus, 0, len(sandboxIDs))
			for _, sandboxID := range sandboxIDs {
				warm := pool.sandboxes[sandboxID]
				sandboxes = append(sandboxes, v1alpha1.EvalSetSandboxStatus{
					SandboxID:                warm.sandboxID,
					SandboxName:              warm.sandboxName,
					State:                    warm.state,
					CreatedAt:                warm.createdAt.DeepCopy(),
					CurrentEvalID:            warm.currentTaskID,
					ExecutionID:              warm.executionID,
					StepStartedAt:            warm.stepStartedAt.DeepCopy(),
					ResetCount:               warm.resetCount,
					LastErrorMessage:         warm.lastErrorMessage,
					ServicePortalBoundPodUID: warm.servicePortalBoundPodUID,
					GCPProject:               warm.gcpProject,
					GKECluster:               warm.gkeCluster,
					GKEClusterEndpoint:       warm.gkeClusterEndpoint,
				})
			}
		}
		statuses = append(statuses, v1alpha1.EvalSetPoolStatus{
			Name:                     pool.taskSetName,
			NextSandboxSequence:      pool.nextSandboxSequence,
			ConsecutiveSetupFailures: pool.consecutiveSetupFailures,
			LastSetupFailureMessage:  pool.lastSetupFailureMessage,
			Timing:                   pool.timing.DeepCopy(),
			Sandboxes:                sandboxes,
		})
	}
	if len(statuses) == 0 {
		return nil
	}
	return statuses
}

func cloneEvalSetPoolStatuses(statuses []v1alpha1.EvalSetPoolStatus) []v1alpha1.EvalSetPoolStatus {
	if len(statuses) == 0 {
		return nil
	}
	cloned := make([]v1alpha1.EvalSetPoolStatus, len(statuses))
	for i := range statuses {
		statuses[i].DeepCopyInto(&cloned[i])
	}
	return cloned
}

func hasActiveEvalSetPoolSandboxes(pools []v1alpha1.EvalSetPoolStatus) bool {
	for _, pool := range pools {
		if len(pool.Sandboxes) > 0 {
			return true
		}
	}
	return false
}

func clearEvalSetPoolSandboxes(status *v1alpha1.RunStatus) {
	for i := range status.EvalSetPools {
		status.EvalSetPools[i].Sandboxes = nil
	}
}

type bulkTeardownResult struct {
	startedAt  time.Time
	finishedAt time.Time
	failed     bool
}

func recordBulkEvalSetPoolTeardowns(status *v1alpha1.RunStatus, teardown bulkTeardownResult) {
	for i := range status.EvalSetPools {
		pool := &status.EvalSetPools[i]
		for _, sandbox := range pool.Sandboxes {
			startedAt := teardown.startedAt
			if sandbox.State == v1alpha1.EvalSetSandboxStateDeleting && sandbox.StepStartedAt != nil && !sandbox.StepStartedAt.IsZero() {
				startedAt = sandbox.StepStartedAt.Time
			}
			if pool.Timing == nil {
				pool.Timing = &v1alpha1.EvalSetTimingSummary{}
			}
			recordEvalSetStepTiming(&pool.Timing.Teardown, max(teardown.finishedAt.Sub(startedAt), 0), teardown.failed)
		}
	}
}

func (r *RunReconciler) persistEvalSetPoolsStatus(
	ctx context.Context,
	runKey types.NamespacedName,
	run *v1alpha1.Run,
	runPools *runEvalSetPools,
) error {
	desired := runPools.toStatus()
	if equality.Semantic.DeepEqual(run.Status.EvalSetPools, desired) {
		return nil
	}
	if err := r.updateRunStatus(ctx, runKey, func(status *v1alpha1.RunStatus, generation int64) {
		status.EvalSetPools = cloneEvalSetPoolStatuses(desired)
	}); err != nil {
		return err
	}
	run.Status.EvalSetPools = desired
	return nil
}

func (runPools *runEvalSetPools) getOrCreatePool(taskSetName string) *evalSetPool {
	pool, exists := runPools.pools[taskSetName]
	if !exists {
		pool = &evalSetPool{
			taskSetName: taskSetName,
			sandboxes:   make(map[string]*warmSandbox),
		}
		runPools.pools[taskSetName] = pool
	}
	return pool
}

func (runPools *runEvalSetPools) activeSandboxCount() int {
	total := 0
	for _, pool := range runPools.pools {
		total += pool.activeSandboxCount()
	}
	return total
}

func (pool *evalSetPool) activeSandboxCount() int {
	count := 0
	for _, sandbox := range pool.sandboxes {
		if sandbox.state != v1alpha1.EvalSetSandboxStateDeleting && sandbox.state != v1alpha1.EvalSetSandboxStateUnhealthy {
			count++
		}
	}
	return count
}

func (pool *evalSetPool) nonBusySandboxCount() int {
	count := 0
	for _, sandbox := range pool.sandboxes {
		switch sandbox.state {
		case v1alpha1.EvalSetSandboxStateBooting, v1alpha1.EvalSetSandboxStateSettingUp, v1alpha1.EvalSetSandboxStateIdle, v1alpha1.EvalSetSandboxStateResetting:
			count++
		}
	}
	return count
}

func (pool *evalSetPool) bootingOrSettingUpCount() int {
	count := 0
	for _, sandbox := range pool.sandboxes {
		if sandbox.state == v1alpha1.EvalSetSandboxStateBooting || sandbox.state == v1alpha1.EvalSetSandboxStateSettingUp {
			count++
		}
	}
	return count
}

func (pool *evalSetPool) hasLiveSandbox() bool {
	for _, sandbox := range pool.sandboxes {
		switch sandbox.state {
		case v1alpha1.EvalSetSandboxStateBooting,
			v1alpha1.EvalSetSandboxStateSettingUp,
			v1alpha1.EvalSetSandboxStateIdle,
			v1alpha1.EvalSetSandboxStateBusy,
			v1alpha1.EvalSetSandboxStateResetting:
			return true
		}
	}
	return false
}

func (pool *evalSetPool) sortedSandboxIDs() []string {
	ids := make([]string, 0, len(pool.sandboxes))
	for sandboxID := range pool.sandboxes {
		ids = append(ids, sandboxID)
	}
	slices.Sort(ids)
	return ids
}

func (runPools *runEvalSetPools) sortedPoolNames() []string {
	names := make([]string, 0, len(runPools.pools))
	for taskSetName := range runPools.pools {
		names = append(names, taskSetName)
	}
	slices.Sort(names)
	return names
}

func (r *RunReconciler) ensureTaskSetAuthToken(
	ctx context.Context,
	run *v1alpha1.Run,
	taskSetName string,
	sandboxID string,
	sandboxKey types.NamespacedName,
) (string, error) {
	if token, ok := r.getAuthToken(sandboxKey.String()); ok && token != "" {
		return token, nil
	}

	secretNamespace := run.Namespace
	if secretNamespace == "" {
		secretNamespace = discovery.DefaultControllerNamespace
	}
	secretName := discovery.EvalSetAuthSecretNameForRun(run.Name, taskSetName, sandboxID)
	secretKey := types.NamespacedName{Namespace: secretNamespace, Name: secretName}

	reader := r.uncachedReader()
	var secret corev1.Secret
	if err := reader.Get(ctx, secretKey, &secret); err == nil {
		if tokenBytes, ok := secret.Data["token"]; ok && len(tokenBytes) > 0 {
			token := string(tokenBytes)
			r.setAuthToken(sandboxKey.String(), token)
			return token, nil
		}
	} else if !apierrors.IsNotFound(err) {
		return "", fmt.Errorf("failed to get taskSet auth secret: %w", err)
	}

	token, err := generateAuthToken()
	if err != nil {
		return "", err
	}

	secret = corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      secretName,
			Namespace: secretNamespace,
		},
		Type: corev1.SecretTypeOpaque,
		Data: map[string][]byte{
			"token": []byte(token),
		},
	}
	if r.Scheme != nil {
		if err := controllerutil.SetControllerReference(run, &secret, r.Scheme); err != nil {
			return "", fmt.Errorf("failed to set controller reference on taskSet auth secret: %w", err)
		}
	}

	if err := r.Create(ctx, &secret); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return "", fmt.Errorf("failed to create taskSet auth secret: %w", err)
		}
		if getErr := reader.Get(ctx, secretKey, &secret); getErr != nil {
			return "", fmt.Errorf("failed to get existing taskSet auth secret: %w", getErr)
		}
		tokenBytes, ok := secret.Data["token"]
		if !ok || len(tokenBytes) == 0 {
			return "", fmt.Errorf("existing taskSet auth secret %s lacks a token", secretKey)
		}
		token = string(tokenBytes)
	}

	r.setAuthToken(sandboxKey.String(), token)
	return token, nil
}

func (r *RunReconciler) cleanupEvalSetAuthToken(
	ctx context.Context,
	runNamespace string,
	runName string,
	taskSetName string,
	sandboxID string,
	sandboxKey types.NamespacedName,
) {
	r.deleteAuthToken(sandboxKey.String())
	if err := r.pki().DeleteServerCertSecret(ctx, sandboxKey.Name); err != nil {
		logger := log.FromContext(ctx)
		logger.V(1).Info("Failed to delete taskSet server cert secret", "sandbox", sandboxKey.Name, "error", err)
	}
	if runNamespace == "" {
		runNamespace = discovery.DefaultControllerNamespace
	}
	if taskSetName == "" || sandboxID == "" {
		return
	}
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      discovery.EvalSetAuthSecretNameForRun(runName, taskSetName, sandboxID),
			Namespace: runNamespace,
		},
	}
	if err := r.Delete(ctx, secret); err != nil && !apierrors.IsNotFound(err) {
		logger := log.FromContext(ctx)
		logger.V(1).Info("Failed to delete taskSet auth secret", "secret", secret.Name, "error", err)
	}
}

func (r *RunReconciler) buildTaskSetSandbox(
	run *v1alpha1.Run,
	plan *evalSetPlan,
	taskSet v1alpha1.ManifestEvalSet,
	sandboxID string,
	sandboxName string,
	authToken string,
	gkeCluster *discovery.GKEClusterConfig,
) *sandboxv1beta1.Sandbox {
	var dockerLimits corev1.ResourceList
	requiresDocker := resourcesRequire(taskSet.Resources, v1alpha1.ResourceTypeDocker)
	requiresKindCluster := evalSetRequiresKindCluster(taskSet)
	if requiresDocker || requiresKindCluster {
		dockerLimits = discovery.EvalSetDockerResourceLimits(taskSet)
	}

	resolvedEvalSetImage, evalSetResolvedImages := r.resolveEvalSetSandboxImages(run, run.Status.Evals, plan, taskSet)

	var imageRegistry string
	if len(evalSetResolvedImages) > 0 || evalSetHasDeclaredImages(plan, taskSet) {
		imageRegistry, _ = r.resolveImageRegistry(run)
	} else if evalSetNeedsRegistry(plan, taskSet) {
		r.cfgMu.RLock()
		imageRegistry = r.Config.ServicePortal.RegistryServicePortalHostForRun(run)
		r.cfgMu.RUnlock()
	}

	return discovery.BuildEvalSetSandbox(run, taskSet.Name, sandboxID, discovery.EvalSandboxConfig{
		Namespace:              r.sandboxNamespace(),
		ControllerInstance:     r.InstanceID,
		Image:                  resolvedEvalSetImage,
		AuthTokenDigest:        discovery.AuthTokenDigest(authToken),
		ServerCertSecret:       pki.ServerSecretName(sandboxName),
		CAConfigMap:            pki.DefaultCAConfigMapName,
		SandboxdImage:          r.sandboxdImage(),
		CloneRepo:              shouldCloneRepo(run, taskSet.RepoCheckout),
		StepTimeoutSeconds:     int(r.executionStepTimeout().Seconds()),
		SandboxEval:            true,
		Docker:                 requiresDocker,
		DockerLimits:           dockerLimits,
		KindCluster:            requiresKindCluster,
		GKECluster:             gkeCluster,
		Limits:                 discovery.EvalSetResourceLimits(taskSet),
		ServicePortalIntercept: r.ServicePortalClient != nil,
		ImageRegistry:          imageRegistry,
		ResolvedImages:         evalSetResolvedImages,
	})
}

func sandboxWorkspaceRootFromPod(pod *corev1.Pod) string {
	if pod == nil {
		return ""
	}
	for _, container := range pod.Spec.Containers {
		for _, args := range [][]string{container.Command, container.Args} {
			for index, arg := range args {
				if rootDirectory, ok := strings.CutPrefix(arg, "--root-dir="); ok && rootDirectory != "" {
					return rootDirectory
				}
				if arg == "--root-dir" && index+1 < len(args) && args[index+1] != "" {
					return args[index+1]
				}
			}
		}
	}
	return ""
}

func (r *RunReconciler) newTaskSetSandboxClient(
	ctx context.Context,
	run *v1alpha1.Run,
	taskSetName string,
	sandboxID string,
	sandbox *sandboxv1beta1.Sandbox,
	pod *corev1.Pod,
) (sandboxclient.Client, error) {
	authToken, err := r.ensureTaskSetAuthToken(ctx, run, taskSetName, sandboxID, types.NamespacedName{
		Namespace: sandbox.Namespace,
		Name:      sandbox.Name,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to get taskSet auth token: %w", err)
	}
	if r.SandboxClient != nil {
		return r.SandboxClient, nil
	}
	var options []sandboxclient.Option
	if authToken != "" {
		options = append(options, sandboxclient.WithAuthToken(authToken))
	}
	if tlsConfig := r.pki().ClientTLSConfig(sandbox.Name, sandbox.Namespace); tlsConfig != nil {
		options = append(options, sandboxclient.WithTLSConfig(tlsConfig))
	}
	if workspaceRoot := sandboxWorkspaceRootFromPod(pod); workspaceRoot != "" {
		options = append(options, sandboxclient.WithWorkspaceRoot(workspaceRoot))
	}
	factory := r.ClientFactory
	if factory == nil {
		factory = sandboxclient.DefaultFactory()
	}
	sandboxClient, err := factory.NewClient(pod.Status.PodIP, options...)
	if err != nil {
		return nil, fmt.Errorf("failed to create taskSet sandbox client: %w", err)
	}
	return sandboxClient, nil
}

func (r *RunReconciler) deleteWarmSandboxResources(
	ctx context.Context,
	run *v1alpha1.Run,
	taskSetName string,
	warm *warmSandbox,
	kubernetesSandbox *sandboxv1beta1.Sandbox,
) (bool, *evalSetStepTimingObservation) {
	logger := log.FromContext(ctx).WithValues("run", run.Name, "taskSet", taskSetName, "sandbox", warm.sandboxName)
	teardownStartedAt := r.now()
	if warm.state == v1alpha1.EvalSetSandboxStateDeleting && warm.stepStartedAt != nil && !warm.stepStartedAt.IsZero() {
		teardownStartedAt = warm.stepStartedAt.Time
	} else {
		startedAt := metav1.NewTime(teardownStartedAt)
		warm.state = v1alpha1.EvalSetSandboxStateDeleting
		warm.stepStartedAt = &startedAt
	}

	sandboxNamespace := r.sandboxNamespace()
	sandboxKey := types.NamespacedName{Namespace: sandboxNamespace, Name: warm.sandboxName}
	target := kubernetesSandbox
	if target == nil {
		target = &sandboxv1beta1.Sandbox{
			ObjectMeta: metav1.ObjectMeta{
				Name:      warm.sandboxName,
				Namespace: sandboxNamespace,
			},
		}
	}

	deleteErr := r.Delete(ctx, target)
	if deleteErr != nil && !apierrors.IsNotFound(deleteErr) {
		logger.Error(deleteErr, "Failed to delete warm taskSet sandbox")
		return false, nil
	}

	r.cleanupEvalSetAuthToken(ctx, run.Namespace, run.Name, taskSetName, warm.sandboxID, sandboxKey)
	if warm.gcpProject != "" {
		r.cleanupWarmSandboxGCPProject(ctx, run.Name, taskSetName, warm.sandboxName, warm.gcpProject)
	}
	if warm.gkeCluster != "" {
		r.cleanupWarmSandboxGKECluster(ctx, run.Name, taskSetName, warm.sandboxName, warm.gkeCluster)
	}
	logger.Info("Deleted warm taskSet sandbox")
	return true, &evalSetStepTimingObservation{duration: max(r.now().Sub(teardownStartedAt), 0)}
}

func (r *RunReconciler) teardownWarmSandbox(
	ctx context.Context,
	run *v1alpha1.Run,
	pool *evalSetPool,
	warm *warmSandbox,
	kubernetesSandbox *sandboxv1beta1.Sandbox,
) bool {
	removed, teardownTiming := r.deleteWarmSandboxResources(ctx, run, pool.taskSetName, warm, kubernetesSandbox)
	if !removed {
		return false
	}
	if teardownTiming != nil {
		pool.recordTeardownTiming(teardownTiming.duration, teardownTiming.failed)
	}
	delete(pool.sandboxes, warm.sandboxID)
	return true
}

func (r *RunReconciler) ensureTaskSetServicePortalBound(
	ctx context.Context,
	run *v1alpha1.Run,
	taskSet v1alpha1.ManifestEvalSet,
	warm *warmSandbox,
	pod *corev1.Pod,
) (bool, error) {
	if r.ServicePortalClient == nil || pod == nil {
		return false, nil
	}
	alreadyBound := isServicePortalPodBound(warm.servicePortalBoundPodUID, pod)
	requiredOAuthSecretNames := requiredServicePortalOAuthSecretNames(taskSet.Resources)
	if alreadyBound {
		if len(requiredOAuthSecretNames) == 0 {
			return false, nil
		}
		expiresAt, needsRefresh, err := r.inspectServicePortalOAuthTokenExpiry(ctx, run, string(pod.UID), requiredOAuthSecretNames)
		if err != nil {
			return false, err
		}
		if !needsRefresh {
			warm.servicePortalTokenExpiresAt = expiresAt
			return false, nil
		}
	}
	if !isPodReadyForServicePortalBind(pod) {
		return true, nil
	}
	r.cfgMu.RLock()
	servicePortalOptions := r.Config.ServicePortal
	r.cfgMu.RUnlock()

	bindContext, bindCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.servicePortalBindTimeout())
	policy, secrets, modelCredential, prepareErr := r.prepareServicePortalBinding(
		bindContext,
		run,
		fmt.Sprintf("taskSet %q", taskSet.Name),
		servicePortalOptions,
		taskSet.Resources,
		&leasedSandboxResources{
			gcpProject:         warm.gcpProject,
			gkeCluster:         warm.gkeCluster,
			gkeClusterEndpoint: warm.gkeClusterEndpoint,
		},
	)
	if prepareErr != nil {
		bindCancel()
		return false, prepareErr
	}
	bindErr := r.bindServicePortalPolicy(bindContext, string(pod.UID), policy, secrets, modelCredential)
	bindCancel()
	if bindErr != nil {
		return false, bindErr
	}
	warm.servicePortalBoundPodUID = string(pod.UID)
	if len(requiredOAuthSecretNames) > 0 {
		expiresAt, _ := earliestBoundSecretExpiresAt(secrets, requiredOAuthSecretNames)
		warm.servicePortalTokenExpiresAt = expiresAt
	} else {
		warm.servicePortalTokenExpiresAt = time.Time{}
	}
	if alreadyBound {
		log.FromContext(ctx).Info("Refreshed service portal OAuth2 token for warm taskSet sandbox",
			"run", run.Name, "taskSet", taskSet.Name, "sandbox", warm.sandboxName, "podUID", pod.UID, "expiresAt", warm.servicePortalTokenExpiresAt)
	}
	return false, nil
}

func countReadyPendingTasksByTaskSet(
	tasks []v1alpha1.EvalStatus,
	plan *evalSetPlan,
	prebuildPhases map[string]v1alpha1.PrebuildPhase,
) (map[string]int, []string) {
	counts := make(map[string]int)
	var order []string
	evalSetImagesReady := make(map[string]bool)
	for _, task := range tasks {
		if task.Phase != v1alpha1.EvalPhasePending {
			continue
		}
		taskSetName, pooled := plan.pooledTaskSetByTaskID[task.ID]
		if !pooled {
			continue
		}
		readyForEvalSet, checked := evalSetImagesReady[taskSetName]
		if !checked {
			evalSet, exists := plan.taskSetsByName[taskSetName]
			if exists && plan.imageCatalog != nil {
				readyForEvalSet = arePrebuildsReady(activeEvalSetImagePrebuilds(tasks, plan, evalSet), prebuildPhases)
			} else {
				readyForEvalSet = true
			}
			evalSetImagesReady[taskSetName] = readyForEvalSet
		}
		if !readyForEvalSet {
			continue
		}
		if !isTaskPrebuildReady(task.ID, taskSetName, plan, prebuildPhases) {
			continue
		}
		if counts[taskSetName] == 0 {
			order = append(order, taskSetName)
		}
		counts[taskSetName]++
	}
	return counts, order
}

func isTaskPrebuildReady(
	taskID string,
	taskSetName string,
	plan *evalSetPlan,
	prebuildPhases map[string]v1alpha1.PrebuildPhase,
) bool {
	if taskSet, exists := plan.taskSetsByName[taskSetName]; exists && taskSet.Prebuild != "" {
		if prebuildPhases[taskSet.Prebuild] != v1alpha1.PrebuildPhaseCompleted {
			return false
		}
	}
	if requiredPrebuilds := plan.requiredPrebuildsByEvalID[taskID]; len(requiredPrebuilds) > 0 {
		if !arePrebuildsReady(requiredPrebuilds, prebuildPhases) {
			return false
		}
	}
	return true
}

func (r *RunReconciler) observeTaskSetSandboxAndPod(
	ctx context.Context,
	warm *warmSandbox,
	sandboxesByName map[string]sandboxv1beta1.Sandbox,
) (*sandboxv1beta1.Sandbox, *corev1.Pod, error) {
	var sandboxPointer *sandboxv1beta1.Sandbox
	if listed, exists := sandboxesByName[warm.sandboxName]; exists {
		sandboxCopy := listed
		sandboxPointer = &sandboxCopy
	} else {
		var fetched sandboxv1beta1.Sandbox
		sandboxKey := types.NamespacedName{Namespace: r.sandboxNamespace(), Name: warm.sandboxName}
		if err := r.uncachedReader().Get(ctx, sandboxKey, &fetched); err == nil {
			sandboxPointer = &fetched
		} else if !apierrors.IsNotFound(err) {
			return nil, nil, err
		}
	}
	if sandboxPointer == nil {
		return nil, nil, nil
	}

	podName := sandboxPointer.Name
	if annotatedPodName := sandboxPointer.Annotations[sandboxv1beta1.SandboxPodNameAnnotation]; annotatedPodName != "" {
		podName = annotatedPodName
	}
	var pod corev1.Pod
	podKey := types.NamespacedName{Namespace: sandboxPointer.Namespace, Name: podName}
	if err := r.Get(ctx, podKey, &pod); err != nil {
		if apierrors.IsNotFound(err) {
			return sandboxPointer, nil, nil
		}
		return sandboxPointer, nil, err
	}
	if !isUsableSandboxPod(&pod, sandboxPointer.UID) {
		return sandboxPointer, nil, nil
	}
	return sandboxPointer, &pod, nil
}

func warmSandboxPodFailureReason(sandbox *sandboxv1beta1.Sandbox, pod *corev1.Pod) string {
	if sandbox == nil {
		return "warm taskSet sandbox missing"
	}
	if !sandbox.DeletionTimestamp.IsZero() {
		return "warm taskSet sandbox is terminating"
	}
	if pod == nil {
		return "warm taskSet pod missing or terminating"
	}
	if initFailure := taskPodInitFailureMessage(pod); initFailure != "" {
		return initFailure
	}
	if pod.Status.Phase == corev1.PodFailed {
		return taskPodFailureMessage(pod)
	}
	if pod.Status.Phase == corev1.PodSucceeded {
		return "warm taskSet pod succeeded unexpectedly"
	}
	finishedCondition := meta.FindStatusCondition(sandbox.Status.Conditions, string(sandboxv1beta1.SandboxConditionFinished))
	if finishedCondition != nil && finishedCondition.Status == metav1.ConditionTrue {
		return fmt.Sprintf("warm taskSet sandbox finished unexpectedly: %s", finishedCondition.Message)
	}
	return ""
}

func collectTrackedTaskSetSandboxNames(runPools *runEvalSetPools) map[string]struct{} {
	trackedNames := make(map[string]struct{})
	for _, pool := range runPools.pools {
		for _, warm := range pool.sandboxes {
			trackedNames[warm.sandboxName] = struct{}{}
		}
	}
	return trackedNames
}

func (r *RunReconciler) reconcileExistingEvalSetPools(
	ctx context.Context,
	req ctrl.Request,
	run *v1alpha1.Run,
	plan *evalSetPlan,
) (evalSetReconcileResult, error) {
	var result evalSetReconcileResult
	if !plan.hasPooledTasks() && len(run.Status.EvalSetPools) == 0 {
		return result, nil
	}

	logger := log.FromContext(ctx).WithValues("run", run.Name)
	runPools := evalSetPoolsFromStatus(run.Status.EvalSetPools)

	// 1. List existing RoleTaskSet sandboxes in the sandbox namespace.
	// Adopt tracked sandboxes from run.Status.TaskSetPools regardless of AnnotationControllerInstance
	// so warm sandboxes survive controller restarts; delete only genuinely untracked orphaned sandboxes.
	var taskSetSandboxList sandboxv1beta1.SandboxList
	if err := r.List(ctx, &taskSetSandboxList, client.InNamespace(r.sandboxNamespace()), client.MatchingLabels{
		discovery.LabelRunName:      run.Name,
		discovery.LabelRunNamespace: run.Namespace,
		discovery.LabelRole:         discovery.RoleEvalSet,
	}); err != nil {
		return result, err
	}

	trackedNames := collectTrackedTaskSetSandboxNames(runPools)

	now := r.now()
	gracePeriod := r.evalGracePeriod()
	sandboxesByName := make(map[string]sandboxv1beta1.Sandbox, len(taskSetSandboxList.Items))
	for i := range taskSetSandboxList.Items {
		sandbox := taskSetSandboxList.Items[i]
		_, isTracked := trackedNames[sandbox.Name]
		if !isTracked {
			taskSetName := sandbox.Annotations[discovery.AnnotationEvalSetName]
			// Even though bootEvalSetSandboxes persists Booting entries into Run.Status.TaskSetPools
			// before creating the Sandbox CR, Run and Sandbox have separate informer caches. The Sandbox
			// informer can observe a newly created sandbox before the Run informer catches up to the
			// status write, so defer orphan deletion during gracePeriod to avoid deleting a live sandbox
			// against a stale cached Run.
			if !sandbox.CreationTimestamp.IsZero() {
				sandboxAge := now.Sub(sandbox.CreationTimestamp.Time)
				if sandboxAge < gracePeriod {
					remaining := gracePeriod - sandboxAge
					if remaining > gracePeriod {
						remaining = gracePeriod
					}
					result.waitingInGracePeriod = true
					if result.minGraceRemaining == 0 || remaining < result.minGraceRemaining {
						result.minGraceRemaining = remaining
					}
					logger.V(1).Info("Untracked taskSet sandbox within grace period; deferring orphan cleanup",
						"sandbox", sandbox.Name, "taskSet", taskSetName, "age", sandboxAge, "gracePeriod", gracePeriod)
					continue
				}
			}
			sandboxKey := types.NamespacedName{Namespace: sandbox.Namespace, Name: sandbox.Name}
			sandboxID := sandbox.Annotations[discovery.AnnotationEvalSetSandboxID]
			if err := r.Delete(ctx, &sandbox); err != nil && !apierrors.IsNotFound(err) {
				logger.Error(err, "Failed to delete orphaned taskSet sandbox", "sandbox", sandbox.Name)
			}
			r.cleanupEvalSetAuthToken(ctx, run.Namespace, run.Name, taskSetName, sandboxID, sandboxKey)
			logger.Info("Deleted orphaned taskSet sandbox", "sandbox", sandbox.Name, "taskSet", taskSetName)
			continue
		}
		sandboxesByName[sandbox.Name] = sandbox
	}

	// 2. Recover any Running pooled tasks that are not owned by an active Busy warm sandbox.
	ownedRunningTasks := make(map[string]struct{})
	for _, pool := range runPools.pools {
		for _, warm := range pool.sandboxes {
			if warm.state == v1alpha1.EvalSetSandboxStateBusy && warm.currentTaskID != "" {
				ownedRunningTasks[warm.currentTaskID] = struct{}{}
			}
		}
	}

	orphanDecisions := make(map[string]runningTaskDecision)
	for _, task := range run.Status.Evals {
		if task.Phase != v1alpha1.EvalPhaseRunning || !plan.isPooledTask(task.ID) {
			continue
		}
		if _, owned := ownedRunningTasks[task.ID]; owned {
			continue
		}
		rescued, rescueErr := r.probeTaskRescue(ctx, run, task)
		if rescueErr != nil {
			logger.V(1).Info("Failed to probe artifact sink for pooled task rescue", "task", task.ID, "error", rescueErr)
		}
		if rescued != nil {
			orphanDecisions[task.ID] = runningTaskDecision{
				action:  runningTaskActionRescue,
				rescued: rescued,
			}
		} else {
			orphanDecisions[task.ID] = runningTaskDecision{
				action:          runningTaskActionRestart,
				restartReason:   "controller restart",
				countsAsFailure: false,
			}
		}
	}
	if len(orphanDecisions) > 0 {
		statusNow := metav1.NewTime(r.now())
		if err := r.updateRunStatus(ctx, req.NamespacedName, func(status *v1alpha1.RunStatus, generation int64) {
			applyRunningTaskDecisions(status, orphanDecisions, statusNow)
		}); err != nil {
			return result, err
		}
		applyRunningTaskDecisions(&run.Status, orphanDecisions, statusNow)
		result.hasStatusUpdates = true
	}

	prebuildPhases := prebuildPhaseByName(run.Status.Prebuilds)
	pendingReadyByTaskSet, _ := countReadyPendingTasksByTaskSet(run.Status.Evals, plan, prebuildPhases)
	tasksByID := make(map[string]v1alpha1.EvalStatus, len(run.Status.Evals))
	for _, task := range run.Status.Evals {
		tasksByID[task.ID] = task
	}

	now = r.now()
	maxMessageBytes := r.maxMessageBytes()

	busyTaskDecisions := make(map[string]runningTaskDecision)
	completedTaskResults := make(map[string]taskExecutionResult)
	var completedTransitions []completedWarmTaskTransition
	var reconcileErrs []error

	// 3. Advance every existing warm sandbox concurrently without early-exit.
	var advanceItems []warmSandboxAdvanceItem
	for _, taskSetName := range runPools.sortedPoolNames() {
		pool := runPools.pools[taskSetName]
		taskSet, taskSetExists := plan.taskSetsByName[taskSetName]
		shouldDrain := pendingReadyByTaskSet[taskSetName] == 0
		for _, sandboxID := range pool.sortedSandboxIDs() {
			warm, exists := pool.sandboxes[sandboxID]
			if !exists {
				continue
			}
			advanceItems = append(advanceItems, warmSandboxAdvanceItem{
				taskSetName:   taskSetName,
				pool:          pool,
				warm:          warm,
				taskSet:       taskSet,
				taskSetExists: taskSetExists,
				shouldDrain:   shouldDrain,
			})
		}
	}

	outcomes := make([]warmSandboxAdvanceOutcome, len(advanceItems))
	var advanceWaitGroup sync.WaitGroup
	for i, item := range advanceItems {
		advanceWaitGroup.Add(1)
		go func(index int, work warmSandboxAdvanceItem) {
			defer advanceWaitGroup.Done()
			outcomes[index] = r.advanceWarmSandbox(ctx, run, plan, tasksByID, sandboxesByName, now, gracePeriod, maxMessageBytes, work)
		}(i, item)
	}
	advanceWaitGroup.Wait()

	for _, outcome := range outcomes {
		if outcome.setupFailureReason != "" {
			boundedReason := truncateMessage(outcome.setupFailureReason, maxMessageBytes)
			outcome.pool.consecutiveSetupFailures++
			outcome.pool.lastSetupFailureMessage = boundedReason
			outcome.warm.lastErrorMessage = boundedReason
		}
		if outcome.resetSetupFailures {
			outcome.pool.consecutiveSetupFailures = 0
			outcome.pool.lastSetupFailureMessage = ""
		}
		applyWarmSandboxTimingOutcome(outcome)
		if outcome.removeFromPool {
			delete(outcome.pool.sandboxes, outcome.warm.sandboxID)
		}
		if outcome.busyTaskDecision != nil {
			busyTaskDecisions[outcome.busyTaskID] = *outcome.busyTaskDecision
		}
		if outcome.completedTaskResult != nil {
			completedTaskResults[outcome.completedTaskID] = *outcome.completedTaskResult
		}
		if outcome.completedTransition != nil {
			completedTransitions = append(completedTransitions, *outcome.completedTransition)
		}
		mergeTaskSetReconcileResult(&result, outcome.result)
		if outcome.reconcileErr != nil {
			reconcileErrs = append(reconcileErrs, outcome.reconcileErr)
		}
	}

	// 4. Persist task restarts/failures and execution results FIRST before resetting or draining sandboxes.
	if len(busyTaskDecisions) > 0 {
		desiredPools := runPools.toStatus()
		statusNow := metav1.NewTime(r.now())
		if err := r.updateRunStatus(ctx, req.NamespacedName, func(status *v1alpha1.RunStatus, generation int64) {
			applyRunningTaskDecisions(status, busyTaskDecisions, statusNow)
			status.EvalSetPools = cloneEvalSetPoolStatuses(desiredPools)
		}); err != nil {
			return result, err
		}
		applyRunningTaskDecisions(&run.Status, busyTaskDecisions, statusNow)
		run.Status.EvalSetPools = desiredPools
		result.hasStatusUpdates = true
	}

	if len(completedTaskResults) > 0 {
		executionDecisions := decideExecutionResults(run.Status.Evals, completedTaskResults)
		deadlineExceeded := r.isExecutionDeadlineExceeded(run.Status.ExecutionDeadline)
		desiredPools := runPools.toStatus()
		statusNow := metav1.NewTime(r.now())
		if err := r.updateRunStatus(ctx, req.NamespacedName, func(status *v1alpha1.RunStatus, generation int64) {
			applyExecutionResultDecisions(status, run.Spec, executionDecisions, statusNow)
			status.EvalSetPools = cloneEvalSetPoolStatuses(desiredPools)
			if deadlineExceeded {
				r.markDeadlineCutOff(status, generation, completedTaskResults)
			}
		}); err != nil {
			return result, err
		}
		applyExecutionResultDecisions(&run.Status, run.Spec, executionDecisions, statusNow)
		run.Status.EvalSetPools = desiredPools
		result.hasStatusUpdates = true
		if deadlineExceeded {
			r.markDeadlineCutOff(&run.Status, run.Generation, completedTaskResults)
			result.deadlineExceeded = true
			return result, nil
		}
	}

	// Recompute pending ready counts now that completed/restarted task statuses are persisted.
	pendingReadyByTaskSet, _ = countReadyPendingTasksByTaskSet(run.Status.Evals, plan, prebuildPhases)

	// 5. Transition sandboxes whose tasks just completed into Resetting, Idle, or Drained.
	var resetTransitions []completedWarmTaskTransition
	for _, transition := range completedTransitions {
		warm := transition.sandbox
		warm.currentTaskID = ""
		warm.executionID = ""
		warm.stepStartedAt = nil

		if transition.markUnhealthy {
			r.teardownWarmSandbox(ctx, run, transition.pool, warm, transition.kubernetesObject)
			result.stateChanged = true
			continue
		}

		if pendingReadyByTaskSet[transition.taskSet.Name] == 0 {
			r.teardownWarmSandbox(ctx, run, transition.pool, warm, transition.kubernetesObject)
			result.stateChanged = true
			continue
		}

		if len(transition.taskSet.ResetCommand) == 0 {
			warm.state = v1alpha1.EvalSetSandboxStateIdle
			result.stateChanged = true
			continue
		}

		resetTransitions = append(resetTransitions, transition)
	}

	if len(resetTransitions) > 0 {
		resetOutcomes := make([]warmSandboxAdvanceOutcome, len(resetTransitions))
		var resetWaitGroup sync.WaitGroup
		for i, transition := range resetTransitions {
			resetWaitGroup.Add(1)
			go func(index int, item completedWarmTaskTransition) {
				defer resetWaitGroup.Done()
				resetOutcomes[index] = r.startWarmSandboxReset(ctx, run, item.pool, item.sandbox, item.taskSet, item.kubernetesObject, item.pod)
			}(i, transition)
		}
		resetWaitGroup.Wait()
		for _, outcome := range resetOutcomes {
			applyWarmSandboxTimingOutcome(outcome)
			if outcome.removeFromPool {
				delete(outcome.pool.sandboxes, outcome.warm.sandboxID)
			}
			mergeTaskSetReconcileResult(&result, outcome.result)
		}
	}

	// 6. Fail remaining pending tasks for any taskSet that has exhausted consecutive setup failures.
	if err := r.failExhaustedTaskSets(ctx, req, run, runPools, plan, sandboxesByName, maxMessageBytes, &result); err != nil {
		return result, err
	}

	// Recompute pending ready counts after failing exhausted taskSets.
	pendingReadyByTaskSet, _ = countReadyPendingTasksByTaskSet(run.Status.Evals, plan, prebuildPhases)

	// 7. Lease eligible ready pending tasks to Idle warm sandboxes, and drain excess Idle sandboxes.
	if !r.isExecutionDeadlineExceeded(run.Status.ExecutionDeadline) {
		if err := r.leasePendingTasksToIdleSandboxes(ctx, req, run, runPools, plan, prebuildPhases, sandboxesByName, &result); err != nil {
			return result, err
		}
	}

	// 8. Final drain sweep: delete any non-Busy warm sandboxes for taskSets with zero remaining ready pending tasks.
	pendingReadyByTaskSet, _ = countReadyPendingTasksByTaskSet(run.Status.Evals, plan, prebuildPhases)
	for _, taskSetName := range runPools.sortedPoolNames() {
		if pendingReadyByTaskSet[taskSetName] > 0 {
			continue
		}
		pool := runPools.pools[taskSetName]
		for _, sandboxID := range pool.sortedSandboxIDs() {
			warm := pool.sandboxes[sandboxID]
			if warm.state == v1alpha1.EvalSetSandboxStateBusy {
				continue
			}
			var kubernetesSandbox *sandboxv1beta1.Sandbox
			if listed, ok := sandboxesByName[warm.sandboxName]; ok {
				copied := listed
				kubernetesSandbox = &copied
			}
			r.teardownWarmSandbox(ctx, run, pool, warm, kubernetesSandbox)
			result.stateChanged = true
		}
	}

	if err := r.persistEvalSetPoolsStatus(ctx, req.NamespacedName, run, runPools); err != nil {
		return result, err
	}

	result.activeWarmSandboxCount = runPools.activeSandboxCount()
	result.earliestTokenExpiresAt = earliestWarmSandboxTokenExpiresAt(runPools, plan)
	result.err = errors.Join(reconcileErrs...)
	return result, nil
}

func earliestWarmSandboxTokenExpiresAt(runPools *runEvalSetPools, plan *evalSetPlan) time.Time {
	if runPools == nil || plan == nil {
		return time.Time{}
	}
	var earliest time.Time
	for taskSetName, pool := range runPools.pools {
		taskSet, exists := plan.taskSetsByName[taskSetName]
		if !exists || len(requiredServicePortalOAuthSecretNames(taskSet.Resources)) == 0 {
			continue
		}
		for _, warm := range pool.sandboxes {
			if warm.state == v1alpha1.EvalSetSandboxStateDeleting || warm.state == v1alpha1.EvalSetSandboxStateUnhealthy {
				continue
			}
			if warm.servicePortalBoundPodUID == "" || warm.servicePortalTokenExpiresAt.IsZero() {
				continue
			}
			if earliest.IsZero() || warm.servicePortalTokenExpiresAt.Before(earliest) {
				earliest = warm.servicePortalTokenExpiresAt
			}
		}
	}
	return earliest
}

func mergeTaskSetReconcileResult(dst *evalSetReconcileResult, src evalSetReconcileResult) {
	if src.hasStatusUpdates {
		dst.hasStatusUpdates = true
	}
	if src.stateChanged {
		dst.stateChanged = true
	}
	if src.waitingInGracePeriod {
		dst.waitingInGracePeriod = true
		if src.minGraceRemaining > 0 && (dst.minGraceRemaining == 0 || src.minGraceRemaining < dst.minGraceRemaining) {
			dst.minGraceRemaining = src.minGraceRemaining
		}
	}
	if src.waitingForPod {
		dst.waitingForPod = true
	}
	if src.pollingAsync {
		dst.pollingAsync = true
	}
	if src.deadlineExceeded {
		dst.deadlineExceeded = true
	}
}

func (r *RunReconciler) advanceWarmSandbox(
	ctx context.Context,
	run *v1alpha1.Run,
	plan *evalSetPlan,
	tasksByID map[string]v1alpha1.EvalStatus,
	sandboxesByName map[string]sandboxv1beta1.Sandbox,
	now time.Time,
	gracePeriod time.Duration,
	maxMessageBytes int,
	item warmSandboxAdvanceItem,
) warmSandboxAdvanceOutcome {
	outcome := warmSandboxAdvanceOutcome{
		pool: item.pool,
		warm: item.warm,
	}
	teardownFromList := func() warmSandboxAdvanceOutcome {
		var kubernetesSandbox *sandboxv1beta1.Sandbox
		if listed, exists := sandboxesByName[item.warm.sandboxName]; exists {
			copied := listed
			kubernetesSandbox = &copied
		}
		outcome.removeFromPool, outcome.teardownTiming = r.deleteWarmSandboxResources(ctx, run, item.taskSetName, item.warm, kubernetesSandbox)
		outcome.result.stateChanged = true
		return outcome
	}

	if !item.taskSetExists {
		return teardownFromList()
	}

	switch item.warm.state {
	case v1alpha1.EvalSetSandboxStateDeleting, v1alpha1.EvalSetSandboxStateUnhealthy:
		return teardownFromList()

	case v1alpha1.EvalSetSandboxStateBooting:
		if item.shouldDrain {
			return teardownFromList()
		}
		return r.reconcileBootingWarmSandbox(ctx, run, item.pool, item.warm, item.taskSet, sandboxesByName, now, gracePeriod)

	case v1alpha1.EvalSetSandboxStateSettingUp:
		if item.shouldDrain {
			return teardownFromList()
		}
		return r.reconcileSettingUpWarmSandbox(ctx, run, item.pool, item.warm, item.taskSet, sandboxesByName, now)

	case v1alpha1.EvalSetSandboxStateBusy:
		return r.reconcileBusyWarmSandbox(ctx, run, item.pool, item.warm, item.taskSet, plan, tasksByID, sandboxesByName, now, maxMessageBytes)

	case v1alpha1.EvalSetSandboxStateResetting:
		if item.shouldDrain {
			return teardownFromList()
		}
		return r.reconcileResettingWarmSandbox(ctx, run, item.pool, item.warm, item.taskSet, sandboxesByName, now)

	case v1alpha1.EvalSetSandboxStateIdle:
		logger := log.FromContext(ctx).WithValues("run", run.Name, "taskSet", item.taskSet.Name, "sandbox", item.warm.sandboxName)
		kubernetesSandbox, pod, observeErr := r.observeTaskSetSandboxAndPod(ctx, item.warm, sandboxesByName)
		if observeErr != nil {
			logger.Error(observeErr, "Failed to observe idle warm taskSet sandbox")
			outcome.result.waitingForPod = true
			return outcome
		}
		if reason := warmSandboxPodFailureReason(kubernetesSandbox, pod); reason != "" {
			logger.Info("Idle warm taskSet sandbox became unhealthy; deleting", "reason", reason)
			outcome.removeFromPool, outcome.teardownTiming = r.deleteWarmSandboxResources(ctx, run, item.taskSet.Name, item.warm, kubernetesSandbox)
			outcome.result.stateChanged = true
			return outcome
		}
		waitingForPod, bindErr := r.ensureTaskSetServicePortalBound(ctx, run, item.taskSet, item.warm, pod)
		if waitingForPod {
			outcome.result.waitingForPod = true
			return outcome
		}
		if bindErr != nil {
			logger.Error(bindErr, "Failed to bind service portal policy for idle taskSet sandbox; will retry", "podUID", pod.UID)
			outcome.reconcileErr = fmt.Errorf("taskSet %q sandbox %q: %w", item.taskSet.Name, item.warm.sandboxName, bindErr)
			return outcome
		}
	}
	return outcome
}

func (r *RunReconciler) reconcileBootingWarmSandbox(
	ctx context.Context,
	run *v1alpha1.Run,
	pool *evalSetPool,
	warm *warmSandbox,
	taskSet v1alpha1.ManifestEvalSet,
	sandboxesByName map[string]sandboxv1beta1.Sandbox,
	now time.Time,
	gracePeriod time.Duration,
) warmSandboxAdvanceOutcome {
	logger := log.FromContext(ctx).WithValues("run", run.Name, "taskSet", taskSet.Name, "sandbox", warm.sandboxName)
	outcome := warmSandboxAdvanceOutcome{pool: pool, warm: warm}
	failSetup := func(kubernetesSandbox *sandboxv1beta1.Sandbox, reason string) warmSandboxAdvanceOutcome {
		outcome.setupFailureReason = reason
		outcome.setupTiming = &evalSetStepTimingObservation{duration: warmSandboxSetupDuration(warm, now), failed: true}
		outcome.removeFromPool, outcome.teardownTiming = r.deleteWarmSandboxResources(ctx, run, taskSet.Name, warm, kubernetesSandbox)
		outcome.result.stateChanged = true
		return outcome
	}

	kubernetesSandbox, pod, observeErr := r.observeTaskSetSandboxAndPod(ctx, warm, sandboxesByName)
	if observeErr != nil {
		logger.Error(observeErr, "Failed to observe booting warm taskSet sandbox")
		outcome.result.waitingForPod = true
		return outcome
	}
	if kubernetesSandbox == nil {
		elapsed := gracePeriod
		if warm.createdAt != nil && !warm.createdAt.IsZero() {
			elapsed = now.Sub(warm.createdAt.Time)
		}
		if elapsed < gracePeriod {
			remaining := gracePeriod - elapsed
			outcome.result.waitingInGracePeriod = true
			outcome.result.minGraceRemaining = remaining
			return outcome
		}
		return failSetup(nil, fmt.Sprintf("taskSet %q sandbox missing while booting", taskSet.Name))
	}
	if pod == nil {
		outcome.result.waitingForPod = true
		return outcome
	}

	if failureReason := warmSandboxPodFailureReason(kubernetesSandbox, pod); failureReason != "" {
		return failSetup(kubernetesSandbox, failureReason)
	}

	// Bind service portal egress policy once the pod has been scheduled and assigned a PodIP.
	waitingForPod, bindErr := r.ensureTaskSetServicePortalBound(ctx, run, taskSet, warm, pod)
	if waitingForPod {
		outcome.result.waitingForPod = true
		return outcome
	}
	if bindErr != nil {
		logger.Error(bindErr, "Failed to bind service portal policy for booting taskSet sandbox; will retry", "podUID", pod.UID)
		outcome.reconcileErr = fmt.Errorf("taskSet %q sandbox %q: %w", taskSet.Name, warm.sandboxName, bindErr)
		return outcome
	}

	sandboxReady := meta.IsStatusConditionTrue(kubernetesSandbox.Status.Conditions, string(sandboxv1beta1.SandboxConditionReady))
	if (!sandboxReady && !isPodReady(pod)) || pod.Status.PodIP == "" {
		outcome.result.waitingForPod = true
		return outcome
	}

	// Pod is Ready with a PodIP.
	if len(taskSet.SetupCommand) == 0 {
		outcome.setupTiming = &evalSetStepTimingObservation{duration: warmSandboxSetupDuration(warm, now)}
		warm.state = v1alpha1.EvalSetSandboxStateIdle
		warm.executionID = ""
		warm.stepStartedAt = nil
		outcome.resetSetupFailures = true
		outcome.result.stateChanged = true
		return outcome
	}

	clientContext, clientCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
	sandboxClient, clientErr := r.newTaskSetSandboxClient(clientContext, run, taskSet.Name, warm.sandboxID, kubernetesSandbox, pod)
	clientCancel()
	if clientErr != nil {
		logger.Error(clientErr, "Failed to connect to warm taskSet sandbox for setupCommand")
		return failSetup(kubernetesSandbox, fmt.Sprintf("failed to connect to taskSet %q sandbox: %v", taskSet.Name, clientErr))
	}
	defer func() {
		if closeErr := sandboxClient.Close(); closeErr != nil {
			logger.V(1).Info("Failed to close taskSet sandbox client after starting setup", "error", closeErr)
		}
	}()

	setupExecutionID := fmt.Sprintf("%s-setup", warm.sandboxName)
	startContext, startCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
	workingDirectory := resolveSandboxWorkingDir(startContext, run, taskSet.RepoCheckout, taskSet.Workdir, evalPhaseCommand, sandboxClient)
	startErr := sandboxClient.StartAsync(startContext, setupExecutionID, sandboxclient.ProcessConfig{
		Command: taskSet.SetupCommand,
		Cwd:     workingDirectory,
		Env:     warmSandboxEvalEnv(run.Spec.Model, warm),
	})
	startCancel()
	if startErr != nil && !errors.Is(startErr, sandboxclient.ErrAsyncTaskAlreadyExists) {
		logger.Error(startErr, "Failed to start taskSet setupCommand", "executionID", setupExecutionID)
		return failSetup(kubernetesSandbox, fmt.Sprintf("failed to start taskSet %q setupCommand: %v", taskSet.Name, startErr))
	}

	logger.Info("Started async taskSet setupCommand", "executionID", setupExecutionID, "command", taskSet.SetupCommand, "cwd", workingDirectory)
	stepStartedAt := metav1.NewTime(r.now())
	warm.state = v1alpha1.EvalSetSandboxStateSettingUp
	warm.executionID = setupExecutionID
	warm.stepStartedAt = &stepStartedAt
	outcome.result.pollingAsync = true
	return outcome
}

func (r *RunReconciler) reconcileSettingUpWarmSandbox(
	ctx context.Context,
	run *v1alpha1.Run,
	pool *evalSetPool,
	warm *warmSandbox,
	taskSet v1alpha1.ManifestEvalSet,
	sandboxesByName map[string]sandboxv1beta1.Sandbox,
	now time.Time,
) warmSandboxAdvanceOutcome {
	logger := log.FromContext(ctx).WithValues("run", run.Name, "taskSet", taskSet.Name, "sandbox", warm.sandboxName)
	outcome := warmSandboxAdvanceOutcome{pool: pool, warm: warm}
	failSetup := func(kubernetesSandbox *sandboxv1beta1.Sandbox, reason string) warmSandboxAdvanceOutcome {
		outcome.setupFailureReason = reason
		outcome.setupTiming = &evalSetStepTimingObservation{duration: warmSandboxSetupDuration(warm, now), failed: true}
		outcome.removeFromPool, outcome.teardownTiming = r.deleteWarmSandboxResources(ctx, run, taskSet.Name, warm, kubernetesSandbox)
		outcome.result.stateChanged = true
		return outcome
	}

	kubernetesSandbox, pod, observeErr := r.observeTaskSetSandboxAndPod(ctx, warm, sandboxesByName)
	if observeErr != nil {
		logger.Error(observeErr, "Failed to observe setting-up warm taskSet sandbox")
		outcome.result.waitingForPod = true
		return outcome
	}
	if failureReason := warmSandboxPodFailureReason(kubernetesSandbox, pod); failureReason != "" {
		return failSetup(kubernetesSandbox, failureReason)
	}
	waitingForPod, bindErr := r.ensureTaskSetServicePortalBound(ctx, run, taskSet, warm, pod)
	if waitingForPod {
		outcome.result.waitingForPod = true
		return outcome
	}
	if bindErr != nil {
		logger.Error(bindErr, "Failed to bind service portal policy for setting-up taskSet sandbox; will retry", "podUID", pod.UID)
		outcome.reconcileErr = fmt.Errorf("taskSet %q sandbox %q: %w", taskSet.Name, warm.sandboxName, bindErr)
		return outcome
	}

	setupTimeout := r.effectiveEvalSetSetupTimeout(taskSet)
	if warm.stepStartedAt != nil && !warm.stepStartedAt.IsZero() && !now.Before(warm.stepStartedAt.Add(setupTimeout)) {
		failureMessage := fmt.Sprintf("taskSet %q setupCommand timed out after %s", taskSet.Name, formatTaskDuration(setupTimeout))
		logger.Info("Warm taskSet sandbox setupCommand timed out", "timeout", setupTimeout)
		return failSetup(kubernetesSandbox, failureMessage)
	}

	clientContext, clientCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
	sandboxClient, clientErr := r.newTaskSetSandboxClient(clientContext, run, taskSet.Name, warm.sandboxID, kubernetesSandbox, pod)
	clientCancel()
	if clientErr != nil {
		return failSetup(kubernetesSandbox, fmt.Sprintf("failed to connect to taskSet %q sandbox during setup: %v", taskSet.Name, clientErr))
	}
	defer func() {
		if closeErr := sandboxClient.Close(); closeErr != nil {
			logger.V(1).Info("Failed to close taskSet sandbox client after polling setup", "error", closeErr)
		}
	}()

	pollContext, pollCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
	pollStatus, pollErr := sandboxClient.PollAsync(pollContext, warm.executionID)
	pollCancel()
	if pollErr != nil {
		return failSetup(kubernetesSandbox, fmt.Sprintf("failed to poll taskSet %q setupCommand: %v", taskSet.Name, pollErr))
	}
	if pollStatus == nil {
		return failSetup(kubernetesSandbox, fmt.Sprintf("empty poll status for taskSet %q setupCommand", taskSet.Name))
	}

	switch pollStatus.State {
	case sandboxclient.AsyncTaskRunning:
		outcome.result.pollingAsync = true
	case sandboxclient.AsyncTaskCompleted:
		if pollStatus.ExitCode != 0 {
			outputTail := extractFailureOutputTail(pollStatus.Stderr, pollStatus.Stdout, r.maxStderrLines(), discovery.MaxStderrTailBytes)
			failureMessage := fmt.Sprintf("taskSet %q setupCommand exited with code %d", taskSet.Name, pollStatus.ExitCode)
			if outputTail != "" {
				failureMessage = fmt.Sprintf("%s: %s", failureMessage, outputTail)
			}
			logger.Info("Warm taskSet sandbox setupCommand failed", "exitCode", pollStatus.ExitCode, "output", outputTail)
			return failSetup(kubernetesSandbox, failureMessage)
		}
		logger.Info("Warm taskSet sandbox setupCommand completed successfully")
		outcome.setupTiming = &evalSetStepTimingObservation{duration: warmSandboxSetupDuration(warm, now)}
		warm.state = v1alpha1.EvalSetSandboxStateIdle
		warm.executionID = ""
		warm.stepStartedAt = nil
		outcome.resetSetupFailures = true
		outcome.result.stateChanged = true
	case sandboxclient.AsyncTaskNotFound:
		return failSetup(kubernetesSandbox, fmt.Sprintf("taskSet %q setupCommand execution %q not found in sandbox", taskSet.Name, warm.executionID))
	default:
		return failSetup(kubernetesSandbox, fmt.Sprintf("unexpected async state %q for taskSet %q setupCommand", pollStatus.State, taskSet.Name))
	}
	return outcome
}

func (r *RunReconciler) reconcileBusyWarmSandbox(
	ctx context.Context,
	run *v1alpha1.Run,
	pool *evalSetPool,
	warm *warmSandbox,
	taskSet v1alpha1.ManifestEvalSet,
	plan *evalSetPlan,
	tasksByID map[string]v1alpha1.EvalStatus,
	sandboxesByName map[string]sandboxv1beta1.Sandbox,
	now time.Time,
	maxMessageBytes int,
) warmSandboxAdvanceOutcome {
	logger := log.FromContext(ctx).WithValues("run", run.Name, "taskSet", taskSet.Name, "sandbox", warm.sandboxName, "task", warm.currentTaskID)
	outcome := warmSandboxAdvanceOutcome{pool: pool, warm: warm}
	task, taskExists := tasksByID[warm.currentTaskID]
	if !taskExists || task.Phase != v1alpha1.EvalPhaseRunning {
		kubernetesSandbox, pod, observeErr := r.observeTaskSetSandboxAndPod(ctx, warm, sandboxesByName)
		markUnhealthy := observeErr != nil || warmSandboxPodFailureReason(kubernetesSandbox, pod) != ""
		if observeErr != nil {
			logger.Error(observeErr, "Failed to observe warm taskSet sandbox for non-running task; marking unhealthy")
		}
		outcome.completedTransition = &completedWarmTaskTransition{
			pool:             pool,
			sandbox:          warm,
			taskSet:          taskSet,
			kubernetesObject: kubernetesSandbox,
			pod:              pod,
			markUnhealthy:    markUnhealthy,
		}
		return outcome
	}

	kubernetesSandbox, pod, observeErr := r.observeTaskSetSandboxAndPod(ctx, warm, sandboxesByName)
	if observeErr != nil {
		logger.Error(observeErr, "Failed to observe busy warm taskSet sandbox")
		outcome.result.waitingForPod = true
		return outcome
	}

	handleInfrastructureFailure := func(reason string) warmSandboxAdvanceOutcome {
		logger.Info("Busy warm taskSet sandbox became unhealthy; tearing down and retrying task", "reason", reason)
		outcome.removeFromPool, outcome.teardownTiming = r.deleteWarmSandboxResources(ctx, run, taskSet.Name, warm, kubernetesSandbox)
		decision := decideInfrastructureFailure(task, reason, nil, nil, maxMessageBytes)
		outcome.busyTaskID = task.ID
		outcome.busyTaskDecision = &decision
		outcome.result.stateChanged = true
		return outcome
	}

	if failureReason := warmSandboxPodFailureReason(kubernetesSandbox, pod); failureReason != "" {
		return handleInfrastructureFailure(failureReason)
	}
	waitingForPod, bindErr := r.ensureTaskSetServicePortalBound(ctx, run, taskSet, warm, pod)
	if waitingForPod {
		outcome.result.waitingForPod = true
		return outcome
	}
	if bindErr != nil {
		logger.Error(bindErr, "Failed to bind service portal policy for busy taskSet sandbox; will retry", "podUID", pod.UID)
		outcome.reconcileErr = fmt.Errorf("taskSet %q sandbox %q: %w", taskSet.Name, warm.sandboxName, bindErr)
		return outcome
	}

	if r.isExecutionDeadlineExceeded(run.Status.ExecutionDeadline) {
		outcome.result.deadlineExceeded = true
		return outcome
	}

	manifestTask, manifestExists := plan.manifestTasksByID[task.ID]
	if !manifestExists {
		finishedAt := metav1.NewTime(now)
		taskResult := taskExecutionResult{
			taskID:      task.ID,
			phase:       v1alpha1.EvalPhaseFailed,
			message:     fmt.Sprintf("task %q not found in manifest", task.ID),
			sampleRange: EffectiveSampleRange(run.Spec),
			finishedAt:  &finishedAt,
		}
		outcome.completedTaskID = task.ID
		outcome.completedTaskResult = &taskResult
		outcome.completedTransition = &completedWarmTaskTransition{
			pool:             pool,
			sandbox:          warm,
			taskSet:          taskSet,
			kubernetesObject: kubernetesSandbox,
			pod:              pod,
		}
		return outcome
	}

	effectiveRange := EffectiveSampleRange(run.Spec)
	cohort := manifestTask.Cohort
	if cohort == "" {
		cohort = v1alpha1.DefaultCohort
	}
	effectiveTimeoutSeconds := task.TimeoutSeconds
	if effectiveTimeoutSeconds <= 0 {
		effectiveTimeoutSeconds = r.effectiveTaskCommandTimeoutSeconds(manifestTask, run.Status.ExecutionDeadline)
	}
	effectiveResources := &v1alpha1.EvalResources{Limits: discovery.EvalResourceLimits(manifestTask)}

	recordTaskResult := func(taskResult taskExecutionResult, markUnhealthy bool) warmSandboxAdvanceOutcome {
		taskResult.taskID = task.ID
		taskResult.cohort = cohort
		taskResult.taskSet = manifestTask.EvalSet
		if taskResult.timeoutSeconds == 0 {
			taskResult.timeoutSeconds = effectiveTimeoutSeconds
		}
		if taskResult.resources == nil {
			taskResult.resources = effectiveResources
		}
		if taskResult.sampleRange == nil {
			taskResult.sampleRange = effectiveRange
		}
		if taskResult.finishedAt == nil {
			finishedAt := metav1.NewTime(r.now())
			taskResult.finishedAt = &finishedAt
		}
		if taskResult.phase == v1alpha1.EvalPhaseFailed && r.isExecutionDeadlineExceeded(run.Status.ExecutionDeadline) {
			taskResult.cutOff = true
		}
		outcome.completedTaskID = task.ID
		outcome.completedTaskResult = &taskResult
		outcome.completedTransition = &completedWarmTaskTransition{
			pool:             pool,
			sandbox:          warm,
			taskSet:          taskSet,
			kubernetesObject: kubernetesSandbox,
			pod:              pod,
			markUnhealthy:    markUnhealthy,
		}
		return outcome
	}

	clientContext, clientCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
	sandboxClient, clientErr := r.newTaskSetSandboxClient(clientContext, run, taskSet.Name, warm.sandboxID, kubernetesSandbox, pod)
	clientCancel()
	if clientErr != nil {
		if status.Code(clientErr) == codes.Unauthenticated {
			return recordTaskResult(taskExecutionResult{
				phase:   v1alpha1.EvalPhaseFailed,
				message: fmt.Sprintf("step task command failed: unauthenticated: %v", clientErr),
			}, true)
		}
		return handleInfrastructureFailure(fmt.Sprintf("failed to connect to taskSet sandbox: %v", clientErr))
	}
	defer func() {
		if closeErr := sandboxClient.Close(); closeErr != nil {
			logger.V(1).Info("Failed to close taskSet sandbox client after polling task", "error", closeErr)
		}
	}()

	// Enforce per-task timeout.
	taskTimeout := r.executionStepTimeout()
	if task.TimeoutSeconds > 0 {
		taskTimeout = time.Duration(task.TimeoutSeconds) * time.Second
	} else if manifestTask.TimeoutSeconds != nil {
		taskTimeout = time.Duration(*manifestTask.TimeoutSeconds) * time.Second
	}
	var startTime time.Time
	if warm.stepStartedAt != nil && !warm.stepStartedAt.IsZero() {
		startTime = warm.stepStartedAt.Time
	} else if task.StartedAt != nil {
		startTime = task.StartedAt.Time
	}
	if !startTime.IsZero() && !now.Before(startTime.Add(taskTimeout)) {
		timedOutResult := taskExecutionResult{
			phase:     v1alpha1.EvalPhaseFailed,
			message:   "step task command failed: sandbox did not report completion",
			artifacts: r.captureTaskExtraArtifacts(ctx, run, task.ID, sandboxClient),
		}
		// Mark sandbox unhealthy after task timeout so a still-running background process
		// cannot pollute subsequent tasks.
		return recordTaskResult(timedOutResult, true)
	}

	pollContext, pollCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
	pollStatus, pollErr := sandboxClient.PollAsync(pollContext, warm.executionID)
	pollCancel()
	if pollErr != nil {
		if r.isExecutionDeadlineExceeded(run.Status.ExecutionDeadline) {
			return recordTaskResult(taskExecutionResult{phase: v1alpha1.EvalPhaseFailed, cutOff: true}, true)
		}
		if status.Code(pollErr) == codes.Unauthenticated {
			return recordTaskResult(taskExecutionResult{
				phase:   v1alpha1.EvalPhaseFailed,
				message: fmt.Sprintf("step task command failed: unauthenticated: %v", pollErr),
			}, true)
		}
		return handleInfrastructureFailure(fmt.Sprintf("failed to poll async task %q: %v", warm.executionID, pollErr))
	}
	if pollStatus == nil {
		return handleInfrastructureFailure(fmt.Sprintf("empty poll status for async task %q", warm.executionID))
	}

	switch pollStatus.State {
	case sandboxclient.AsyncTaskRunning:
		outcome.result.pollingAsync = true
		return outcome
	case sandboxclient.AsyncTaskCompleted:
		if pollStatus.ExitCode != 0 {
			executeResult := &sandboxclient.ExecuteResult{
				ExitCode: pollStatus.ExitCode,
				Stdout:   pollStatus.Stdout,
				Stderr:   pollStatus.Stderr,
			}
			failedResult, _ := r.handleStepExecutionFailure(ctx, run.Name, "task command", false, executeResult, nil, task.ID, effectiveRange)
			failedResult.artifacts = r.captureTaskExtraArtifacts(ctx, run, task.ID, sandboxClient)
			return recordTaskResult(failedResult, false)
		}
		if startTime.IsZero() {
			startTime = now
		}
		finalizedResult := r.finalizeSandboxTaskResult(
			ctx,
			run,
			task.ID,
			sandboxClient,
			effectiveRange,
			startTime,
			effectiveTimeoutSeconds,
			effectiveResources,
			agentPhaseOutcome{},
			nil,
		)
		finalizedResult.artifacts = r.captureTaskExtraArtifacts(ctx, run, task.ID, sandboxClient)
		return recordTaskResult(finalizedResult, false)
	case sandboxclient.AsyncTaskNotFound:
		return handleInfrastructureFailure(fmt.Sprintf("async task %q not found in warm sandbox", warm.executionID))
	default:
		return handleInfrastructureFailure(fmt.Sprintf("unexpected async task state %q for %q", pollStatus.State, warm.executionID))
	}
}

func (r *RunReconciler) startWarmSandboxReset(
	ctx context.Context,
	run *v1alpha1.Run,
	pool *evalSetPool,
	warm *warmSandbox,
	taskSet v1alpha1.ManifestEvalSet,
	kubernetesSandbox *sandboxv1beta1.Sandbox,
	pod *corev1.Pod,
) warmSandboxAdvanceOutcome {
	logger := log.FromContext(ctx).WithValues("run", run.Name, "taskSet", taskSet.Name, "sandbox", warm.sandboxName)
	outcome := warmSandboxAdvanceOutcome{pool: pool, warm: warm}
	teardown := func() warmSandboxAdvanceOutcome {
		outcome.removeFromPool, outcome.teardownTiming = r.deleteWarmSandboxResources(ctx, run, taskSet.Name, warm, kubernetesSandbox)
		outcome.result.stateChanged = true
		return outcome
	}

	if failureReason := warmSandboxPodFailureReason(kubernetesSandbox, pod); failureReason != "" {
		logger.Info("Warm taskSet sandbox unhealthy before reset; deleting", "reason", failureReason)
		return teardown()
	}

	resetStartedAt := r.now()
	failReset := func() warmSandboxAdvanceOutcome {
		outcome.resetTiming = &evalSetStepTimingObservation{duration: max(r.now().Sub(resetStartedAt), 0), failed: true}
		return teardown()
	}

	clientContext, clientCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
	sandboxClient, clientErr := r.newTaskSetSandboxClient(clientContext, run, taskSet.Name, warm.sandboxID, kubernetesSandbox, pod)
	clientCancel()
	if clientErr != nil {
		logger.Error(clientErr, "Failed to connect to warm taskSet sandbox for resetCommand; deleting")
		return failReset()
	}
	defer func() {
		if closeErr := sandboxClient.Close(); closeErr != nil {
			logger.V(1).Info("Failed to close taskSet sandbox client after starting reset", "error", closeErr)
		}
	}()

	warm.resetCount++
	resetExecutionID := fmt.Sprintf("%s-reset-%d", warm.sandboxName, warm.resetCount)
	startContext, startCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
	workingDirectory := resolveSandboxWorkingDir(startContext, run, taskSet.RepoCheckout, taskSet.Workdir, evalPhaseCommand, sandboxClient)
	startErr := sandboxClient.StartAsync(startContext, resetExecutionID, sandboxclient.ProcessConfig{
		Command: taskSet.ResetCommand,
		Cwd:     workingDirectory,
		Env:     warmSandboxEvalEnv(run.Spec.Model, warm),
	})
	startCancel()
	if startErr != nil && !errors.Is(startErr, sandboxclient.ErrAsyncTaskAlreadyExists) {
		logger.Error(startErr, "Failed to start taskSet resetCommand; deleting sandbox", "executionID", resetExecutionID)
		return failReset()
	}

	logger.Info("Started async taskSet resetCommand", "executionID", resetExecutionID, "command", taskSet.ResetCommand, "cwd", workingDirectory)
	stepStartedAt := metav1.NewTime(r.now())
	warm.state = v1alpha1.EvalSetSandboxStateResetting
	warm.executionID = resetExecutionID
	warm.stepStartedAt = &stepStartedAt
	outcome.result.pollingAsync = true
	return outcome
}

func (r *RunReconciler) reconcileResettingWarmSandbox(
	ctx context.Context,
	run *v1alpha1.Run,
	pool *evalSetPool,
	warm *warmSandbox,
	taskSet v1alpha1.ManifestEvalSet,
	sandboxesByName map[string]sandboxv1beta1.Sandbox,
	now time.Time,
) warmSandboxAdvanceOutcome {
	logger := log.FromContext(ctx).WithValues("run", run.Name, "taskSet", taskSet.Name, "sandbox", warm.sandboxName)
	outcome := warmSandboxAdvanceOutcome{pool: pool, warm: warm}
	kubernetesSandbox, pod, observeErr := r.observeTaskSetSandboxAndPod(ctx, warm, sandboxesByName)
	if observeErr != nil {
		logger.Error(observeErr, "Failed to observe resetting warm taskSet sandbox")
		outcome.result.waitingForPod = true
		return outcome
	}
	teardown := func() warmSandboxAdvanceOutcome {
		outcome.resetTiming = &evalSetStepTimingObservation{duration: warmSandboxStepDuration(warm, now), failed: true}
		outcome.removeFromPool, outcome.teardownTiming = r.deleteWarmSandboxResources(ctx, run, taskSet.Name, warm, kubernetesSandbox)
		outcome.result.stateChanged = true
		return outcome
	}

	if failureReason := warmSandboxPodFailureReason(kubernetesSandbox, pod); failureReason != "" {
		logger.Info("Resetting warm taskSet sandbox became unhealthy; deleting", "reason", failureReason)
		return teardown()
	}
	waitingForPod, bindErr := r.ensureTaskSetServicePortalBound(ctx, run, taskSet, warm, pod)
	if waitingForPod {
		outcome.result.waitingForPod = true
		return outcome
	}
	if bindErr != nil {
		logger.Error(bindErr, "Failed to bind service portal policy for resetting taskSet sandbox; will retry", "podUID", pod.UID)
		outcome.reconcileErr = fmt.Errorf("taskSet %q sandbox %q: %w", taskSet.Name, warm.sandboxName, bindErr)
		return outcome
	}

	resetTimeout := r.effectiveEvalSetResetTimeout(taskSet)
	if warm.stepStartedAt != nil && !warm.stepStartedAt.IsZero() && !now.Before(warm.stepStartedAt.Add(resetTimeout)) {
		logger.Info("Warm taskSet sandbox resetCommand timed out; deleting sandbox", "timeout", resetTimeout)
		return teardown()
	}

	clientContext, clientCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
	sandboxClient, clientErr := r.newTaskSetSandboxClient(clientContext, run, taskSet.Name, warm.sandboxID, kubernetesSandbox, pod)
	clientCancel()
	if clientErr != nil {
		logger.Error(clientErr, "Failed to connect to resetting warm taskSet sandbox; deleting")
		return teardown()
	}
	defer func() {
		if closeErr := sandboxClient.Close(); closeErr != nil {
			logger.V(1).Info("Failed to close taskSet sandbox client after polling reset", "error", closeErr)
		}
	}()

	pollContext, pollCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
	pollStatus, pollErr := sandboxClient.PollAsync(pollContext, warm.executionID)
	pollCancel()
	if pollErr != nil {
		logger.Error(pollErr, "Failed to poll taskSet resetCommand; deleting sandbox")
		return teardown()
	}
	if pollStatus == nil {
		logger.Info("Empty poll status for taskSet resetCommand; deleting sandbox")
		return teardown()
	}

	switch pollStatus.State {
	case sandboxclient.AsyncTaskRunning:
		outcome.result.pollingAsync = true
	case sandboxclient.AsyncTaskCompleted:
		if pollStatus.ExitCode != 0 {
			outputTail := extractFailureOutputTail(pollStatus.Stderr, pollStatus.Stdout, r.maxStderrLines(), discovery.MaxStderrTailBytes)
			logger.Info("Warm taskSet sandbox resetCommand failed; tearing down for replacement", "exitCode", pollStatus.ExitCode, "output", outputTail)
			return teardown()
		}
		logger.Info("Warm taskSet sandbox resetCommand completed successfully")
		outcome.resetTiming = &evalSetStepTimingObservation{duration: warmSandboxStepDuration(warm, now)}
		warm.state = v1alpha1.EvalSetSandboxStateIdle
		warm.executionID = ""
		warm.stepStartedAt = nil
		outcome.result.stateChanged = true
	case sandboxclient.AsyncTaskNotFound:
		logger.Info("Warm taskSet sandbox resetCommand execution not found; deleting sandbox", "executionID", warm.executionID)
		return teardown()
	default:
		logger.Info("Unexpected async state for taskSet resetCommand; deleting sandbox", "state", pollStatus.State)
		return teardown()
	}
	return outcome
}

func (r *RunReconciler) failExhaustedTaskSets(
	ctx context.Context,
	req ctrl.Request,
	run *v1alpha1.Run,
	runPools *runEvalSetPools,
	plan *evalSetPlan,
	sandboxesByName map[string]sandboxv1beta1.Sandbox,
	maxMessageBytes int,
	result *evalSetReconcileResult,
) error {
	maxSetupFailures := r.maxEvalSetSetupFailures()
	failedTasks := make(map[string]string)

	for _, taskSetName := range runPools.sortedPoolNames() {
		pool := runPools.pools[taskSetName]
		if int(pool.consecutiveSetupFailures) < maxSetupFailures || pool.hasLiveSandbox() {
			continue
		}
		failureMessage := fmt.Sprintf("taskSet %q setup failed after %d attempts", taskSetName, pool.consecutiveSetupFailures)
		if pool.lastSetupFailureMessage != "" {
			failureMessage = fmt.Sprintf("%s: %s", failureMessage, pool.lastSetupFailureMessage)
		}
		boundedMessage := truncateMessage(failureMessage, maxMessageBytes)

		for _, task := range run.Status.Evals {
			if task.Phase != v1alpha1.EvalPhasePending {
				continue
			}
			if plan.pooledTaskSetByTaskID[task.ID] == taskSetName {
				failedTasks[task.ID] = boundedMessage
			}
		}

		// Drain any remaining unhealthy or deleting sandboxes in this exhausted pool.
		for _, sandboxID := range pool.sortedSandboxIDs() {
			warm := pool.sandboxes[sandboxID]
			var kubernetesSandbox *sandboxv1beta1.Sandbox
			if listed, ok := sandboxesByName[warm.sandboxName]; ok {
				copied := listed
				kubernetesSandbox = &copied
			}
			r.teardownWarmSandbox(ctx, run, pool, warm, kubernetesSandbox)
			result.stateChanged = true
		}
	}

	if len(failedTasks) == 0 {
		return nil
	}

	desiredPools := runPools.toStatus()
	statusNow := metav1.NewTime(r.now())
	if err := r.updateRunStatus(ctx, req.NamespacedName, func(status *v1alpha1.RunStatus, generation int64) {
		applyTaskSetSetupFailureTasks(status, failedTasks, statusNow)
		status.EvalSetPools = cloneEvalSetPoolStatuses(desiredPools)
	}); err != nil {
		return err
	}
	applyTaskSetSetupFailureTasks(&run.Status, failedTasks, statusNow)
	run.Status.EvalSetPools = desiredPools
	result.hasStatusUpdates = true
	return nil
}

func applyTaskSetSetupFailureTasks(status *v1alpha1.RunStatus, failedTasks map[string]string, now metav1.Time) {
	for i := range status.Evals {
		failureMessage, shouldFail := failedTasks[status.Evals[i].ID]
		if !shouldFail || status.Evals[i].Phase != v1alpha1.EvalPhasePending {
			continue
		}
		status.Evals[i].Phase = v1alpha1.EvalPhaseFailed
		status.Evals[i].FinishedAt = &now
		status.Evals[i].Message = failureMessage
	}
	status.Summary = ComputeRunSummary(status.Evals)
}

func (r *RunReconciler) leasePendingTasksToIdleSandboxes(
	ctx context.Context,
	req ctrl.Request,
	run *v1alpha1.Run,
	runPools *runEvalSetPools,
	plan *evalSetPlan,
	prebuildPhases map[string]v1alpha1.PrebuildPhase,
	sandboxesByName map[string]sandboxv1beta1.Sandbox,
	result *evalSetReconcileResult,
) error {
	logger := log.FromContext(ctx).WithValues("run", run.Name)
	maxMessageBytes := r.maxMessageBytes()
	startUpdates := make(map[string]evalSetEvalStartUpdate)
	claimedTasks := make(map[string]struct{})

	type idleLeaseCandidate struct {
		taskSetName       string
		pool              *evalSetPool
		warm              *warmSandbox
		kubernetesSandbox *sandboxv1beta1.Sandbox
		pod               *corev1.Pod
		observeErr        error
	}

	var idleCandidates []idleLeaseCandidate
	for _, taskSetName := range runPools.sortedPoolNames() {
		pool := runPools.pools[taskSetName]
		for _, sandboxID := range pool.sortedSandboxIDs() {
			warm := pool.sandboxes[sandboxID]
			if warm.state == v1alpha1.EvalSetSandboxStateIdle {
				idleCandidates = append(idleCandidates, idleLeaseCandidate{
					taskSetName: taskSetName,
					pool:        pool,
					warm:        warm,
				})
			}
		}
	}
	if len(idleCandidates) == 0 {
		return nil
	}

	var observeWaitGroup sync.WaitGroup
	for i := range idleCandidates {
		observeWaitGroup.Add(1)
		go func(index int) {
			defer observeWaitGroup.Done()
			candidate := &idleCandidates[index]
			candidate.kubernetesSandbox, candidate.pod, candidate.observeErr = r.observeTaskSetSandboxAndPod(ctx, candidate.warm, sandboxesByName)
		}(i)
	}
	observeWaitGroup.Wait()

	idleByTaskSet := make(map[string][]idleLeaseCandidate)
	for _, candidate := range idleCandidates {
		idleByTaskSet[candidate.taskSetName] = append(idleByTaskSet[candidate.taskSetName], candidate)
	}

	type pendingLeaseDispatch struct {
		taskSetName       string
		pool              *evalSetPool
		warm              *warmSandbox
		kubernetesSandbox *sandboxv1beta1.Sandbox
		pod               *corev1.Pod
		selectedTask      v1alpha1.EvalStatus
		manifestTask      v1alpha1.ManifestEval
	}

	type leaseDispatchOutcome struct {
		pool           *evalSetPool
		warm           *warmSandbox
		taskID         string
		removeFromPool bool
		teardownTiming *evalSetStepTimingObservation
		stateChanged   bool
		pollingAsync   bool
		startUpdate    *evalSetEvalStartUpdate
	}

	var dispatches []pendingLeaseDispatch
	for _, taskSetName := range runPools.sortedPoolNames() {
		candidates := idleByTaskSet[taskSetName]
		if len(candidates) == 0 {
			continue
		}

		// Collect eligible ready Pending tasks for this taskSet in run.Status.Tasks order.
		var pendingTasks []v1alpha1.EvalStatus
		for _, task := range run.Status.Evals {
			if task.Phase != v1alpha1.EvalPhasePending {
				continue
			}
			if _, claimed := claimedTasks[task.ID]; claimed {
				continue
			}
			if plan.pooledTaskSetByTaskID[task.ID] != taskSetName {
				continue
			}
			if !isTaskPrebuildReady(task.ID, taskSetName, plan, prebuildPhases) {
				continue
			}
			pendingTasks = append(pendingTasks, task)
		}

		taskIndex := 0
		for _, candidate := range candidates {
			if candidate.observeErr != nil {
				logger.Error(candidate.observeErr, "Failed to observe idle warm taskSet sandbox before leasing task", "sandbox", candidate.warm.sandboxName)
				result.waitingForPod = true
				continue
			}
			if failureReason := warmSandboxPodFailureReason(candidate.kubernetesSandbox, candidate.pod); failureReason != "" {
				logger.Info("Idle warm taskSet sandbox unhealthy before leasing task; deleting", "sandbox", candidate.warm.sandboxName, "reason", failureReason)
				r.teardownWarmSandbox(ctx, run, candidate.pool, candidate.warm, candidate.kubernetesSandbox)
				result.stateChanged = true
				continue
			}
			if r.ServicePortalClient != nil {
				taskSet := plan.taskSetsByName[taskSetName]
				requiredOAuthSecretNames := requiredServicePortalOAuthSecretNames(taskSet.Resources)
				if !isServicePortalPodBound(candidate.warm.servicePortalBoundPodUID, candidate.pod) ||
					(len(requiredOAuthSecretNames) > 0 && needsServicePortalTokenRefresh(candidate.warm.servicePortalTokenExpiresAt, r.now(), r.servicePortalTokenRefreshLeadTime())) {
					result.waitingForPod = true
					continue
				}
			}

			// Skip any tasks that fail local manifest validation before leasing.
			var selectedTask *v1alpha1.EvalStatus
			var selectedManifestTask v1alpha1.ManifestEval
			for taskIndex < len(pendingTasks) {
				pendingTask := pendingTasks[taskIndex]
				taskIndex++
				manifestTask, exists := plan.manifestTasksByID[pendingTask.ID]
				if !exists {
					claimedTasks[pendingTask.ID] = struct{}{}
					startUpdates[pendingTask.ID] = evalSetEvalStartUpdate{
						failureMessage: truncateMessage(fmt.Sprintf("task %q not found in manifest", pendingTask.ID), maxMessageBytes),
					}
					continue
				}
				if err := validateTaskTimeoutSeconds(manifestTask); err != nil {
					claimedTasks[pendingTask.ID] = struct{}{}
					startUpdates[pendingTask.ID] = evalSetEvalStartUpdate{
						failureMessage: truncateMessage(err.Error(), maxMessageBytes),
					}
					continue
				}
				if err := discovery.ValidateEvalResources(manifestTask); err != nil {
					claimedTasks[pendingTask.ID] = struct{}{}
					startUpdates[pendingTask.ID] = evalSetEvalStartUpdate{
						failureMessage: truncateMessage(err.Error(), maxMessageBytes),
					}
					continue
				}
				selectedTask = &pendingTask
				selectedManifestTask = manifestTask
				break
			}

			if selectedTask == nil {
				// No more pending tasks for this taskSet; drain this excess idle sandbox.
				r.teardownWarmSandbox(ctx, run, candidate.pool, candidate.warm, candidate.kubernetesSandbox)
				result.stateChanged = true
				continue
			}

			claimedTasks[selectedTask.ID] = struct{}{}
			dispatches = append(dispatches, pendingLeaseDispatch{
				taskSetName:       taskSetName,
				pool:              candidate.pool,
				warm:              candidate.warm,
				kubernetesSandbox: candidate.kubernetesSandbox,
				pod:               candidate.pod,
				selectedTask:      *selectedTask,
				manifestTask:      selectedManifestTask,
			})
		}
	}

	if len(dispatches) > 0 {
		dispatchOutcomes := make([]leaseDispatchOutcome, len(dispatches))
		var dispatchWaitGroup sync.WaitGroup
		for i, dispatch := range dispatches {
			dispatchWaitGroup.Add(1)
			go func(index int, item pendingLeaseDispatch) {
				defer dispatchWaitGroup.Done()
				outcome := leaseDispatchOutcome{
					pool:   item.pool,
					warm:   item.warm,
					taskID: item.selectedTask.ID,
				}
				clientContext, clientCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
				sandboxClient, clientErr := r.newTaskSetSandboxClient(clientContext, run, item.taskSetName, item.warm.sandboxID, item.kubernetesSandbox, item.pod)
				clientCancel()
				if clientErr != nil {
					logger.Error(clientErr, "Failed to connect to idle warm taskSet sandbox; deleting", "sandbox", item.warm.sandboxName, "task", item.selectedTask.ID)
					outcome.removeFromPool, outcome.teardownTiming = r.deleteWarmSandboxResources(ctx, run, item.taskSetName, item.warm, item.kubernetesSandbox)
					outcome.stateChanged = true
					dispatchOutcomes[index] = outcome
					return
				}

				// Clear SandboxOutDirectory contents before starting the task so results.json and
				// /out/logs/ never leak from the previous task.
				cleanContext, cleanCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
				cleanResult, cleanErr := executeSandboxWithTimeout(cleanContext, sandboxClient, sandboxclient.ProcessConfig{
					Command: clearWorkspaceOutCommand(),
				})
				cleanCancel()
				if cleanErr != nil || cleanResult == nil || cleanResult.ExitCode != 0 {
					exitCode := 0
					if cleanResult != nil {
						exitCode = cleanResult.ExitCode
					}
					logger.Info("Failed to clean sandbox out directory on warm taskSet sandbox; deleting sandbox", "sandbox", item.warm.sandboxName, "exitCode", exitCode, "error", cleanErr)
					if closeErr := sandboxClient.Close(); closeErr != nil {
						logger.V(1).Info("Failed to close taskSet sandbox client after clean failure", "error", closeErr)
					}
					outcome.removeFromPool, outcome.teardownTiming = r.deleteWarmSandboxResources(ctx, run, item.taskSetName, item.warm, item.kubernetesSandbox)
					outcome.stateChanged = true
					dispatchOutcomes[index] = outcome
					return
				}

				executionID := asyncTaskExecutionID(run.Name, item.selectedTask)
				startContext, startCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
				workingDirectory := resolveSandboxWorkingDir(startContext, run, item.manifestTask.RepoCheckout, item.manifestTask.Workdir, evalPhaseCommand, sandboxClient)
				startErr := sandboxClient.StartAsync(startContext, executionID, sandboxclient.ProcessConfig{
					Command: item.manifestTask.Command,
					Cwd:     workingDirectory,
					Env:     warmSandboxEvalEnv(run.Spec.Model, item.warm),
				})
				startCancel()
				if closeErr := sandboxClient.Close(); closeErr != nil {
					logger.V(1).Info("Failed to close taskSet sandbox client after starting task", "error", closeErr)
				}

				if startErr != nil && !errors.Is(startErr, sandboxclient.ErrAsyncTaskAlreadyExists) {
					if status.Code(startErr) == codes.Unauthenticated {
						outcome.startUpdate = &evalSetEvalStartUpdate{
							failureMessage: truncateMessage(fmt.Sprintf("step task command failed: unauthenticated: %v", startErr), maxMessageBytes),
						}
						outcome.removeFromPool, outcome.teardownTiming = r.deleteWarmSandboxResources(ctx, run, item.taskSetName, item.warm, item.kubernetesSandbox)
						outcome.stateChanged = true
						dispatchOutcomes[index] = outcome
						return
					}
					logger.Error(startErr, "Failed to start async task on warm taskSet sandbox; deleting sandbox", "sandbox", item.warm.sandboxName, "task", item.selectedTask.ID)
					outcome.removeFromPool, outcome.teardownTiming = r.deleteWarmSandboxResources(ctx, run, item.taskSetName, item.warm, item.kubernetesSandbox)
					outcome.stateChanged = true
					dispatchOutcomes[index] = outcome
					return
				}

				effectiveTimeoutSeconds := r.effectiveTaskCommandTimeoutSeconds(item.manifestTask, run.Status.ExecutionDeadline)
				effectiveResources := &v1alpha1.EvalResources{Limits: discovery.EvalResourceLimits(item.manifestTask)}
				stepStartedAt := metav1.NewTime(r.now())
				item.warm.state = v1alpha1.EvalSetSandboxStateBusy
				item.warm.currentTaskID = item.selectedTask.ID
				item.warm.executionID = executionID
				item.warm.stepStartedAt = &stepStartedAt

				outcome.startUpdate = &evalSetEvalStartUpdate{
					executionID:    executionID,
					timeoutSeconds: effectiveTimeoutSeconds,
					resources:      effectiveResources,
				}
				outcome.pollingAsync = true
				logger.Info("Dispatched task to warm taskSet sandbox", "taskSet", item.taskSetName, "sandbox", item.warm.sandboxName, "task", item.selectedTask.ID, "executionID", executionID, "cwd", workingDirectory)
				dispatchOutcomes[index] = outcome
			}(i, dispatch)
		}
		dispatchWaitGroup.Wait()

		for _, outcome := range dispatchOutcomes {
			if outcome.teardownTiming != nil {
				outcome.pool.recordTeardownTiming(outcome.teardownTiming.duration, outcome.teardownTiming.failed)
			}
			if outcome.removeFromPool {
				delete(outcome.pool.sandboxes, outcome.warm.sandboxID)
			}
			if outcome.stateChanged {
				result.stateChanged = true
			}
			if outcome.pollingAsync {
				result.pollingAsync = true
			}
			if outcome.startUpdate != nil {
				startUpdates[outcome.taskID] = *outcome.startUpdate
			}
		}
	}

	if len(startUpdates) == 0 {
		return nil
	}

	desiredPools := runPools.toStatus()
	statusNow := metav1.NewTime(r.now())
	if err := r.updateRunStatus(ctx, req.NamespacedName, func(status *v1alpha1.RunStatus, generation int64) {
		applyTaskSetTaskStartUpdates(status, startUpdates, statusNow)
		status.EvalSetPools = cloneEvalSetPoolStatuses(desiredPools)
	}); err != nil {
		return err
	}
	applyTaskSetTaskStartUpdates(&run.Status, startUpdates, statusNow)
	run.Status.EvalSetPools = desiredPools
	result.hasStatusUpdates = true
	return nil
}

func applyTaskSetTaskStartUpdates(status *v1alpha1.RunStatus, updates map[string]evalSetEvalStartUpdate, now metav1.Time) {
	for i := range status.Evals {
		update, hasUpdate := updates[status.Evals[i].ID]
		if !hasUpdate || status.Evals[i].Phase != v1alpha1.EvalPhasePending {
			continue
		}
		if update.failureMessage != "" {
			status.Evals[i].Phase = v1alpha1.EvalPhaseFailed
			status.Evals[i].FinishedAt = &now
			status.Evals[i].Message = update.failureMessage
			status.Evals[i].ExecutionID = ""
			continue
		}
		status.Evals[i].Phase = v1alpha1.EvalPhaseRunning
		status.Evals[i].StartedAt = &now
		status.Evals[i].FinishedAt = nil
		status.Evals[i].ExecutionID = update.executionID
		status.Evals[i].TimeoutSeconds = update.timeoutSeconds
		status.Evals[i].Resources = update.resources
	}
	status.Summary = ComputeRunSummary(status.Evals)
}

type slotAllocationPlan struct {
	standaloneSlots     int
	standaloneKindSlots int
	taskSetBootOrder    []string
}

func desiredAdditionalTaskSetSandboxes(
	taskSet v1alpha1.ManifestEvalSet,
	pool *evalSetPool,
	pendingCount int,
	maxSetupFailures int,
) int {
	if pendingCount <= 0 || int(pool.consecutiveSetupFailures) >= maxSetupFailures {
		return 0
	}

	activeCount := pool.activeSandboxCount()
	needed := pendingCount - pool.nonBusySandboxCount()
	if needed <= 0 {
		return 0
	}

	// Avoid booting cold sandboxes when remaining pending work does not justify
	// per-sandbox overhead, whether on initial boot or subsequent scale-out.
	// Always allow at least 1 sandbox so the taskSet can make progress.
	minPendingPerSandbox := 1
	if len(taskSet.SetupCommand) > 0 {
		minPendingPerSandbox = minPendingTasksPerScaleOutSandboxWithSetup
	}
	desiredTotal := max(1, pendingCount/minPendingPerSandbox)
	maxAdditional := desiredTotal - activeCount
	if maxAdditional <= 0 {
		return 0
	}
	if needed > maxAdditional {
		needed = maxAdditional
	}

	if taskSet.MaxSandboxes != nil && *taskSet.MaxSandboxes > 0 {
		remainingPoolCap := *taskSet.MaxSandboxes - activeCount
		if remainingPoolCap <= 0 {
			return 0
		}
		if needed > remainingPoolCap {
			needed = remainingPoolCap
		}
	}

	// While recovering from consecutive setup failures, probe with at most one
	// booting/setting-up sandbox at a time up to the remaining retry budget.
	if pool.consecutiveSetupFailures > 0 {
		remainingRetries := maxSetupFailures - int(pool.consecutiveSetupFailures)
		inFlightSetup := pool.bootingOrSettingUpCount()
		allowedNew := min(1, remainingRetries) - inFlightSetup
		if allowedNew <= 0 {
			return 0
		}
		if needed > allowedNew {
			needed = allowedNew
		}
	}

	return needed
}

func (r *RunReconciler) planSlotAllocations(
	run *v1alpha1.Run,
	plan *evalSetPlan,
	availableSlots int,
	availableKindSlots int,
) slotAllocationPlan {
	if availableSlots <= 0 {
		return slotAllocationPlan{}
	}
	if availableKindSlots < 0 {
		availableKindSlots = 0
	}
	if availableKindSlots > availableSlots {
		availableKindSlots = availableSlots
	}
	if !plan.hasPooledTasks() {
		return slotAllocationPlan{
			standaloneSlots:     availableSlots,
			standaloneKindSlots: availableKindSlots,
		}
	}

	runPools := evalSetPoolsFromStatus(run.Status.EvalSetPools)
	prebuildPhases := prebuildPhaseByName(run.Status.Prebuilds)
	pendingReadyByTaskSet, readyTaskSetOrder := countReadyPendingTasksByTaskSet(run.Status.Evals, plan, prebuildPhases)

	type taskSetAllocationCandidate struct {
		name            string
		requiresKind    bool
		effectiveActive int
		remainingNeed   int
	}

	maxSetupFailures := r.maxEvalSetSetupFailures()
	candidates := make([]taskSetAllocationCandidate, 0, len(readyTaskSetOrder))
	for _, taskSetName := range readyTaskSetOrder {
		taskSet, exists := plan.taskSetsByName[taskSetName]
		if !exists {
			continue
		}
		pool := runPools.getOrCreatePool(taskSetName)
		needed := desiredAdditionalTaskSetSandboxes(taskSet, pool, pendingReadyByTaskSet[taskSetName], maxSetupFailures)
		if needed <= 0 {
			continue
		}
		candidates = append(candidates, taskSetAllocationCandidate{
			name:            taskSetName,
			requiresKind:    evalSetRequiresKindCluster(taskSet),
			effectiveActive: pool.activeSandboxCount(),
			remainingNeed:   needed,
		})
	}

	var taskSetBootOrder []string
	remainingSlots := availableSlots
	remainingKindSlots := availableKindSlots

	// Phase 1: Give every 0-active ready taskSet its first sandbox before
	// allocating standalone tasks or scaling any taskSet past 1.
	for i := range candidates {
		if remainingSlots <= 0 {
			break
		}
		candidate := &candidates[i]
		if candidate.remainingNeed <= 0 || candidate.effectiveActive != 0 {
			continue
		}
		if candidate.requiresKind {
			if remainingKindSlots <= 0 {
				continue
			}
			remainingKindSlots--
		}
		taskSetBootOrder = append(taskSetBootOrder, candidate.name)
		candidate.effectiveActive++
		candidate.remainingNeed--
		remainingSlots--
	}

	// Phase 2: Allocate slots to ready standalone tasks so they are not starved
	// behind multi-sandbox scale-out within taskSets.
	standaloneSlots := 0
	standaloneKindSlots := 0
	for _, task := range run.Status.Evals {
		if remainingSlots <= 0 {
			break
		}
		if task.Phase != v1alpha1.EvalPhasePending {
			continue
		}
		if plan.isPooledTask(task.ID) {
			continue
		}
		manifestTask, exists := plan.manifestTasksByID[task.ID]
		if requiredPrebuilds := plan.requiredPrebuildsByEvalID[task.ID]; len(requiredPrebuilds) > 0 {
			if !arePrebuildsReady(requiredPrebuilds, prebuildPhases) {
				continue
			}
		}
		if exists && taskRequiresKindCluster(manifestTask) {
			if remainingKindSlots <= 0 {
				continue
			}
			standaloneKindSlots++
			remainingKindSlots--
		}
		standaloneSlots++
		remainingSlots--
	}

	// Phase 3: Continue level-by-level water-filling across taskSets that still
	// need additional sandboxes with any remaining slots.
	for remainingSlots > 0 {
		minEffective := -1
		for i := range candidates {
			candidate := &candidates[i]
			if candidate.remainingNeed <= 0 {
				continue
			}
			if candidate.requiresKind && remainingKindSlots <= 0 {
				continue
			}
			if minEffective < 0 || candidate.effectiveActive < minEffective {
				minEffective = candidate.effectiveActive
			}
		}
		if minEffective < 0 {
			break
		}

		allocatedInPass := false
		for i := range candidates {
			if remainingSlots <= 0 {
				break
			}
			candidate := &candidates[i]
			if candidate.remainingNeed <= 0 || candidate.effectiveActive != minEffective {
				continue
			}
			if candidate.requiresKind {
				if remainingKindSlots <= 0 {
					continue
				}
				remainingKindSlots--
			}
			taskSetBootOrder = append(taskSetBootOrder, candidate.name)
			candidate.effectiveActive++
			candidate.remainingNeed--
			remainingSlots--
			allocatedInPass = true
		}
		if !allocatedInPass {
			break
		}
	}

	return slotAllocationPlan{
		standaloneSlots:     standaloneSlots,
		standaloneKindSlots: standaloneKindSlots,
		taskSetBootOrder:    taskSetBootOrder,
	}
}

type pendingTaskSetSandboxBoot struct {
	taskSetName       string
	taskSet           v1alpha1.ManifestEvalSet
	pool              *evalSetPool
	sandboxID         string
	sandboxName       string
	sandboxKey        types.NamespacedName
	desiredSandbox    *sandboxv1beta1.Sandbox
	startedAt         time.Time
	gcpProject        string
	createdGCPProject bool
	leasedGCPProject  bool
	gkeCluster        string
	leasedGKECluster  bool
}

func (r *RunReconciler) bootEvalSetSandboxes(
	ctx context.Context,
	req ctrl.Request,
	run *v1alpha1.Run,
	plan *evalSetPlan,
	bootOrder []string,
	result *evalSetReconcileResult,
) error {
	if len(bootOrder) == 0 {
		return nil
	}

	logger := log.FromContext(ctx).WithValues("run", run.Name)
	runPools := evalSetPoolsFromStatus(run.Status.EvalSetPools)
	maxMessageBytes := r.maxMessageBytes()

	var pendingBoots []pendingTaskSetSandboxBoot
	stoppedTaskSets := make(map[string]bool)
	registryReadyTaskSets := make(map[string]bool)

	_, isInClusterImageRegistry := r.resolveImageRegistry(run)

	for _, taskSetName := range bootOrder {
		if stoppedTaskSets[taskSetName] {
			continue
		}
		taskSet, exists := plan.taskSetsByName[taskSetName]
		if !exists {
			continue
		}
		pool := runPools.getOrCreatePool(taskSetName)
		bootStartedAt := r.now()
		recordBootFailure := func(failureMessage string, exhaust bool) {
			if exhaust {
				pool.consecutiveSetupFailures = int32(r.maxEvalSetSetupFailures())
			} else {
				pool.consecutiveSetupFailures++
			}
			pool.lastSetupFailureMessage = truncateMessage(failureMessage, maxMessageBytes)
			pool.recordSetupTiming(r.now().Sub(bootStartedAt), true)
			result.stateChanged = true
			stoppedTaskSets[taskSetName] = true
		}

		if !registryReadyTaskSets[taskSetName] && evalSetNeedsInClusterRepoRegistry(plan, taskSet, isInClusterImageRegistry) {
			registryReady, registryErr := r.ensureRepoRegistry(ctx, run)
			if registryErr != nil {
				logger.Error(registryErr, "Failed to ensure per-repository registry service portal for taskSet", "taskSet", taskSetName)
				recordBootFailure(fmt.Sprintf("failed to ensure per-repository registry: %v", registryErr), false)
				continue
			}
			if !registryReady {
				result.waitingForPod = true
				stoppedTaskSets[taskSetName] = true
				continue
			}
			registryReadyTaskSets[taskSetName] = true
		}

		nextSandboxID := strconv.FormatInt(int64(pool.nextSandboxSequence+1), 10)
		nextSandboxName := discovery.EvalSetSandboxNameForRun(run.Name, taskSetName, nextSandboxID)
		leaseOwner := pooledResourceLeaseOwner{
			runName:     run.Name,
			taskSetName: taskSetName,
			sandboxName: nextSandboxName,
		}

		var gcpProject string
		createdGCPProject := false
		leasedGCPProject := false
		var gkeCluster string
		var gkeClusterEndpoint string
		leasedGKECluster := false

		cleanupAcquiredResources := func() {
			if (createdGCPProject || leasedGCPProject) && gcpProject != "" {
				r.cleanupWarmSandboxGCPProject(ctx, run.Name, taskSetName, nextSandboxName, gcpProject)
			}
			if leasedGKECluster && gkeCluster != "" {
				r.cleanupWarmSandboxGKECluster(ctx, run.Name, taskSetName, nextSandboxName, gkeCluster)
			}
		}

		if evalSetRequiresGCPProject(taskSet) {
			gcpConfig, configErr := r.validateGCPProjectConfig(ctx)
			if configErr != nil {
				logger.Info("Rejecting gcp-project taskSet launch", "taskSet", taskSetName, "message", configErr.Error())
				recordBootFailure(configErr.Error(), true)
				continue
			}
			if gcpConfig.usePool {
				projectID, leased, leaseErr := r.leaseGCPProject(ctx, leaseOwner)
				if leaseErr != nil {
					logger.Error(leaseErr, "Failed to lease pooled gcp project for taskSet; waiting", "taskSet", taskSetName)
					result.waitingForPod = true
					stoppedTaskSets[taskSetName] = true
					continue
				}
				if !leased {
					logger.V(1).Info("All pooled gcp projects are busy; deferring taskSet sandbox boot", "taskSet", taskSetName)
					result.waitingForPod = true
					stoppedTaskSets[taskSetName] = true
					continue
				}
				gcpProject = projectID
				leasedGCPProject = true
			} else {
				provisioner, provisionerErr := r.gcpProjectProvisioner(ctx)
				if provisionerErr != nil {
					logger.Error(provisionerErr, "Failed to initialize gcp project provisioner for taskSet", "taskSet", taskSetName)
					recordBootFailure(fmt.Sprintf("failed to initialize gcp project provisioner: %v", provisionerErr), false)
					continue
				}
				projectID, idErr := generateGCPProjectID()
				if idErr != nil {
					recordBootFailure(fmt.Sprintf("failed to generate gcp project id: %v", idErr), false)
					continue
				}
				createContext, createCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
				createErr := provisioner.CreateProject(createContext, gcpConfig.parentFolderID, gcpConfig.billingAccountID, projectID, gcpConfig.taskRoles)
				createCancel()
				if createErr != nil {
					logger.Error(createErr, "Failed to provision ephemeral gcp project for taskSet", "taskSet", taskSetName, "gcpProject", projectID)
					recordBootFailure(fmt.Sprintf("failed to provision gcp project: %v", createErr), false)
					continue
				}
				gcpProject = projectID
				createdGCPProject = true
			}
		}

		if evalSetRequiresGKECluster(taskSet) {
			if _, configErr := r.validateGKEClusterConfig(ctx); configErr != nil {
				cleanupAcquiredResources()
				logger.Info("Rejecting gke-cluster taskSet launch", "taskSet", taskSetName, "message", configErr.Error())
				recordBootFailure(configErr.Error(), true)
				continue
			}
			entry, leased, leaseErr := r.leaseGKECluster(ctx, leaseOwner)
			if leaseErr != nil {
				cleanupAcquiredResources()
				logger.Error(leaseErr, "Failed to lease pooled gke cluster for taskSet; waiting", "taskSet", taskSetName)
				result.waitingForPod = true
				stoppedTaskSets[taskSetName] = true
				continue
			}
			if !leased {
				cleanupAcquiredResources()
				logger.V(1).Info("All pooled gke clusters are busy; deferring taskSet sandbox boot", "taskSet", taskSetName)
				result.waitingForPod = true
				stoppedTaskSets[taskSetName] = true
				continue
			}
			gkeCluster = entry.ResourceName
			leasedGKECluster = true

			endpoint, resolveErr := r.resolveGKEClusterEndpoint(ctx, run.Status.ExecutionDeadline, entry)
			if resolveErr != nil {
				cleanupAcquiredResources()
				logger.Error(resolveErr, "Failed to resolve gke cluster endpoint for taskSet", "taskSet", taskSetName, "gkeCluster", entry.ResourceName)
				recordBootFailure(fmt.Sprintf("failed to resolve gke cluster endpoint: %v", resolveErr), false)
				continue
			}
			gkeClusterEndpoint = endpoint
		}

		pool.nextSandboxSequence++
		sandboxID := nextSandboxID
		sandboxName := nextSandboxName
		sandboxKey := types.NamespacedName{Namespace: r.sandboxNamespace(), Name: sandboxName}

		authToken, tokenErr := r.ensureTaskSetAuthToken(ctx, run, taskSetName, sandboxID, sandboxKey)
		if tokenErr != nil {
			cleanupAcquiredResources()
			logger.Error(tokenErr, "Failed to ensure taskSet auth token", "taskSet", taskSetName, "sandbox", sandboxName)
			recordBootFailure(fmt.Sprintf("failed to ensure taskSet auth token: %v", tokenErr), false)
			continue
		}
		if _, certErr := r.pki().EnsureServerCertSecret(ctx, sandboxName, r.executionDeadline()+time.Hour); certErr != nil {
			cleanupAcquiredResources()
			logger.Error(certErr, "Failed to ensure taskSet TLS server cert", "taskSet", taskSetName, "sandbox", sandboxName)
			r.cleanupEvalSetAuthToken(ctx, run.Namespace, run.Name, taskSetName, sandboxID, sandboxKey)
			recordBootFailure(fmt.Sprintf("failed to ensure taskSet TLS server cert: %v", certErr), false)
			continue
		}
		if evalSetRequiresKindCluster(taskSet) && r.ServicePortalClient != nil {
			if bootstrapErr := r.ensureKindBootstrapConfigMap(ctx); bootstrapErr != nil {
				cleanupAcquiredResources()
				logger.Error(bootstrapErr, "Failed to ensure kind bootstrap configmap for taskSet", "taskSet", taskSetName, "sandbox", sandboxName)
				r.cleanupEvalSetAuthToken(ctx, run.Namespace, run.Name, taskSetName, sandboxID, sandboxKey)
				recordBootFailure(fmt.Sprintf("failed to ensure kind bootstrap configmap: %v", bootstrapErr), false)
				continue
			}
		}

		desiredSandbox := r.buildTaskSetSandbox(run, plan, taskSet, sandboxID, sandboxName, authToken, gkeClusterConfigFromResourceName(gkeCluster, gkeClusterEndpoint))
		createdAt := metav1.NewTime(r.now())
		pool.sandboxes[sandboxID] = &warmSandbox{
			sandboxID:          sandboxID,
			sandboxName:        sandboxName,
			state:              v1alpha1.EvalSetSandboxStateBooting,
			createdAt:          &createdAt,
			gcpProject:         gcpProject,
			gkeCluster:         gkeCluster,
			gkeClusterEndpoint: gkeClusterEndpoint,
		}
		pendingBoots = append(pendingBoots, pendingTaskSetSandboxBoot{
			taskSetName:       taskSetName,
			taskSet:           taskSet,
			pool:              pool,
			sandboxID:         sandboxID,
			sandboxName:       sandboxName,
			sandboxKey:        sandboxKey,
			desiredSandbox:    desiredSandbox,
			startedAt:         bootStartedAt,
			gcpProject:        gcpProject,
			createdGCPProject: createdGCPProject,
			leasedGCPProject:  leasedGCPProject,
			gkeCluster:        gkeCluster,
			leasedGKECluster:  leasedGKECluster,
		})
	}

	// Write-ahead persist reserved Booting sandbox entries before creating Sandbox CRs so
	// watch-triggered reconciles cannot observe a newly-created RoleTaskSet Sandbox before it is tracked.
	if len(pendingBoots) > 0 {
		cleanupPendingBootResources := func(boot pendingTaskSetSandboxBoot) {
			r.cleanupEvalSetAuthToken(ctx, run.Namespace, run.Name, boot.taskSetName, boot.sandboxID, boot.sandboxKey)
			if (boot.createdGCPProject || boot.leasedGCPProject) && boot.gcpProject != "" {
				r.cleanupWarmSandboxGCPProject(ctx, run.Name, boot.taskSetName, boot.sandboxName, boot.gcpProject)
			}
			if boot.leasedGKECluster && boot.gkeCluster != "" {
				r.cleanupWarmSandboxGKECluster(ctx, run.Name, boot.taskSetName, boot.sandboxName, boot.gkeCluster)
			}
		}

		persistErr := r.persistEvalSetPoolsStatus(ctx, req.NamespacedName, run, runPools)
		if persistErr != nil {
			for _, boot := range pendingBoots {
				cleanupPendingBootResources(boot)
			}
			return persistErr
		}

		failedTaskSets := make(map[string]bool)
		for _, boot := range pendingBoots {
			if failedTaskSets[boot.taskSetName] {
				cleanupPendingBootResources(boot)
				delete(boot.pool.sandboxes, boot.sandboxID)
				continue
			}

			if createErr := r.Create(ctx, boot.desiredSandbox); createErr != nil && !apierrors.IsAlreadyExists(createErr) {
				logger.Error(createErr, "Failed to create warm taskSet sandbox", "taskSet", boot.taskSetName, "sandbox", boot.sandboxName)
				cleanupPendingBootResources(boot)
				delete(boot.pool.sandboxes, boot.sandboxID)
				boot.pool.consecutiveSetupFailures++
				boot.pool.lastSetupFailureMessage = truncateMessage(fmt.Sprintf("failed to create taskSet sandbox: %v", createErr), maxMessageBytes)
				boot.pool.recordSetupTiming(r.now().Sub(boot.startedAt), true)
				result.stateChanged = true
				failedTaskSets[boot.taskSetName] = true
				continue
			}

			result.waitingForPod = true
			logger.Info("Created warm taskSet sandbox", "taskSet", boot.taskSetName, "sandbox", boot.sandboxName, "image", boot.taskSet.Image)
		}
	}

	// If any sandbox creation immediately pushed a taskSet over its setup failure budget, fail remaining pending tasks now.
	if err := r.failExhaustedTaskSets(ctx, req, run, runPools, plan, nil, maxMessageBytes, result); err != nil {
		return err
	}

	if err := r.persistEvalSetPoolsStatus(ctx, req.NamespacedName, run, runPools); err != nil {
		return err
	}

	result.activeWarmSandboxCount = runPools.activeSandboxCount()
	return nil
}
