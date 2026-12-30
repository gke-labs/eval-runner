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
	"maps"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func testBranchRun(name, commit string, commitTime time.Time, phase v1alpha1.RunPhase, evals ...v1alpha1.EvalStatus) v1alpha1.Run {
	return v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: "eval-runner", CreationTimestamp: metav1.NewTime(commitTime),
			Labels:      map[string]string{consumer.LabelTargetRepo: "org_repo", consumer.LabelBranch: "main", consumer.LabelHeadSHA: commit},
			Annotations: map[string]string{consumer.AnnotationCommitTime: commitTime.Format(time.RFC3339)},
		},
		Spec:   v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/org/repo.git", Commit: commit}, Model: "google/gemini-2.5-pro"},
		Status: v1alpha1.RunStatus{Phase: phase, Evals: evals},
	}
}

func TestSelectSupersedeDecision(t *testing.T) {
	t0 := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	t1 := t0.Add(5 * time.Minute)
	oldSHA, newSHA := "1111111111111111111111111111111111111111", "2222222222222222222222222222222222222222"

	emptyManifest := &v1alpha1.Manifest{}
	setupManifest := &v1alpha1.Manifest{EvalSets: []v1alpha1.ManifestEvalSet{{Name: "kind", SetupCommand: []string{"setup.sh"}}}}
	noSetupManifest := &v1alpha1.Manifest{EvalSets: []v1alpha1.ManifestEvalSet{{Name: "fast"}}}

	baseOld := testBranchRun("base-old", oldSHA, t0, v1alpha1.RunPhaseRunning)
	manualRun := testBranchRun("manual", oldSHA, t0, v1alpha1.RunPhaseRunning)
	delete(manualRun.Labels, consumer.LabelBranch)
	prRun := testBranchRun("pr-1", oldSHA, t0, v1alpha1.RunPhaseRunning)
	prRun.Labels[consumer.LabelPR] = "42"
	ownedRun := testBranchRun("base-old", oldSHA, t0, v1alpha1.RunPhaseRunning)
	ownedRun.OwnerReferences = []metav1.OwnerReference{{Kind: "Comparison", Name: "cmp-1"}}

	readyNewer := testBranchRun("base-new", newSHA, t1, v1alpha1.RunPhaseRunning, v1alpha1.EvalStatus{ID: "e1", Phase: v1alpha1.EvalPhasePending})
	replayNewer := testBranchRun("base-replay", newSHA, t1, v1alpha1.RunPhaseRunning, v1alpha1.EvalStatus{ID: "e1", Phase: v1alpha1.EvalPhaseRunning})
	replayNewer.Annotations[discovery.AnnotationModelCacheMode] = "replay"
	settingUpNewer := testBranchRun("base-new", newSHA, t1, v1alpha1.RunPhaseRunning, v1alpha1.EvalStatus{ID: "e1", EvalSet: "kind", Phase: v1alpha1.EvalPhasePending})
	settingUpNewer.Status.Prebuilds = []v1alpha1.PrebuildStatus{{Name: "img", Phase: v1alpha1.PrebuildPhaseCompleted}}
	settingUpNewer.Status.EvalSetPools = []v1alpha1.EvalSetPoolStatus{{Name: "kind", Sandboxes: []v1alpha1.EvalSetSandboxStatus{{SandboxID: "1", State: v1alpha1.EvalSetSandboxStateSettingUp}}}}
	idleWarmNewer := *settingUpNewer.DeepCopy()
	idleWarmNewer.Status.EvalSetPools[0].Sandboxes[0].State = v1alpha1.EvalSetSandboxStateIdle
	fastPoolNewer := testBranchRun("base-new", newSHA, t1, v1alpha1.RunPhaseRunning, v1alpha1.EvalStatus{ID: "e1", EvalSet: "fast", Phase: v1alpha1.EvalPhasePending})
	sameCommitTopUp := testBranchRun("base-old-topup-1", oldSHA, t1, v1alpha1.RunPhaseRunning, v1alpha1.EvalStatus{ID: "e1", Phase: v1alpha1.EvalPhaseRunning})

	prebuildRunningNewer := *readyNewer.DeepCopy()
	prebuildRunningNewer.Status.Prebuilds = []v1alpha1.PrebuildStatus{{Name: "img", Phase: v1alpha1.PrebuildPhaseRunning}}

	activeComparison := []v1alpha1.Comparison{{Spec: v1alpha1.ComparisonSpec{Baseline: v1alpha1.ComparisonRunRef{Run: "base-old"}}, Status: v1alpha1.ComparisonStatus{Phase: v1alpha1.ComparisonPhaseRunning}}}
	completedComparison := []v1alpha1.Comparison{{Spec: v1alpha1.ComparisonSpec{Baseline: v1alpha1.ComparisonRunRef{Run: "base-old"}}, Status: v1alpha1.ComparisonStatus{Phase: v1alpha1.ComparisonPhaseCompleted}}}
	pendingExtraSamplesComparison := []v1alpha1.Comparison{{Spec: v1alpha1.ComparisonSpec{Baseline: v1alpha1.ComparisonRunRef{Run: "base-old"}, ExtraSamples: 8}, Status: v1alpha1.ComparisonStatus{Phase: v1alpha1.ComparisonPhaseCompleted}}}
	closedComparison := []v1alpha1.Comparison{{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{consumer.LabelPRState: consumer.StateClosed}}, Spec: v1alpha1.ComparisonSpec{Baseline: v1alpha1.ComparisonRunRef{Run: "base-old"}}, Status: v1alpha1.ComparisonStatus{Phase: v1alpha1.ComparisonPhaseRunning}}}
	mergedComparison := []v1alpha1.Comparison{{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{consumer.LabelPRState: consumer.StateMerged}}, Spec: v1alpha1.ComparisonSpec{Baseline: v1alpha1.ComparisonRunRef{Run: "base-old"}}, Status: v1alpha1.ComparisonStatus{Phase: v1alpha1.ComparisonPhaseRunning}}}
	mergedAndActiveComparisons := []v1alpha1.Comparison{mergedComparison[0], activeComparison[0]}

	tests := []struct {
		name        string
		run         v1alpha1.Run
		other       v1alpha1.Run
		comparisons []v1alpha1.Comparison
		manifest    *v1alpha1.Manifest
		want        supersedeState
	}{
		{"manual run excluded", manualRun, readyNewer, nil, emptyManifest, supersedeNone},
		{"PR run excluded", prRun, readyNewer, nil, emptyManifest, supersedeNone},
		{"replay-arm newer run excluded", baseOld, replayNewer, nil, emptyManifest, supersedeNone},
		{"same commit top-up excluded", baseOld, sameCommitTopUp, nil, emptyManifest, supersedeNone},
		{"Comparison owner protected", ownedRun, readyNewer, nil, emptyManifest, supersedeNone},
		{"active Comparison protected", baseOld, readyNewer, activeComparison, emptyManifest, supersedeNone},
		{"completed Comparison not protected", baseOld, readyNewer, completedComparison, emptyManifest, supersedeDrain},
		{"completed Comparison with pending extraSamples protected", baseOld, readyNewer, pendingExtraSamplesComparison, emptyManifest, supersedeNone},
		{"closed PR Comparison not protected", baseOld, readyNewer, closedComparison, emptyManifest, supersedeDrain},
		{"merged PR Comparison not protected", baseOld, readyNewer, mergedComparison, emptyManifest, supersedeDrain},
		{"shared baseline with merged and active Comparison protected", baseOld, readyNewer, mergedAndActiveComparisons, emptyManifest, supersedeNone},
		{"newer discovering continues", baseOld, testBranchRun("base-new", newSHA, t1, v1alpha1.RunPhaseDiscovering), nil, emptyManifest, supersedeNone},
		{"newer running prebuilds continues", baseOld, prebuildRunningNewer, nil, emptyManifest, supersedeNone},
		{"newer failed continues", baseOld, testBranchRun("base-new", newSHA, t1, v1alpha1.RunPhaseFailed), nil, emptyManifest, supersedeNone},
		{"empty prebuilds without manifest fails closed", baseOld, readyNewer, nil, nil, supersedeNone},
		{"setupCommand setting up yields", baseOld, settingUpNewer, nil, setupManifest, supersedeYield},
		{"setupCommand warm idle drains", baseOld, idleWarmNewer, nil, setupManifest, supersedeDrain},
		{"evalSet without setupCommand drains", baseOld, fastPoolNewer, nil, noSetupManifest, supersedeDrain},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			newer := filterRunsByModel(matchingNewerBranchBaselineRuns(&tc.run, []v1alpha1.Run{tc.run, tc.other}), tc.run.Spec.Model)
			got := selectSupersedeDecision(&tc.run, newer, tc.comparisons, func(*v1alpha1.Run) *v1alpha1.Manifest { return tc.manifest })
			if got.state != tc.want {
				t.Fatalf("state = %v, want %v", got.state, tc.want)
			}
		})
	}
}

func TestApplySupersededToRunStatus(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, 12, 18, 10, 10, 0, 0, time.UTC))
	status := &v1alpha1.RunStatus{
		Phase: v1alpha1.RunPhaseRunning,
		Evals: []v1alpha1.EvalStatus{
			{ID: "eval-done", Phase: v1alpha1.EvalPhaseCompleted, Samples: 5, Successes: 4},
			{ID: "eval-running", Phase: v1alpha1.EvalPhaseRunning},
			{ID: "eval-pending", Phase: v1alpha1.EvalPhasePending},
		},
	}
	applySupersededToRunStatus(status, 2, supersedeDecision{state: supersedeDrain, supersedingRun: "base-new"}, now)
	if status.Evals[0].Phase != v1alpha1.EvalPhaseCompleted || status.Evals[0].Samples != 5 {
		t.Fatalf("completed eval altered: %+v", status.Evals[0])
	}
	if status.Evals[1].Phase != v1alpha1.EvalPhaseRunning {
		t.Fatalf("running eval phase = %s, want Running", status.Evals[1].Phase)
	}
	if status.Evals[2].Phase != v1alpha1.EvalPhaseSkipped || status.Evals[2].FinishedAt == nil {
		t.Fatalf("pending eval = %+v, want Skipped with FinishedAt", status.Evals[2])
	}
	if !meta.IsStatusConditionTrue(status.Conditions, v1alpha1.ConditionTypeSuperseded) {
		t.Fatalf("expected Superseded=True condition")
	}

	prStatus := &v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning, Evals: []v1alpha1.EvalStatus{{ID: "eval-pending", Phase: v1alpha1.EvalPhasePending}}}
	prDecision := supersedeDecision{state: supersedeDrain, reason: v1alpha1.ConditionReasonPullRequestClosed, runMessage: "PR #42 is merged (comparison pr-42)", evalMessage: "skipped: PR #42 is merged"}
	applySupersededToRunStatus(prStatus, 3, prDecision, now)
	condition := meta.FindStatusCondition(prStatus.Conditions, v1alpha1.ConditionTypeSuperseded)
	if condition == nil || condition.Status != metav1.ConditionTrue || condition.Reason != v1alpha1.ConditionReasonPullRequestClosed || prStatus.Message != prDecision.runMessage || prStatus.Evals[0].Message != prDecision.evalMessage {
		t.Fatalf("unexpected PR superseded status: condition=%+v message=%q evalMessage=%q", condition, prStatus.Message, prStatus.Evals[0].Message)
	}
}

func withPrebuildState(run v1alpha1.Run, phase v1alpha1.PrebuildPhase, hashes map[string]string) v1alpha1.Run {
	copied := *run.DeepCopy()
	if phase != "" {
		copied.Status.Prebuilds = []v1alpha1.PrebuildStatus{{Name: "img", Phase: phase}}
	}
	if hashes != nil {
		copied.Status.Discovery = &v1alpha1.RunDiscoveryStatus{PrebuildInputHashes: hashes}
	}
	return copied
}

func TestSelectSupersededPrebuilds(t *testing.T) {
	t0 := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	t1, t2 := t0.Add(5*time.Minute), t0.Add(10*time.Minute)
	sha1, sha2, sha3 := "1111111111111111111111111111111111111111", "2222222222222222222222222222222222222222", "3333333333333333333333333333333333333333"

	oldRunning := withPrebuildState(testBranchRun("base-old", sha1, t0, v1alpha1.RunPhaseRunning), v1alpha1.PrebuildPhaseRunning, map[string]string{"img": "hash-1"})
	oldPending := withPrebuildState(testBranchRun("base-old", sha1, t0, v1alpha1.RunPhaseRunning), v1alpha1.PrebuildPhasePending, map[string]string{"img": "hash-1"})
	oldCompleted := withPrebuildState(testBranchRun("base-old", sha1, t0, v1alpha1.RunPhaseRunning), v1alpha1.PrebuildPhaseCompleted, map[string]string{"img": "hash-1"})
	oldWithoutHash := withPrebuildState(testBranchRun("base-old", sha1, t0, v1alpha1.RunPhaseRunning), v1alpha1.PrebuildPhaseRunning, nil)

	manualOld := *oldRunning.DeepCopy()
	delete(manualOld.Labels, consumer.LabelBranch)
	prOld := *oldRunning.DeepCopy()
	prOld.Labels[consumer.LabelPR] = "42"
	ownedOld := *oldRunning.DeepCopy()
	ownedOld.OwnerReferences = []metav1.OwnerReference{{Kind: "Comparison", Name: "cmp-1"}}

	newerDifferentHash := withPrebuildState(testBranchRun("base-new", sha2, t1, v1alpha1.RunPhaseRunning), v1alpha1.PrebuildPhasePending, map[string]string{"img": "hash-2"})
	newerDifferentHashOtherModel := *newerDifferentHash.DeepCopy()
	newerDifferentHashOtherModel.Name = "base-new-other-model"
	newerDifferentHashOtherModel.Spec.Model = "anthropic/claude-sonnet-4"
	newerSameHash := withPrebuildState(testBranchRun("base-new", sha2, t1, v1alpha1.RunPhaseRunning), v1alpha1.PrebuildPhasePending, map[string]string{"img": "hash-1"})
	revertToOldHash := withPrebuildState(testBranchRun("base-revert", sha3, t2, v1alpha1.RunPhaseRunning), v1alpha1.PrebuildPhasePending, map[string]string{"img": "hash-1"})
	newerWithoutHash := withPrebuildState(testBranchRun("base-new", sha2, t1, v1alpha1.RunPhaseRunning), v1alpha1.PrebuildPhasePending, nil)
	newerDiscovering := withPrebuildState(testBranchRun("base-new", sha2, t1, v1alpha1.RunPhaseDiscovering), "", map[string]string{"img": "hash-2"})
	newerFailed := withPrebuildState(testBranchRun("base-new", sha2, t1, v1alpha1.RunPhaseFailed), v1alpha1.PrebuildPhaseFailed, map[string]string{"img": "hash-2"})
	sameCommit := withPrebuildState(testBranchRun("base-old-topup", sha1, t1, v1alpha1.RunPhaseRunning), v1alpha1.PrebuildPhasePending, map[string]string{"img": "hash-2"})
	replayNewer := *newerDifferentHash.DeepCopy()
	replayNewer.Annotations[discovery.AnnotationModelCacheMode] = "replay"

	activeComparison := []v1alpha1.Comparison{{Spec: v1alpha1.ComparisonSpec{Baseline: v1alpha1.ComparisonRunRef{Run: "base-old"}}, Status: v1alpha1.ComparisonStatus{Phase: v1alpha1.ComparisonPhaseRunning}}}
	completedComparison := []v1alpha1.Comparison{{Spec: v1alpha1.ComparisonSpec{Baseline: v1alpha1.ComparisonRunRef{Run: "base-old"}}, Status: v1alpha1.ComparisonStatus{Phase: v1alpha1.ComparisonPhaseCompleted}}}
	closedComparison := []v1alpha1.Comparison{{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{consumer.LabelPRState: consumer.StateClosed}}, Spec: v1alpha1.ComparisonSpec{Baseline: v1alpha1.ComparisonRunRef{Run: "base-old"}}, Status: v1alpha1.ComparisonStatus{Phase: v1alpha1.ComparisonPhaseRunning}}}
	mergedComparison := []v1alpha1.Comparison{{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{consumer.LabelPRState: consumer.StateMerged}}, Spec: v1alpha1.ComparisonSpec{Baseline: v1alpha1.ComparisonRunRef{Run: "base-old"}}, Status: v1alpha1.ComparisonStatus{Phase: v1alpha1.ComparisonPhaseRunning}}}

	tests := []struct {
		name        string
		run         v1alpha1.Run
		others      []v1alpha1.Run
		comparisons []v1alpha1.Comparison
		want        map[string]string
	}{
		{"running prebuild different hash cancels", oldRunning, []v1alpha1.Run{newerDifferentHash}, nil, map[string]string{"img": "base-new"}},
		{"pending prebuild different hash cancels", oldPending, []v1alpha1.Run{newerDifferentHash}, nil, map[string]string{"img": "base-new"}},
		{"cross-model different hash cancels", oldRunning, []v1alpha1.Run{newerDifferentHashOtherModel}, nil, map[string]string{"img": "base-new-other-model"}},
		{"same hash keeps running", oldRunning, []v1alpha1.Run{newerSameHash}, nil, nil},
		{"newest revert restoring hash keeps running", oldRunning, []v1alpha1.Run{newerDifferentHash, revertToOldHash}, nil, nil},
		{"no hash on old run keeps running", oldWithoutHash, []v1alpha1.Run{newerDifferentHash}, nil, nil},
		{"no hash on newer run keeps running", oldRunning, []v1alpha1.Run{newerWithoutHash}, nil, nil},
		{"newer discovering keeps running", oldRunning, []v1alpha1.Run{newerDiscovering}, nil, nil},
		{"newer failed keeps running", oldRunning, []v1alpha1.Run{newerFailed}, nil, nil},
		{"completed prebuild untouched", oldCompleted, []v1alpha1.Run{newerDifferentHash}, nil, nil},
		{"manual run excluded", manualOld, []v1alpha1.Run{newerDifferentHash}, nil, nil},
		{"PR run excluded", prOld, []v1alpha1.Run{newerDifferentHash}, nil, nil},
		{"replay newer run excluded", oldRunning, []v1alpha1.Run{replayNewer}, nil, nil},
		{"same commit excluded", oldRunning, []v1alpha1.Run{sameCommit}, nil, nil},
		{"Comparison owner protected", ownedOld, []v1alpha1.Run{newerDifferentHash}, nil, nil},
		{"active Comparison protected", oldRunning, []v1alpha1.Run{newerDifferentHash}, activeComparison, nil},
		{"completed Comparison not protected", oldRunning, []v1alpha1.Run{newerDifferentHash}, completedComparison, map[string]string{"img": "base-new"}},
		{"closed PR Comparison not protected", oldRunning, []v1alpha1.Run{newerDifferentHash}, closedComparison, map[string]string{"img": "base-new"}},
		{"merged PR Comparison not protected", oldRunning, []v1alpha1.Run{newerDifferentHash}, mergedComparison, map[string]string{"img": "base-new"}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			allRuns := append([]v1alpha1.Run{tc.run}, tc.others...)
			newer := matchingNewerBranchBaselineRuns(&tc.run, allRuns)
			got := selectSupersededPrebuilds(&tc.run, newer, tc.comparisons)
			if !maps.Equal(got, tc.want) {
				t.Fatalf("selectSupersededPrebuilds = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestApplyPrebuildStatusUpdates_Superseded(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, 12, 18, 10, 15, 0, 0, time.UTC))
	manifest := &v1alpha1.Manifest{
		Prebuilds: map[string]v1alpha1.ManifestPrebuild{"img": {Image: "builder:v1", Command: []string{"build"}}},
		Evals:     []v1alpha1.ManifestEval{{ID: "eval-dependent", Prebuild: "img"}, {ID: "eval-independent"}},
	}
	skipUpdate := map[string]prebuildUpdate{
		"img": {phase: v1alpha1.PrebuildPhaseSkipped, finishedAt: &now, setFinished: true, message: "skipped: superseded by base-new (prebuild input hash changed)"},
	}

	// Partial: independent pending eval remains -> only dependent eval is skipped, Run is not yet Superseded.
	partial := &v1alpha1.RunStatus{
		Phase:     v1alpha1.RunPhaseRunning,
		Prebuilds: []v1alpha1.PrebuildStatus{{Name: "img", Phase: v1alpha1.PrebuildPhaseRunning}},
		Evals:     []v1alpha1.EvalStatus{{ID: "eval-dependent", Phase: v1alpha1.EvalPhasePending}, {ID: "eval-independent", Phase: v1alpha1.EvalPhasePending}},
	}
	skipped := collectDependentEvalsForPrebuildPhase(partial.Evals, applyPrebuildUpdatesCopy(partial.Prebuilds, skipUpdate), manifest, v1alpha1.PrebuildPhaseSkipped, 512)
	applyPrebuildStatusUpdates(partial, 1, skipUpdate, nil, skipped, "base-new", now)
	if partial.Prebuilds[0].Phase != v1alpha1.PrebuildPhaseSkipped || partial.Evals[0].Phase != v1alpha1.EvalPhaseSkipped || partial.Evals[1].Phase != v1alpha1.EvalPhasePending {
		t.Fatalf("unexpected partial status: prebuilds=%+v evals=%+v", partial.Prebuilds, partial.Evals)
	}
	if meta.IsStatusConditionTrue(partial.Conditions, v1alpha1.ConditionTypeSuperseded) {
		t.Fatalf("expected Superseded condition to remain unset while independent eval is Pending")
	}

	// Complete: all remaining pending evals depended on the skipped prebuild -> Run marked Superseded.
	allDependent := &v1alpha1.RunStatus{
		Phase:     v1alpha1.RunPhaseRunning,
		Prebuilds: []v1alpha1.PrebuildStatus{{Name: "img", Phase: v1alpha1.PrebuildPhaseRunning}},
		Evals:     []v1alpha1.EvalStatus{{ID: "eval-dependent", Phase: v1alpha1.EvalPhasePending}},
	}
	skippedAll := collectDependentEvalsForPrebuildPhase(allDependent.Evals, applyPrebuildUpdatesCopy(allDependent.Prebuilds, skipUpdate), manifest, v1alpha1.PrebuildPhaseSkipped, 512)
	applyPrebuildStatusUpdates(allDependent, 2, skipUpdate, nil, skippedAll, "base-new", now)
	if !meta.IsStatusConditionTrue(allDependent.Conditions, v1alpha1.ConditionTypeSuperseded) {
		t.Fatalf("expected Superseded=True condition when no pending evals or active prebuilds remain")
	}
}

func TestCleanupPrebuildSandbox_Idempotent(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("add corev1 scheme: %v", err)
	}
	if err := sandboxv1beta1.AddToScheme(scheme); err != nil {
		t.Fatalf("add sandbox scheme: %v", err)
	}

	sandboxName := discovery.PrebuildSandboxNameForRun("base-old", "kind-images")
	secretName := discovery.PrebuildAuthSecretNameForRun("base-old", "kind-images")
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		&sandboxv1beta1.Sandbox{ObjectMeta: metav1.ObjectMeta{Name: sandboxName, Namespace: "eval-runner-sandbox"}},
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: secretName, Namespace: "eval-runner"}},
	).Build()

	reconciler := &RunReconciler{Client: kubeClient, SandboxNamespace: "eval-runner-sandbox"}
	target := prebuildCleanupTarget{prebuildName: "kind-images"}

	// Deleting with sandbox == nil resolves the deterministic name and removes both sandbox and auth secret.
	reconciler.cleanupPrebuildSandbox(t.Context(), "eval-runner", "base-old", target)
	if err := kubeClient.Get(t.Context(), types.NamespacedName{Namespace: "eval-runner-sandbox", Name: sandboxName}, &sandboxv1beta1.Sandbox{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected prebuild sandbox deleted, got err=%v", err)
	}
	if err := kubeClient.Get(t.Context(), types.NamespacedName{Namespace: "eval-runner", Name: secretName}, &corev1.Secret{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected prebuild auth secret deleted, got err=%v", err)
	}

	// Retrying cleanup after resources are already gone succeeds cleanly.
	reconciler.cleanupPrebuildSandbox(t.Context(), "eval-runner", "base-old", target)
}

func testPRRun(name, repoLabel, pullRequestNumber, commit, role string, owned bool) v1alpha1.Run {
	labels := map[string]string{consumer.LabelTargetRepo: repoLabel, consumer.LabelRepo: repoLabel, consumer.LabelPR: pullRequestNumber, consumer.LabelHeadSHA: commit, LabelRole: role}
	var owners []metav1.OwnerReference
	if owned {
		owners = []metav1.OwnerReference{{Kind: "Comparison", Name: "pr-" + pullRequestNumber}}
	}
	return v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "eval-runner", Labels: labels, OwnerReferences: owners},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/org/repo.git", Commit: commit}, Model: "google/gemini-2.5-pro"},
		Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}
}

func testPRComparison(name, repo string, pullRequestNumber int, headSHA, candidateRun, pullRequestState string) v1alpha1.Comparison {
	labels := map[string]string{consumer.LabelRepo: consumer.SanitizeLabelValue(repo), consumer.LabelPR: strconv.Itoa(pullRequestNumber), consumer.LabelHeadSHA: headSHA, consumer.LabelPRState: pullRequestState}
	return v1alpha1.Comparison{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "eval-runner", Labels: labels},
		Spec:       v1alpha1.ComparisonSpec{Candidate: v1alpha1.ComparisonRunRef{Run: candidateRun}, PullRequest: &v1alpha1.PullRequestSpec{Repository: repo, Number: pullRequestNumber, HeadSHA: headSHA}},
		Status:     v1alpha1.ComparisonStatus{Phase: v1alpha1.ComparisonPhaseRunning},
	}
}

func TestSelectPRSupersedeDecision(t *testing.T) {
	oldSHA, newSHA := "1111111111111111111111111111111111111111", "2222222222222222222222222222222222222222"
	seedOld := testPRRun("pr-42-1111111", "org_repo", "42", oldSHA, "", false)
	batchOld := testPRRun("pr-42-b2-cand", "org_repo", "42", oldSHA, RoleCandidate, true)
	backfillOld := testPRRun("pr-42-bf-1111111-1", "org_repo", "42", oldSHA, RoleCandidateBackfill, true)
	seedNoCommit := testPRRun("pr-42-old", "org_repo", "42", "", "", false)
	forkOld := testPRRun("pr-42-fork", "org_repo", "42", oldSHA, "", false)
	forkOld.Labels[consumer.LabelRepo], forkOld.Spec.Repo.URL = "contributor_repo", "https://github.com/contributor/repo.git"
	githubPrefixRun := testPRRun("pr-42-gh-prefix", "github.com_org_repo", "42", oldSHA, "", false)
	selfHostedRun := testPRRun("pr-42-self-hosted", "", "42", oldSHA, "", false)
	selfHostedRun.Spec.Repo.URL = "https://git.internal.example/my-repo.git"
	baselineRoleRun := testPRRun("pr-42-b2-base", "org_repo", "42", oldSHA, RoleBaseline, true)
	branchWithPRLabel := testBranchRun("base-main", oldSHA, time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC), v1alpha1.RunPhaseRunning)
	branchWithPRLabel.Labels[consumer.LabelPR] = "42"

	openOld := testPRComparison("pr-42", "org/repo", 42, oldSHA, "pr-42-1111111", consumer.StateOpen)
	openNoStateLabel := testPRComparison("pr-42", "org/repo", 42, oldSHA, "pr-42-1111111", "")
	completedOpenOld := *openOld.DeepCopy()
	completedOpenOld.Status.Phase = v1alpha1.ComparisonPhaseCompleted
	openNewHead := testPRComparison("pr-42", "org/repo", 42, newSHA, "pr-42-2222222", consumer.StateOpen)
	closedComparison := testPRComparison("pr-42", "org/repo", 42, oldSHA, "pr-42-1111111", consumer.StateClosed)
	mergedComparison := testPRComparison("pr-42", "org/repo", 42, oldSHA, "pr-42-1111111", consumer.StateMerged)
	selfHostedClosed := testPRComparison("pr-self-42", "git.internal.example/my-repo", 42, oldSHA, "pr-42-self-hosted", consumer.StateClosed)
	otherRepoClosed := testPRComparison("pr-other-42", "org/other-repo", 42, newSHA, "pr-other-42-2222222", consumer.StateClosed)
	baselineRefComparison := *openNewHead.DeepCopy()
	baselineRefComparison.Spec.Baseline.Run = seedOld.Name
	fallbackBaselineComparison := *openNewHead.DeepCopy()
	fallbackBaselineComparison.Status.FallbackBaseline = &v1alpha1.ComparisonFallbackBaselineStatus{Run: seedOld.Name}
	closedFallbackComparison := *closedComparison.DeepCopy()
	closedFallbackComparison.Status.FallbackBaseline = &v1alpha1.ComparisonFallbackBaselineStatus{Run: seedOld.Name}

	tests := []struct {
		name, wantReason, wantMessageSubstring string
		run                                    v1alpha1.Run
		comparisons                            []v1alpha1.Comparison
		wantState                              supersedeState
	}{
		{"stale PR head drains seed run", v1alpha1.ConditionReasonSupersededByNewerCommit, "PR #42 head 2222222", seedOld, []v1alpha1.Comparison{openNewHead}, supersedeDrain},
		{"stale PR head drains candidate batch run", v1alpha1.ConditionReasonSupersededByNewerCommit, "PR #42 head 2222222", batchOld, []v1alpha1.Comparison{openNewHead}, supersedeDrain},
		{"stale PR head drains candidate backfill run", v1alpha1.ConditionReasonSupersededByNewerCommit, "PR #42 head 2222222", backfillOld, []v1alpha1.Comparison{openNewHead}, supersedeDrain},
		{"moved candidate run drains seed without commit", v1alpha1.ConditionReasonSupersededByNewerCommit, "PR #42", seedNoCommit, []v1alpha1.Comparison{openNewHead}, supersedeDrain},
		{"fork PR matches target repo", v1alpha1.ConditionReasonSupersededByNewerCommit, "PR #42 head 2222222", forkOld, []v1alpha1.Comparison{openNewHead}, supersedeDrain},
		{"github.com label prefix matches owner/repo", v1alpha1.ConditionReasonSupersededByNewerCommit, "PR #42 head 2222222", githubPrefixRun, []v1alpha1.Comparison{openNewHead}, supersedeDrain},
		{"single-segment self-hosted URL matches comparison", v1alpha1.ConditionReasonPullRequestClosed, "PR #42 is closed", selfHostedRun, []v1alpha1.Comparison{selfHostedClosed}, supersedeDrain},
		{"closed PR drains candidate batch run", v1alpha1.ConditionReasonPullRequestClosed, "PR #42 is closed", batchOld, []v1alpha1.Comparison{closedComparison}, supersedeDrain},
		{"merged PR drains candidate backfill run", v1alpha1.ConditionReasonPullRequestClosed, "PR #42 is merged", backfillOld, []v1alpha1.Comparison{mergedComparison}, supersedeDrain},
		{"open PR with matching head preserves seed run", "", "", seedOld, []v1alpha1.Comparison{openOld}, supersedeNone},
		{"comparison without pr-state preserves matching head", "", "", seedOld, []v1alpha1.Comparison{openNoStateLabel}, supersedeNone},
		{"open completed comparison preserves matching backfill", "", "", backfillOld, []v1alpha1.Comparison{completedOpenOld}, supersedeNone},
		{"missing comparison preserves PR run", "", "", seedOld, nil, supersedeNone},
		{"baseline role run is never drained", "", "", baselineRoleRun, []v1alpha1.Comparison{closedComparison}, supersedeNone},
		{"tracked-branch baseline run is never drained", "", "", branchWithPRLabel, []v1alpha1.Comparison{closedComparison}, supersedeNone},
		{"active comparison baseline ref is protected", "", "", seedOld, []v1alpha1.Comparison{baselineRefComparison}, supersedeNone},
		{"active comparison fallback baseline is protected", "", "", seedOld, []v1alpha1.Comparison{fallbackBaselineComparison}, supersedeNone},
		{"closed comparison fallback baseline does not protect", v1alpha1.ConditionReasonPullRequestClosed, "PR #42 is closed", seedOld, []v1alpha1.Comparison{closedFallbackComparison}, supersedeDrain},
		{"same PR number in another repo never cross-drains", "", "", seedOld, []v1alpha1.Comparison{otherRepoClosed}, supersedeNone},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			got := selectPRSupersedeDecision(&testCase.run, testCase.comparisons)
			if got.state != testCase.wantState || (testCase.wantReason != "" && got.reason != testCase.wantReason) {
				t.Fatalf("decision = %+v, want state=%v reason=%q", got, testCase.wantState, testCase.wantReason)
			}
			if testCase.wantMessageSubstring != "" && (!strings.Contains(got.runMessage, testCase.wantMessageSubstring) ||
				strings.Contains(got.runMessage, "newer branch baseline run") || strings.Contains(got.evalMessage, "newer branch baseline run")) {
				t.Fatalf("unexpected PR messages: run=%q eval=%q (want %q)", got.runMessage, got.evalMessage, testCase.wantMessageSubstring)
			}
		})
	}

	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme: %v", err)
	}
	otherRepoRun := testPRRun("pr-42-other", "org_other", "42", oldSHA, "", false)
	reconciler := &RunReconciler{Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(&seedOld, &otherRepoRun, &openNewHead).Build()}
	if decision, err := reconciler.evaluateRunSupersession(t.Context(), &seedOld); err != nil || decision.state != supersedeDrain {
		t.Fatalf("evaluateRunSupersession(seedOld) = (%+v, %v), want supersedeDrain", decision, err)
	}
	if decision, err := reconciler.evaluateRunSupersession(t.Context(), &otherRepoRun); err != nil || decision.state != supersedeNone {
		t.Fatalf("evaluateRunSupersession(otherRepoRun) = (%+v, %v), want supersedeNone", decision, err)
	}
}

func testUnbranchedPRBaselineRun(name, commit string, createdAt time.Time) v1alpha1.Run {
	run := v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: "eval-runner",
			Labels: map[string]string{
				consumer.LabelRepo:       "org_repo",
				consumer.LabelTargetRepo: "org_repo",
				consumer.LabelHeadSHA:    commit,
			},
		},
		Spec:   v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/org/repo.git", Commit: commit}, Model: "google/gemini-2.5-pro"},
		Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}
	if !createdAt.IsZero() {
		run.CreationTimestamp = metav1.NewTime(createdAt)
	}
	return run
}

func TestSelectOrphanedPRBaselineDecision(t *testing.T) {
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	baseSHA, headSHA := "1111111111111111111111111111111111111111", "2222222222222222222222222222222222222222"

	agedBaseline := testUnbranchedPRBaselineRun("base-1111111", baseSHA, now.Add(-orphanedPRBaselineGracePeriod-time.Second))
	freshBaseline := testUnbranchedPRBaselineRun("base-1111111", baseSHA, now.Add(-30*time.Second))
	zeroTimestampBaseline := testUnbranchedPRBaselineRun("base-1111111", baseSHA, time.Time{})
	manualNoTargetRepo := *agedBaseline.DeepCopy()
	manualNoTargetRepo.Name = "manual-run"
	delete(manualNoTargetRepo.Labels, consumer.LabelTargetRepo)
	manualNoHeadSHA := *agedBaseline.DeepCopy()
	delete(manualNoHeadSHA.Labels, consumer.LabelHeadSHA)
	discoveryOnly := *agedBaseline.DeepCopy()
	discoveryOnly.Spec.Model = ""
	replayBaseline := *agedBaseline.DeepCopy()
	replayBaseline.Annotations = map[string]string{discovery.AnnotationModelCacheMode: "replay"}
	ownedBaseline := *agedBaseline.DeepCopy()
	ownedBaseline.OwnerReferences = []metav1.OwnerReference{{Kind: "Comparison", Name: "pr-42"}}
	branchBaseline := *agedBaseline.DeepCopy()
	branchBaseline.Labels[consumer.LabelBranch] = "main"

	openComparison := testPRComparison("pr-42", "org/repo", 42, headSHA, "pr-42-2222222", consumer.StateOpen)
	openComparison.Spec.Baseline.Run = agedBaseline.Name
	closedComparison := testPRComparison("pr-41", "org/repo", 41, headSHA, "pr-41-2222222", consumer.StateClosed)
	closedComparison.Spec.Baseline.Run = agedBaseline.Name
	mergedComparison := testPRComparison("pr-43", "org/repo", 43, headSHA, "pr-43-2222222", consumer.StateMerged)
	mergedComparison.Spec.Baseline.Run = agedBaseline.Name
	completedComparison := *openComparison.DeepCopy()
	completedComparison.Status.Phase = v1alpha1.ComparisonPhaseCompleted
	rebasedCompletedComparison := *completedComparison.DeepCopy()
	rebasedCompletedComparison.Status.ObservedBaselineRun = "base-0000000"
	reopenedCompletedComparison := *completedComparison.DeepCopy()
	reopenedCompletedComparison.Status.Conditions = []metav1.Condition{{
		Type:   v1alpha1.ConditionTypeSamplingStopped,
		Status: metav1.ConditionTrue,
		Reason: v1alpha1.ConditionReasonPullRequestClosed,
	}}
	stillClosedCompletedComparison := *reopenedCompletedComparison.DeepCopy()
	stillClosedCompletedComparison.Name = "pr-44"
	stillClosedCompletedComparison.Labels[consumer.LabelPRState] = consumer.StateClosed
	extraSamplesCompletedComparison := *completedComparison.DeepCopy()
	extraSamplesCompletedComparison.Spec.ExtraSamples = 8
	unrelatedClosedComparison := testPRComparison("pr-40", "org/repo", 40, headSHA, "pr-40-2222222", consumer.StateClosed)
	unrelatedClosedComparison.Spec.Baseline.Run = "base-other"

	tests := []struct {
		name                 string
		run                  v1alpha1.Run
		comparisons          []v1alpha1.Comparison
		wantState            supersedeState
		wantMessageSubstring string
	}{
		{"unreferenced past grace period drains", agedBaseline, nil, supersedeDrain, "no active open Comparison"},
		{"closed PR comparison drains even within grace period", freshBaseline, []v1alpha1.Comparison{closedComparison}, supersedeDrain, "comparison pr-41 is closed"},
		{"merged PR comparison drains even within grace period", freshBaseline, []v1alpha1.Comparison{mergedComparison}, supersedeDrain, "comparison pr-43 is merged"},
		{"completed comparison drains even within grace period", freshBaseline, []v1alpha1.Comparison{completedComparison}, supersedeDrain, "comparison pr-42 is completed"},
		{"still-closed completed comparison with SamplingStopped drains", freshBaseline, []v1alpha1.Comparison{stillClosedCompletedComparison}, supersedeDrain, "comparison pr-44 is closed"},
		{"fresh baseline protected during completed comparison rebase race", freshBaseline, []v1alpha1.Comparison{rebasedCompletedComparison}, supersedeNone, ""},
		{"baseline protected when completed closed comparison reopens", agedBaseline, []v1alpha1.Comparison{reopenedCompletedComparison}, supersedeNone, ""},
		{"baseline protected when completed comparison has pending extraSamples", agedBaseline, []v1alpha1.Comparison{extraSamplesCompletedComparison}, supersedeNone, ""},
		{"fresh baseline within grace period waits despite unrelated closed PR", freshBaseline, []v1alpha1.Comparison{unrelatedClosedComparison}, supersedeNone, ""},
		{"zero creation timestamp waits when unreferenced", zeroTimestampBaseline, nil, supersedeNone, ""},
		{"active open comparison protects baseline", agedBaseline, []v1alpha1.Comparison{openComparison}, supersedeNone, ""},
		{"shared baseline protected when one PR merged and one open", agedBaseline, []v1alpha1.Comparison{mergedComparison, openComparison}, supersedeNone, ""},
		{"manual run without target-repo untouched", manualNoTargetRepo, nil, supersedeNone, ""},
		{"manual run without head-sha untouched", manualNoHeadSHA, nil, supersedeNone, ""},
		{"discovery-only run untouched", discoveryOnly, nil, supersedeNone, ""},
		{"replay run untouched", replayBaseline, nil, supersedeNone, ""},
		{"comparison-owned run untouched", ownedBaseline, nil, supersedeNone, ""},
		{"tracked-branch baseline excluded from orphan path", branchBaseline, nil, supersedeNone, ""},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			got := selectOrphanedPRBaselineDecision(&testCase.run, testCase.comparisons, now)
			if got.state != testCase.wantState {
				t.Fatalf("decision = %+v, want state=%v", got, testCase.wantState)
			}
			if testCase.wantState == supersedeDrain {
				if got.reason != v1alpha1.ConditionReasonOrphanedBaseline || !strings.Contains(got.runMessage, testCase.wantMessageSubstring) ||
					strings.Contains(got.runMessage, "newer branch baseline run") || strings.Contains(got.evalMessage, "newer branch baseline run") {
					t.Fatalf("unexpected orphaned baseline decision: %+v (want %q)", got, testCase.wantMessageSubstring)
				}
			}
		})
	}

	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme: %v", err)
	}
	reconciler := &RunReconciler{
		Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(&agedBaseline, &manualNoTargetRepo, &mergedComparison).Build(),
		Now:    func() time.Time { return now },
	}
	if decision, err := reconciler.evaluateRunSupersession(t.Context(), &agedBaseline); err != nil || decision.state != supersedeDrain || decision.reason != v1alpha1.ConditionReasonOrphanedBaseline {
		t.Fatalf("evaluateRunSupersession(agedBaseline) = (%+v, %v), want supersedeDrain/OrphanedBaseline", decision, err)
	}
	if decision, err := reconciler.evaluateRunSupersession(t.Context(), &manualNoTargetRepo); err != nil || decision.state != supersedeNone {
		t.Fatalf("evaluateRunSupersession(manualNoTargetRepo) = (%+v, %v), want supersedeNone", decision, err)
	}
}

func TestRegressionConfirmationSupersession(t *testing.T) {
	t0 := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	tMid, t1, t2 := t0.Add(2*time.Minute), t0.Add(5*time.Minute), t0.Add(10*time.Minute)
	oldSHA := "1111111111111111111111111111111111111111"
	midSHA := "1515151515151515151515151515151515151515"
	newSHA := "2222222222222222222222222222222222222222"
	newerSHA := "3333333333333333333333333333333333333333"
	emptyManifest := &v1alpha1.Manifest{}

	confirmOld := withPrebuildState(testBranchRun("base-old-2", oldSHA, t0, v1alpha1.RunPhaseRunning), v1alpha1.PrebuildPhaseRunning, map[string]string{"img": "hash-1"})
	confirmOld.Labels[consumer.LabelTopUp] = "2"
	confirmOld.Annotations[AnnotationRegressionConfirmHead] = newSHA

	baseMid := testBranchRun("base-mid", midSHA, tMid, v1alpha1.RunPhaseCompleted)
	baseNew := withPrebuildState(testBranchRun("base-new", newSHA, t1, v1alpha1.RunPhaseRunning, v1alpha1.EvalStatus{ID: "e1", Phase: v1alpha1.EvalPhaseRunning}), v1alpha1.PrebuildPhasePending, map[string]string{"img": "hash-2"})
	confirmNew := testBranchRun("base-new-2", newSHA, t1, v1alpha1.RunPhaseRunning)
	confirmNew.Labels[consumer.LabelTopUp] = "2"
	baseNewer := withPrebuildState(testBranchRun("base-newer", newerSHA, t2, v1alpha1.RunPhaseRunning, v1alpha1.EvalStatus{ID: "e1", Phase: v1alpha1.EvalPhaseRunning}), v1alpha1.PrebuildPhasePending, map[string]string{"img": "hash-3"})

	// C_new (and intermediate C_mid) must not drain C_old's confirmation Run or cancel its prebuilds.
	newer := matchingNewerBranchBaselineRuns(&confirmOld, []v1alpha1.Run{confirmOld, baseMid, baseNew})
	if got := selectSupersedeDecision(&confirmOld, filterRunsByModel(newer, confirmOld.Spec.Model), nil, func(*v1alpha1.Run) *v1alpha1.Manifest { return emptyManifest }); got.state != supersedeNone {
		t.Fatalf("confirmOld vs C_new/C_mid state = %v, want supersedeNone", got.state)
	}
	if prebuilds := selectSupersededPrebuilds(&confirmOld, newer, nil); len(prebuilds) != 0 {
		t.Fatalf("confirmOld prebuilds vs C_new = %v, want empty", prebuilds)
	}

	// Strictly newer C_newer drains both C_old's stale confirmation Run (and cancels its prebuilds) and C_new's confirmation Run.
	newer = matchingNewerBranchBaselineRuns(&confirmOld, []v1alpha1.Run{confirmOld, baseNew, baseNewer})
	if got := selectSupersedeDecision(&confirmOld, filterRunsByModel(newer, confirmOld.Spec.Model), nil, func(*v1alpha1.Run) *v1alpha1.Manifest { return emptyManifest }); got.state != supersedeDrain || got.supersedingRun != "base-newer" {
		t.Fatalf("confirmOld vs C_newer = %+v, want supersedeDrain by base-newer", got)
	}
	if prebuilds := selectSupersededPrebuilds(&confirmOld, newer, nil); !maps.Equal(prebuilds, map[string]string{"img": "base-newer"}) {
		t.Fatalf("confirmOld prebuilds vs C_newer = %v, want {img: base-newer}", prebuilds)
	}
	newerForHead := matchingNewerBranchBaselineRuns(&confirmNew, []v1alpha1.Run{confirmNew, baseNewer})
	if got := selectSupersedeDecision(&confirmNew, filterRunsByModel(newerForHead, confirmNew.Spec.Model), nil, func(*v1alpha1.Run) *v1alpha1.Manifest { return emptyManifest }); got.state != supersedeDrain || got.supersedingRun != "base-newer" {
		t.Fatalf("confirmNew vs C_newer = %+v, want supersedeDrain by base-newer", got)
	}

	// Equal-second commit timestamp tie: newer C_old confirmation Run must never supersede C_new.
	tieNew := testBranchRun("base-new-tie", newSHA, t1, v1alpha1.RunPhaseRunning)
	tieNew.CreationTimestamp = metav1.NewTime(t1.Add(time.Second))
	tieConfirmOld := testBranchRun("base-old-tie-2", oldSHA, t1, v1alpha1.RunPhaseRunning, v1alpha1.EvalStatus{ID: "e1", Phase: v1alpha1.EvalPhaseRunning})
	tieConfirmOld.CreationTimestamp = metav1.NewTime(t1.Add(5 * time.Minute))
	tieConfirmOld.Annotations[AnnotationRegressionConfirmHead] = newSHA
	if got := matchingNewerBranchBaselineRuns(&tieNew, []v1alpha1.Run{tieNew, tieConfirmOld}); len(got) != 0 {
		t.Fatalf("expected C_old confirmation run not to supersede C_new on equal commit timestamp, got %+v", got)
	}
}
