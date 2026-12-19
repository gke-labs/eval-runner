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
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
	"github.com/gke-labs/eval-runner/pkg/scheduler"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestKindSlotRanking_Pure(t *testing.T) {
	reconciler := &RunReconciler{Config: ClusterConfig{MaxParallelEvals: 4}}
	kindResources := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}, {Type: v1alpha1.ResourceTypeKindCluster}}
	manifestEval := v1alpha1.ManifestEval{ID: "k1", Resources: kindResources}

	// ExecutionCost scales with AdditionalSamples so 1-sample PR beats 5-sample baseline;
	// LabelTopUp sets origin without inflating ExistingSamples.
	prRun := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "pr-1", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelPR: "1"}}, Spec: v1alpha1.RunSpec{SampleRange: &v1alpha1.SampleRange{Start: 1, End: 1}}}
	baseRun := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "base-5", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelBranch: "main"}}, Spec: v1alpha1.RunSpec{SampleRange: &v1alpha1.SampleRange{Start: 1, End: 5}}}
	topUpRun := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "topup-3", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelBranch: "main", consumer.LabelTopUp: "3"}}}
	prAction := reconciler.buildEvalKindAction(prRun, v1alpha1.EvalStatus{ID: "k1"}, manifestEval, 0)
	baseAction := reconciler.buildEvalKindAction(baseRun, v1alpha1.EvalStatus{ID: "k1"}, manifestEval, 0)
	topUpAction := reconciler.buildEvalKindAction(topUpRun, v1alpha1.EvalStatus{ID: "k1"}, manifestEval, 0)
	if baseAction.ExecutionCost != 5*prAction.ExecutionCost || scheduler.Score(prAction).ROI <= scheduler.Score(baseAction).ROI {
		t.Fatalf("unexpected sample-cost scaling: pr=(cost=%.1f roi=%.6f) base=(cost=%.1f roi=%.6f)", prAction.ExecutionCost, scheduler.Score(prAction).ROI, baseAction.ExecutionCost, scheduler.Score(baseAction).ROI)
	}
	if topUpAction.Origin != scheduler.OriginBranchTopUp || topUpAction.ExistingSamples != 0 {
		t.Fatalf("top-up action = (origin=%s existing=%d), want (branch-topup 0)", topUpAction.Origin, topUpAction.ExistingSamples)
	}

	// allowedKindSlots reserves free capacity for strictly higher-ROI competitors and grants leftovers.
	competing := scheduler.Rank([]scheduler.Action{prAction}).Ranked
	if allowed, reason := allowedKindSlots([]scheduler.Action{baseAction, baseAction, baseAction}, competing, 3); allowed != 2 || reason == "" {
		t.Fatalf("allowedKindSlots(free=3, 1 higher) = (%d, %q), want (2, non-empty reason)", allowed, reason)
	}
	if allowed, _ := allowedKindSlots([]scheduler.Action{prAction}, competing, 1); allowed != 1 {
		t.Fatalf("allowedKindSlots(equal ROI, free=1) = %d, want 1", allowed)
	}
}

func TestKindSlotRanking_Reconcile(t *testing.T) {
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	kindResources := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}, {Type: v1alpha1.ResourceTypeKindCluster}}
	makeManifest := func(evalCount int) *v1alpha1.Manifest {
		evals := make([]v1alpha1.ManifestEval, 0, evalCount)
		for index := 1; index <= evalCount; index++ {
			id := "k" + string(rune('0'+index))
			evals = append(evals, v1alpha1.ManifestEval{ID: id, Spec: "e@" + id, Image: "app:v1", Command: []string{"./run"}, EvalSet: "kind-set", Resources: kindResources})
		}
		return &v1alpha1.Manifest{
			EvalSets: []v1alpha1.ManifestEvalSet{{Name: "kind-set", Image: "app:v1", Resources: kindResources}},
			Evals:    evals,
		}
	}
	makeRun := func(name string, labels map[string]string, manifest *v1alpha1.Manifest) *v1alpha1.Run {
		evals := make([]v1alpha1.EvalStatus, 0, len(manifest.Evals))
		for _, manifestEval := range manifest.Evals {
			evals = append(evals, v1alpha1.EvalStatus{ID: manifestEval.ID, Phase: v1alpha1.EvalPhasePending, EvalSet: manifestEval.EvalSet})
		}
		return &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "eval-runner", UID: types.UID("uid-" + name), Labels: labels, Finalizers: []string{v1alpha1.FinalizerDiscoverySandbox}},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit-" + name}, Model: "mockllm/model"},
			Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning, Evals: evals},
		}
	}

	for _, testCase := range []struct {
		name         string
		maxKind      int
		prSuperseded bool
		wantBaseline int
	}{
		{name: "baseline leaves slot for PR and uses leftover capacity", maxKind: 3, wantBaseline: 2},
		{name: "superseded competing PR is ignored", maxKind: 3, prSuperseded: true, wantBaseline: 3},
		{name: "disabled cap leaves behavior unchanged", maxKind: 0, wantBaseline: 4},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			scheme := setupScheme(t)
			baseManifest, prManifest := makeManifest(4), makeManifest(1)
			baseline := makeRun("baseline", map[string]string{consumer.LabelBranch: "main"}, baseManifest)
			prRun := makeRun("pr-42", map[string]string{consumer.LabelPR: "42"}, prManifest)
			if testCase.prSuperseded {
				prRun.Status.Conditions = []metav1.Condition{{Type: v1alpha1.ConditionTypeSuperseded, Status: metav1.ConditionTrue, Reason: "Superseded"}}
			}
			kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(baseline, prRun).WithStatusSubresource(baseline, prRun).Build()
			reconciler := &RunReconciler{
				Client: kubeClient, Scheme: scheme, InstanceID: "controller-1", SandboxNamespace: "eval-runner-sandbox",
				SandboxClient: &sandboxclient.FakeClient{}, ArtifactSink: &artifacts.LocalDirStore{BaseDir: t.TempDir()},
				Now: func() time.Time { return now }, Config: ClusterConfig{MaxParallelEvals: 4, MaxParallelKindSandboxes: testCase.maxKind},
			}
			reconciler.SetCachedManifest(baseline.Namespace, baseline.Name, baseManifest)
			reconciler.SetCachedManifest(prRun.Namespace, prRun.Name, prManifest)

			if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: baseline.Namespace, Name: baseline.Name}}); err != nil {
				t.Fatalf("reconcile baseline: %v", err)
			}
			var sandboxes sandboxv1beta1.SandboxList
			if err := kubeClient.List(t.Context(), &sandboxes, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{discovery.LabelRunName: baseline.Name}); err != nil {
				t.Fatalf("list sandboxes: %v", err)
			}
			if len(sandboxes.Items) != testCase.wantBaseline {
				t.Fatalf("baseline kind sandboxes = %d, want %d", len(sandboxes.Items), testCase.wantBaseline)
			}
		})
	}
}
