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
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/buildkitcache"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/gke-labs/eval-runner/pkg/kindbootstrap"
	"github.com/gke-labs/eval-runner/pkg/registryportal"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
	portalsv1 "github.com/gke-labs/service-portals/pkg/portals/v1"
)

func createReadySandboxPodWithNode(t *testing.T, kubeClient client.Client, sandboxName, podUID, nodeName, podIP string) {
	t.Helper()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      sandboxName,
			Namespace: "eval-runner-sandbox",
			UID:       types.UID(podUID),
		},
		Spec: corev1.PodSpec{
			NodeName: nodeName,
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			PodIP: podIP,
			Conditions: []corev1.PodCondition{
				{Type: corev1.PodReady, Status: corev1.ConditionTrue},
			},
		},
	}
	if err := kubeClient.Create(t.Context(), pod); err != nil {
		t.Fatalf("create ready sandbox pod %s: %v", sandboxName, err)
	}
}

func TestInitializePrebuilds_DeduplicatesAndRespectsTaskFilter(t *testing.T) {
	manifest := &v1alpha1.Manifest{
		Prebuilds: map[string]v1alpha1.ManifestPrebuild{
			"images-a": {
				Image:   "builder:v1",
				Command: []string{"./build-a.sh"},
			},
			"images-b": {
				Image:   "builder:v1",
				Command: []string{"./build-b.sh"},
			},
		},
		Evals: []v1alpha1.ManifestEval{
			{ID: "task-1", Spec: "eval.py@t1", Prebuild: "images-a"},
			{ID: "task-2", Spec: "eval.py@t2", Prebuild: "images-a"},
			{ID: "task-3", Spec: "eval.py@t3", Prebuild: "images-b"},
			{ID: "task-4", Spec: "eval.py@t4"},
		},
	}

	reconciler := &RunReconciler{}
	filteredTasks := reconciler.initializeTasks(t.Context(), v1alpha1.RunSpec{
		Model: "mockllm/model",
		Evals: []string{"task-1", "task-2", "task-4"},
	}, manifest)

	prebuilds := initializePrebuilds(filteredTasks, manifest)
	if len(prebuilds) != 1 {
		t.Fatalf("len(prebuilds) = %d, want 1 (%+v)", len(prebuilds), prebuilds)
	}
	if prebuilds[0].Name != "images-a" || prebuilds[0].Phase != v1alpha1.PrebuildPhasePending {
		t.Errorf("prebuilds[0] = %+v, want Name=images-a Phase=Pending", prebuilds[0])
	}
}

func TestPrebuild_RunsOnceForMultipleDependentTasksAndGatesUntilComplete(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)

	manifest := &v1alpha1.Manifest{
		Prebuilds: map[string]v1alpha1.ManifestPrebuild{
			"kind-images": {
				Image:          "builder:v1",
				Command:        []string{"./scripts/build-images.sh"},
				TimeoutSeconds: 600,
				Resources: []v1alpha1.ManifestResource{
					{
						Type: v1alpha1.ResourceTypeSandbox,
						Limits: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("2"),
							corev1.ResourceMemory: resource.MustParse("4Gi"),
						},
					},
					{
						Type: v1alpha1.ResourceTypeKindCluster,
						Limits: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("4"),
							corev1.ResourceMemory: resource.MustParse("8Gi"),
						},
					},
				},
			},
		},
		Evals: []v1alpha1.ManifestEval{
			{
				ID:        "task-a",
				Spec:      "eval.py@a",
				Image:     "task-image:v1",
				Command:   []string{"run-task", "a"},
				Prebuild:  "kind-images",
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
			{
				ID:        "task-b",
				Spec:      "eval.py@b",
				Image:     "task-image:v1",
				Command:   []string{"run-task", "b"},
				Prebuild:  "kind-images",
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
		},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-prebuild-gate", Namespace: "eval-runner"},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "commit-abc123"},
			Model: "mockllm/model",
		},
		Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	prebuildPollState := sandboxclient.AsyncTaskRunning
	prebuildExitCode := 0
	fakeSandboxClient := &sandboxclient.FakeClient{
		PollAsyncFn: func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error) {
			return &sandboxclient.AsyncTaskStatus{
				State:    prebuildPollState,
				ExitCode: prebuildExitCode,
			}, nil
		},
	}

	servicePortalClient := &fakeServicePortalClient{}
	sink := artifacts.NewInMemorySink()
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()

	reconciler := &RunReconciler{
		Client:              kubeClient,
		Scheme:              scheme,
		InstanceID:          "controller-1",
		SandboxNamespace:    "eval-runner-sandbox",
		SandboxClient:       fakeSandboxClient,
		ServicePortalClient: servicePortalClient,
		ArtifactSink:        sink,
		Now:                 func() time.Time { return now },
		Config:              ClusterConfig{PollProgressInterval: 5 * time.Second},
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	// Turn 1: initialize prebuilds & tasks, create exactly one prebuild sandbox, and gate dependent tasks.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 1 reconcile error: %v", err)
	}

	var prebuildSandboxes sandboxv1beta1.SandboxList
	if err := kubeClient.List(t.Context(), &prebuildSandboxes, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
		discovery.LabelRole: discovery.RolePrebuild,
	}); err != nil {
		t.Fatalf("list prebuild sandboxes: %v", err)
	}
	if len(prebuildSandboxes.Items) != 1 {
		t.Fatalf("expected 1 prebuild sandbox, got %d", len(prebuildSandboxes.Items))
	}
	prebuildSandbox := prebuildSandboxes.Items[0]
	if prebuildSandbox.Annotations[discovery.AnnotationPrebuildName] != "kind-images" {
		t.Errorf("AnnotationPrebuildName = %q, want kind-images", prebuildSandbox.Annotations[discovery.AnnotationPrebuildName])
	}
	if prebuildSandbox.Labels[discovery.LabelServicePortalIntercept] != "true" {
		t.Errorf("expected service portal intercept label on prebuild sandbox")
	}
	if len(prebuildSandbox.Spec.PodTemplate.Spec.Containers) != 2 || prebuildSandbox.Spec.PodTemplate.Spec.Containers[1].Name != discovery.DockerInDockerContainerName {
		t.Errorf("expected kind-cluster DinD sidecar on prebuild sandbox, got %d containers", len(prebuildSandbox.Spec.PodTemplate.Spec.Containers))
	}
	if len(prebuildSandbox.Spec.PodTemplate.Spec.InitContainers) != 2 || prebuildSandbox.Spec.PodTemplate.Spec.InitContainers[1].Name != discovery.RepoCheckoutInitContainerName {
		t.Errorf("expected repo checkout init container on prebuild sandbox")
	}

	var taskSandboxes sandboxv1beta1.SandboxList
	if err := kubeClient.List(t.Context(), &taskSandboxes, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
		discovery.LabelRole: discovery.RoleSample,
	}); err != nil {
		t.Fatalf("list task sandboxes: %v", err)
	}
	if len(taskSandboxes.Items) != 0 {
		t.Fatalf("expected 0 task sandboxes while prebuild is running, got %d", len(taskSandboxes.Items))
	}

	var updatedRun v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun); err != nil {
		t.Fatalf("get run after turn 1: %v", err)
	}
	if len(updatedRun.Status.Prebuilds) != 1 || updatedRun.Status.Prebuilds[0].Phase != v1alpha1.PrebuildPhaseRunning {
		t.Fatalf("expected prebuild Running after turn 1, got %+v", updatedRun.Status.Prebuilds)
	}
	for _, task := range updatedRun.Status.Evals {
		if task.Phase != v1alpha1.EvalPhasePending {
			t.Errorf("task %q should remain Pending while prebuild runs, got %s", task.ID, task.Phase)
		}
	}

	// Make prebuild pod Ready with NodeName and PodIP.
	createReadySandboxPodWithNode(t, kubeClient, prebuildSandbox.Name, "prebuild-pod-uid-1", "node-1", "10.244.0.20")

	// Turn 2: bind service portal policy and start async prebuild command; tasks stay gated.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 2 reconcile error: %v", err)
	}
	if len(servicePortalClient.binds) != 1 || servicePortalClient.binds[0].podUID != "prebuild-pod-uid-1" {
		t.Errorf("expected 1 service portal bind call for prebuild pod, got %+v", servicePortalClient.binds)
	}
	if len(fakeSandboxClient.StartAsyncCalls) != 1 {
		t.Fatalf("expected 1 StartAsync call for prebuild, got %d", len(fakeSandboxClient.StartAsyncCalls))
	}
	if strings.Join(fakeSandboxClient.StartAsyncCalls[0].Config.Command, " ") != "./scripts/build-images.sh" {
		t.Errorf("unexpected prebuild command: %v", fakeSandboxClient.StartAsyncCalls[0].Config.Command)
	}
	if fakeSandboxClient.StartAsyncCalls[0].Config.Cwd != "repo" {
		t.Errorf("prebuild Cwd = %q, want repo", fakeSandboxClient.StartAsyncCalls[0].Config.Cwd)
	}

	// Turn 3: PollAsync returns Running -> prebuild keeps running and tasks stay gated.
	turn3Result, err := reconciler.Reconcile(t.Context(), req)
	if err != nil {
		t.Fatalf("turn 3 reconcile error: %v", err)
	}
	if turn3Result.RequeueAfter != 5*time.Second {
		t.Errorf("turn 3 RequeueAfter = %v, want 5s", turn3Result.RequeueAfter)
	}
	if err := kubeClient.List(t.Context(), &taskSandboxes, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
		discovery.LabelRole: discovery.RoleSample,
	}); err != nil {
		t.Fatalf("list task sandboxes after turn 3: %v", err)
	}
	if len(taskSandboxes.Items) != 0 {
		t.Fatalf("expected 0 task sandboxes while prebuild is still polling, got %d", len(taskSandboxes.Items))
	}

	// Turn 4: Prebuild exits 0 -> writes completion marker, cleans up prebuild sandbox, unblocks both dependent tasks!
	prebuildPollState = sandboxclient.AsyncTaskCompleted
	prebuildExitCode = 0
	now = now.Add(30 * time.Second)
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 4 reconcile error: %v", err)
	}

	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun); err != nil {
		t.Fatalf("get run after turn 4: %v", err)
	}
	if updatedRun.Status.Prebuilds[0].Phase != v1alpha1.PrebuildPhaseCompleted {
		t.Fatalf("expected prebuild Completed, got %+v", updatedRun.Status.Prebuilds[0])
	}
	if updatedRun.Status.Prebuilds[0].FinishedAt == nil {
		t.Errorf("expected prebuild FinishedAt to be set")
	}
	if updatedRun.Status.Prebuilds[0].ExecutionID != "" {
		t.Errorf("expected prebuild ExecutionID to be cleared, got %q", updatedRun.Status.Prebuilds[0].ExecutionID)
	}

	// Verify prebuild sandbox was cleaned up.
	if err := kubeClient.List(t.Context(), &prebuildSandboxes, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
		discovery.LabelRole: discovery.RolePrebuild,
	}); err != nil {
		t.Fatalf("list prebuild sandboxes after turn 4: %v", err)
	}
	if len(prebuildSandboxes.Items) != 0 {
		t.Errorf("expected prebuild sandbox to be deleted after completion, got %d", len(prebuildSandboxes.Items))
	}

	// Verify completion marker was written to artifact store.
	markerTarget := artifacts.PrebuildMarkerTarget(sink, "commit-abc123", "kind-images")
	markerBytes, err := sink.Load(t.Context(), markerTarget)
	if err != nil {
		t.Fatalf("expected completion marker at %s, got err: %v", markerTarget, err)
	}
	var marker artifacts.PrebuildCompletionMarker
	if err := json.Unmarshal(markerBytes, &marker); err != nil {
		t.Fatalf("unmarshal marker: %v", err)
	}
	if marker.Commit != "commit-abc123" || marker.PrebuildName != "kind-images" || marker.CompletedAt.IsZero() {
		t.Errorf("unexpected completion marker contents: %+v", marker)
	}

	// Verify BOTH dependent tasks were unblocked and started!
	if err := kubeClient.List(t.Context(), &taskSandboxes, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
		discovery.LabelRole: discovery.RoleSample,
	}); err != nil {
		t.Fatalf("list task sandboxes after turn 4: %v", err)
	}
	if len(taskSandboxes.Items) != 2 {
		t.Fatalf("expected 2 task sandboxes after prebuild completed, got %d", len(taskSandboxes.Items))
	}
	if len(fakeSandboxClient.StartAsyncCalls) != 1 {
		t.Errorf("expected prebuild StartAsync to be called exactly once, got %d", len(fakeSandboxClient.StartAsyncCalls))
	}

	// Verify a subsequent Run for the same commit hits the marker written by Run 1 without creating a prebuild sandbox.
	secondRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-prebuild-second", Namespace: "eval-runner"},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "commit-abc123"},
			Model: "mockllm/model",
		},
		Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}
	if err := kubeClient.Create(t.Context(), secondRun); err != nil {
		t.Fatalf("create secondRun: %v", err)
	}
	reconciler.SetCachedManifest(secondRun.Namespace, secondRun.Name, manifest)
	secondReq := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: secondRun.Namespace, Name: secondRun.Name}}
	if _, err := reconciler.Reconcile(t.Context(), secondReq); err != nil {
		t.Fatalf("secondRun reconcile error: %v", err)
	}

	var updatedSecondRun v1alpha1.Run
	if err := kubeClient.Get(t.Context(), secondReq.NamespacedName, &updatedSecondRun); err != nil {
		t.Fatalf("get secondRun: %v", err)
	}
	if len(updatedSecondRun.Status.Prebuilds) != 1 || updatedSecondRun.Status.Prebuilds[0].Phase != v1alpha1.PrebuildPhaseCompleted {
		t.Fatalf("expected secondRun prebuild Completed via cache hit, got %+v", updatedSecondRun.Status.Prebuilds)
	}
	var secondRunPrebuildSandboxes sandboxv1beta1.SandboxList
	if err := kubeClient.List(t.Context(), &secondRunPrebuildSandboxes, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
		discovery.LabelRunName: secondRun.Name,
		discovery.LabelRole:    discovery.RolePrebuild,
	}); err != nil {
		t.Fatalf("list secondRun prebuild sandboxes: %v", err)
	}
	if len(secondRunPrebuildSandboxes.Items) != 0 {
		t.Errorf("expected 0 prebuild sandboxes for secondRun on cache hit, got %d", len(secondRunPrebuildSandboxes.Items))
	}
}

func TestPrebuild_CacheHitSkipsSandboxAndUnblocksTasksImmediately(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 11, 28, 13, 0, 0, 0, time.UTC)

	manifest := &v1alpha1.Manifest{
		Prebuilds: map[string]v1alpha1.ManifestPrebuild{
			"kind-images": {
				Image:   "builder:v1",
				Command: []string{"./scripts/build-images.sh"},
			},
		},
		Evals: []v1alpha1.ManifestEval{
			{
				ID:        "task-a",
				Spec:      "eval.py@a",
				Image:     "task-image:v1",
				Command:   []string{"run-task", "a"},
				Prebuild:  "kind-images",
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
			{
				ID:        "task-b",
				Spec:      "eval.py@b",
				Image:     "task-image:v1",
				Command:   []string{"run-task", "b"},
				Prebuild:  "kind-images",
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
		},
	}

	// Pre-populate cache marker in artifact store for this commit & prebuild.
	sink := artifacts.NewInMemorySink()
	markerData, err := json.Marshal(artifacts.PrebuildCompletionMarker{
		Commit:       "commit-cached-999",
		PrebuildName: "kind-images",
		CompletedAt:  now.Add(-10 * time.Minute),
	})
	if err != nil {
		t.Fatalf("marshal marker: %v", err)
	}
	if _, err := sink.StorePrebuildMarker(t.Context(), "commit-cached-999", "kind-images", markerData); err != nil {
		t.Fatalf("StorePrebuildMarker: %v", err)
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-prebuild-cache-hit", Namespace: "eval-runner"},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "commit-cached-999"},
			Model: "mockllm/model",
		},
		Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	fakeSandboxClient := &sandboxclient.FakeClient{}
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()

	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		InstanceID:       "controller-1",
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    fakeSandboxClient,
		ArtifactSink:     sink,
		Now:              func() time.Time { return now },
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	// Single reconcile: cache hit marks prebuild Completed with zero prebuild sandboxes and starts both tasks immediately!
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("reconcile error: %v", err)
	}

	var prebuildSandboxes sandboxv1beta1.SandboxList
	if err := kubeClient.List(t.Context(), &prebuildSandboxes, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
		discovery.LabelRole: discovery.RolePrebuild,
	}); err != nil {
		t.Fatalf("list prebuild sandboxes: %v", err)
	}
	if len(prebuildSandboxes.Items) != 0 {
		t.Fatalf("expected 0 prebuild sandboxes on cache hit, got %d", len(prebuildSandboxes.Items))
	}

	var updatedRun v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if len(updatedRun.Status.Prebuilds) != 1 || updatedRun.Status.Prebuilds[0].Phase != v1alpha1.PrebuildPhaseCompleted {
		t.Fatalf("expected prebuild Completed on cache hit, got %+v", updatedRun.Status.Prebuilds)
	}
	if !strings.Contains(updatedRun.Status.Prebuilds[0].Message, "cached") {
		t.Errorf("expected cache hit message, got %q", updatedRun.Status.Prebuilds[0].Message)
	}

	var taskSandboxes sandboxv1beta1.SandboxList
	if err := kubeClient.List(t.Context(), &taskSandboxes, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
		discovery.LabelRole: discovery.RoleSample,
	}); err != nil {
		t.Fatalf("list task sandboxes: %v", err)
	}
	if len(taskSandboxes.Items) != 2 {
		t.Fatalf("expected 2 task sandboxes started immediately on cache hit, got %d", len(taskSandboxes.Items))
	}
	if len(fakeSandboxClient.StartAsyncCalls) != 0 {
		t.Errorf("expected 0 StartAsync calls on cache hit, got %d", len(fakeSandboxClient.StartAsyncCalls))
	}
}

func TestPrebuild_FailureFailsDependentTasksWhileIndependentTasksRun(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 11, 28, 14, 0, 0, 0, time.UTC)

	manifest := &v1alpha1.Manifest{
		Prebuilds: map[string]v1alpha1.ManifestPrebuild{
			"images": {
				Image:   "builder:v1",
				Command: []string{"./scripts/build-images.sh"},
			},
		},
		Evals: []v1alpha1.ManifestEval{
			{
				ID:        "task-dep-1",
				Spec:      "eval.py@dep1",
				Image:     "task-image:v1",
				Command:   []string{"run-task", "dep1"},
				Prebuild:  "images",
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
			{
				ID:        "task-dep-2",
				Spec:      "eval.py@dep2",
				Image:     "task-image:v1",
				Command:   []string{"run-task", "dep2"},
				Prebuild:  "images",
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
			{
				ID:        "task-independent",
				Spec:      "eval.py@indep",
				Image:     "task-image:v1",
				Command:   []string{"run-task", "indep"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
		},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-prebuild-fail-mixed", Namespace: "eval-runner"},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "commit-fail-1"},
			Model: "mockllm/model",
		},
		Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	prebuildExecutionIdentifier := prebuildExecutionID(run.Name, "images")
	fakeSandboxClient := &sandboxclient.FakeClient{
		PollAsyncFn: func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error) {
			if executionID == prebuildExecutionIdentifier {
				return &sandboxclient.AsyncTaskStatus{
					State:    sandboxclient.AsyncTaskCompleted,
					ExitCode: 2,
					Stderr:   "docker build failed: missing Dockerfile",
				}, nil
			}
			return &sandboxclient.AsyncTaskStatus{
				State:    sandboxclient.AsyncTaskCompleted,
				ExitCode: 0,
			}, nil
		},
		ReadFileFn: func(ctx context.Context, path string) ([]byte, error) {
			if path == "/out/results.json" {
				return []byte(`{"schemaVersion": 1, "samples": [{"id": "s1", "passed": true, "score": 1.0}]}`), nil
			}
			return nil, fmt.Errorf("unexpected file %q", path)
		},
	}

	sink := artifacts.NewInMemorySink()
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()

	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		InstanceID:       "controller-1",
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    fakeSandboxClient,
		ArtifactSink:     sink,
		Now:              func() time.Time { return now },
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	// Turn 1: prebuild sandbox AND independent task sandbox are created; dependent tasks stay Pending.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 1 error: %v", err)
	}

	var taskSandboxes sandboxv1beta1.SandboxList
	if err := kubeClient.List(t.Context(), &taskSandboxes, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
		discovery.LabelRole: discovery.RoleSample,
	}); err != nil {
		t.Fatalf("list task sandboxes: %v", err)
	}
	if len(taskSandboxes.Items) != 1 || taskSandboxes.Items[0].Annotations[discovery.AnnotationEvalID] != "task-independent" {
		t.Fatalf("expected only task-independent sandbox on turn 1, got %+v", taskSandboxes.Items)
	}

	prebuildSandboxName := discovery.PrebuildSandboxNameForRun(run.Name, "images")
	createReadySandboxPodWithNode(t, kubeClient, prebuildSandboxName, "prebuild-fail-uid", "node-1", "10.244.0.30")
	createReadySandboxPodWithNode(t, kubeClient, taskSandboxes.Items[0].Name, "indep-task-uid", "node-1", "10.244.0.31")

	// Turn 2: StartAsync called for prebuild and task-independent.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 2 error: %v", err)
	}

	// Turn 3: prebuild fails (exit 2), dependent tasks fail immediately, independent task completes.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 3 error: %v", err)
	}

	// Turn 4: Run reaches terminal phase cleanly.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 4 error: %v", err)
	}

	var finalRun v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &finalRun); err != nil {
		t.Fatalf("get final run: %v", err)
	}

	if finalRun.Status.Phase != v1alpha1.RunPhaseCompleted {
		t.Fatalf("expected Run Completed (with 1 completed independent task and 2 failed dependent tasks), got %s (%s)", finalRun.Status.Phase, finalRun.Status.Message)
	}
	if len(finalRun.Status.Prebuilds) != 1 || finalRun.Status.Prebuilds[0].Phase != v1alpha1.PrebuildPhaseFailed {
		t.Fatalf("expected prebuild Failed, got %+v", finalRun.Status.Prebuilds)
	}
	if !strings.Contains(finalRun.Status.Prebuilds[0].Message, "exited with code 2") || !strings.Contains(finalRun.Status.Prebuilds[0].Message, "missing Dockerfile") {
		t.Errorf("unexpected prebuild failure message: %q", finalRun.Status.Prebuilds[0].Message)
	}

	tasksByID := make(map[string]v1alpha1.EvalStatus, len(finalRun.Status.Evals))
	for _, task := range finalRun.Status.Evals {
		tasksByID[task.ID] = task
	}
	for _, dependentTaskID := range []string{"task-dep-1", "task-dep-2"} {
		dependentTask := tasksByID[dependentTaskID]
		if dependentTask.Phase != v1alpha1.EvalPhaseFailed {
			t.Errorf("dependent task %q phase = %s, want Failed", dependentTaskID, dependentTask.Phase)
		}
		if !strings.Contains(dependentTask.Message, `prebuild "images" failed`) {
			t.Errorf("dependent task %q message = %q, expected reference to failed prebuild", dependentTaskID, dependentTask.Message)
		}
	}
	if tasksByID["task-independent"].Phase != v1alpha1.EvalPhaseCompleted {
		t.Errorf("independent task phase = %s, want Completed", tasksByID["task-independent"].Phase)
	}

	// Verify no completion marker was written for the failed prebuild.
	markerTarget := artifacts.PrebuildMarkerTarget(sink, "commit-fail-1", "images")
	if _, err := sink.Load(t.Context(), markerTarget); !artifacts.IsNotFound(err) {
		t.Errorf("expected no completion marker for failed prebuild, got err=%v", err)
	}

	// Verify prebuild sandbox was cleaned up.
	var prebuildSandboxes sandboxv1beta1.SandboxList
	if err := kubeClient.List(t.Context(), &prebuildSandboxes, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
		discovery.LabelRole: discovery.RolePrebuild,
	}); err != nil {
		t.Fatalf("list prebuild sandboxes: %v", err)
	}
	if len(prebuildSandboxes.Items) != 0 {
		t.Errorf("expected failed prebuild sandbox to be deleted, got %d", len(prebuildSandboxes.Items))
	}
}

func TestPrebuild_AllDependentTasksFailRunCleanly(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 11, 28, 15, 0, 0, 0, time.UTC)

	manifest := &v1alpha1.Manifest{
		Prebuilds: map[string]v1alpha1.ManifestPrebuild{
			"images": {
				Image:          "builder:v1",
				Command:        []string{"./build.sh"},
				TimeoutSeconds: 60,
			},
		},
		Evals: []v1alpha1.ManifestEval{
			{
				ID:        "task-only",
				Spec:      "eval.py@only",
				Image:     "task-image:v1",
				Command:   []string{"run-task"},
				Prebuild:  "images",
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
		},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-prebuild-timeout", Namespace: "eval-runner"},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "commit-timeout"},
			Model: "mockllm/model",
		},
		Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	fakeSandboxClient := &sandboxclient.FakeClient{
		PollAsyncFn: func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error) {
			return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskRunning}, nil
		},
	}

	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		InstanceID:       "controller-1",
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    fakeSandboxClient,
		ArtifactSink:     artifacts.NewInMemorySink(),
		Now:              func() time.Time { return now },
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	// Turn 1: launch prebuild sandbox.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 1 error: %v", err)
	}
	prebuildSandboxName := discovery.PrebuildSandboxNameForRun(run.Name, "images")
	createReadySandboxPodWithNode(t, kubeClient, prebuildSandboxName, "prebuild-timeout-uid", "node-1", "10.244.0.40")

	// Turn 2: StartAsync.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 2 error: %v", err)
	}

	// Advance clock past prebuild TimeoutSeconds (60s).
	now = now.Add(65 * time.Second)

	// Turn 3: prebuild times out, cleans up sandbox, fails dependent task.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 3 error: %v", err)
	}

	// Turn 4: Run transitions cleanly to Failed.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 4 error: %v", err)
	}

	var finalRun v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &finalRun); err != nil {
		t.Fatalf("get final run: %v", err)
	}
	if finalRun.Status.Phase != v1alpha1.RunPhaseFailed {
		t.Fatalf("expected Run Failed, got %s (%s)", finalRun.Status.Phase, finalRun.Status.Message)
	}
	if finalRun.Status.Prebuilds[0].Phase != v1alpha1.PrebuildPhaseFailed {
		t.Errorf("expected prebuild Failed, got %+v", finalRun.Status.Prebuilds[0])
	}
	if finalRun.Status.Evals[0].Phase != v1alpha1.EvalPhaseFailed {
		t.Errorf("expected task-only Failed, got %+v", finalRun.Status.Evals[0])
	}
	if !strings.Contains(finalRun.Status.Evals[0].Message, `prebuild "images" failed`) {
		t.Errorf("expected task message to reference prebuild failure, got %q", finalRun.Status.Evals[0].Message)
	}

	var prebuildSandboxes sandboxv1beta1.SandboxList
	if err := kubeClient.List(t.Context(), &prebuildSandboxes, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
		discovery.LabelRole: discovery.RolePrebuild,
	}); err != nil {
		t.Fatalf("list prebuild sandboxes: %v", err)
	}
	if len(prebuildSandboxes.Items) != 0 {
		t.Errorf("expected timed-out prebuild sandbox to be deleted, got %d", len(prebuildSandboxes.Items))
	}
}

func TestBuildPrebuildSandbox_RegistryServicePortal(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "run-prebuild-registry",
			Namespace: "eval-runner",
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/example/kube-agents.git",
				Commit: "abcdef123456",
			},
		},
	}
	prebuild := v1alpha1.ManifestPrebuild{
		Image:   "builder:v1",
		Command: []string{"./scripts/build-images.sh"},
		Resources: []v1alpha1.ManifestResource{
			{Type: v1alpha1.ResourceTypeSandbox},
			{Type: v1alpha1.ResourceTypeKindCluster},
		},
	}

	t.Run("injects EVAL_IMAGE_REGISTRY when RegistryServicePortalEnabled is true", func(t *testing.T) {
		reconciler := &RunReconciler{
			Config: ClusterConfig{
				ServicePortal: ServicePortalOptions{
					RegistryServicePortalEnabled: true,
					ServicePortalsNamespace:      "custom-service-portals",
				},
			},
		}

		wantHost := registryportal.ServiceHost("example_kube-agents", "custom-service-portals")
		sandboxName := discovery.PrebuildSandboxNameForRun(run.Name, "kind-images")
		registryHost, buildKitCacheScope := reconciler.resolvePrebuildRegistryAndCache(run, "kind-images", true)
		sandbox := reconciler.buildPrebuildSandbox(run, "kind-images", prebuild, sandboxName, "token-prebuild-registry", prebuildRegistrySettings{
			host:               registryHost,
			buildKitCacheScope: buildKitCacheScope,
		})

		podSpec := sandbox.Spec.PodTemplate.Spec
		if len(podSpec.Containers) != 2 {
			t.Fatalf("expected 2 containers (agent + dind), got %d", len(podSpec.Containers))
		}
		foundRegistryEnvironmentVariable := false
		for _, environmentVariable := range podSpec.Containers[0].Env {
			if environmentVariable.Name == discovery.EvalImageRegistryEnvironmentVariable && environmentVariable.Value == wantHost {
				foundRegistryEnvironmentVariable = true
			}
		}
		if !foundRegistryEnvironmentVariable {
			t.Errorf("expected %s=%q in prebuild container env, got %+v", discovery.EvalImageRegistryEnvironmentVariable, wantHost, podSpec.Containers[0].Env)
		}
		if len(podSpec.Containers[1].Args) != 0 {
			t.Errorf("expected empty dind sidecar Args, got %v", podSpec.Containers[1].Args)
		}
	})

	t.Run("omits EVAL_IMAGE_REGISTRY when RegistryServicePortalEnabled is false", func(t *testing.T) {
		reconciler := &RunReconciler{
			Config: ClusterConfig{
				ServicePortal: ServicePortalOptions{
					RegistryServicePortalEnabled: false,
				},
			},
		}

		sandboxName := discovery.PrebuildSandboxNameForRun(run.Name, "kind-images")
		registryHost, buildKitCacheScope := reconciler.resolvePrebuildRegistryAndCache(run, "kind-images", true)
		sandbox := reconciler.buildPrebuildSandbox(run, "kind-images", prebuild, sandboxName, "token-prebuild-no-registry", prebuildRegistrySettings{
			host:               registryHost,
			buildKitCacheScope: buildKitCacheScope,
		})

		for _, environmentVariable := range sandbox.Spec.PodTemplate.Spec.Containers[0].Env {
			if environmentVariable.Name == discovery.EvalImageRegistryEnvironmentVariable {
				t.Errorf("expected %s to be absent when RegistryServicePortalEnabled is false, got %+v", discovery.EvalImageRegistryEnvironmentVariable, environmentVariable)
			}
		}
	})
}

func TestPrebuild_BuildKitCacheReconcilesKindBootstrapAndScoping(t *testing.T) {
	prebuild := v1alpha1.ManifestPrebuild{
		Image:   "builder:v1",
		Command: []string{"./scripts/build-images.sh"},
		Resources: []v1alpha1.ManifestResource{
			{Type: v1alpha1.ResourceTypeSandbox},
			{Type: v1alpha1.ResourceTypeKindCluster},
		},
	}
	manifest := &v1alpha1.Manifest{
		Prebuilds: map[string]v1alpha1.ManifestPrebuild{"kind-images": prebuild},
		Evals: []v1alpha1.ManifestEval{
			{
				ID:        "kind-smoke",
				Command:   []string{"echo", "ok"},
				Image:     "task-image:v1",
				Prebuild:  "kind-images",
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
		},
	}

	scheme := setupScheme(t)
	baselineRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "base-kube-agents-abc1234",
			Namespace: "eval-runner",
			Labels: map[string]string{
				consumer.LabelTargetRepo: "gke-labs_kube-agents",
				consumer.LabelBranch:     "main",
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/kube-agents.git", Commit: "abc1234567890"},
			Model: "gemini-2.5-flash",
		},
		Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(baselineRun).WithStatusSubresource(baselineRun, &appsv1.Deployment{}).Build()
	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		SandboxNamespace: "eval-runner-sandbox",
		ArtifactSink:     artifacts.NewInMemorySink(),
		Config: ClusterConfig{
			ServicePortal: ServicePortalOptions{RegistryServicePortalEnabled: true},
		},
	}
	reconciler.SetCachedManifest(baselineRun.Namespace, baselineRun.Name, manifest)

	wantRegistryHost := registryportal.ServiceHost("gke-labs_kube-agents", DefaultServicePortalsNamespace)
	wantRegistryName := registryportal.ServiceName("gke-labs_kube-agents")
	registryKey := types.NamespacedName{Namespace: DefaultServicePortalsNamespace, Name: wantRegistryName}
	sandboxName := discovery.PrebuildSandboxNameForRun(baselineRun.Name, "kind-images")

	// Turn 1 (cold start): creates PVC, Deployment, and Service, and defers sandbox launch until Deployment is ready.
	coldStartResult, err := reconciler.Reconcile(t.Context(), ctrl.Request{
		NamespacedName: types.NamespacedName{Namespace: baselineRun.Namespace, Name: baselineRun.Name},
	})
	if err != nil {
		t.Fatalf("cold-start Reconcile failed: %v", err)
	}
	if coldStartResult.RequeueAfter == 0 {
		t.Errorf("expected non-zero RequeueAfter while waiting for registry Deployment readiness")
	}

	var registryPVC corev1.PersistentVolumeClaim
	if err := kubeClient.Get(t.Context(), registryKey, &registryPVC); err != nil {
		t.Fatalf("expected per-repo registry PVC %s: %v", registryKey, err)
	}
	var registryDeployment appsv1.Deployment
	if err := kubeClient.Get(t.Context(), registryKey, &registryDeployment); err != nil {
		t.Fatalf("expected per-repo registry Deployment %s: %v", registryKey, err)
	}
	var registryService corev1.Service
	if err := kubeClient.Get(t.Context(), registryKey, &registryService); err != nil {
		t.Fatalf("expected per-repo registry Service %s: %v", registryKey, err)
	}
	var prematureSandbox sandboxv1beta1.Sandbox
	if err := kubeClient.Get(t.Context(), types.NamespacedName{Namespace: "eval-runner-sandbox", Name: sandboxName}, &prematureSandbox); err == nil {
		t.Fatalf("expected prebuild sandbox %s not to be created before registry Deployment is ready", sandboxName)
	}

	// Mark the per-repository registry Deployment ready, then reconcile again to launch the prebuild sandbox.
	registryDeployment.Status.ReadyReplicas = 1
	if err := kubeClient.Status().Update(t.Context(), &registryDeployment); err != nil {
		t.Fatalf("mark registry Deployment ready: %v", err)
	}
	if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{
		NamespacedName: types.NamespacedName{Namespace: baselineRun.Namespace, Name: baselineRun.Name},
	}); err != nil {
		t.Fatalf("ready Reconcile failed: %v", err)
	}

	var bootstrapConfigMap corev1.ConfigMap
	if err := kubeClient.Get(t.Context(), types.NamespacedName{
		Namespace: "eval-runner-sandbox",
		Name:      kindbootstrap.ConfigMapName,
	}, &bootstrapConfigMap); err != nil {
		t.Fatalf("expected %s ConfigMap to be reconciled: %v", kindbootstrap.ConfigMapName, err)
	}
	if bootstrapConfigMap.Data[kindbootstrap.DockerDaemonConfigKey] != kindbootstrap.DockerDaemonConfigJSON() {
		t.Errorf("expected %s in %s ConfigMap", kindbootstrap.DockerDaemonConfigKey, kindbootstrap.ConfigMapName)
	}

	var createdSandbox sandboxv1beta1.Sandbox
	if err := kubeClient.Get(t.Context(), types.NamespacedName{
		Namespace: "eval-runner-sandbox",
		Name:      sandboxName,
	}, &createdSandbox); err != nil {
		t.Fatalf("expected prebuild sandbox %s: %v", sandboxName, err)
	}

	forkPRRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pr-99-def5678",
			Namespace: "eval-runner",
			Labels: map[string]string{
				consumer.LabelPR:         "99",
				consumer.LabelTargetRepo: "gke-labs_kube-agents",
				consumer.LabelRepo:       "contributor_kube-agents",
			},
		},
		Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/contributor/kube-agents.git", Commit: "def5678901234"}},
	}
	forkRegistryHost, forkCacheScope := reconciler.resolvePrebuildRegistryAndCache(forkPRRun, "kind-images", true)
	forkSandbox := reconciler.buildPrebuildSandbox(forkPRRun, "kind-images", prebuild, "sb-fork", "tok-1", prebuildRegistrySettings{
		host:               forkRegistryHost,
		buildKitCacheScope: forkCacheScope,
	})

	envLookup := func(sandbox *sandboxv1beta1.Sandbox, name string) string {
		for _, envVar := range sandbox.Spec.PodTemplate.Spec.Containers[0].Env {
			if envVar.Name == name {
				return envVar.Value
			}
		}
		return ""
	}

	wantRepo := wantRegistryHost + "/buildkit-cache/gke-labs_kube-agents/kind-images"
	if got := envLookup(&createdSandbox, discovery.EvalImageRegistryEnvironmentVariable); got != wantRegistryHost {
		t.Errorf("baseline EVAL_IMAGE_REGISTRY = %q, want %q", got, wantRegistryHost)
	}
	if got := envLookup(&createdSandbox, buildkitcache.EvalBuildKitCacheRepoEnvironmentVariable); got != wantRepo {
		t.Errorf("baseline EVAL_BUILDKIT_CACHE_REPO = %q, want %q", got, wantRepo)
	}
	if got := envLookup(&createdSandbox, buildkitcache.EvalBuildKitCacheModeEnvironmentVariable); got != string(buildkitcache.ModeReadWrite) {
		t.Errorf("baseline EVAL_BUILDKIT_CACHE_MODE = %q, want read-write", got)
	}
	if got := envLookup(forkSandbox, discovery.EvalImageRegistryEnvironmentVariable); got != wantRegistryHost {
		t.Errorf("fork PR EVAL_IMAGE_REGISTRY = %q, want %q", got, wantRegistryHost)
	}
	if got := envLookup(forkSandbox, buildkitcache.EvalBuildKitCacheRepoEnvironmentVariable); got != wantRepo {
		t.Errorf("fork PR EVAL_BUILDKIT_CACHE_REPO = %q, want %q", got, wantRepo)
	}
	if got := envLookup(forkSandbox, buildkitcache.EvalBuildKitCacheModeEnvironmentVariable); got != string(buildkitcache.ModeReadOnly) {
		t.Errorf("fork PR EVAL_BUILDKIT_CACHE_MODE = %q, want read-only", got)
	}

	baselinePolicy := reconciler.servicePortalPolicyForPrebuild(baselineRun)
	baselineRule := baselinePolicy.Match(portalsv1.ProtocolHTTPS, wantRegistryHost, 443)
	if baselineRule == nil || baselineRule.GetHttps().GetEffects().GetBackendUrl() != "http://"+wantRegistryHost+":5000" {
		t.Errorf("baseline prebuild registry rule = %v, want BackendUrl http://%s:5000", baselineRule, wantRegistryHost)
	}

	forkPolicy := reconciler.servicePortalPolicyForPrebuild(forkPRRun)
	forkRule := forkPolicy.Match(portalsv1.ProtocolHTTPS, wantRegistryHost, 443)
	if forkRule == nil || forkRule.GetHttps().GetEffects().GetBackendUrl() != "http://"+wantRegistryHost+":5000" {
		t.Errorf("fork PR prebuild registry rule = %v, want BackendUrl http://%s:5000", forkRule, wantRegistryHost)
	}
	otherRepoHost := registryportal.ServiceHost("gke-labs_other-repo", DefaultServicePortalsNamespace)
	if matchedOther := forkPolicy.Match(portalsv1.ProtocolHTTPS, otherRepoHost, 443); matchedOther != nil {
		t.Errorf("expected fork PR prebuild policy to block other repo registry %s, got %v", otherRepoHost, matchedOther)
	}
}

func TestPrebuild_FailureFallsBackToStdoutTailWhenStderrEmpty(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 11, 28, 14, 0, 0, 0, time.UTC)

	manifest := &v1alpha1.Manifest{
		Prebuilds: map[string]v1alpha1.ManifestPrebuild{
			"images": {
				Image:   "builder:v1",
				Command: []string{"./scripts/build-images.sh"},
			},
		},
		Evals: []v1alpha1.ManifestEval{
			{
				ID:        "task-dep-1",
				Spec:      "eval.py@dep1",
				Image:     "task-image:v1",
				Command:   []string{"run-task", "dep1"},
				Prebuild:  "images",
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
		},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-prebuild-stdout-fallback", Namespace: "eval-runner"},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "commit-stdout-1"},
			Model: "mockllm/model",
		},
		Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	var stdoutLines []string
	for i := 1; i <= discovery.MaxStderrLines+4; i++ {
		stdoutLines = append(stdoutLines, fmt.Sprintf("prebuild-stdout-line-%02d", i))
	}
	stdoutLines = append(stdoutLines, "build step failed on stdout")
	fullStdout := strings.Join(stdoutLines, "\n") + "\n"

	fakeSandboxClient := &sandboxclient.FakeClient{
		PollAsyncFn: func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error) {
			return &sandboxclient.AsyncTaskStatus{
				State:    sandboxclient.AsyncTaskCompleted,
				ExitCode: 2,
				Stdout:   fullStdout,
				Stderr:   "   \n",
			}, nil
		},
	}

	var logMu sync.Mutex
	var logLines []string
	captureLogger := funcr.New(func(prefix, args string) {
		logMu.Lock()
		logLines = append(logLines, prefix+" "+args)
		logMu.Unlock()
	}, funcr.Options{})
	ctx := log.IntoContext(t.Context(), captureLogger)

	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		InstanceID:       "controller-1",
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    fakeSandboxClient,
		ArtifactSink:     artifacts.NewInMemorySink(),
		Now:              func() time.Time { return now },
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	// Turn 1: create prebuild sandbox.
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("turn 1 error: %v", err)
	}
	prebuildSandboxName := discovery.PrebuildSandboxNameForRun(run.Name, "images")
	createReadySandboxPodWithNode(t, kubeClient, prebuildSandboxName, "prebuild-stdout-uid", "node-1", "10.244.0.40")

	// Turn 2: start async prebuild command.
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("turn 2 error: %v", err)
	}
	// Turn 3: poll non-zero exit with empty stderr and populated stdout.
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("turn 3 error: %v", err)
	}
	// Turn 4: finalize Run phase.
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("turn 4 error: %v", err)
	}

	var finalRun v1alpha1.Run
	if err := kubeClient.Get(ctx, req.NamespacedName, &finalRun); err != nil {
		t.Fatalf("get final run: %v", err)
	}
	if finalRun.Status.Phase != v1alpha1.RunPhaseFailed {
		t.Fatalf("Run phase = %s, want Failed", finalRun.Status.Phase)
	}
	if len(finalRun.Status.Prebuilds) != 1 || finalRun.Status.Prebuilds[0].Phase != v1alpha1.PrebuildPhaseFailed {
		t.Fatalf("expected prebuild Failed, got %+v", finalRun.Status.Prebuilds)
	}
	prebuildMessage := finalRun.Status.Prebuilds[0].Message
	if !strings.Contains(prebuildMessage, "exited with code 2") || !strings.Contains(prebuildMessage, "build step failed on stdout") {
		t.Errorf("prebuild message = %q, want exit code and stdout fallback tail", prebuildMessage)
	}
	if strings.Contains(prebuildMessage, "prebuild-stdout-line-01") {
		t.Errorf("prebuild message = %q, expected early stdout line to be truncated", prebuildMessage)
	}
	if !strings.Contains(finalRun.Status.Evals[0].Message, "build step failed on stdout") {
		t.Errorf("dependent task message = %q, want stdout fallback tail", finalRun.Status.Evals[0].Message)
	}

	foundPrebuildLog := false
	for _, line := range logLines {
		if strings.Contains(line, "Prebuild command failed") && strings.Contains(line, "build step failed on stdout") {
			foundPrebuildLog = true
			break
		}
	}
	if !foundPrebuildLog {
		t.Errorf("expected controller log line for prebuild failure with stdout tail; got logs: %v", logLines)
	}
}

func TestPrebuild_DockerResourceWithBuildKitCache(t *testing.T) {
	ctx := t.Context()
	scheme := setupScheme(t)
	now := time.Date(2026, 4, 20, 12, 0, 0, 0, time.UTC)

	manifest := &v1alpha1.Manifest{
		Prebuilds: map[string]v1alpha1.ManifestPrebuild{
			"compose-images": {
				Image:   "builder:v1",
				Command: []string{"./build.sh"},
				Resources: []v1alpha1.ManifestResource{
					{Type: v1alpha1.ResourceTypeSandbox},
					{Type: v1alpha1.ResourceTypeDocker, Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("6")}},
				},
			},
		},
		Evals: []v1alpha1.ManifestEval{
			{
				ID:        "compose/check",
				Spec:      "eval.py@check",
				Image:     "compose-eval:v1",
				Command:   []string{"./run.sh"},
				Prebuild:  "compose-images",
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}, {Type: v1alpha1.ResourceTypeDocker}},
			},
		},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "run-docker-prebuild",
			Namespace: "eval-runner",
			Labels:    map[string]string{consumer.LabelTargetRepo: "gke-labs_compose-bench"},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/compose-bench.git", Commit: "deadbeef12345678"},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseRunning,
			Prebuilds: []v1alpha1.PrebuildStatus{
				{Name: "compose-images", Phase: v1alpha1.PrebuildPhasePending},
			},
			Evals: []v1alpha1.EvalStatus{
				{ID: "compose/check", Phase: v1alpha1.EvalPhasePending},
			},
		},
	}

	registryDeployment := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      registryportal.ServiceName("gke-labs_compose-bench"),
			Namespace: "custom-portals",
		},
		Status: appsv1.DeploymentStatus{ReadyReplicas: 1},
	}
	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.Run{}, &appsv1.Deployment{}).
		WithObjects(run, registryDeployment).
		Build()

	reconciler := &RunReconciler{
		Client:              kubeClient,
		Scheme:              scheme,
		InstanceID:          "controller-1",
		SandboxNamespace:    "eval-runner-sandbox",
		ServicePortalClient: &fakeServicePortalClient{},
		ArtifactSink:        artifacts.NewInMemorySink(),
		Now:                 func() time.Time { return now },
		Config: ClusterConfig{
			ServicePortal: ServicePortalOptions{
				RegistryServicePortalEnabled: true,
				ServicePortalsNamespace:      "custom-portals",
			},
		},
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)

	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("turn 1 reconcile failed: %v", err)
	}
	// Mark registry Deployment ready (reconcile updated spec if needed) and reconcile again to launch prebuild sandbox.
	var currentDeployment appsv1.Deployment
	if err := kubeClient.Get(ctx, types.NamespacedName{Namespace: "custom-portals", Name: registryDeployment.Name}, &currentDeployment); err != nil {
		t.Fatalf("get registry deployment: %v", err)
	}
	currentDeployment.Status.ReadyReplicas = 1
	if err := kubeClient.Status().Update(ctx, &currentDeployment); err != nil {
		t.Fatalf("update registry deployment status: %v", err)
	}
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("turn 2 reconcile failed: %v", err)
	}

	prebuildSandboxName := discovery.PrebuildSandboxNameForRun(run.Name, "compose-images")
	var prebuildSandbox sandboxv1beta1.Sandbox
	if err := kubeClient.Get(ctx, types.NamespacedName{Namespace: "eval-runner-sandbox", Name: prebuildSandboxName}, &prebuildSandbox); err != nil {
		t.Fatalf("get prebuild sandbox: %v", err)
	}

	var bootstrapConfigMap corev1.ConfigMap
	if err := kubeClient.Get(ctx, types.NamespacedName{Namespace: "eval-runner-sandbox", Name: kindbootstrap.ConfigMapName}, &bootstrapConfigMap); err != nil {
		t.Fatalf("expected %s ConfigMap to be created for docker prebuild BuildKit cache: %v", kindbootstrap.ConfigMapName, err)
	}
	if bootstrapConfigMap.Data[kindbootstrap.DockerDaemonConfigKey] == "" {
		t.Errorf("expected %s key in %s ConfigMap", kindbootstrap.DockerDaemonConfigKey, kindbootstrap.ConfigMapName)
	}

	podSpec := prebuildSandbox.Spec.PodTemplate.Spec
	if len(podSpec.Containers) != 2 || podSpec.Containers[1].Name != discovery.DockerInDockerContainerName {
		t.Fatalf("expected dind sidecar on docker prebuild sandbox, got %d containers", len(podSpec.Containers))
	}
	if podSpec.Containers[1].Resources.Limits.Cpu().Cmp(resource.MustParse("6")) != 0 {
		t.Errorf("dind CPU limit = %v, want 6", podSpec.Containers[1].Resources.Limits.Cpu())
	}
}
