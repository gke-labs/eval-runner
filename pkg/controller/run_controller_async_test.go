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
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
)

func createReadySandboxPod(t *testing.T, kubeClient client.Client, sandboxName, podIP string) {
	t.Helper()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      sandboxName,
			Namespace: "eval-runner-sandbox",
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
		t.Fatalf("create ready sandbox pod: %v", err)
	}
}

func TestReconcileAsyncSandboxTask_StartPollRunningAndCompleted(t *testing.T) {
	scheme := setupScheme(t)
	manifest := &v1alpha1.Manifest{
		Evals: []v1alpha1.ManifestEval{{
			ID:        "task-async",
			Spec:      "eval.py@async",
			Image:     "custom-task-image:v1",
			Command:   []string{"run-eval", "--fast"},
			Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
		}},
	}
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-async-happy", Namespace: "eval-runner"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"}, Model: "mockllm/model"},
		Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	fakeClient := &sandboxclient.FakeClient{
		ReadFileFn: func(ctx context.Context, path string) ([]byte, error) {
			if path == "/out/results.json" {
				return []byte(`{"schemaVersion": 1, "samples": [{"id": "s1", "passed": true, "score": 1.0}]}`), nil
			}
			return nil, fmt.Errorf("unexpected file %q", path)
		},
	}
	sink := artifacts.NewInMemorySink()
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
	pollInterval := 7 * time.Second
	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		InstanceID:       "controller-1",
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    fakeClient,
		ArtifactSink:     sink,
		Config:           ClusterConfig{PollProgressInterval: pollInterval},
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	// Turn 1: create sandbox and mark task Running.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 1 error: %v", err)
	}
	var sandboxList sandboxv1beta1.SandboxList
	if err := kubeClient.List(t.Context(), &sandboxList, client.InNamespace("eval-runner-sandbox")); err != nil || len(sandboxList.Items) != 1 {
		t.Fatalf("expected 1 sandbox, got %d (err=%v)", len(sandboxList.Items), err)
	}
	createReadySandboxPod(t, kubeClient, sandboxList.Items[0].Name, "10.244.1.10")

	// Turn 2: ensure SandboxOutDirectory, call StartAsync, persist ExecutionID, keep sandbox, requeue.
	result, err := reconciler.Reconcile(t.Context(), req)
	if err != nil {
		t.Fatalf("turn 2 error: %v", err)
	}
	if !result.Requeue {
		t.Errorf("turn 2 expected Requeue=true, got %+v", result)
	}
	wantMkdir := "mkdir -p " + discovery.SandboxOutDirectory
	if len(fakeClient.Calls) != 1 || strings.Join(fakeClient.Calls[0].Command, " ") != wantMkdir {
		t.Errorf("expected %q call, got %+v", wantMkdir, fakeClient.Calls)
	}
	if len(fakeClient.StartAsyncCalls) != 1 {
		t.Fatalf("expected 1 StartAsync call, got %d", len(fakeClient.StartAsyncCalls))
	}
	expectedExecutionID := asyncTaskExecutionID(run.Name, v1alpha1.EvalStatus{ID: "task-async", Restarts: 0})
	if fakeClient.StartAsyncCalls[0].ExecutionID != expectedExecutionID {
		t.Errorf("StartAsync executionID = %q, want %q", fakeClient.StartAsyncCalls[0].ExecutionID, expectedExecutionID)
	}

	var updatedRun v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun); err != nil {
		t.Fatalf("get run after turn 2: %v", err)
	}
	if updatedRun.Status.Evals[0].Phase != v1alpha1.EvalPhaseRunning {
		t.Fatalf("expected Running after turn 2, got %s", updatedRun.Status.Evals[0].Phase)
	}
	if updatedRun.Status.Evals[0].ExecutionID != expectedExecutionID {
		t.Fatalf("ExecutionID = %q, want %q", updatedRun.Status.Evals[0].ExecutionID, expectedExecutionID)
	}

	// Turn 3: PollAsync returns AsyncTaskRunning -> keep Running, requeue after pollProgressInterval.
	result, err = reconciler.Reconcile(t.Context(), req)
	if err != nil {
		t.Fatalf("turn 3 error: %v", err)
	}
	if result.RequeueAfter != pollInterval {
		t.Errorf("turn 3 RequeueAfter = %v, want %v", result.RequeueAfter, pollInterval)
	}
	if len(fakeClient.PollAsyncCalls) != 1 || fakeClient.PollAsyncCalls[0] != expectedExecutionID {
		t.Errorf("unexpected PollAsync calls: %v", fakeClient.PollAsyncCalls)
	}
	if err := kubeClient.List(t.Context(), &sandboxList, client.InNamespace("eval-runner-sandbox")); err != nil || len(sandboxList.Items) != 1 {
		t.Fatalf("expected sandbox preserved while running, got %d (err=%v)", len(sandboxList.Items), err)
	}

	// Turn 4: PollAsync returns AsyncTaskCompleted (exit 0) -> finalize artifact, mark Completed, clear ExecutionID, delete sandbox.
	fakeClient.SetAsyncTaskStatus(expectedExecutionID, sandboxclient.AsyncTaskStatus{
		State:    sandboxclient.AsyncTaskCompleted,
		ExitCode: 0,
	})
	result, err = reconciler.Reconcile(t.Context(), req)
	if err != nil {
		t.Fatalf("turn 4 error: %v", err)
	}
	if !result.Requeue {
		t.Errorf("turn 4 expected Requeue=true, got %+v", result)
	}
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun); err != nil {
		t.Fatalf("get run after turn 4: %v", err)
	}
	task := updatedRun.Status.Evals[0]
	if task.Phase != v1alpha1.EvalPhaseCompleted {
		t.Errorf("expected Completed, got %s (message=%q)", task.Phase, task.Message)
	}
	if task.ExecutionID != "" {
		t.Errorf("expected ExecutionID cleared, got %q", task.ExecutionID)
	}
	if task.Samples != 1 || task.Successes != 1 || task.LogPath == "" {
		t.Errorf("unexpected task stats/logPath: samples=%d successes=%d logPath=%q", task.Samples, task.Successes, task.LogPath)
	}
	if err := kubeClient.List(t.Context(), &sandboxList, client.InNamespace("eval-runner-sandbox")); err != nil || len(sandboxList.Items) != 0 {
		t.Errorf("expected sandbox deleted on completion, got %d (err=%v)", len(sandboxList.Items), err)
	}
}

func TestReconcileAsyncSandboxTask_StartAlreadyExistsIsIdempotent(t *testing.T) {
	scheme := setupScheme(t)
	manifest := &v1alpha1.Manifest{
		Evals: []v1alpha1.ManifestEval{{
			ID:        "task-idempotent",
			Image:     "custom-task-image:v1",
			Command:   []string{"run-eval"},
			Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
		}},
	}
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-async-idempotent", Namespace: "eval-runner"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "c1"}, Model: "mockllm/model"},
		Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	expectedExecutionID := asyncTaskExecutionID(run.Name, v1alpha1.EvalStatus{ID: "task-idempotent", Restarts: 0})
	fakeClient := &sandboxclient.FakeClient{}
	fakeClient.SetAsyncTaskStatus(expectedExecutionID, sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskRunning})

	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    fakeClient,
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 1 error: %v", err)
	}
	var sandboxList sandboxv1beta1.SandboxList
	_ = kubeClient.List(t.Context(), &sandboxList, client.InNamespace("eval-runner-sandbox"))
	createReadySandboxPod(t, kubeClient, sandboxList.Items[0].Name, "10.244.1.11")

	// StartAsync hits ErrAsyncTaskAlreadyExists on FakeClient -> treated as idempotent success.
	result, err := reconciler.Reconcile(t.Context(), req)
	if err != nil {
		t.Fatalf("turn 2 error: %v", err)
	}
	if !result.Requeue {
		t.Errorf("expected Requeue=true, got %+v", result)
	}
	var updatedRun v1alpha1.Run
	_ = kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun)
	if updatedRun.Status.Evals[0].Phase != v1alpha1.EvalPhaseRunning {
		t.Errorf("expected Running, got %s", updatedRun.Status.Evals[0].Phase)
	}
	if updatedRun.Status.Evals[0].ExecutionID != expectedExecutionID {
		t.Errorf("ExecutionID = %q, want %q", updatedRun.Status.Evals[0].ExecutionID, expectedExecutionID)
	}
}

func TestReconcileAsyncSandboxTask_NonZeroExitBoundedStderr(t *testing.T) {
	scheme := setupScheme(t)
	manifest := &v1alpha1.Manifest{
		Evals: []v1alpha1.ManifestEval{{
			ID:        "task-nonzero",
			Image:     "custom-task-image:v1",
			Command:   []string{"run-eval"},
			Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
		}},
	}
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-async-nonzero", Namespace: "eval-runner"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "c1"}, Model: "mockllm/model"},
		Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	var stderrBuilder strings.Builder
	for i := 1; i <= 50; i++ {
		fmt.Fprintf(&stderrBuilder, "stderr line %d\n", i)
	}
	fakeClient := &sandboxclient.FakeClient{
		PollAsyncFn: func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error) {
			return &sandboxclient.AsyncTaskStatus{
				State:    sandboxclient.AsyncTaskCompleted,
				ExitCode: 7,
				Stderr:   stderrBuilder.String(),
			}, nil
		},
	}
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    fakeClient,
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	_, _ = reconciler.Reconcile(t.Context(), req)
	var sandboxList sandboxv1beta1.SandboxList
	_ = kubeClient.List(t.Context(), &sandboxList, client.InNamespace("eval-runner-sandbox"))
	createReadySandboxPod(t, kubeClient, sandboxList.Items[0].Name, "10.244.1.12")

	// Start then poll non-zero exit.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 2 error: %v", err)
	}
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 3 error: %v", err)
	}

	var updatedRun v1alpha1.Run
	_ = kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun)
	task := updatedRun.Status.Evals[0]
	if task.Phase != v1alpha1.EvalPhaseFailed {
		t.Fatalf("expected Failed, got %s", task.Phase)
	}
	if task.ExecutionID != "" {
		t.Errorf("expected ExecutionID cleared, got %q", task.ExecutionID)
	}
	if !strings.Contains(task.Message, "exit code 7") || !strings.Contains(task.Message, "stderr line 50") {
		t.Errorf("expected exit code and tail stderr, got %q", task.Message)
	}
	if strings.Contains(task.Message, "stderr line 1\n") {
		t.Errorf("expected stderr to be bounded to tail lines, got %q", task.Message)
	}
	_ = kubeClient.List(t.Context(), &sandboxList, client.InNamespace("eval-runner-sandbox"))
	if len(sandboxList.Items) != 0 {
		t.Errorf("expected sandbox deleted after non-zero exit, found %d", len(sandboxList.Items))
	}
}

func TestReconcileAsyncSandboxTask_NotFoundAndPollErrors(t *testing.T) {
	scheme := setupScheme(t)

	testCases := []struct {
		name                string
		initialFailures     int
		pollFn              func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error)
		wantPhase           v1alpha1.EvalPhase
		wantRestarts        int
		wantFailureAttempts int
		wantSubstring       string
	}{
		{
			name:            "AsyncTaskNotFound retries within bound",
			initialFailures: 0,
			pollFn: func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error) {
				return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskNotFound}, nil
			},
			wantPhase:           v1alpha1.EvalPhasePending,
			wantRestarts:        1,
			wantFailureAttempts: 1,
			wantSubstring:       "not found in sandbox",
		},
		{
			name:            "AsyncTaskNotFound fails terminally at max attempts",
			initialFailures: maxTaskAttempts - 1,
			pollFn: func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error) {
				return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskNotFound}, nil
			},
			wantPhase:           v1alpha1.EvalPhaseFailed,
			wantRestarts:        0,
			wantFailureAttempts: maxTaskAttempts,
			wantSubstring:       "failed after 3 attempts",
		},
		{
			name:            "Transient poll error retries within bound",
			initialFailures: 0,
			pollFn: func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error) {
				return nil, status.Error(codes.Unavailable, "sandboxd disconnected")
			},
			wantPhase:           v1alpha1.EvalPhasePending,
			wantRestarts:        1,
			wantFailureAttempts: 1,
			wantSubstring:       "sandboxd disconnected",
		},
		{
			name:            "Unauthenticated poll error fails immediately without infra retry",
			initialFailures: 0,
			pollFn: func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error) {
				return nil, status.Error(codes.Unauthenticated, "invalid token")
			},
			wantPhase:           v1alpha1.EvalPhaseFailed,
			wantRestarts:        0,
			wantFailureAttempts: 0,
			wantSubstring:       "unauthenticated",
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			manifest := &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{{
					ID:        "task-poll-err",
					Image:     "custom-task-image:v1",
					Command:   []string{"run-eval"},
					Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				}},
			}
			startedAt := metav1.NewTime(time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC))
			run := &v1alpha1.Run{
				ObjectMeta: metav1.ObjectMeta{Name: "run-async-poll-err", Namespace: "eval-runner"},
				Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "c1"}, Model: "mockllm/model"},
				Status: v1alpha1.RunStatus{
					Phase: v1alpha1.RunPhaseRunning,
					Evals: []v1alpha1.EvalStatus{{
						ID:              "task-poll-err",
						Phase:           v1alpha1.EvalPhaseRunning,
						StartedAt:       &startedAt,
						ExecutionID:     "exec-attempt-0",
						FailureAttempts: testCase.initialFailures,
					}},
				},
			}
			sandboxName := discovery.EvalSandboxNameForRun(run.Name, "task-poll-err")
			sandbox := &sandboxv1beta1.Sandbox{
				ObjectMeta: metav1.ObjectMeta{
					Name:      sandboxName,
					Namespace: "eval-runner-sandbox",
					Labels: map[string]string{
						discovery.LabelRunName:      run.Name,
						discovery.LabelRunNamespace: run.Namespace,
					},
					Annotations: map[string]string{
						discovery.AnnotationEvalID:             "task-poll-err",
						discovery.AnnotationControllerInstance: "controller-1",
					},
				},
			}
			kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run, sandbox).WithStatusSubresource(run).Build()
			createReadySandboxPod(t, kubeClient, sandboxName, "10.244.1.13")

			fakeClient := &sandboxclient.FakeClient{PollAsyncFn: testCase.pollFn}
			reconciler := &RunReconciler{
				Client:           kubeClient,
				Scheme:           scheme,
				InstanceID:       "controller-1",
				SandboxNamespace: "eval-runner-sandbox",
				SandboxClient:    fakeClient,
				Now:              func() time.Time { return startedAt.Add(5 * time.Second) },
			}
			reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
			req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

			if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
				t.Fatalf("reconcile error: %v", err)
			}

			var updatedRun v1alpha1.Run
			_ = kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun)
			task := updatedRun.Status.Evals[0]
			if task.Phase != testCase.wantPhase {
				t.Errorf("Phase = %s, want %s (message=%q, restartReason=%q)", task.Phase, testCase.wantPhase, task.Message, task.RestartReason)
			}
			if task.ExecutionID != "" {
				t.Errorf("expected ExecutionID cleared, got %q", task.ExecutionID)
			}
			if task.Restarts != testCase.wantRestarts {
				t.Errorf("Restarts = %d, want %d", task.Restarts, testCase.wantRestarts)
			}
			if task.FailureAttempts != testCase.wantFailureAttempts {
				t.Errorf("FailureAttempts = %d, want %d", task.FailureAttempts, testCase.wantFailureAttempts)
			}
			gotText := task.Message + " " + task.RestartReason
			if !strings.Contains(gotText, testCase.wantSubstring) {
				t.Errorf("expected message/restartReason to contain %q, got %q", testCase.wantSubstring, gotText)
			}
			var sandboxList sandboxv1beta1.SandboxList
			_ = kubeClient.List(t.Context(), &sandboxList, client.InNamespace("eval-runner-sandbox"))
			if len(sandboxList.Items) != 0 {
				t.Errorf("expected sandbox deleted, found %d", len(sandboxList.Items))
			}
		})
	}
}

func TestReconcileAsyncSandboxTask_TimeoutFailsWithoutPolling(t *testing.T) {
	scheme := setupScheme(t)
	timeoutSeconds := 10
	manifest := &v1alpha1.Manifest{
		Evals: []v1alpha1.ManifestEval{{
			ID:             "task-timeout",
			Image:          "custom-task-image:v1",
			Command:        []string{"sleep", "60"},
			Resources:      []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			TimeoutSeconds: &timeoutSeconds,
		}},
	}
	currentTime := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-async-timeout", Namespace: "eval-runner"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "c1"}, Model: "mockllm/model"},
		Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	fakeClient := &sandboxclient.FakeClient{}
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    fakeClient,
		Now:              func() time.Time { return currentTime },
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	// Turn 1: create sandbox.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 1 error: %v", err)
	}
	var sandboxList sandboxv1beta1.SandboxList
	_ = kubeClient.List(t.Context(), &sandboxList, client.InNamespace("eval-runner-sandbox"))
	createReadySandboxPod(t, kubeClient, sandboxList.Items[0].Name, "10.244.1.14")

	// Turn 2: StartAsync.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 2 error: %v", err)
	}

	// Turn 3: Before timeout -> polls running.
	currentTime = currentTime.Add(5 * time.Second)
	result, err := reconciler.Reconcile(t.Context(), req)
	if err != nil {
		t.Fatalf("turn 3 error: %v", err)
	}
	if result.RequeueAfter != reconciler.pollProgressInterval() {
		t.Errorf("expected RequeueAfter %v, got %v", reconciler.pollProgressInterval(), result.RequeueAfter)
	}
	if len(fakeClient.PollAsyncCalls) != 1 {
		t.Fatalf("expected 1 PollAsync call before timeout, got %d", len(fakeClient.PollAsyncCalls))
	}

	// Turn 4: Past timeout -> fails without calling PollAsync again, clears ExecutionID, deletes sandbox.
	currentTime = currentTime.Add(5 * time.Second)
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 4 error: %v", err)
	}
	if len(fakeClient.PollAsyncCalls) != 1 {
		t.Errorf("expected no extra PollAsync call after timeout, got %d", len(fakeClient.PollAsyncCalls))
	}
	var updatedRun v1alpha1.Run
	_ = kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun)
	task := updatedRun.Status.Evals[0]
	if task.Phase != v1alpha1.EvalPhaseFailed {
		t.Fatalf("expected Failed, got %s", task.Phase)
	}
	if task.ExecutionID != "" {
		t.Errorf("expected ExecutionID cleared on timeout, got %q", task.ExecutionID)
	}
	if task.Message != "step task command failed: sandbox did not report completion" {
		t.Errorf("unexpected timeout message %q", task.Message)
	}
	_ = kubeClient.List(t.Context(), &sandboxList, client.InNamespace("eval-runner-sandbox"))
	if len(sandboxList.Items) != 0 {
		t.Errorf("expected sandbox deleted on timeout, found %d", len(sandboxList.Items))
	}
}

func TestReconcileAsyncSandboxTask_ControllerRestartRecovery(t *testing.T) {
	scheme := setupScheme(t)
	manifest := &v1alpha1.Manifest{
		Evals: []v1alpha1.ManifestEval{{
			ID:        "task-restart-recover",
			Image:     "custom-task-image:v1",
			Command:   []string{"run-eval"},
			Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
		}},
	}
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-async-restart", Namespace: "eval-runner"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"}, Model: "mockllm/model"},
		Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	fakeClient := &sandboxclient.FakeClient{
		ReadFileFn: func(ctx context.Context, path string) ([]byte, error) {
			if path == "/out/results.json" {
				return []byte(`{"schemaVersion": 1, "samples": [{"id": "s1", "passed": true, "score": 1.0}]}`), nil
			}
			return nil, fmt.Errorf("unexpected file %q", path)
		},
	}
	sink := artifacts.NewInMemorySink()
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	// Controller instance 1 creates sandbox and calls StartAsync.
	controller1 := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		InstanceID:       "controller-1",
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    fakeClient,
		ArtifactSink:     sink,
	}
	controller1.SetCachedManifest(run.Namespace, run.Name, manifest)

	if _, err := controller1.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("controller1 turn 1 error: %v", err)
	}
	var sandboxList sandboxv1beta1.SandboxList
	_ = kubeClient.List(t.Context(), &sandboxList, client.InNamespace("eval-runner-sandbox"))
	createReadySandboxPod(t, kubeClient, sandboxList.Items[0].Name, "10.244.1.15")

	if _, err := controller1.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("controller1 turn 2 error: %v", err)
	}
	if len(fakeClient.StartAsyncCalls) != 1 {
		t.Fatalf("expected 1 StartAsync call from controller1, got %d", len(fakeClient.StartAsyncCalls))
	}
	executionID := fakeClient.StartAsyncCalls[0].ExecutionID

	// Simulate controller restart: fresh RunReconciler with a new InstanceID.
	pollInterval := 4 * time.Second
	controller2 := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		InstanceID:       "controller-2",
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    fakeClient,
		ArtifactSink:     sink,
		Config:           ClusterConfig{PollProgressInterval: pollInterval},
	}
	controller2.SetCachedManifest(run.Namespace, run.Name, manifest)

	// Turn 3 on controller2: healthy sandbox with ExecutionID resumes polling instead of restarting.
	result, err := controller2.Reconcile(t.Context(), req)
	if err != nil {
		t.Fatalf("controller2 turn 3 error: %v", err)
	}
	if result.RequeueAfter != pollInterval {
		t.Errorf("controller2 turn 3 RequeueAfter = %v, want %v", result.RequeueAfter, pollInterval)
	}
	if len(fakeClient.StartAsyncCalls) != 1 {
		t.Errorf("expected no new StartAsync calls after restart, got %d", len(fakeClient.StartAsyncCalls))
	}
	if len(fakeClient.PollAsyncCalls) != 1 || fakeClient.PollAsyncCalls[0] != executionID {
		t.Errorf("expected PollAsync(%q) after restart, got %v", executionID, fakeClient.PollAsyncCalls)
	}

	var midRun v1alpha1.Run
	_ = kubeClient.Get(t.Context(), req.NamespacedName, &midRun)
	if midRun.Status.Evals[0].Phase != v1alpha1.EvalPhaseRunning || midRun.Status.Evals[0].Restarts != 0 {
		t.Errorf("expected task Running with 0 restarts after controller restart, got phase=%s restarts=%d",
			midRun.Status.Evals[0].Phase, midRun.Status.Evals[0].Restarts)
	}

	// Turn 4 on controller2: async command completes -> marks Completed without restarting.
	fakeClient.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{
		State:    sandboxclient.AsyncTaskCompleted,
		ExitCode: 0,
	})
	if _, err := controller2.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("controller2 turn 4 error: %v", err)
	}

	var finalRun v1alpha1.Run
	_ = kubeClient.Get(t.Context(), req.NamespacedName, &finalRun)
	task := finalRun.Status.Evals[0]
	if task.Phase != v1alpha1.EvalPhaseCompleted {
		t.Errorf("expected Completed after restart recovery, got %s (msg=%q)", task.Phase, task.Message)
	}
	if task.Restarts != 0 {
		t.Errorf("expected 0 restarts after restart recovery, got %d", task.Restarts)
	}
	if task.ExecutionID != "" {
		t.Errorf("expected ExecutionID cleared on completion, got %q", task.ExecutionID)
	}
	_ = kubeClient.List(t.Context(), &sandboxList, client.InNamespace("eval-runner-sandbox"))
	if len(sandboxList.Items) != 0 {
		t.Errorf("expected sandbox deleted after completion, found %d", len(sandboxList.Items))
	}
}

func TestReconcileAsyncInspectTask_StartPollLiveProgressAndCompleted(t *testing.T) {
	scheme := setupScheme(t)
	limit := 5
	manifest := &v1alpha1.Manifest{
		Evals: []v1alpha1.ManifestEval{{
			ID:      "eval/docs",
			Spec:    "eval.py@docs",
			Workdir: "evals",
		}},
	}
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "async-inspect-run", Namespace: "eval-runner"},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "git://repo", Commit: "abc1234"},
			Model: "mockllm/model",
			Limit: &limit,
		},
		Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	makeLog := func(samples int, final bool) []byte {
		status := "started"
		if final {
			status = "success"
		}
		var items []string
		for i := 1; i <= samples; i++ {
			val := "C"
			if i == 4 {
				val = "I"
			}
			items = append(items, fmt.Sprintf(`{"id": %d, "scores": {"choice": {"value": %q}}}`, i, val))
		}
		return []byte(fmt.Sprintf(`{
			"version": 2,
			"status": %q,
			"eval": {"task": "eval/docs", "scorers": [{"name": "choice"}], "dataset": {"samples": 5}},
			"samples": [%s]
		}`, status, strings.Join(items, ",")))
	}

	currentLog := makeLog(2, false)
	lsCalls := 0
	fakeClient := &sandboxclient.FakeClient{
		ExecFn: func(call int, ctx context.Context, cfg sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
			if len(cfg.Command) > 0 && cfg.Command[0] == "ls" {
				lsCalls++
				return &sandboxclient.ExecuteResult{ExitCode: 0, Stdout: "2026-12-02_docs.json\n"}, nil
			}
			return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
		},
		ReadFileFn: func(ctx context.Context, path string) ([]byte, error) {
			if path == "/out/2026-12-02_docs.json" {
				return currentLog, nil
			}
			return nil, fmt.Errorf("unexpected file %q", path)
		},
	}

	startTime := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	currentTime := startTime
	pollInterval := 5 * time.Second
	sink := artifacts.NewInMemorySink()
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		InstanceID:       "controller-1",
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    fakeClient,
		ArtifactSink:     sink,
		Now:              func() time.Time { return currentTime },
		Config:           ClusterConfig{PollProgressInterval: pollInterval},
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	// Turn 1: create sandbox and transition task Pending -> Running.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 1 error: %v", err)
	}
	var sandboxList sandboxv1beta1.SandboxList
	_ = kubeClient.List(t.Context(), &sandboxList, client.InNamespace("eval-runner-sandbox"))
	if len(sandboxList.Items) != 1 {
		t.Fatalf("expected 1 sandbox created, got %d", len(sandboxList.Items))
	}
	createReadySandboxPod(t, kubeClient, sandboxList.Items[0].Name, "10.244.1.20")

	// Turn 2: clone/checkout repo, call StartAsync with inspect eval, persist ExecutionID, keep sandbox.
	result, err := reconciler.Reconcile(t.Context(), req)
	if err != nil {
		t.Fatalf("turn 2 error: %v", err)
	}
	if !result.Requeue {
		t.Errorf("turn 2 expected Requeue=true, got %+v", result)
	}
	if len(fakeClient.StartAsyncCalls) != 1 {
		t.Fatalf("expected 1 StartAsync call, got %d", len(fakeClient.StartAsyncCalls))
	}
	if len(fakeClient.PollAsyncCalls) != 0 {
		t.Errorf("expected 0 PollAsync calls on start turn, got %d", len(fakeClient.PollAsyncCalls))
	}
	startCall := fakeClient.StartAsyncCalls[0]
	if len(startCall.Config.Command) < 2 || startCall.Config.Command[0] != "inspect" || startCall.Config.Command[1] != "eval" {
		t.Errorf("expected inspect eval command in StartAsync, got %v", startCall.Config.Command)
	}
	if startCall.Config.Cwd != "repo/evals" {
		t.Errorf("expected StartAsync cwd repo/evals, got %q", startCall.Config.Cwd)
	}

	var updatedRun v1alpha1.Run
	_ = kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun)
	task := updatedRun.Status.Evals[0]
	if task.Phase != v1alpha1.EvalPhaseRunning {
		t.Fatalf("expected task Running after StartAsync, got %s", task.Phase)
	}
	if task.ExecutionID != startCall.ExecutionID || task.ExecutionID == "" {
		t.Fatalf("expected ExecutionID %q persisted on TaskStatus, got %q", startCall.ExecutionID, task.ExecutionID)
	}

	// Turn 3 (2s elapsed < 5s write floor): PollAsync reports Running; no /out poll yet; RequeueAfter == pollInterval.
	currentTime = startTime.Add(2 * time.Second)
	result, err = reconciler.Reconcile(t.Context(), req)
	if err != nil {
		t.Fatalf("turn 3 error: %v", err)
	}
	if result.RequeueAfter != pollInterval || result.Requeue {
		t.Errorf("turn 3 expected RequeueAfter=%v (Requeue=false), got %+v", pollInterval, result)
	}
	if lsCalls != 0 {
		t.Errorf("expected 0 ls /out calls before write floor elapsed, got %d", lsCalls)
	}

	// Turn 4 (5s elapsed >= write floor): PollAsync reports Running; live progress updates SamplesDone=2 and still returns RequeueAfter.
	currentTime = startTime.Add(5 * time.Second)
	result, err = reconciler.Reconcile(t.Context(), req)
	if err != nil {
		t.Fatalf("turn 4 error: %v", err)
	}
	if result.RequeueAfter != pollInterval || result.Requeue {
		t.Errorf("turn 4 expected RequeueAfter=%v (Requeue=false) after progress update, got %+v", pollInterval, result)
	}
	_ = kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun)
	task = updatedRun.Status.Evals[0]
	if task.Phase != v1alpha1.EvalPhaseRunning {
		t.Fatalf("turn 4 expected task Running, got %s", task.Phase)
	}
	if task.SamplesDone != 2 || task.SamplesPlanned != 5 || task.LastProgressAt == nil {
		t.Errorf("turn 4 expected SamplesDone=2 SamplesPlanned=5 LastProgressAt!=nil, got %d/%d (%v)",
			task.SamplesDone, task.SamplesPlanned, task.LastProgressAt)
	}
	if task.ExecutionID != startCall.ExecutionID {
		t.Errorf("turn 4 expected ExecutionID preserved, got %q", task.ExecutionID)
	}
	_ = kubeClient.List(t.Context(), &sandboxList, client.InNamespace("eval-runner-sandbox"))
	if len(sandboxList.Items) != 1 {
		t.Errorf("turn 4 expected sandbox preserved while running, found %d", len(sandboxList.Items))
	}

	// Turn 5 (10s elapsed): log advances to 4 samples -> SamplesDone=4.
	currentTime = startTime.Add(10 * time.Second)
	currentLog = makeLog(4, false)
	result, err = reconciler.Reconcile(t.Context(), req)
	if err != nil {
		t.Fatalf("turn 5 error: %v", err)
	}
	if result.RequeueAfter != pollInterval {
		t.Errorf("turn 5 expected RequeueAfter=%v, got %+v", pollInterval, result)
	}
	_ = kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun)
	if updatedRun.Status.Evals[0].SamplesDone != 4 {
		t.Errorf("turn 5 expected SamplesDone=4, got %d", updatedRun.Status.Evals[0].SamplesDone)
	}

	// Turn 6: async inspect eval completes with exit code 0 -> harvests log, stores artifact, deletes sandbox.
	currentTime = startTime.Add(15 * time.Second)
	currentLog = makeLog(5, true)
	fakeClient.SetAsyncTaskStatus(startCall.ExecutionID, sandboxclient.AsyncTaskStatus{
		State:    sandboxclient.AsyncTaskCompleted,
		ExitCode: 0,
	})
	result, err = reconciler.Reconcile(t.Context(), req)
	if err != nil {
		t.Fatalf("turn 6 error: %v", err)
	}
	if !result.Requeue {
		t.Errorf("turn 6 expected Requeue=true after completion, got %+v", result)
	}

	_ = kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun)
	task = updatedRun.Status.Evals[0]
	if task.Phase != v1alpha1.EvalPhaseCompleted {
		t.Fatalf("turn 6 expected Completed, got %s (msg=%q)", task.Phase, task.Message)
	}
	if task.ExecutionID != "" {
		t.Errorf("expected ExecutionID cleared on completion, got %q", task.ExecutionID)
	}
	if task.Samples != 5 || task.Successes != 4 || task.SamplesDone != 5 {
		t.Errorf("expected 4/5 successes and SamplesDone=5, got %d/%d (SamplesDone=%d)",
			task.Successes, task.Samples, task.SamplesDone)
	}
	if task.LogPath == "" {
		t.Errorf("expected LogPath populated after artifact harvest")
	}
	_ = kubeClient.List(t.Context(), &sandboxList, client.InNamespace("eval-runner-sandbox"))
	if len(sandboxList.Items) != 0 {
		t.Errorf("expected sandbox deleted on completion, found %d", len(sandboxList.Items))
	}
}

func TestReconcileAsyncInspectTask_StartAsyncAlreadyExistsIsIdempotent(t *testing.T) {
	scheme := setupScheme(t)
	manifest := &v1alpha1.Manifest{
		Evals: []v1alpha1.ManifestEval{{
			ID:   "eval/idempotent",
			Spec: "eval.py@idem",
		}},
	}
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "async-inspect-idem", Namespace: "eval-runner"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "abc1234"}, Model: "mockllm/model"},
		Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	validLog := `{"version":2,"status":"success","eval":{"task":"eval/idempotent"},"samples":[{"id":1,"scores":{"choice":{"value":"C"}}}]}`
	fakeClient := &sandboxclient.FakeClient{
		InspectLog: []byte(validLog),
		StartAsyncFn: func(ctx context.Context, executionID string, cfg sandboxclient.ProcessConfig) error {
			return sandboxclient.ErrAsyncTaskAlreadyExists
		},
		PollAsyncFn: func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error) {
			return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0}, nil
		},
	}

	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    fakeClient,
		ArtifactSink:     artifacts.NewInMemorySink(),
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 1 error: %v", err)
	}
	var sandboxList sandboxv1beta1.SandboxList
	_ = kubeClient.List(t.Context(), &sandboxList, client.InNamespace("eval-runner-sandbox"))
	createReadySandboxPod(t, kubeClient, sandboxList.Items[0].Name, "10.244.1.21")

	// Turn 2: StartAsync returns ErrAsyncTaskAlreadyExists -> tolerated, ExecutionID persisted.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 2 error: %v", err)
	}
	var updatedRun v1alpha1.Run
	_ = kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun)
	if updatedRun.Status.Evals[0].Phase != v1alpha1.EvalPhaseRunning || updatedRun.Status.Evals[0].ExecutionID == "" {
		t.Fatalf("expected task Running with ExecutionID after AlreadyExists, got phase=%s execID=%q",
			updatedRun.Status.Evals[0].Phase, updatedRun.Status.Evals[0].ExecutionID)
	}

	// Turn 3: PollAsync reports Completed -> task completes cleanly.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 3 error: %v", err)
	}
	_ = kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun)
	if updatedRun.Status.Evals[0].Phase != v1alpha1.EvalPhaseCompleted {
		t.Fatalf("expected Completed on turn 3, got %s (msg=%q)", updatedRun.Status.Evals[0].Phase, updatedRun.Status.Evals[0].Message)
	}
}

func TestReconcileAsyncInspectTask_FailureModes(t *testing.T) {
	t.Run("NotFoundRestartsInFreshSandbox", func(t *testing.T) {
		scheme := setupScheme(t)
		manifest := &v1alpha1.Manifest{
			Evals: []v1alpha1.ManifestEval{{ID: "eval/notfound", Spec: "eval.py@nf"}},
		}
		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "async-inspect-nf", Namespace: "eval-runner"},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "abc1234"}, Model: "mockllm/model"},
			Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
		}
		fakeClient := &sandboxclient.FakeClient{
			PollAsyncFn: func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error) {
				return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskNotFound}, nil
			},
		}
		kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
		reconciler := &RunReconciler{
			Client:           kubeClient,
			Scheme:           scheme,
			SandboxNamespace: "eval-runner-sandbox",
			SandboxClient:    fakeClient,
		}
		reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
		req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

		_, _ = reconciler.Reconcile(t.Context(), req)
		var sandboxList sandboxv1beta1.SandboxList
		_ = kubeClient.List(t.Context(), &sandboxList, client.InNamespace("eval-runner-sandbox"))
		createReadySandboxPod(t, kubeClient, sandboxList.Items[0].Name, "10.244.1.22")

		// Turn 2: StartAsync.
		_, _ = reconciler.Reconcile(t.Context(), req)
		// Turn 3: PollAsync returns AsyncTaskNotFound -> restarts task in fresh sandbox.
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 3 error: %v", err)
		}
		var updatedRun v1alpha1.Run
		_ = kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun)
		task := updatedRun.Status.Evals[0]
		if task.Phase != v1alpha1.EvalPhasePending || task.Restarts != 1 || task.FailureAttempts != 1 {
			t.Fatalf("expected Pending with Restarts=1 FailureAttempts=1, got phase=%s restarts=%d failures=%d",
				task.Phase, task.Restarts, task.FailureAttempts)
		}
		if task.ExecutionID != "" {
			t.Errorf("expected ExecutionID cleared on restart, got %q", task.ExecutionID)
		}
		_ = kubeClient.List(t.Context(), &sandboxList, client.InNamespace("eval-runner-sandbox"))
		if len(sandboxList.Items) != 0 {
			t.Errorf("expected old sandbox deleted on restart, found %d", len(sandboxList.Items))
		}
	})

	t.Run("ExecutionDeadlineExceededCutsOff", func(t *testing.T) {
		scheme := setupScheme(t)
		now := time.Date(2026, 12, 2, 13, 0, 0, 0, time.UTC)
		deadline := metav1.NewTime(now.Add(10 * time.Second))
		manifest := &v1alpha1.Manifest{
			Evals: []v1alpha1.ManifestEval{{ID: "eval/deadline", Spec: "eval.py@dl"}},
		}
		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "async-inspect-dl", Namespace: "eval-runner"},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "abc1234"}, Model: "mockllm/model"},
			Status: v1alpha1.RunStatus{
				Phase:             v1alpha1.RunPhaseRunning,
				ExecutionDeadline: &deadline,
			},
		}
		fakeClient := &sandboxclient.FakeClient{}
		kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
		reconciler := &RunReconciler{
			Client:           kubeClient,
			Scheme:           scheme,
			SandboxNamespace: "eval-runner-sandbox",
			SandboxClient:    fakeClient,
			Now:              func() time.Time { return now },
		}
		reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
		req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

		_, _ = reconciler.Reconcile(t.Context(), req)
		var sandboxList sandboxv1beta1.SandboxList
		_ = kubeClient.List(t.Context(), &sandboxList, client.InNamespace("eval-runner-sandbox"))
		createReadySandboxPod(t, kubeClient, sandboxList.Items[0].Name, "10.244.1.23")

		// Turn 2: StartAsync while before deadline.
		_, _ = reconciler.Reconcile(t.Context(), req)

		// Advance past ExecutionDeadline and reconcile.
		now = now.Add(30 * time.Second)
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 3 error: %v", err)
		}
		var updatedRun v1alpha1.Run
		_ = kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun)
		task := updatedRun.Status.Evals[0]
		if task.Phase != v1alpha1.EvalPhaseFailed {
			t.Fatalf("expected Failed on deadline cutoff, got %s", task.Phase)
		}
		if task.ExecutionID != "" {
			t.Errorf("expected ExecutionID cleared on cutoff, got %q", task.ExecutionID)
		}
		if !strings.Contains(task.Message, "cut off by Run execution deadline") {
			t.Errorf("expected execution deadline cutoff message, got %q", task.Message)
		}
		_ = kubeClient.List(t.Context(), &sandboxList, client.InNamespace("eval-runner-sandbox"))
		if len(sandboxList.Items) != 0 {
			t.Errorf("expected sandbox deleted on deadline cutoff, found %d", len(sandboxList.Items))
		}
	})

	t.Run("UnauthenticatedPollFailsImmediately", func(t *testing.T) {
		scheme := setupScheme(t)
		manifest := &v1alpha1.Manifest{
			Evals: []v1alpha1.ManifestEval{{ID: "eval/unauth", Spec: "eval.py@unauth"}},
		}
		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "async-inspect-unauth", Namespace: "eval-runner"},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "abc1234"}, Model: "mockllm/model"},
			Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
		}
		fakeClient := &sandboxclient.FakeClient{
			PollAsyncFn: func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error) {
				return nil, status.Error(codes.Unauthenticated, "invalid token")
			},
		}
		kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
		reconciler := &RunReconciler{
			Client:           kubeClient,
			Scheme:           scheme,
			SandboxNamespace: "eval-runner-sandbox",
			SandboxClient:    fakeClient,
		}
		reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
		req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

		_, _ = reconciler.Reconcile(t.Context(), req)
		var sandboxList sandboxv1beta1.SandboxList
		_ = kubeClient.List(t.Context(), &sandboxList, client.InNamespace("eval-runner-sandbox"))
		createReadySandboxPod(t, kubeClient, sandboxList.Items[0].Name, "10.244.1.25")

		// Turn 2: StartAsync.
		_, _ = reconciler.Reconcile(t.Context(), req)
		// Turn 3: PollAsync returns Unauthenticated -> fails immediately without restarting.
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 3 error: %v", err)
		}
		var updatedRun v1alpha1.Run
		_ = kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun)
		task := updatedRun.Status.Evals[0]
		if task.Phase != v1alpha1.EvalPhaseFailed || task.Restarts != 0 {
			t.Fatalf("expected Failed with 0 restarts on unauthenticated poll, got phase=%s restarts=%d", task.Phase, task.Restarts)
		}
		if task.ExecutionID != "" {
			t.Errorf("expected ExecutionID cleared, got %q", task.ExecutionID)
		}
		if !strings.Contains(task.Message, "unauthenticated") {
			t.Errorf("expected unauthenticated in message, got %q", task.Message)
		}
	})
}

func TestReconcileAsyncInspectTask_ControllerRestartRecovery(t *testing.T) {
	scheme := setupScheme(t)
	limit := 2
	manifest := &v1alpha1.Manifest{
		Evals: []v1alpha1.ManifestEval{{
			ID:   "eval/restart-recover",
			Spec: "eval.py@recover",
		}},
	}
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "async-inspect-restart", Namespace: "eval-runner"},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "git://repo", Commit: "abc1234"},
			Model: "mockllm/model",
			Limit: &limit,
		},
		Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	midLog := `{"version":2,"status":"started","eval":{"task":"eval/restart-recover","dataset":{"samples":2}},"samples":[{"id":1,"scores":{"choice":{"value":"C"}}}]}`
	finalLog := `{"version":2,"status":"success","eval":{"task":"eval/restart-recover","dataset":{"samples":2}},"samples":[{"id":1,"scores":{"choice":{"value":"C"}}},{"id":2,"scores":{"choice":{"value":"C"}}}]}`
	currentLog := []byte(midLog)

	fakeClient := &sandboxclient.FakeClient{
		ExecFn: func(call int, ctx context.Context, cfg sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
			if len(cfg.Command) > 0 && cfg.Command[0] == "ls" {
				return &sandboxclient.ExecuteResult{ExitCode: 0, Stdout: "recover.json\n"}, nil
			}
			return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
		},
		ReadFileFn: func(ctx context.Context, path string) ([]byte, error) {
			if path == "/out/recover.json" {
				return currentLog, nil
			}
			return nil, fmt.Errorf("unexpected file %q", path)
		},
	}

	startTime := time.Date(2026, 12, 2, 14, 0, 0, 0, time.UTC)
	currentTime := startTime
	sink := artifacts.NewInMemorySink()
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	// Controller instance 1 creates sandbox and starts async inspect eval.
	controller1 := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		InstanceID:       "controller-1",
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    fakeClient,
		ArtifactSink:     sink,
		Now:              func() time.Time { return currentTime },
	}
	controller1.SetCachedManifest(run.Namespace, run.Name, manifest)

	if _, err := controller1.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("controller1 turn 1 error: %v", err)
	}
	var sandboxList sandboxv1beta1.SandboxList
	_ = kubeClient.List(t.Context(), &sandboxList, client.InNamespace("eval-runner-sandbox"))
	createReadySandboxPod(t, kubeClient, sandboxList.Items[0].Name, "10.244.1.24")

	if _, err := controller1.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("controller1 turn 2 error: %v", err)
	}
	if len(fakeClient.StartAsyncCalls) != 1 {
		t.Fatalf("expected 1 StartAsync call from controller1, got %d", len(fakeClient.StartAsyncCalls))
	}
	executionID := fakeClient.StartAsyncCalls[0].ExecutionID

	// Simulate controller restart with a new InstanceID.
	pollInterval := 4 * time.Second
	controller2 := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		InstanceID:       "controller-2",
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    fakeClient,
		ArtifactSink:     sink,
		Now:              func() time.Time { return currentTime },
		Config:           ClusterConfig{PollProgressInterval: pollInterval},
	}
	controller2.SetCachedManifest(run.Namespace, run.Name, manifest)

	// Turn 3 on controller2 (after write floor): resumes polling existing ExecutionID and updates live progress.
	currentTime = startTime.Add(5 * time.Second)
	result, err := controller2.Reconcile(t.Context(), req)
	if err != nil {
		t.Fatalf("controller2 turn 3 error: %v", err)
	}
	if result.RequeueAfter != pollInterval {
		t.Errorf("controller2 turn 3 RequeueAfter = %v, want %v", result.RequeueAfter, pollInterval)
	}
	if len(fakeClient.StartAsyncCalls) != 1 {
		t.Errorf("expected no new StartAsync calls after restart, got %d", len(fakeClient.StartAsyncCalls))
	}
	if len(fakeClient.PollAsyncCalls) != 1 || fakeClient.PollAsyncCalls[0] != executionID {
		t.Errorf("expected PollAsync(%q) after restart, got %v", executionID, fakeClient.PollAsyncCalls)
	}

	var midRun v1alpha1.Run
	_ = kubeClient.Get(t.Context(), req.NamespacedName, &midRun)
	if midRun.Status.Evals[0].Phase != v1alpha1.EvalPhaseRunning || midRun.Status.Evals[0].Restarts != 0 {
		t.Errorf("expected task Running with 0 restarts after controller restart, got phase=%s restarts=%d",
			midRun.Status.Evals[0].Phase, midRun.Status.Evals[0].Restarts)
	}
	if midRun.Status.Evals[0].SamplesDone != 1 {
		t.Errorf("expected live SamplesDone=1 after restart resume, got %d", midRun.Status.Evals[0].SamplesDone)
	}

	// Turn 4 on controller2: inspect eval finishes -> completes cleanly without restarting.
	currentLog = []byte(finalLog)
	fakeClient.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{
		State:    sandboxclient.AsyncTaskCompleted,
		ExitCode: 0,
	})
	if _, err := controller2.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("controller2 turn 4 error: %v", err)
	}

	var finalRun v1alpha1.Run
	_ = kubeClient.Get(t.Context(), req.NamespacedName, &finalRun)
	task := finalRun.Status.Evals[0]
	if task.Phase != v1alpha1.EvalPhaseCompleted {
		t.Fatalf("expected Completed after restart recovery, got %s (msg=%q)", task.Phase, task.Message)
	}
	if task.Restarts != 0 {
		t.Errorf("expected 0 restarts, got %d", task.Restarts)
	}
	if task.ExecutionID != "" {
		t.Errorf("expected ExecutionID cleared, got %q", task.ExecutionID)
	}
	if task.Samples != 2 || task.Successes != 2 {
		t.Errorf("expected 2/2 samples, got %d/%d", task.Successes, task.Samples)
	}
	_ = kubeClient.List(t.Context(), &sandboxList, client.InNamespace("eval-runner-sandbox"))
	if len(sandboxList.Items) != 0 {
		t.Errorf("expected sandbox deleted after completion, found %d", len(sandboxList.Items))
	}
}

func TestReconcileAsyncInspectTask_DoesNotBlockOtherAsyncTasksInSameRun(t *testing.T) {
	scheme := setupScheme(t)
	limit := 2
	manifest := &v1alpha1.Manifest{
		Evals: []v1alpha1.ManifestEval{
			{
				ID:   "inspect-slow",
				Spec: "eval.py@slow",
			},
			{
				ID:        "sandbox-fast",
				Image:     "test-image:latest",
				Command:   []string{"/bin/sh", "-c", "echo done"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
		},
	}
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "mixed-async-run", Namespace: "eval-runner"},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "git://repo", Commit: "abc1234"},
			Model: "mockllm/model",
			Limit: &limit,
		},
		Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	midInspectLog := `{"version":2,"status":"started","eval":{"task":"inspect-slow","dataset":{"samples":2}},"samples":[{"id":1,"scores":{"choice":{"value":"C"}}}]}`
	finalInspectLog := `{"version":2,"status":"success","eval":{"task":"inspect-slow","dataset":{"samples":2}},"samples":[{"id":1,"scores":{"choice":{"value":"C"}}},{"id":2,"scores":{"choice":{"value":"C"}}}]}`
	currentInspectLog := []byte(midInspectLog)

	fakeClient := &sandboxclient.FakeClient{
		ExecFn: func(call int, ctx context.Context, cfg sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
			if len(cfg.Command) > 0 && cfg.Command[0] == "ls" {
				return &sandboxclient.ExecuteResult{ExitCode: 0, Stdout: "slow.json\n"}, nil
			}
			return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
		},
		ReadFileFn: func(ctx context.Context, path string) ([]byte, error) {
			switch path {
			case "/out/slow.json":
				return currentInspectLog, nil
			case "/out/results.json":
				return []byte(`{"schemaVersion": 1, "samples": [{"id": "s1", "passed": true, "score": 1.0}]}`), nil
			default:
				return nil, fmt.Errorf("unexpected file %q", path)
			}
		},
	}

	startTime := time.Date(2026, 12, 2, 15, 0, 0, 0, time.UTC)
	currentTime := startTime
	pollInterval := 5 * time.Second
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		InstanceID:       "controller-1",
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    fakeClient,
		ArtifactSink:     artifacts.NewInMemorySink(),
		Now:              func() time.Time { return currentTime },
		Config:           ClusterConfig{PollProgressInterval: pollInterval},
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	// Turn 1: create sandboxes for both tasks.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 1 error: %v", err)
	}
	var sandboxList sandboxv1beta1.SandboxList
	_ = kubeClient.List(t.Context(), &sandboxList, client.InNamespace("eval-runner-sandbox"))
	if len(sandboxList.Items) != 2 {
		t.Fatalf("expected 2 sandboxes created, got %d", len(sandboxList.Items))
	}
	for i, sb := range sandboxList.Items {
		createReadySandboxPod(t, kubeClient, sb.Name, fmt.Sprintf("10.244.1.%d", 30+i))
	}

	// Turn 2: both inspect-slow and sandbox-fast call StartAsync in the same non-blocking reconcile.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 2 error: %v", err)
	}
	if len(fakeClient.StartAsyncCalls) != 2 {
		t.Fatalf("expected 2 StartAsync calls, got %d", len(fakeClient.StartAsyncCalls))
	}

	var midRun v1alpha1.Run
	_ = kubeClient.Get(t.Context(), req.NamespacedName, &midRun)
	execIDs := make(map[string]string, 2)
	for _, task := range midRun.Status.Evals {
		if task.ExecutionID == "" {
			t.Fatalf("expected ExecutionID persisted for task %q", task.ID)
		}
		execIDs[task.ID] = task.ExecutionID
	}

	// Turn 3: sandbox-fast completes while inspect-slow is still running with 1/2 samples.
	currentTime = startTime.Add(6 * time.Second)
	fakeClient.SetAsyncTaskStatus(execIDs["sandbox-fast"], sandboxclient.AsyncTaskStatus{
		State:    sandboxclient.AsyncTaskCompleted,
		ExitCode: 0,
	})
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 3 error: %v", err)
	}

	_ = kubeClient.Get(t.Context(), req.NamespacedName, &midRun)
	tasksByID := make(map[string]v1alpha1.EvalStatus, 2)
	for _, task := range midRun.Status.Evals {
		tasksByID[task.ID] = task
	}
	if tasksByID["sandbox-fast"].Phase != v1alpha1.EvalPhaseCompleted {
		t.Fatalf("expected sandbox-fast Completed while inspect-slow is still running, got %s", tasksByID["sandbox-fast"].Phase)
	}
	if tasksByID["inspect-slow"].Phase != v1alpha1.EvalPhaseRunning {
		t.Fatalf("expected inspect-slow still Running, got %s", tasksByID["inspect-slow"].Phase)
	}
	if tasksByID["inspect-slow"].SamplesDone != 1 {
		t.Errorf("expected inspect-slow live progress SamplesDone=1 on same turn sandbox-fast completed, got %d", tasksByID["inspect-slow"].SamplesDone)
	}
	// Only sandbox-fast's sandbox should be deleted; inspect-slow's sandbox stays alive.
	_ = kubeClient.List(t.Context(), &sandboxList, client.InNamespace("eval-runner-sandbox"))
	if len(sandboxList.Items) != 1 || sandboxList.Items[0].Annotations[discovery.AnnotationEvalID] != "inspect-slow" {
		t.Fatalf("expected only inspect-slow sandbox remaining, got %d sandboxes", len(sandboxList.Items))
	}

	// Turn 4: inspect-slow completes -> both tasks Completed; Turn 5: Run Completed.
	currentTime = startTime.Add(12 * time.Second)
	currentInspectLog = []byte(finalInspectLog)
	fakeClient.SetAsyncTaskStatus(execIDs["inspect-slow"], sandboxclient.AsyncTaskStatus{
		State:    sandboxclient.AsyncTaskCompleted,
		ExitCode: 0,
	})
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 4 error: %v", err)
	}
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 5 error: %v", err)
	}

	var finalRun v1alpha1.Run
	_ = kubeClient.Get(t.Context(), req.NamespacedName, &finalRun)
	if finalRun.Status.Phase != v1alpha1.RunPhaseCompleted {
		t.Fatalf("expected Run Completed, got %s (msg=%q)", finalRun.Status.Phase, finalRun.Status.Message)
	}
	_ = kubeClient.List(t.Context(), &sandboxList, client.InNamespace("eval-runner-sandbox"))
	if len(sandboxList.Items) != 0 {
		t.Errorf("expected all sandboxes deleted, found %d", len(sandboxList.Items))
	}
}

func TestRunReconciler_MaxConcurrentReconciles(t *testing.T) {
	if runControllerMaxConcurrentReconciles != 16 {
		t.Fatalf("runControllerMaxConcurrentReconciles = %d, want 16", runControllerMaxConcurrentReconciles)
	}
}
