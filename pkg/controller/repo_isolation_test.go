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
	"os"
	"slices"
	"testing"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
)

func sandboxHasInitContainer(sandbox *sandboxv1beta1.Sandbox, name string) bool {
	for _, initContainer := range sandbox.Spec.PodTemplate.Spec.InitContainers {
		if initContainer.Name == name {
			return true
		}
	}
	return false
}

func TestResolveSandboxWorkingDir(t *testing.T) {
	runWithRepo := &v1alpha1.Run{
		Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://example.com/repo.git"}},
	}
	runWithoutRepo := &v1alpha1.Run{}
	detectingClient := &sandboxclient.FakeClient{
		ExecFn: func(_ int, _ context.Context, config sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
			if len(config.Command) == 3 && config.Command[2] == detectContainerWorkdirCommand {
				return &sandboxclient.ExecuteResult{ExitCode: 0, Stdout: "/app\n"}, nil
			}
			return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
		},
	}

	testCases := []struct {
		name          string
		run           *v1alpha1.Run
		repoCheckout  v1alpha1.ManifestRepoCheckoutMode
		workdir       string
		phase         evalExecutionPhase
		sandboxClient sandboxclient.Client
		want          string
	}{
		{
			name:         "explicit absolute workdir wins",
			run:          runWithRepo,
			repoCheckout: v1alpha1.RepoCheckoutAlways,
			workdir:      "/app",
			phase:        evalPhaseAgent,
			want:         "/app",
		},
		{
			name:         "explicit container /workspace workdir wins",
			run:          runWithRepo,
			repoCheckout: v1alpha1.RepoCheckoutVerifyOnly,
			workdir:      "/workspace",
			phase:        evalPhaseAgent,
			want:         "/workspace",
		},
		{
			name:         "relative workdir with repo resolves under repo",
			run:          runWithRepo,
			repoCheckout: v1alpha1.RepoCheckoutAlways,
			workdir:      "evals/sub",
			phase:        evalPhaseAgent,
			want:         "repo/evals/sub",
		},
		{
			name:         "relative workdir without repo resolves under SandboxWorkspaceRoot",
			run:          runWithoutRepo,
			repoCheckout: v1alpha1.RepoCheckoutAlways,
			workdir:      "evals/sub",
			phase:        evalPhaseCommand,
			want:         discovery.SandboxWorkspaceRoot + "/evals/sub",
		},
		{
			name:         "empty workdir with always defaults to repo",
			run:          runWithRepo,
			repoCheckout: v1alpha1.RepoCheckoutAlways,
			phase:        evalPhaseAgent,
			want:         "repo",
		},
		{
			name:          "empty workdir during verify-only agent phase detects container WORKDIR",
			run:           runWithRepo,
			repoCheckout:  v1alpha1.RepoCheckoutVerifyOnly,
			phase:         evalPhaseAgent,
			sandboxClient: detectingClient,
			want:          "/app",
		},
		{
			name:         "empty workdir during verify-only prepare and verify phases uses repo",
			run:          runWithRepo,
			repoCheckout: v1alpha1.RepoCheckoutVerifyOnly,
			phase:        evalPhaseVerify,
			want:         "repo",
		},
		{
			name:          "empty workdir with repoCheckout none detects container WORKDIR",
			run:           runWithRepo,
			repoCheckout:  v1alpha1.RepoCheckoutNone,
			phase:         evalPhaseCommand,
			sandboxClient: detectingClient,
			want:          "/app",
		},
		{
			name:         "container WORKDIR detection falls back to SandboxWorkspaceRoot when unavailable",
			run:          runWithoutRepo,
			repoCheckout: v1alpha1.RepoCheckoutAlways,
			phase:        evalPhaseAgent,
			want:         discovery.SandboxWorkspaceRoot,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			got := resolveSandboxWorkingDir(t.Context(), testCase.run, testCase.repoCheckout, testCase.workdir, testCase.phase, testCase.sandboxClient)
			if got != testCase.want {
				t.Errorf("resolveSandboxWorkingDir() = %q, want %q", got, testCase.want)
			}
		})
	}
}

func TestBuildSandbox_RepoCheckoutNone(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "run-no-checkout",
			Namespace: "eval-runner",
			UID:       types.UID("run-uid-no-checkout"),
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{URL: "https://example.com/bench.git", Commit: "commit4"},
		},
	}
	reconciler := &RunReconciler{
		InstanceID:       "controller-1",
		SandboxNamespace: "eval-runner-sandbox",
	}

	noneEval := v1alpha1.ManifestEval{
		ID:           "img-only",
		Spec:         "img-only",
		Image:        "tb:v1",
		Workdir:      "/app",
		RepoCheckout: v1alpha1.RepoCheckoutNone,
		Command:      []string{"pytest"},
		Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
	}
	if sandboxHasInitContainer(reconciler.buildPendingTaskSandbox(run, nil, v1alpha1.EvalStatus{ID: noneEval.ID}, &noneEval, "sandbox-none", "token"), "checkout-repo") {
		t.Errorf("expected checkout-repo initContainer to be omitted when repoCheckout=none")
	}

	alwaysEval := noneEval
	alwaysEval.RepoCheckout = v1alpha1.RepoCheckoutAlways
	if !sandboxHasInitContainer(reconciler.buildPendingTaskSandbox(run, nil, v1alpha1.EvalStatus{ID: alwaysEval.ID}, &alwaysEval, "sandbox-always", "token"), "checkout-repo") {
		t.Errorf("expected checkout-repo initContainer to be present when repoCheckout=always")
	}

	evalSetNone := v1alpha1.ManifestEvalSet{
		Name:         "img-set",
		Image:        "tb:v1",
		Workdir:      "/app",
		RepoCheckout: v1alpha1.RepoCheckoutNone,
		Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
	}
	if sandboxHasInitContainer(reconciler.buildTaskSetSandbox(run, nil, evalSetNone, "0", "token", "", nil), "checkout-repo") {
		t.Errorf("expected evalSet sandbox to omit checkout-repo initContainer when evalSet.RepoCheckout=none")
	}
	if isEvalEligibleForEvalSetPool(alwaysEval, evalSetNone, nil) {
		t.Errorf("expected eval with repoCheckout=always not to share warm pool with evalSet repoCheckout=none")
	}
	if !isEvalEligibleForEvalSetPool(noneEval, evalSetNone, nil) {
		t.Errorf("expected eval with repoCheckout=none to be eligible for evalSet repoCheckout=none")
	}
}

func TestStageAndRestoreVerifyArchive(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-stage", Namespace: "eval-runner"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://example.com/bench.git"}},
	}
	evalStatus := v1alpha1.EvalStatus{ID: "terminal-bench/regex-log", Restarts: 0}
	manifestEval := v1alpha1.ManifestEval{
		ID:           evalStatus.ID,
		RepoCheckout: v1alpha1.RepoCheckoutVerifyOnly,
		VerifyPaths:  []string{"regex-log/tests"},
	}

	var executedCommands [][]string
	fakeClient := &sandboxclient.FakeClient{
		ExecFn: func(_ int, _ context.Context, config sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
			executedCommands = append(executedCommands, slices.Clone(config.Command))
			return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
		},
		ReadFileFn: func(_ context.Context, filePath string) ([]byte, error) {
			if filePath != sandboxVerifyArchiveName {
				return nil, os.ErrNotExist
			}
			return []byte("archive-bytes"), nil
		},
	}

	stagingDir := t.TempDir()
	reconciler := &RunReconciler{VerifyStagingDir: stagingDir}

	if err := reconciler.stageAndIsolateRepoForAgent(t.Context(), run, evalStatus, manifestEval, fakeClient, "Solve task"); err != nil {
		t.Fatalf("stageAndIsolateRepoForAgent failed: %v", err)
	}
	wantTar := []string{"tar", "-czf", sandboxVerifyArchivePath, "--exclude=.git", "-C", discovery.SandboxRepoDirectory, "regex-log/tests"}
	wantRemove := []string{"rm", "-rf", "--", discovery.SandboxRepoDirectory, sandboxVerifyArchivePath}
	if len(executedCommands) != 2 || !slices.Equal(executedCommands[0], wantTar) || !slices.Equal(executedCommands[1], wantRemove) {
		t.Fatalf("unexpected stage commands: %v", executedCommands)
	}

	instruction, found, err := reconciler.loadStagedInstruction(run, evalStatus.ID, evalStatus.Restarts)
	if err != nil || !found || instruction != "Solve task" {
		t.Fatalf("loadStagedInstruction = (%q, %v, %v), want (%q, true, nil)", instruction, found, err, "Solve task")
	}

	if err := reconciler.restoreStagedRepoForVerify(t.Context(), run, evalStatus, fakeClient); err != nil {
		t.Fatalf("restoreStagedRepoForVerify failed: %v", err)
	}
	if len(fakeClient.WriteFileCalls) != 1 || fakeClient.WriteFileCalls[0].Path != sandboxVerifyArchiveName || string(fakeClient.WriteFileCalls[0].Data) != "archive-bytes" {
		t.Fatalf("unexpected WriteFileCalls: %+v", fakeClient.WriteFileCalls)
	}
	if !slices.Equal(executedCommands[2], wantRemove) {
		t.Errorf("expected non-symlink-following rm before restore, got %v", executedCommands[2])
	}

	// Missing staged archive (e.g. after controller restart) returns errStagedVerifyBundleMissing.
	if err := reconciler.restoreStagedRepoForVerify(t.Context(), run, evalStatus, fakeClient); !errors.Is(err, errStagedVerifyBundleMissing) {
		t.Errorf("expected errStagedVerifyBundleMissing after cleanup, got %v", err)
	}

	// Transient RPC errors during staging are classified as transient for handleRPCError routing.
	rpcErrClient := &sandboxclient.FakeClient{
		ExecFn: func(_ int, _ context.Context, _ sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
			return nil, errors.New("connection reset")
		},
	}
	err = reconciler.stageAndIsolateRepoForAgent(t.Context(), run, evalStatus, manifestEval, rpcErrClient, "Solve task")
	var isolationErr *repoIsolationError
	if !errors.As(err, &isolationErr) || !isolationErr.transient {
		t.Errorf("expected transient repoIsolationError on RPC error, got %v", err)
	}

	// Run eviction removes the entire run staging directory.
	if err := reconciler.stageAndIsolateRepoForAgent(t.Context(), run, evalStatus, manifestEval, fakeClient, "Solve task"); err != nil {
		t.Fatalf("re-stage failed: %v", err)
	}
	runKey := run.Namespace + "/" + run.Name
	reconciler.evictCachedManifest(runKey)
	if _, statErr := os.Stat(reconciler.runVerifyStagingDir(runKey)); !os.IsNotExist(statErr) {
		t.Errorf("expected run staging directory to be removed on evictCachedManifest, statErr=%v", statErr)
	}
}

func TestResolveInstructionReadPath(t *testing.T) {
	testCases := []struct {
		name        string
		input       string
		want        string
		expectError bool
	}{
		{
			name:  "canonical /out instruction path",
			input: "/out/instruction.md",
			want:  "/out/instruction.md",
		},
		{
			name:  "file inside SandboxRepoDirectory",
			input: discovery.SandboxRepoDirectory + "/solve-instruction.md",
			want:  "/repo/solve-instruction.md",
		},
		{
			name:  "file inside SandboxOutDirectory",
			input: discovery.SandboxOutDirectory + "/instruction.md",
			want:  "/out/instruction.md",
		},
		{
			name:  "legacy /workspace/out path accepted during rollout",
			input: "/workspace/out/instruction.md",
			want:  "/out/instruction.md",
		},
		{
			name:        "container image /workspace file rejected",
			input:       "/workspace/plus_comm.v",
			expectError: true,
		},
		{
			name:        "arbitrary system path rejected",
			input:       "/etc/passwd",
			expectError: true,
		},
		{
			name:        "prefix bypass rejected",
			input:       discovery.SandboxWorkspaceRoot + "-other/instruction.md",
			expectError: true,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			got, err := resolveInstructionReadPath(testCase.input)
			if testCase.expectError {
				if err == nil {
					t.Fatalf("resolveInstructionReadPath(%q) = %q, want error", testCase.input, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("resolveInstructionReadPath(%q) unexpected error: %v", testCase.input, err)
			}
			if got != testCase.want {
				t.Errorf("resolveInstructionReadPath(%q) = %q, want %q", testCase.input, got, testCase.want)
			}
		})
	}
}
