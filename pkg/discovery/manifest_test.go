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

package discovery

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

func TestParseManifest(t *testing.T) {
	validJSON := []byte(`{
		"images": [
			{ "name": "support-agent-env:v12", "context": "hack/env" }
		],
		"evals": [
			{
				"id": "triage/runbook_lookup",
				"workdir": "evals",
				"spec": "runbook_lookup.py@runbook_lookup",
				"resources": [ { "type": "docker" } ]
			},
			{
				"id": "triage/escalation_policy",
				"workdir": "evals",
				"spec": "escalation.py@escalation_policy",
				"images": [ "support-agent-env:v12" ]
			}
		]
	}`)

	m, err := ParseManifest(validJSON)
	if err != nil {
		t.Fatalf("ParseManifest failed unexpectedly: %v", err)
	}

	if len(m.Images) != 1 || m.Images[0].Name != "support-agent-env:v12" {
		t.Errorf("Unexpected images: %+v", m.Images)
	}
	if len(m.Evals) != 2 {
		t.Fatalf("Expected 2 tasks, got %d", len(m.Evals))
	}
	if m.Evals[0].ID != "triage/runbook_lookup" {
		t.Errorf("Unexpected task 0 ID: %s", m.Evals[0].ID)
	}
	if m.Evals[1].ID != "triage/escalation_policy" {
		t.Errorf("Unexpected task 1 ID: %s", m.Evals[1].ID)
	}

	// Invalid JSON test
	_, err = ParseManifest([]byte(`{ not valid json }`))
	if err == nil {
		t.Error("ParseManifest should have failed on invalid JSON")
	}
}

func TestParseManifest_ImageCommandSandbox(t *testing.T) {
	manifestJSON := []byte(`{
		"evals": [
			{
				"id": "triage/sandbox_eval",
				"workdir": "evals",
				"spec": "sandbox.py@eval",
				"image": "my-sandbox-image:v1",
				"command": ["inspect", "eval", "sandbox.py@eval"],
				"resources": [
					{ "type": "sandbox" }
				]
			}
		]
	}`)

	manifest, err := ParseManifest(manifestJSON)
	if err != nil {
		t.Fatalf("ParseManifest failed: %v", err)
	}
	if len(manifest.Evals) != 1 {
		t.Fatalf("Expected 1 task, got %d", len(manifest.Evals))
	}
	task := manifest.Evals[0]
	if task.Image != "my-sandbox-image:v1" {
		t.Errorf("task.Image = %q, want 'my-sandbox-image:v1'", task.Image)
	}
	if len(task.Command) != 3 || task.Command[0] != "inspect" || task.Command[1] != "eval" || task.Command[2] != "sandbox.py@eval" {
		t.Errorf("task.Command = %v, want ['inspect', 'eval', 'sandbox.py@eval']", task.Command)
	}
	if len(task.Resources) != 1 || task.Resources[0].Type != v1alpha1.ResourceTypeSandbox {
		t.Errorf("task.Resources = %v, want [{Type: 'sandbox'}]", task.Resources)
	}
}

func TestParseManifest_TimeoutSeconds(t *testing.T) {
	manifestJSON := []byte(`{
		"evals": [
			{
				"id": "triage/timeout_explicit",
				"spec": "eval.py@timeout",
				"image": "my-sandbox-image:v1",
				"command": ["run-eval"],
				"resources": [{ "type": "sandbox" }],
				"timeoutSeconds": 600
			},
			{
				"id": "triage/timeout_default",
				"spec": "eval.py@default",
				"image": "my-sandbox-image:v1",
				"command": ["run-eval"],
				"resources": [{ "type": "sandbox" }]
			}
		]
	}`)

	manifest, err := ParseManifest(manifestJSON)
	if err != nil {
		t.Fatalf("ParseManifest failed: %v", err)
	}
	if len(manifest.Evals) != 2 {
		t.Fatalf("Expected 2 tasks, got %d", len(manifest.Evals))
	}

	explicitTask := manifest.Evals[0]
	if explicitTask.TimeoutSeconds == nil {
		t.Fatalf("Expected explicitTask.TimeoutSeconds to be non-nil")
	}
	if *explicitTask.TimeoutSeconds != 600 {
		t.Errorf("explicitTask.TimeoutSeconds = %d, want 600", *explicitTask.TimeoutSeconds)
	}

	defaultTask := manifest.Evals[1]
	if defaultTask.TimeoutSeconds != nil {
		t.Errorf("defaultTask.TimeoutSeconds = %v, want nil (default unset)", *defaultTask.TimeoutSeconds)
	}
}

func TestValidateManifest(t *testing.T) {
	tests := []struct {
		name        string
		manifest    *v1alpha1.Manifest
		expectError bool
	}{
		{
			name:        "nil manifest",
			manifest:    nil,
			expectError: true,
		},
		{
			name: "empty tasks",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{},
			},
			expectError: true,
		},
		{
			name: "valid manifest",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{ID: "task1", Spec: "a.py@task1"},
					{ID: "task2", Spec: "b.py@task2"},
				},
			},
			expectError: false,
		},
		{
			name: "empty task id",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{ID: "", Spec: "a.py@task1"},
				},
			},
			expectError: true,
		},
		{
			name: "whitespace task id",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{ID: "   ", Spec: "a.py@task1"},
				},
			},
			expectError: true,
		},
		{
			name: "duplicate eval id",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{ID: "task1", Spec: "a.py@task1"},
					{ID: "task1", Spec: "b.py@task2"},
				},
			},
			expectError: true,
		},
		{
			name: "empty spec",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{ID: "task1", Spec: ""},
				},
			},
			expectError: true,
		},
		{
			name: "spec starting with dash",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{ID: "task1", Spec: "--flag"},
				},
			},
			expectError: true,
		},
		{
			name: "workdir with ..",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{ID: "task1", Spec: "eval.py@task", Workdir: "../evals"},
				},
			},
			expectError: true,
		},
		{
			name: "workdir absolute",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{ID: "task1", Spec: "eval.py@task", Workdir: "/evals"},
				},
			},
			expectError: true,
		},
		{
			name: "valid workdir",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{ID: "task1", Spec: "eval.py@task", Workdir: "evals/sub"},
				},
			},
			expectError: false,
		},
		{
			name: "valid paths",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{ID: "task1", Spec: "eval.py@task", Paths: []string{"docs/**", "README.md"}},
				},
			},
			expectError: false,
		},
		{
			name: "empty path pattern in paths",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{ID: "task1", Spec: "eval.py@task", Paths: []string{""}},
				},
			},
			expectError: true,
		},
		{
			name: "invalid glob pattern in paths",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{ID: "task1", Spec: "eval.py@task", Paths: []string{"docs/["}},
				},
			},
			expectError: true,
		},
		{
			name: "path pattern exceeds max length",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{ID: "task1", Spec: "eval.py@task", Paths: []string{strings.Repeat("a", MaxPathLength+1)}},
				},
			},
			expectError: true,
		},
		{
			name: "too many paths in task",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{
						ID:   "task1",
						Spec: "eval.py@task",
						Paths: func() []string {
							p := make([]string, MaxEvalPaths+1)
							for i := range p {
								p[i] = fmt.Sprintf("path/%d", i)
							}
							return p
						}(),
					},
				},
			},
			expectError: true,
		},
		{
			name: "too many tasks",
			manifest: func() *v1alpha1.Manifest {
				tasks := make([]v1alpha1.ManifestEval, MaxEvals+1)
				for i := range tasks {
					tasks[i] = v1alpha1.ManifestEval{
						ID:   string(rune('a'+(i%26))) + string(rune('0'+(i/26))),
						Spec: "task.py@eval",
					}
				}
				return &v1alpha1.Manifest{Evals: tasks}
			}(),
			expectError: true,
		},
		{
			name: "valid cohort names and defaulting",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{ID: "task-cohort-default", Spec: "eval.py@task", Cohort: "default"},
					{ID: "task-cohort-dashes", Spec: "eval.py@task", Cohort: "customer-reported-q4"},
					{ID: "task-cohort-dots", Spec: "eval.py@task", Cohort: "v1.2"},
					{ID: "task-cohort-underscores", Spec: "eval.py@task", Cohort: "cohort_alpha"},
					{ID: "task-cohort-empty", Spec: "eval.py@task", Cohort: ""},
				},
			},
			expectError: false,
		},
		{
			name: "cohort exceeding 64 chars",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{ID: "task-long-cohort", Spec: "eval.py@task", Cohort: strings.Repeat("a", 65)},
				},
			},
			expectError: true,
		},
		{
			name: "cohort starting with dash",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{ID: "task-dash-start", Spec: "eval.py@task", Cohort: "-bad"},
				},
			},
			expectError: true,
		},
		{
			name: "cohort ending with dash",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{ID: "task-dash-end", Spec: "eval.py@task", Cohort: "bad-"},
				},
			},
			expectError: true,
		},
		{
			name: "cohort with space",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{ID: "task-space", Spec: "eval.py@task", Cohort: "bad cohort"},
				},
			},
			expectError: true,
		},
		{
			name: "cohort with slash",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{ID: "task-slash", Spec: "eval.py@task", Cohort: "bad/cohort"},
				},
			},
			expectError: true,
		},
		{
			name: "cohort with special characters",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{ID: "task-special", Spec: "eval.py@task", Cohort: "bad@cohort"},
				},
			},
			expectError: true,
		},
		{
			name: "command without image fails validation",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{
						ID:      "task-command-no-image",
						Spec:    "test.py@eval",
						Command: []string{"inspect", "eval"},
					},
				},
			},
			expectError: true,
		},
		{
			name: "sandbox resource without image fails validation",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{
						ID:        "task-sandbox-no-image",
						Spec:      "test.py@eval",
						Resources: []v1alpha1.ManifestResource{{Type: "sandbox"}},
					},
				},
			},
			expectError: true,
		},
		{
			name: "command and sandbox resource with image passes validation",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{
						ID:        "task-valid-sandbox",
						Spec:      "test.py@eval",
						Image:     "eval-image:v1",
						Command:   []string{"inspect", "eval"},
						Resources: []v1alpha1.ManifestResource{{Type: "sandbox"}},
					},
				},
			},
			expectError: false,
		},
		{
			name: "standalone gcp-project resource passes validation without image",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{
						ID:        "task-gcp-project",
						Spec:      "test.py@eval",
						Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeGCPProject}},
					},
				},
			},
			expectError: false,
		},
		{
			name: "sandbox and gcp-project resources with image pass validation",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{
						ID:    "task-sandbox-gcp-project",
						Spec:  "test.py@eval",
						Image: "eval-image:v1",
						Resources: []v1alpha1.ManifestResource{
							{Type: v1alpha1.ResourceTypeSandbox, Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}},
							{Type: v1alpha1.ResourceTypeGCPProject},
						},
					},
				},
			},
			expectError: false,
		},
		{
			name: "sandbox and gcp-project resources without image fails validation",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{
						ID:   "task-sandbox-gcp-project-no-image",
						Spec: "test.py@eval",
						Resources: []v1alpha1.ManifestResource{
							{Type: v1alpha1.ResourceTypeSandbox},
							{Type: v1alpha1.ResourceTypeGCPProject},
						},
					},
				},
			},
			expectError: true,
		},
		{
			name: "standalone gcp-project resource with limits fails validation",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{
						ID:   "task-gcp-project-with-limits",
						Spec: "test.py@eval",
						Resources: []v1alpha1.ManifestResource{
							{Type: v1alpha1.ResourceTypeGCPProject, Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}},
						},
					},
				},
			},
			expectError: true,
		},
		{
			name: "sandbox and gcp-project with limits on gcp-project fails validation",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{
						ID:    "task-sandbox-gcp-project-limits",
						Spec:  "test.py@eval",
						Image: "eval-image:v1",
						Resources: []v1alpha1.ManifestResource{
							{Type: v1alpha1.ResourceTypeSandbox},
							{Type: v1alpha1.ResourceTypeGCPProject, Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("1Gi")}},
						},
					},
				},
			},
			expectError: true,
		},
		{
			name: "sandbox and gke-cluster resources with image pass validation",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{
						ID:    "task-sandbox-gke-cluster",
						Spec:  "test.py@eval",
						Image: "eval-image:v1",
						Resources: []v1alpha1.ManifestResource{
							{Type: v1alpha1.ResourceTypeSandbox, Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")}},
							{Type: v1alpha1.ResourceTypeGKECluster},
						},
					},
				},
			},
			expectError: false,
		},
		{
			name: "gke-cluster resource with limits fails validation",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{
						ID:    "task-sandbox-gke-cluster-limits",
						Spec:  "test.py@eval",
						Image: "eval-image:v1",
						Resources: []v1alpha1.ManifestResource{
							{Type: v1alpha1.ResourceTypeSandbox},
							{Type: v1alpha1.ResourceTypeGKECluster, Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}},
						},
					},
				},
			},
			expectError: true,
		},
		{
			name: "standalone kind-cluster resource passes validation without image",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{
						ID:        "task-kind-cluster",
						Spec:      "test.py@eval",
						Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeKindCluster}},
					},
				},
			},
			expectError: false,
		},
		{
			name: "sandbox and kind-cluster resources with image pass validation",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{
						ID:    "task-sandbox-kind-cluster",
						Spec:  "test.py@eval",
						Image: "eval-image:v1",
						Resources: []v1alpha1.ManifestResource{
							{Type: v1alpha1.ResourceTypeSandbox, Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")}},
							{Type: v1alpha1.ResourceTypeKindCluster},
						},
					},
				},
			},
			expectError: false,
		},
		{
			name: "sandbox, kind-cluster, and gcp-project resources with image pass validation",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{
						ID:    "task-sandbox-kind-gcp",
						Spec:  "test.py@eval",
						Image: "eval-image:v1",
						Resources: []v1alpha1.ManifestResource{
							{Type: v1alpha1.ResourceTypeSandbox},
							{Type: v1alpha1.ResourceTypeKindCluster},
							{Type: v1alpha1.ResourceTypeGCPProject},
						},
					},
				},
			},
			expectError: false,
		},
		{
			name: "sandbox and kind-cluster resources without image fails validation",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{
						ID:   "task-sandbox-kind-no-image",
						Spec: "test.py@eval",
						Resources: []v1alpha1.ManifestResource{
							{Type: v1alpha1.ResourceTypeSandbox},
							{Type: v1alpha1.ResourceTypeKindCluster},
						},
					},
				},
			},
			expectError: true,
		},
		{
			name: "standalone kind-cluster resource with limits passes validation",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{
						ID:   "task-kind-cluster-with-limits",
						Spec: "test.py@eval",
						Resources: []v1alpha1.ManifestResource{
							{Type: v1alpha1.ResourceTypeKindCluster, Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("6")}},
						},
					},
				},
			},
			expectError: false,
		},
		{
			name: "sandbox and kind-cluster with limits on kind-cluster passes validation",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{
						ID:    "task-sandbox-kind-cluster-limits",
						Spec:  "test.py@eval",
						Image: "eval-image:v1",
						Resources: []v1alpha1.ManifestResource{
							{Type: v1alpha1.ResourceTypeSandbox},
							{Type: v1alpha1.ResourceTypeKindCluster, Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("6"), corev1.ResourceMemory: resource.MustParse("12Gi")}},
						},
					},
				},
			},
			expectError: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateManifest(tc.manifest)
			if tc.expectError && err == nil {
				t.Errorf("ValidateManifest expected error but got none")
			}
			if !tc.expectError && err != nil {
				t.Errorf("ValidateManifest unexpected error: %v", err)
			}
			if tc.name == "valid cohort names and defaulting" && err == nil {
				if tc.manifest.Evals[4].Cohort != v1alpha1.DefaultCohort {
					t.Errorf("Expected empty cohort to default to %q, got %q", v1alpha1.DefaultCohort, tc.manifest.Evals[4].Cohort)
				}
			}
		})
	}
}

func TestDiscoveryPathsAgreement(t *testing.T) {
	// Sandboxd starts with --root-dir=SandboxWorkspaceRoot.
	// REST ReadFile paths are interpreted relative to SandboxWorkspaceRoot.
	// Therefore, joining SandboxWorkspaceRoot with DiscoveryManifestReadPath must exactly yield DiscoveryManifestWritePath.
	resolvedPath := filepath.Clean(filepath.Join(SandboxWorkspaceRoot, DiscoveryManifestReadPath))
	if resolvedPath != DiscoveryManifestWritePath {
		t.Errorf("Read path %q under %s resolved to %q, but write path is %q",
			DiscoveryManifestReadPath, SandboxWorkspaceRoot, resolvedPath, DiscoveryManifestWritePath)
	}

	// Verify that DiscoveryCommand creates the parent directory and writes to DiscoveryManifestWritePath
	expectedCmd := "mkdir -p " + DiscoveryManifestWorkspaceDir + " && ./.evals/list > " + DiscoveryManifestWritePath
	if DiscoveryCommand != expectedCmd {
		t.Errorf("DiscoveryCommand mismatch: got %q, want %q", DiscoveryCommand, expectedCmd)
	}

	// Verify directory and filename match write path
	expectedWritePath := filepath.Join(DiscoveryManifestWorkspaceDir, DiscoveryManifestFilename)
	if DiscoveryManifestWritePath != expectedWritePath {
		t.Errorf("DiscoveryManifestWritePath %q does not match %q", DiscoveryManifestWritePath, expectedWritePath)
	}
}

func assertTerminalBenchCommonFields(t *testing.T, task *v1alpha1.ManifestEval, taskName string) {
	t.Helper()
	expectedImage := "alexgshaw/" + taskName + ":20251031"
	if task.Image != expectedImage {
		t.Errorf("task %s Image = %q, want %q", task.ID, task.Image, expectedImage)
	}
	if task.TimeoutSeconds == nil || *task.TimeoutSeconds < 1 || *task.TimeoutSeconds > 7200 {
		t.Errorf("task %s expected timeoutSeconds in [1, 7200], got %v", task.ID, task.TimeoutSeconds)
	}
	if len(task.Resources) != 1 || task.Resources[0].Type != v1alpha1.ResourceTypeSandbox {
		t.Errorf("task %s Resources = %v, want [{Type: 'sandbox'}]", task.ID, task.Resources)
	}
	cpuLimitQuantity := task.Resources[0].Limits[corev1.ResourceCPU]
	memoryLimitQuantity := task.Resources[0].Limits[corev1.ResourceMemory]
	if task.Resources[0].Limits == nil || cpuLimitQuantity.IsZero() || memoryLimitQuantity.IsZero() {
		t.Errorf("task %s Resources missing CPU or Memory limits: %v", task.ID, task.Resources[0])
	}
}

func assertTerminalBenchOracleTask(t *testing.T, task *v1alpha1.ManifestEval, taskName string) {
	t.Helper()
	expectedID := "terminal-bench/" + taskName + "/oracle"
	if task.ID != expectedID {
		t.Errorf("task ID = %q, want %q", task.ID, expectedID)
	}
	assertTerminalBenchCommonFields(t, task, taskName)
	if len(task.Command) != 5 || task.Command[0] != "bash" || task.Command[1] != "examples/terminal-bench/run-task.sh" || task.Command[2] != taskName || task.Command[3] != "oracle" || task.Command[4] == "" {
		t.Errorf("task %s Command = %v, want [bash examples/terminal-bench/run-task.sh %s oracle <workdir>]", task.ID, task.Command, taskName)
	}
	if task.Agent != nil {
		t.Errorf("task %s expected nil Agent for oracle variant, got %+v", task.ID, task.Agent)
	}
}

func assertTerminalBenchAgentTask(t *testing.T, eval *v1alpha1.ManifestEval, evalName string, expectIsolated bool) {
	t.Helper()
	expectedID := "terminal-bench/" + evalName
	if eval.ID != expectedID {
		t.Errorf("eval ID = %q, want %q", eval.ID, expectedID)
	}
	assertTerminalBenchCommonFields(t, eval, evalName)
	expectedScript := "examples/terminal-bench/run-task.sh"
	if expectIsolated {
		expectedScript = SandboxRepoDirectory + "/examples/terminal-bench/run-task.sh"
		if eval.RepoCheckout != v1alpha1.RepoCheckoutVerifyOnly {
			t.Errorf("eval %s RepoCheckout = %q, want %q", eval.ID, eval.RepoCheckout, v1alpha1.RepoCheckoutVerifyOnly)
		}
		if len(eval.VerifyPaths) == 0 || eval.VerifyPaths[0] != "examples/terminal-bench" {
			t.Errorf("eval %s VerifyPaths = %v, want first entry examples/terminal-bench", eval.ID, eval.VerifyPaths)
		}
	}
	if len(eval.Command) != 5 || eval.Command[0] != "bash" || eval.Command[1] != expectedScript || eval.Command[2] != evalName || eval.Command[3] != "verify" || eval.Command[4] == "" {
		t.Errorf("eval %s Command = %v, want [bash %s %s verify <workdir>]", eval.ID, eval.Command, expectedScript, evalName)
	}
	if eval.Agent == nil {
		t.Errorf("eval %s expected non-nil Agent block", eval.ID)
	}
}

func parseAndValidateScriptOutput(t *testing.T, scriptRelativePath string) *v1alpha1.Manifest {
	t.Helper()
	scriptPath, err := filepath.Abs(scriptRelativePath)
	if err != nil {
		t.Fatalf("failed to resolve script %s: %v", scriptRelativePath, err)
	}
	command := exec.Command("sh", scriptPath)
	command.Dir = filepath.Dir(scriptPath)
	output, err := command.Output()
	if err != nil {
		t.Fatalf("executing script %s failed: %v", scriptRelativePath, err)
	}
	manifest, err := ParseManifest(output)
	if err != nil {
		t.Fatalf("ParseManifest failed for %s: %v\noutput: %s", scriptRelativePath, err, string(output))
	}
	if err := ValidateManifest(manifest); err != nil {
		t.Fatalf("ValidateManifest failed for %s: %v", scriptRelativePath, err)
	}
	return manifest
}

func TestTerminalBenchManifest(t *testing.T) {
	if os.Getenv("OFFLINE") != "" || os.Getenv("SKIP_NETWORK_TESTS") != "" {
		t.Skip("skipping manifest test requiring network in offline mode")
	}

	manifest := parseAndValidateScriptOutput(t, "../../examples/terminal-bench/.evals/list")
	if len(manifest.Evals) != 178 {
		t.Fatalf("expected 178 tasks in terminal-bench manifest, got %d", len(manifest.Evals))
	}
	var count4G, count8G int
	var countOracle, countAgent int
	for _, task := range manifest.Evals {
		if strings.HasSuffix(task.ID, "/oracle") {
			countOracle++
			taskName := strings.TrimSuffix(strings.TrimPrefix(task.ID, "terminal-bench/"), "/oracle")
			assertTerminalBenchOracleTask(t, &task, taskName)
		} else {
			countAgent++
			taskName := strings.TrimPrefix(task.ID, "terminal-bench/")
			assertTerminalBenchAgentTask(t, &task, taskName, true)
		}
		if task.Spec == "terminal-bench/regex-log" {
			cpuLimit := task.Resources[0].Limits[corev1.ResourceCPU]
			memoryLimit := task.Resources[0].Limits[corev1.ResourceMemory]
			if cpuLimit.String() != "1" || memoryLimit.String() != "2G" {
				t.Errorf("regex-log expected cpu=1, memory=2G; got cpu=%s, memory=%s", cpuLimit.String(), memoryLimit.String())
			}
		}
		memoryLimitForCheck := task.Resources[0].Limits[corev1.ResourceMemory]
		if memoryLimitForCheck.String() == "4G" {
			count4G++
		}
		if memoryLimitForCheck.String() == "8G" {
			count8G++
		}
	}
	if countOracle != 89 {
		t.Errorf("expected 89 oracle tasks, got %d", countOracle)
	}
	if countAgent != 89 {
		t.Errorf("expected 89 agent tasks, got %d", countAgent)
	}
	if count4G == 0 {
		t.Errorf("expected at least one 4G task in terminal-bench manifest, got 0")
	}
	if count8G == 0 {
		t.Errorf("expected at least one 8G task in terminal-bench manifest, got 0")
	}

	rootManifest := parseAndValidateScriptOutput(t, "../../.evals/list")
	foundTerminalBenchCount := 0
	for i := range rootManifest.Evals {
		task := &rootManifest.Evals[i]
		if strings.HasPrefix(task.ID, "terminal-bench/") {
			foundTerminalBenchCount++
			var taskName string
			if strings.HasSuffix(task.ID, "/oracle") {
				taskName = strings.TrimSuffix(strings.TrimPrefix(task.ID, "terminal-bench/"), "/oracle")
				assertTerminalBenchOracleTask(t, task, taskName)
			} else {
				taskName = strings.TrimPrefix(task.ID, "terminal-bench/")
				assertTerminalBenchAgentTask(t, task, taskName, false)
			}
			if taskName == "regex-log" {
				cpuLimit := task.Resources[0].Limits[corev1.ResourceCPU]
				memoryLimit := task.Resources[0].Limits[corev1.ResourceMemory]
				if cpuLimit.String() != "1" || memoryLimit.String() != "2G" {
					t.Errorf("root %s expected cpu=1, memory=2G; got cpu=%s, memory=%s", task.ID, cpuLimit.String(), memoryLimit.String())
				}
			}
			if len(task.Paths) != 1 || task.Paths[0] != "examples/terminal-bench/**" {
				t.Errorf("root %s Paths = %v, want ['examples/terminal-bench/**']", task.ID, task.Paths)
			}
		}
	}
	if foundTerminalBenchCount == 0 {
		t.Fatalf("no terminal-bench tasks found in root .evals/list")
	}
}

func TestParseManifest_InvalidResourceLimits(t *testing.T) {
	tests := []struct {
		name         string
		manifestJSON string
	}{
		{
			name: "bad cpu quantity in sandbox resource limits",
			manifestJSON: `{
				"evals": [
					{
						"id": "task-bad-cpu",
						"spec": "eval.py@task",
						"resources": [{"type": "sandbox", "limits": {"cpu": "not-a-number"}}]
					}
				]
			}`,
		},
		{
			name: "bad memory quantity in sandbox resource limits",
			manifestJSON: `{
				"evals": [
					{
						"id": "task-bad-mem",
						"spec": "eval.py@task",
						"resources": [{"type": "sandbox", "limits": {"memory": "invalid-mem"}}]
					}
				]
			}`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseManifest([]byte(tc.manifestJSON))
			if err == nil {
				t.Fatalf("expected ParseManifest to fail for invalid resource quantity, got nil")
			}
		})
	}
}

func TestValidateEvalResources_RejectionPaths(t *testing.T) {
	tests := []struct {
		name          string
		task          v1alpha1.ManifestEval
		expectedTask  string
		expectedField string
		expectedValue string
	}{
		{
			name: "unsupported resource key",
			task: v1alpha1.ManifestEval{
				ID:        "task-bad-key",
				Spec:      "eval.py@task",
				Image:     "image:v1",
				Resources: []v1alpha1.ManifestResource{{Type: "sandbox", Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}}},
			},
			expectedTask:  "task-bad-key",
			expectedField: "nvidia.com/gpu",
			expectedValue: "1",
		},
		{
			name: "non-sandbox resource with limits",
			task: v1alpha1.ManifestEval{
				ID:        "task-non-sb",
				Spec:      "eval.py@task",
				Resources: []v1alpha1.ManifestResource{{Type: "kubernetes-namespace", Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}}},
			},
			expectedTask:  "task-non-sb",
			expectedField: "limits",
			expectedValue: "1",
		},
		{
			name: "docker resource with cpu over cap 16",
			task: v1alpha1.ManifestEval{
				ID:    "task-docker-over-cpu",
				Spec:  "eval.py@task",
				Image: "image:v1",
				Resources: []v1alpha1.ManifestResource{
					{Type: v1alpha1.ResourceTypeSandbox},
					{Type: v1alpha1.ResourceTypeDocker, Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("17")}},
				},
			},
			expectedTask:  "task-docker-over-cpu",
			expectedField: "cpu",
			expectedValue: "17",
		},
		{
			name: "gcp-project resource with limits",
			task: v1alpha1.ManifestEval{
				ID:        "task-gcp-limits",
				Spec:      "eval.py@task",
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeGCPProject, Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}}},
			},
			expectedTask:  "task-gcp-limits",
			expectedField: "limits",
			expectedValue: "1",
		},
		{
			name: "sandbox and gcp-project with limits on gcp-project",
			task: v1alpha1.ManifestEval{
				ID:    "task-sandbox-gcp-limits",
				Spec:  "eval.py@task",
				Image: "image:v1",
				Resources: []v1alpha1.ManifestResource{
					{Type: v1alpha1.ResourceTypeSandbox, Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}},
					{Type: v1alpha1.ResourceTypeGCPProject, Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("1Gi")}},
				},
			},
			expectedTask:  "task-sandbox-gcp-limits",
			expectedField: "limits",
			expectedValue: "1Gi",
		},
		{
			name: "kind-cluster resource with unsupported key",
			task: v1alpha1.ManifestEval{
				ID:        "task-kind-bad-key",
				Spec:      "eval.py@task",
				Image:     "image:v1",
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeKindCluster, Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}}},
			},
			expectedTask:  "task-kind-bad-key",
			expectedField: "nvidia.com/gpu",
			expectedValue: "1",
		},
		{
			name: "kind-cluster resource with cpu over cap 16",
			task: v1alpha1.ManifestEval{
				ID:    "task-kind-over-cpu",
				Spec:  "eval.py@task",
				Image: "image:v1",
				Resources: []v1alpha1.ManifestResource{
					{Type: v1alpha1.ResourceTypeSandbox},
					{Type: v1alpha1.ResourceTypeKindCluster, Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("17")}},
				},
			},
			expectedTask:  "task-kind-over-cpu",
			expectedField: "cpu",
			expectedValue: "17",
		},
		{
			name: "kind-cluster resource with memory over cap 64Gi",
			task: v1alpha1.ManifestEval{
				ID:    "task-kind-over-memory",
				Spec:  "eval.py@task",
				Image: "image:v1",
				Resources: []v1alpha1.ManifestResource{
					{Type: v1alpha1.ResourceTypeSandbox},
					{Type: v1alpha1.ResourceTypeKindCluster, Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("65Gi")}},
				},
			},
			expectedTask:  "task-kind-over-memory",
			expectedField: "memory",
			expectedValue: "65Gi",
		},
		{
			name: "kind-cluster resource with zero cpu",
			task: v1alpha1.ManifestEval{
				ID:    "task-kind-zero-cpu",
				Spec:  "eval.py@task",
				Image: "image:v1",
				Resources: []v1alpha1.ManifestResource{
					{Type: v1alpha1.ResourceTypeSandbox},
					{Type: v1alpha1.ResourceTypeKindCluster, Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("0")}},
				},
			},
			expectedTask:  "task-kind-zero-cpu",
			expectedField: "cpu",
			expectedValue: "0",
		},
		{
			name: "zero cpu",
			task: v1alpha1.ManifestEval{
				ID:        "task-zero-cpu",
				Spec:      "eval.py@task",
				Image:     "image:v1",
				Resources: []v1alpha1.ManifestResource{{Type: "sandbox", Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("0")}}},
			},
			expectedTask:  "task-zero-cpu",
			expectedField: "cpu",
			expectedValue: "0",
		},
		{
			name: "negative cpu",
			task: v1alpha1.ManifestEval{
				ID:        "task-neg-cpu",
				Spec:      "eval.py@task",
				Image:     "image:v1",
				Resources: []v1alpha1.ManifestResource{{Type: "sandbox", Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("-1")}}},
			},
			expectedTask:  "task-neg-cpu",
			expectedField: "cpu",
			expectedValue: "-1",
		},
		{
			name: "zero memory",
			task: v1alpha1.ManifestEval{
				ID:        "task-zero-mem",
				Spec:      "eval.py@task",
				Image:     "image:v1",
				Resources: []v1alpha1.ManifestResource{{Type: "sandbox", Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("0")}}},
			},
			expectedTask:  "task-zero-mem",
			expectedField: "memory",
			expectedValue: "0",
		},
		{
			name: "negative memory",
			task: v1alpha1.ManifestEval{
				ID:        "task-neg-mem",
				Spec:      "eval.py@task",
				Image:     "image:v1",
				Resources: []v1alpha1.ManifestResource{{Type: "sandbox", Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("-512Mi")}}},
			},
			expectedTask:  "task-neg-mem",
			expectedField: "memory",
			expectedValue: "-512Mi",
		},
		{
			name: "cpu over cap 16",
			task: v1alpha1.ManifestEval{
				ID:        "task-over-cpu",
				Spec:      "eval.py@task",
				Image:     "image:v1",
				Resources: []v1alpha1.ManifestResource{{Type: "sandbox", Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("17")}}},
			},
			expectedTask:  "task-over-cpu",
			expectedField: "cpu",
			expectedValue: "17",
		},
		{
			name: "memory over cap 64Gi",
			task: v1alpha1.ManifestEval{
				ID:        "task-over-mem",
				Spec:      "eval.py@task",
				Image:     "image:v1",
				Resources: []v1alpha1.ManifestResource{{Type: "sandbox", Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("65Gi")}}},
			},
			expectedTask:  "task-over-mem",
			expectedField: "memory",
			expectedValue: "65Gi",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateEvalResources(tc.task)
			if err == nil {
				t.Fatalf("expected validation error, got nil")
			}
			errMsg := err.Error()
			if !strings.Contains(errMsg, tc.expectedTask) {
				t.Errorf("error %q should name task id %q", errMsg, tc.expectedTask)
			}
			if !strings.Contains(errMsg, tc.expectedField) {
				t.Errorf("error %q should name field %q", errMsg, tc.expectedField)
			}
			if !strings.Contains(errMsg, tc.expectedValue) {
				t.Errorf("error %q should name value %q", errMsg, tc.expectedValue)
			}
		})
	}
}

func TestValidateEvalResources_Valid(t *testing.T) {
	tests := []struct {
		name string
		task v1alpha1.ManifestEval
	}{
		{
			name: "typical sandbox task",
			task: v1alpha1.ManifestEval{
				ID:        "task-1",
				Spec:      "eval.py@task",
				Image:     "image:v1",
				Resources: []v1alpha1.ManifestResource{{Type: "sandbox", Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("2G")}}},
			},
		},
		{
			name: "at upper bounds (16 cpu, 64Gi memory)",
			task: v1alpha1.ManifestEval{
				ID:        "task-cap",
				Spec:      "eval.py@task",
				Image:     "image:v1",
				Resources: []v1alpha1.ManifestResource{{Type: "sandbox", Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("16"), corev1.ResourceMemory: resource.MustParse("64Gi")}}},
			},
		},
		{
			name: "milli-cpu and mebibytes",
			task: v1alpha1.ManifestEval{
				ID:        "task-milli",
				Spec:      "eval.py@task",
				Image:     "image:v1",
				Resources: []v1alpha1.ManifestResource{{Type: "sandbox", Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("500m"), corev1.ResourceMemory: resource.MustParse("512Mi")}}},
			},
		},
		{
			name: "absent cpu and memory (keeps defaults)",
			task: v1alpha1.ManifestEval{
				ID:        "task-def",
				Spec:      "eval.py@task",
				Image:     "image:v1",
				Resources: []v1alpha1.ManifestResource{{Type: "sandbox"}},
			},
		},
		{
			name: "no resources declared",
			task: v1alpha1.ManifestEval{
				ID:   "task-no-resources",
				Spec: "eval.py@task",
			},
		},
		{
			name: "standalone gcp-project resource",
			task: v1alpha1.ManifestEval{
				ID:        "task-gcp-only",
				Spec:      "eval.py@task",
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeGCPProject}},
			},
		},
		{
			name: "sandbox with limits combined with gcp-project",
			task: v1alpha1.ManifestEval{
				ID:    "task-sandbox-and-gcp",
				Spec:  "eval.py@task",
				Image: "image:v1",
				Resources: []v1alpha1.ManifestResource{
					{Type: v1alpha1.ResourceTypeSandbox, Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("4Gi")}},
					{Type: v1alpha1.ResourceTypeGCPProject},
				},
			},
		},
		{
			name: "standalone kind-cluster resource",
			task: v1alpha1.ManifestEval{
				ID:        "task-kind-only",
				Spec:      "eval.py@task",
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeKindCluster}},
			},
		},
		{
			name: "sandbox with limits combined with kind-cluster",
			task: v1alpha1.ManifestEval{
				ID:    "task-sandbox-and-kind",
				Spec:  "eval.py@task",
				Image: "image:v1",
				Resources: []v1alpha1.ManifestResource{
					{Type: v1alpha1.ResourceTypeSandbox, Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("4Gi")}},
					{Type: v1alpha1.ResourceTypeKindCluster},
				},
			},
		},
		{
			name: "sandbox with limits combined with kind-cluster and gcp-project",
			task: v1alpha1.ManifestEval{
				ID:    "task-sandbox-kind-gcp",
				Spec:  "eval.py@task",
				Image: "image:v1",
				Resources: []v1alpha1.ManifestResource{
					{Type: v1alpha1.ResourceTypeSandbox, Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("4Gi")}},
					{Type: v1alpha1.ResourceTypeKindCluster},
					{Type: v1alpha1.ResourceTypeGCPProject},
				},
			},
		},
		{
			name: "sandbox with limits combined with kind-cluster with limits",
			task: v1alpha1.ManifestEval{
				ID:    "task-sandbox-and-kind-limits",
				Spec:  "eval.py@task",
				Image: "image:v1",
				Resources: []v1alpha1.ManifestResource{
					{Type: v1alpha1.ResourceTypeSandbox, Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("4Gi")}},
					{Type: v1alpha1.ResourceTypeKindCluster, Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("6"), corev1.ResourceMemory: resource.MustParse("12Gi")}},
				},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if err := ValidateEvalResources(tc.task); err != nil {
				t.Fatalf("unexpected validation error: %v", err)
			}
		})
	}
}

func TestKindClusterResourceLimits(t *testing.T) {
	t.Run("parsed from manifest JSON", func(t *testing.T) {
		manifestJSON := []byte(`{
			"evals": [
				{
					"id": "kube-agents/kind-task",
					"spec": "eval.py@kind",
					"image": "kube-agents-eval:v1",
					"command": ["./run.sh"],
					"resources": [
						{ "type": "sandbox", "limits": { "cpu": "2", "memory": "4Gi" } },
						{ "type": "kind-cluster", "limits": { "cpu": "6", "memory": "12Gi" } }
					]
				}
			]
		}`)

		manifest, err := ParseManifest(manifestJSON)
		if err != nil {
			t.Fatalf("ParseManifest failed: %v", err)
		}
		if err := ValidateManifest(manifest); err != nil {
			t.Fatalf("ValidateManifest failed: %v", err)
		}
		if err := ValidateEvalResources(manifest.Evals[0]); err != nil {
			t.Fatalf("ValidateEvalResources failed: %v", err)
		}

		limits := DockerResourceLimits(manifest.Evals[0])
		cpuLimit := limits[corev1.ResourceCPU]
		memoryLimit := limits[corev1.ResourceMemory]
		if cpuLimit.Cmp(resource.MustParse("6")) != 0 {
			t.Errorf("got cpuLimit=%v, want 6", cpuLimit)
		}
		if memoryLimit.Cmp(resource.MustParse("12Gi")) != 0 {
			t.Errorf("got memoryLimit=%v, want 12Gi", memoryLimit)
		}
	})

	t.Run("explicit limits", func(t *testing.T) {
		task := v1alpha1.ManifestEval{
			ID: "task-kind-explicit",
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
						corev1.ResourceCPU:    resource.MustParse("8"),
						corev1.ResourceMemory: resource.MustParse("16Gi"),
					},
				},
			},
		}
		limits := DockerResourceLimits(task)
		cpuLimit := limits[corev1.ResourceCPU]
		memoryLimit := limits[corev1.ResourceMemory]
		if cpuLimit.Cmp(resource.MustParse("8")) != 0 {
			t.Errorf("got cpuLimit=%v, want 8", cpuLimit)
		}
		if memoryLimit.Cmp(resource.MustParse("16Gi")) != 0 {
			t.Errorf("got memoryLimit=%v, want 16Gi", memoryLimit)
		}
	})

	t.Run("defaults when absent", func(t *testing.T) {
		task := v1alpha1.ManifestEval{
			ID:        "task-kind-defaults",
			Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeKindCluster}},
		}
		limits := DockerResourceLimits(task)
		cpuLimit := limits[corev1.ResourceCPU]
		memoryLimit := limits[corev1.ResourceMemory]
		if cpuLimit.Cmp(resource.MustParse("4")) != 0 {
			t.Errorf("got cpuLimit=%v, want 4", cpuLimit)
		}
		if memoryLimit.Cmp(resource.MustParse("8Gi")) != 0 {
			t.Errorf("got memoryLimit=%v, want 8Gi", memoryLimit)
		}
	})

	t.Run("omitted keys filled with defaults", func(t *testing.T) {
		taskCPUOnly := v1alpha1.ManifestEval{
			ID: "task-kind-cpu-only",
			Resources: []v1alpha1.ManifestResource{{
				Type: v1alpha1.ResourceTypeKindCluster,
				Limits: corev1.ResourceList{
					corev1.ResourceCPU: resource.MustParse("6"),
				},
			}},
		}
		limitsCPUOnly := DockerResourceLimits(taskCPUOnly)
		cpuLimitFromCPUOnly := limitsCPUOnly[corev1.ResourceCPU]
		memoryLimitFromCPUOnly := limitsCPUOnly[corev1.ResourceMemory]
		if cpuLimitFromCPUOnly.Cmp(resource.MustParse("6")) != 0 {
			t.Errorf("got cpuLimit=%v, want 6", cpuLimitFromCPUOnly)
		}
		if memoryLimitFromCPUOnly.Cmp(resource.MustParse(DefaultDockerInDockerMemoryLimit)) != 0 {
			t.Errorf("got memoryLimit=%v, want %s", memoryLimitFromCPUOnly, DefaultDockerInDockerMemoryLimit)
		}

		taskMemoryOnly := v1alpha1.ManifestEval{
			ID: "task-kind-memory-only",
			Resources: []v1alpha1.ManifestResource{{
				Type: v1alpha1.ResourceTypeKindCluster,
				Limits: corev1.ResourceList{
					corev1.ResourceMemory: resource.MustParse("16Gi"),
				},
			}},
		}
		limitsMemoryOnly := DockerResourceLimits(taskMemoryOnly)
		cpuLimitFromMemoryOnly := limitsMemoryOnly[corev1.ResourceCPU]
		memoryLimitFromMemoryOnly := limitsMemoryOnly[corev1.ResourceMemory]
		if cpuLimitFromMemoryOnly.Cmp(resource.MustParse(DefaultDockerInDockerCPULimit)) != 0 {
			t.Errorf("got cpuLimit=%v, want %s", cpuLimitFromMemoryOnly, DefaultDockerInDockerCPULimit)
		}
		if memoryLimitFromMemoryOnly.Cmp(resource.MustParse("16Gi")) != 0 {
			t.Errorf("got memoryLimit=%v, want 16Gi", memoryLimitFromMemoryOnly)
		}
	})
}

func TestEvalResourceLimits(t *testing.T) {
	t.Run("explicit limits", func(t *testing.T) {
		task := v1alpha1.ManifestEval{
			ID: "task-explicit",
			Resources: []v1alpha1.ManifestResource{{
				Type: "sandbox",
				Limits: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("2"),
					corev1.ResourceMemory: resource.MustParse("4G"),
				},
			}},
		}
		limits := EvalResourceLimits(task)
		cpuLimit := limits[corev1.ResourceCPU]
		memoryLimit := limits[corev1.ResourceMemory]
		if cpuLimit.Cmp(resource.MustParse("2")) != 0 {
			t.Errorf("got cpuLimit=%v, want 2", cpuLimit)
		}
		if memoryLimit.Cmp(resource.MustParse("4G")) != 0 {
			t.Errorf("got memoryLimit=%v, want 4G", memoryLimit)
		}
	})

	t.Run("defaults when absent", func(t *testing.T) {
		task := v1alpha1.ManifestEval{
			ID:        "task-defaults",
			Resources: []v1alpha1.ManifestResource{{Type: "sandbox"}},
		}
		limits := EvalResourceLimits(task)
		cpuLimit := limits[corev1.ResourceCPU]
		memoryLimit := limits[corev1.ResourceMemory]
		if cpuLimit.Cmp(resource.MustParse(v1alpha1.DefaultEvalCPULimit)) != 0 {
			t.Errorf("got cpuLimit=%v, want %s", cpuLimit, v1alpha1.DefaultEvalCPULimit)
		}
		if memoryLimit.Cmp(resource.MustParse(v1alpha1.DefaultEvalMemoryLimit)) != 0 {
			t.Errorf("got memoryLimit=%v, want %s", memoryLimit, v1alpha1.DefaultEvalMemoryLimit)
		}
	})

	t.Run("omitted keys filled with defaults", func(t *testing.T) {
		taskCPUOnly := v1alpha1.ManifestEval{
			ID: "task-cpu-only",
			Resources: []v1alpha1.ManifestResource{{
				Type: "sandbox",
				Limits: corev1.ResourceList{
					corev1.ResourceCPU: resource.MustParse("2"),
				},
			}},
		}
		limitsCPUOnly := EvalResourceLimits(taskCPUOnly)
		cpuLimitFromCPUOnly := limitsCPUOnly[corev1.ResourceCPU]
		memoryLimitFromCPUOnly := limitsCPUOnly[corev1.ResourceMemory]
		if cpuLimitFromCPUOnly.Cmp(resource.MustParse("2")) != 0 {
			t.Errorf("got cpuLimit=%v, want 2", cpuLimitFromCPUOnly)
		}
		if memoryLimitFromCPUOnly.Cmp(resource.MustParse(v1alpha1.DefaultEvalMemoryLimit)) != 0 {
			t.Errorf("got memoryLimit=%v, want %s", memoryLimitFromCPUOnly, v1alpha1.DefaultEvalMemoryLimit)
		}

		taskMemoryOnly := v1alpha1.ManifestEval{
			ID: "task-mem-only",
			Resources: []v1alpha1.ManifestResource{{
				Type: "sandbox",
				Limits: corev1.ResourceList{
					corev1.ResourceMemory: resource.MustParse("4Gi"),
				},
			}},
		}
		limitsMemoryOnly := EvalResourceLimits(taskMemoryOnly)
		cpuLimitFromMemoryOnly := limitsMemoryOnly[corev1.ResourceCPU]
		memoryLimitFromMemoryOnly := limitsMemoryOnly[corev1.ResourceMemory]
		if cpuLimitFromMemoryOnly.Cmp(resource.MustParse(v1alpha1.DefaultEvalCPULimit)) != 0 {
			t.Errorf("got cpuLimit=%v, want %s", cpuLimitFromMemoryOnly, v1alpha1.DefaultEvalCPULimit)
		}
		if memoryLimitFromMemoryOnly.Cmp(resource.MustParse("4Gi")) != 0 {
			t.Errorf("got memoryLimit=%v, want 4Gi", memoryLimitFromMemoryOnly)
		}
	})
}

func TestValidateEvalAgent(t *testing.T) {
	timeoutZero, timeoutExcess := 0, 7201
	tests := []struct {
		name          string
		task          v1alpha1.ManifestEval
		wantErr       bool
		expectedField string
	}{
		{
			name: "valid agent block",
			task: v1alpha1.ManifestEval{
				ID: "task-ok", Command: []string{"test"}, Resources: []v1alpha1.ManifestResource{{Type: "sandbox"}},
				Agent: &v1alpha1.ManifestEvalAgent{
					PrepareCommand: []string{"sh", "-c", "echo", ""}, InstructionPath: "/out/inst.md",
				},
			},
		},
		{
			name: "rejection without sandbox resource",
			task: v1alpha1.ManifestEval{
				ID: "task-no-sb", Command: []string{"test"},
				Agent: &v1alpha1.ManifestEvalAgent{InstructionPath: "/out/inst.md"},
			},
			wantErr: true, expectedField: "invalid agent",
		},
		{
			name: "rejection without command",
			task: v1alpha1.ManifestEval{
				ID: "task-no-cmd", Resources: []v1alpha1.ManifestResource{{Type: "sandbox"}},
				Agent: &v1alpha1.ManifestEvalAgent{InstructionPath: "/out/inst.md"},
			},
			wantErr: true, expectedField: "invalid command",
		},
		{
			name: "rejection empty prepareCommand",
			task: v1alpha1.ManifestEval{
				ID: "task-empty-prep", Command: []string{"test"}, Resources: []v1alpha1.ManifestResource{{Type: "sandbox"}},
				Agent: &v1alpha1.ManifestEvalAgent{PrepareCommand: []string{}, InstructionPath: "/out/inst.md"},
			},
			wantErr: true, expectedField: "invalid agent.prepareCommand",
		},
		{
			name: "rejection missing instructionPath",
			task: v1alpha1.ManifestEval{
				ID: "task-no-path", Command: []string{"test"}, Resources: []v1alpha1.ManifestResource{{Type: "sandbox"}},
				Agent: &v1alpha1.ManifestEvalAgent{InstructionPath: ""},
			},
			wantErr: true, expectedField: "invalid agent.instructionPath",
		},
		{
			name: "rejection relative instructionPath",
			task: v1alpha1.ManifestEval{
				ID: "task-rel-path", Command: []string{"test"}, Resources: []v1alpha1.ManifestResource{{Type: "sandbox"}},
				Agent: &v1alpha1.ManifestEvalAgent{InstructionPath: "out/inst.md"},
			},
			wantErr: true, expectedField: "invalid agent.instructionPath",
		},
		{
			name: "rejection timeout below min",
			task: v1alpha1.ManifestEval{
				ID: "task-zero-to", Command: []string{"test"}, Resources: []v1alpha1.ManifestResource{{Type: "sandbox"}},
				Agent: &v1alpha1.ManifestEvalAgent{InstructionPath: "/out/inst.md", TimeoutSeconds: &timeoutZero},
			},
			wantErr: true, expectedField: "invalid agent.timeoutSeconds",
		},
		{
			name: "rejection timeout above max",
			task: v1alpha1.ManifestEval{
				ID: "task-excess-to", Command: []string{"test"}, Resources: []v1alpha1.ManifestResource{{Type: "sandbox"}},
				Agent: &v1alpha1.ManifestEvalAgent{InstructionPath: "/out/inst.md", TimeoutSeconds: &timeoutExcess},
			},
			wantErr: true, expectedField: "invalid agent.timeoutSeconds",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateEvalAgent(tc.task)
			if !tc.wantErr {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("expected error, got nil")
			}
			if !strings.Contains(err.Error(), tc.task.ID) || !strings.Contains(err.Error(), tc.expectedField) {
				t.Errorf("error %q should name task %q and field %q", err.Error(), tc.task.ID, tc.expectedField)
			}
		})
	}
}

func TestParseManifest_Prebuilds(t *testing.T) {
	manifestJSON := []byte(`{
		"prebuilds": {
			"kind-images": {
				"image": "kube-agents-builder:v1",
				"command": ["bash", "hack/prebuild-images.sh"],
				"timeoutSeconds": 900,
				"paths": ["cmd/**", "pkg/**", "Dockerfile"],
				"resources": [
					{ "type": "sandbox", "limits": { "cpu": "4", "memory": "8Gi" } },
					{ "type": "kind-cluster", "limits": { "cpu": "6", "memory": "12Gi" } }
				]
			},
			"unit-fixtures": {
				"image": "golang:1.27",
				"command": ["go", "build", "./..."]
			}
		},
		"evals": [
			{
				"id": "kube-agents/task-with-prebuild",
				"spec": "eval.py@kind_task",
				"image": "kube-agents-eval:v1",
				"command": ["./run.sh"],
				"resources": [
					{ "type": "sandbox" },
					{ "type": "kind-cluster" }
				],
				"prebuild": "kind-images"
			},
			{
				"id": "kube-agents/task-without-prebuild",
				"spec": "eval.py@simple_task"
			}
		]
	}`)

	manifest, err := ParseManifest(manifestJSON)
	if err != nil {
		t.Fatalf("ParseManifest failed: %v", err)
	}
	if err := ValidateManifest(manifest); err != nil {
		t.Fatalf("ValidateManifest failed: %v", err)
	}

	if len(manifest.Prebuilds) != 2 {
		t.Fatalf("len(manifest.Prebuilds) = %d, want 2", len(manifest.Prebuilds))
	}

	kindPrebuild, exists := manifest.Prebuilds["kind-images"]
	if !exists {
		t.Fatalf("expected prebuild %q in manifest.Prebuilds", "kind-images")
	}
	if kindPrebuild.Image != "kube-agents-builder:v1" {
		t.Errorf("kindPrebuild.Image = %q, want %q", kindPrebuild.Image, "kube-agents-builder:v1")
	}
	if len(kindPrebuild.Command) != 2 || kindPrebuild.Command[0] != "bash" || kindPrebuild.Command[1] != "hack/prebuild-images.sh" {
		t.Errorf("kindPrebuild.Command = %v, want [bash hack/prebuild-images.sh]", kindPrebuild.Command)
	}
	if kindPrebuild.TimeoutSeconds != 900 {
		t.Errorf("kindPrebuild.TimeoutSeconds = %d, want 900", kindPrebuild.TimeoutSeconds)
	}
	if len(kindPrebuild.Paths) != 3 || kindPrebuild.Paths[0] != "cmd/**" || kindPrebuild.Paths[2] != "Dockerfile" {
		t.Errorf("kindPrebuild.Paths = %v, want [cmd/** pkg/** Dockerfile]", kindPrebuild.Paths)
	}
	if len(kindPrebuild.Resources) != 2 {
		t.Fatalf("len(kindPrebuild.Resources) = %d, want 2", len(kindPrebuild.Resources))
	}
	if kindPrebuild.Resources[0].Type != v1alpha1.ResourceTypeSandbox {
		t.Errorf("kindPrebuild.Resources[0].Type = %q, want %q", kindPrebuild.Resources[0].Type, v1alpha1.ResourceTypeSandbox)
	}
	if kindPrebuild.Resources[1].Type != v1alpha1.ResourceTypeKindCluster {
		t.Errorf("kindPrebuild.Resources[1].Type = %q, want %q", kindPrebuild.Resources[1].Type, v1alpha1.ResourceTypeKindCluster)
	}

	if manifest.Evals[0].Prebuild != "kind-images" {
		t.Errorf("manifest.Evals[0].Prebuild = %q, want %q", manifest.Evals[0].Prebuild, "kind-images")
	}
	if manifest.Evals[1].Prebuild != "" {
		t.Errorf("manifest.Evals[1].Prebuild = %q, want empty string", manifest.Evals[1].Prebuild)
	}

	copied := manifest.DeepCopy()
	copiedPrebuild := copied.Prebuilds["kind-images"]
	copiedPrebuild.Command[0] = "sh"
	copiedPrebuild.Paths[0] = "other/**"
	copiedPrebuild.Resources[0].Limits[corev1.ResourceCPU] = resource.MustParse("1")
	if manifest.Prebuilds["kind-images"].Command[0] != "bash" {
		t.Errorf("DeepCopy shared Command slice with original manifest")
	}
	if manifest.Prebuilds["kind-images"].Paths[0] != "cmd/**" {
		t.Errorf("DeepCopy shared Paths slice with original manifest")
	}
	originalCPU := manifest.Prebuilds["kind-images"].Resources[0].Limits[corev1.ResourceCPU]
	if originalCPU.Cmp(resource.MustParse("4")) != 0 {
		t.Errorf("DeepCopy shared Resources Limits with original manifest: got %s, want 4", originalCPU.String())
	}
}

func TestValidateManifest_Prebuilds(t *testing.T) {
	validPrebuild := v1alpha1.ManifestPrebuild{
		Image:   "builder:v1",
		Command: []string{"./scripts/prebuild.sh"},
	}

	tests := []struct {
		name               string
		manifest           *v1alpha1.Manifest
		expectError        bool
		expectedSubstrings []string
	}{
		{
			name: "backward compatible manifest without prebuilds",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{ID: "task-1", Spec: "eval.py@task1"},
				},
			},
			expectError: false,
		},
		{
			name: "backward compatible manifest with empty prebuilds map",
			manifest: &v1alpha1.Manifest{
				Prebuilds: map[string]v1alpha1.ManifestPrebuild{},
				Evals: []v1alpha1.ManifestEval{
					{ID: "task-1", Spec: "eval.py@task1"},
				},
			},
			expectError: false,
		},
		{
			name: "valid manifest with prebuilds and tasks with and without prebuild",
			manifest: &v1alpha1.Manifest{
				Prebuilds: map[string]v1alpha1.ManifestPrebuild{
					"a": {
						Image:          "builder:v1",
						Command:        []string{"make", "images"},
						TimeoutSeconds: 0,
					},
					"kind-images": {
						Image:          "kube-agents-builder:v1",
						Command:        []string{"bash", "-c", "echo build"},
						TimeoutSeconds: 1800,
						Paths:          []string{"cmd/**", "pkg/**", "go.mod"},
						Resources: []v1alpha1.ManifestResource{
							{
								Type: v1alpha1.ResourceTypeSandbox,
								Limits: corev1.ResourceList{
									corev1.ResourceCPU:    resource.MustParse("16"),
									corev1.ResourceMemory: resource.MustParse("64Gi"),
								},
							},
							{
								Type: v1alpha1.ResourceTypeKindCluster,
								Limits: corev1.ResourceList{
									corev1.ResourceCPU:    resource.MustParse("6"),
									corev1.ResourceMemory: resource.MustParse("12Gi"),
								},
							},
						},
					},
					strings.Repeat("b", 63): validPrebuild,
				},
				Evals: []v1alpha1.ManifestEval{
					{ID: "task-with-kind-prebuild", Spec: "eval.py@t1", Prebuild: "kind-images"},
					{ID: "task-with-single-char-prebuild", Spec: "eval.py@t2", Prebuild: "a"},
					{ID: "task-without-prebuild", Spec: "eval.py@t3"},
				},
			},
			expectError: false,
		},
		{
			name: "undefined task prebuild with nil prebuilds map",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{ID: "task-missing-prebuild", Spec: "eval.py@t1", Prebuild: "kind-images"},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"task-missing-prebuild", "undefined prebuild", "kind-images"},
		},
		{
			name: "undefined task prebuild when other prebuilds exist",
			manifest: &v1alpha1.Manifest{
				Prebuilds: map[string]v1alpha1.ManifestPrebuild{
					"existing-prebuild": validPrebuild,
				},
				Evals: []v1alpha1.ManifestEval{
					{ID: "task-wrong-prebuild", Spec: "eval.py@t1", Prebuild: "other-prebuild"},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"task-wrong-prebuild", "undefined prebuild", "other-prebuild"},
		},
		{
			name: "whitespace task prebuild fails validation",
			manifest: &v1alpha1.Manifest{
				Prebuilds: map[string]v1alpha1.ManifestPrebuild{
					"existing-prebuild": validPrebuild,
				},
				Evals: []v1alpha1.ManifestEval{
					{ID: "task-whitespace-prebuild", Spec: "eval.py@t1", Prebuild: "   "},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"task-whitespace-prebuild", "undefined prebuild"},
		},
		{
			name: "empty prebuild image",
			manifest: &v1alpha1.Manifest{
				Prebuilds: map[string]v1alpha1.ManifestPrebuild{
					"no-image": {
						Image:   "",
						Command: []string{"./build.sh"},
					},
				},
				Evals: []v1alpha1.ManifestEval{
					{ID: "task-1", Spec: "eval.py@t1", Prebuild: "no-image"},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"no-image", "image"},
		},
		{
			name: "whitespace prebuild image",
			manifest: &v1alpha1.Manifest{
				Prebuilds: map[string]v1alpha1.ManifestPrebuild{
					"blank-image": {
						Image:   "   ",
						Command: []string{"./build.sh"},
					},
				},
				Evals: []v1alpha1.ManifestEval{
					{ID: "task-1", Spec: "eval.py@t1"},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"blank-image", "image"},
		},
		{
			name: "nil prebuild command",
			manifest: &v1alpha1.Manifest{
				Prebuilds: map[string]v1alpha1.ManifestPrebuild{
					"nil-command": {
						Image: "builder:v1",
					},
				},
				Evals: []v1alpha1.ManifestEval{
					{ID: "task-1", Spec: "eval.py@t1"},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"nil-command", "command"},
		},
		{
			name: "empty prebuild command slice",
			manifest: &v1alpha1.Manifest{
				Prebuilds: map[string]v1alpha1.ManifestPrebuild{
					"empty-command": {
						Image:   "builder:v1",
						Command: []string{},
					},
				},
				Evals: []v1alpha1.ManifestEval{
					{ID: "task-1", Spec: "eval.py@t1"},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"empty-command", "command"},
		},
		{
			name: "blank executable in prebuild command",
			manifest: &v1alpha1.Manifest{
				Prebuilds: map[string]v1alpha1.ManifestPrebuild{
					"blank-executable": {
						Image:   "builder:v1",
						Command: []string{"   "},
					},
				},
				Evals: []v1alpha1.ManifestEval{
					{ID: "task-1", Spec: "eval.py@t1"},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"blank-executable", "command"},
		},
		{
			name: "negative prebuild timeoutSeconds",
			manifest: &v1alpha1.Manifest{
				Prebuilds: map[string]v1alpha1.ManifestPrebuild{
					"neg-timeout": {
						Image:          "builder:v1",
						Command:        []string{"./build.sh"},
						TimeoutSeconds: -1,
					},
				},
				Evals: []v1alpha1.ManifestEval{
					{ID: "task-1", Spec: "eval.py@t1"},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"neg-timeout", "timeoutSeconds", "-1"},
		},
		{
			name: "invalid prebuild name empty",
			manifest: &v1alpha1.Manifest{
				Prebuilds: map[string]v1alpha1.ManifestPrebuild{
					"": validPrebuild,
				},
				Evals: []v1alpha1.ManifestEval{
					{ID: "task-1", Spec: "eval.py@t1"},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"invalid name"},
		},
		{
			name: "invalid prebuild name uppercase",
			manifest: &v1alpha1.Manifest{
				Prebuilds: map[string]v1alpha1.ManifestPrebuild{
					"Kind-Images": validPrebuild,
				},
				Evals: []v1alpha1.ManifestEval{
					{ID: "task-1", Spec: "eval.py@t1"},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"Kind-Images", "invalid name"},
		},
		{
			name: "invalid prebuild name underscore",
			manifest: &v1alpha1.Manifest{
				Prebuilds: map[string]v1alpha1.ManifestPrebuild{
					"kind_images": validPrebuild,
				},
				Evals: []v1alpha1.ManifestEval{
					{ID: "task-1", Spec: "eval.py@t1"},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"kind_images", "invalid name"},
		},
		{
			name: "invalid prebuild name leading dash",
			manifest: &v1alpha1.Manifest{
				Prebuilds: map[string]v1alpha1.ManifestPrebuild{
					"-kind": validPrebuild,
				},
				Evals: []v1alpha1.ManifestEval{
					{ID: "task-1", Spec: "eval.py@t1"},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"-kind", "invalid name"},
		},
		{
			name: "invalid prebuild name trailing dash",
			manifest: &v1alpha1.Manifest{
				Prebuilds: map[string]v1alpha1.ManifestPrebuild{
					"kind-": validPrebuild,
				},
				Evals: []v1alpha1.ManifestEval{
					{ID: "task-1", Spec: "eval.py@t1"},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"kind-", "invalid name"},
		},
		{
			name: "invalid prebuild name slash",
			manifest: &v1alpha1.Manifest{
				Prebuilds: map[string]v1alpha1.ManifestPrebuild{
					"kind/images": validPrebuild,
				},
				Evals: []v1alpha1.ManifestEval{
					{ID: "task-1", Spec: "eval.py@t1"},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"kind/images", "invalid name"},
		},
		{
			name: "invalid prebuild name exceeding 63 chars",
			manifest: &v1alpha1.Manifest{
				Prebuilds: map[string]v1alpha1.ManifestPrebuild{
					strings.Repeat("a", 64): validPrebuild,
				},
				Evals: []v1alpha1.ManifestEval{
					{ID: "task-1", Spec: "eval.py@t1"},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"invalid name"},
		},
		{
			name: "invalid prebuild resource empty type",
			manifest: &v1alpha1.Manifest{
				Prebuilds: map[string]v1alpha1.ManifestPrebuild{
					"bad-resource-type": {
						Image:     "builder:v1",
						Command:   []string{"./build.sh"},
						Resources: []v1alpha1.ManifestResource{{Type: ""}},
					},
				},
				Evals: []v1alpha1.ManifestEval{
					{ID: "task-1", Spec: "eval.py@t1"},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"bad-resource-type", "empty type"},
		},
		{
			name: "invalid prebuild resource limits on non-sandbox resource",
			manifest: &v1alpha1.Manifest{
				Prebuilds: map[string]v1alpha1.ManifestPrebuild{
					"bad-gcp-limits": {
						Image:   "builder:v1",
						Command: []string{"./build.sh"},
						Resources: []v1alpha1.ManifestResource{
							{
								Type:   v1alpha1.ResourceTypeGCPProject,
								Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")},
							},
						},
					},
				},
				Evals: []v1alpha1.ManifestEval{
					{ID: "task-1", Spec: "eval.py@t1"},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"bad-gcp-limits", "limits"},
		},
		{
			name: "invalid prebuild resource unsupported limit key",
			manifest: &v1alpha1.Manifest{
				Prebuilds: map[string]v1alpha1.ManifestPrebuild{
					"bad-limit-key": {
						Image:   "builder:v1",
						Command: []string{"./build.sh"},
						Resources: []v1alpha1.ManifestResource{
							{
								Type:   v1alpha1.ResourceTypeSandbox,
								Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
							},
						},
					},
				},
				Evals: []v1alpha1.ManifestEval{
					{ID: "task-1", Spec: "eval.py@t1"},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"bad-limit-key", "nvidia.com/gpu"},
		},
		{
			name: "invalid prebuild resource cpu over cap",
			manifest: &v1alpha1.Manifest{
				Prebuilds: map[string]v1alpha1.ManifestPrebuild{
					"over-cpu": {
						Image:   "builder:v1",
						Command: []string{"./build.sh"},
						Resources: []v1alpha1.ManifestResource{
							{
								Type:   v1alpha1.ResourceTypeKindCluster,
								Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("17")},
							},
						},
					},
				},
				Evals: []v1alpha1.ManifestEval{
					{ID: "task-1", Spec: "eval.py@t1"},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"over-cpu", "cpu", "17"},
		},
		{
			name: "invalid prebuild resource memory over cap",
			manifest: &v1alpha1.Manifest{
				Prebuilds: map[string]v1alpha1.ManifestPrebuild{
					"over-memory": {
						Image:   "builder:v1",
						Command: []string{"./build.sh"},
						Resources: []v1alpha1.ManifestResource{
							{
								Type:   v1alpha1.ResourceTypeSandbox,
								Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("65Gi")},
							},
						},
					},
				},
				Evals: []v1alpha1.ManifestEval{
					{ID: "task-1", Spec: "eval.py@t1"},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"over-memory", "memory", "65Gi"},
		},
		{
			name: "invalid prebuild resource zero cpu",
			manifest: &v1alpha1.Manifest{
				Prebuilds: map[string]v1alpha1.ManifestPrebuild{
					"zero-cpu": {
						Image:   "builder:v1",
						Command: []string{"./build.sh"},
						Resources: []v1alpha1.ManifestResource{
							{
								Type:   v1alpha1.ResourceTypeSandbox,
								Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("0")},
							},
						},
					},
				},
				Evals: []v1alpha1.ManifestEval{
					{ID: "task-1", Spec: "eval.py@t1"},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"zero-cpu", "cpu", "0"},
		},
		{
			name: "invalid prebuild path pattern",
			manifest: &v1alpha1.Manifest{
				Prebuilds: map[string]v1alpha1.ManifestPrebuild{
					"bad-path": {
						Image:   "builder:v1",
						Command: []string{"./build.sh"},
						Paths:   []string{"cmd/["},
					},
				},
				Evals: []v1alpha1.ManifestEval{
					{ID: "task-1", Spec: "eval.py@t1"},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"bad-path", "path pattern"},
		},
		{
			name: "empty prebuild path pattern",
			manifest: &v1alpha1.Manifest{
				Prebuilds: map[string]v1alpha1.ManifestPrebuild{
					"empty-path": {
						Image:   "builder:v1",
						Command: []string{"./build.sh"},
						Paths:   []string{""},
					},
				},
				Evals: []v1alpha1.ManifestEval{
					{ID: "task-1", Spec: "eval.py@t1"},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"empty-path", "empty path pattern"},
		},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			err := ValidateManifest(testCase.manifest)
			if !testCase.expectError {
				if err != nil {
					t.Fatalf("ValidateManifest unexpected error: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("ValidateManifest expected error, got nil")
			}
			errorMessage := err.Error()
			for _, expectedSubstring := range testCase.expectedSubstrings {
				if !strings.Contains(errorMessage, expectedSubstring) {
					t.Errorf("error %q should contain %q", errorMessage, expectedSubstring)
				}
			}
		})
	}
}

func TestParseManifest_TaskSetsInheritanceAndOverrides(t *testing.T) {
	manifestJSON := []byte(`{
		"images": [
			{ "name": "env-base:v1", "context": "hack/base" },
			{ "name": "env-override:v2", "context": "hack/override" }
		],
		"prebuilds": {
			"kind-images": {
				"image": "builder:v1",
				"command": ["bash", "hack/prebuild.sh"]
			},
			"alt-images": {
				"image": "builder:v2",
				"command": ["bash", "hack/alt-prebuild.sh"]
			}
		},
		"evals": [
			{
				"id": "standalone/basic",
				"spec": "basic.py@eval"
			}
		],
		"evalSets": [
			{
				"name": "kind-env",
				"image": "kube-agents-eval:v1",
				"workdir": "evals/kind",
				"resources": [
					{ "type": "sandbox", "limits": { "cpu": "2", "memory": "4Gi" } },
					{ "type": "kind-cluster", "limits": { "cpu": "6", "memory": "12Gi" } }
				],
				"images": ["env-base:v1"],
				"paths": ["pkg/**", "charts/**"],
				"cohort": "kind-suite",
				"prebuild": "kind-images",
				"setupCommand": ["bash", "hack/setup-kind.sh"],
				"setupTimeoutSeconds": 900,
				"resetCommand": ["bash", "hack/reset-kind.sh"],
				"resetTimeoutSeconds": 120,
				"maxSandboxes": 6,
				"evals": [
					{
						"id": "kind/inherited-first",
						"spec": "eval.py@first",
						"command": ["./run-task.sh", "first"]
					},
					{
						"id": "kind/inherited-second",
						"spec": "eval.py@second",
						"command": ["./run-task.sh", "second"],
						"timeoutSeconds": 450
					},
					{
						"id": "kind/overridden",
						"spec": "eval.py@overridden",
						"evalSet": "kind-env",
						"image": "custom-eval:v2",
						"workdir": "evals/custom",
						"resources": [
							{ "type": "sandbox", "limits": { "cpu": "4", "memory": "8Gi" } }
						],
						"images": ["env-override:v2"],
						"paths": ["cmd/**"],
						"cohort": "custom-cohort",
						"prebuild": "alt-images",
						"command": ["./run-custom.sh"],
						"timeoutSeconds": 600
					}
				]
			}
		]
	}`)

	manifest, err := ParseManifest(manifestJSON)
	if err != nil {
		t.Fatalf("ParseManifest failed: %v", err)
	}
	if err := ValidateManifest(manifest); err != nil {
		t.Fatalf("ValidateManifest failed: %v", err)
	}

	if len(manifest.EvalSets) != 1 {
		t.Fatalf("len(manifest.EvalSets) = %d, want 1", len(manifest.EvalSets))
	}
	taskSet := manifest.EvalSets[0]
	if taskSet.Name != "kind-env" {
		t.Errorf("taskSet.Name = %q, want %q", taskSet.Name, "kind-env")
	}
	if len(taskSet.Evals) != 0 {
		t.Errorf("expected normalized taskSet.Evals to be empty, got %d tasks", len(taskSet.Evals))
	}
	if taskSet.SetupTimeoutSeconds == nil || *taskSet.SetupTimeoutSeconds != 900 {
		t.Errorf("taskSet.SetupTimeoutSeconds = %v, want 900", taskSet.SetupTimeoutSeconds)
	}
	if taskSet.ResetTimeoutSeconds == nil || *taskSet.ResetTimeoutSeconds != 120 {
		t.Errorf("taskSet.ResetTimeoutSeconds = %v, want 120", taskSet.ResetTimeoutSeconds)
	}

	if len(manifest.Evals) != 4 {
		t.Fatalf("len(manifest.Evals) = %d, want 4", len(manifest.Evals))
	}

	standaloneTask := manifest.Evals[0]
	if standaloneTask.ID != "standalone/basic" || standaloneTask.EvalSet != "" || standaloneTask.Cohort != v1alpha1.DefaultCohort {
		t.Errorf("unexpected standalone task: %+v", standaloneTask)
	}

	inheritedFirst := manifest.Evals[1]
	if inheritedFirst.ID != "kind/inherited-first" {
		t.Errorf("inheritedFirst.ID = %q, want %q", inheritedFirst.ID, "kind/inherited-first")
	}
	if inheritedFirst.EvalSet != "kind-env" {
		t.Errorf("inheritedFirst.EvalSet = %q, want %q", inheritedFirst.EvalSet, "kind-env")
	}
	if inheritedFirst.Image != "kube-agents-eval:v1" {
		t.Errorf("inheritedFirst.Image = %q, want %q", inheritedFirst.Image, "kube-agents-eval:v1")
	}
	if inheritedFirst.Workdir != "evals/kind" {
		t.Errorf("inheritedFirst.Workdir = %q, want %q", inheritedFirst.Workdir, "evals/kind")
	}
	if inheritedFirst.Cohort != "kind-suite" {
		t.Errorf("inheritedFirst.Cohort = %q, want %q", inheritedFirst.Cohort, "kind-suite")
	}
	if inheritedFirst.Prebuild != "kind-images" {
		t.Errorf("inheritedFirst.Prebuild = %q, want %q", inheritedFirst.Prebuild, "kind-images")
	}
	if inheritedFirst.TimeoutSeconds != nil {
		t.Errorf("inheritedFirst.TimeoutSeconds = %v, want nil (set setup/reset timeouts must not populate task timeout)", *inheritedFirst.TimeoutSeconds)
	}
	if !reflect.DeepEqual(inheritedFirst.Images, []string{"env-base:v1"}) {
		t.Errorf("inheritedFirst.Images = %v, want [env-base:v1]", inheritedFirst.Images)
	}
	if !reflect.DeepEqual(inheritedFirst.Paths, []string{"pkg/**", "charts/**"}) {
		t.Errorf("inheritedFirst.Paths = %v, want [pkg/** charts/**]", inheritedFirst.Paths)
	}
	if len(inheritedFirst.Resources) != 2 || inheritedFirst.Resources[0].Type != v1alpha1.ResourceTypeSandbox || inheritedFirst.Resources[1].Type != v1alpha1.ResourceTypeKindCluster {
		t.Fatalf("inheritedFirst.Resources = %+v, want sandbox + kind-cluster", inheritedFirst.Resources)
	}
	inheritedCPU := inheritedFirst.Resources[0].Limits[corev1.ResourceCPU]
	if inheritedCPU.Cmp(resource.MustParse("2")) != 0 {
		t.Errorf("inheritedFirst sandbox CPU = %s, want 2", inheritedCPU.String())
	}

	inheritedSecond := manifest.Evals[2]
	if inheritedSecond.TimeoutSeconds == nil || *inheritedSecond.TimeoutSeconds != 450 {
		t.Errorf("inheritedSecond.TimeoutSeconds = %v, want 450", inheritedSecond.TimeoutSeconds)
	}

	// Verify inherited slices and resource limit maps are deep-copied and do not alias across tasks or the taskSet.
	manifest.Evals[1].Images[0] = "mutated-image:v9"
	manifest.Evals[1].Paths[0] = "mutated/**"
	manifest.Evals[1].Resources[0].Type = "mutated-type"
	manifest.Evals[1].Resources[0].Limits[corev1.ResourceCPU] = resource.MustParse("1")
	if manifest.Evals[2].Images[0] != "env-base:v1" || manifest.EvalSets[0].Images[0] != "env-base:v1" {
		t.Errorf("inherited Images slice was aliased across tasks or taskSet")
	}
	if manifest.Evals[2].Paths[0] != "pkg/**" || manifest.EvalSets[0].Paths[0] != "pkg/**" {
		t.Errorf("inherited Paths slice was aliased across tasks or taskSet")
	}
	if manifest.Evals[2].Resources[0].Type != v1alpha1.ResourceTypeSandbox || manifest.EvalSets[0].Resources[0].Type != v1alpha1.ResourceTypeSandbox {
		t.Errorf("inherited Resources slice was aliased across tasks or taskSet")
	}
	secondTaskCPU := manifest.Evals[2].Resources[0].Limits[corev1.ResourceCPU]
	taskSetCPU := manifest.EvalSets[0].Resources[0].Limits[corev1.ResourceCPU]
	if secondTaskCPU.Cmp(resource.MustParse("2")) != 0 || taskSetCPU.Cmp(resource.MustParse("2")) != 0 {
		t.Errorf("inherited Resources Limits map was aliased: secondTaskCPU=%s, taskSetCPU=%s, want 2", secondTaskCPU.String(), taskSetCPU.String())
	}

	overriddenTask := manifest.Evals[3]
	if overriddenTask.ID != "kind/overridden" {
		t.Errorf("overriddenTask.ID = %q, want %q", overriddenTask.ID, "kind/overridden")
	}
	if overriddenTask.EvalSet != "kind-env" {
		t.Errorf("overriddenTask.EvalSet = %q, want %q", overriddenTask.EvalSet, "kind-env")
	}
	if overriddenTask.Image != "custom-eval:v2" {
		t.Errorf("overriddenTask.Image = %q, want %q", overriddenTask.Image, "custom-eval:v2")
	}
	if overriddenTask.Workdir != "evals/custom" {
		t.Errorf("overriddenTask.Workdir = %q, want %q", overriddenTask.Workdir, "evals/custom")
	}
	if overriddenTask.Cohort != "custom-cohort" {
		t.Errorf("overriddenTask.Cohort = %q, want %q", overriddenTask.Cohort, "custom-cohort")
	}
	if overriddenTask.Prebuild != "alt-images" {
		t.Errorf("overriddenTask.Prebuild = %q, want %q", overriddenTask.Prebuild, "alt-images")
	}
	if overriddenTask.TimeoutSeconds == nil || *overriddenTask.TimeoutSeconds != 600 {
		t.Errorf("overriddenTask.TimeoutSeconds = %v, want 600", overriddenTask.TimeoutSeconds)
	}
	if !reflect.DeepEqual(overriddenTask.Images, []string{"env-override:v2"}) {
		t.Errorf("overriddenTask.Images = %v, want [env-override:v2]", overriddenTask.Images)
	}
	if !reflect.DeepEqual(overriddenTask.Paths, []string{"cmd/**"}) {
		t.Errorf("overriddenTask.Paths = %v, want [cmd/**]", overriddenTask.Paths)
	}
	if len(overriddenTask.Resources) != 1 || overriddenTask.Resources[0].Type != v1alpha1.ResourceTypeSandbox {
		t.Fatalf("overriddenTask.Resources = %+v, want single sandbox resource", overriddenTask.Resources)
	}
	overriddenCPU := overriddenTask.Resources[0].Limits[corev1.ResourceCPU]
	if overriddenCPU.Cmp(resource.MustParse("4")) != 0 {
		t.Errorf("overriddenTask sandbox CPU = %s, want 4", overriddenCPU.String())
	}

	if taskSet.MaxSandboxes == nil || *taskSet.MaxSandboxes != 6 {
		t.Errorf("taskSet.MaxSandboxes = %v, want 6", taskSet.MaxSandboxes)
	}

	// Verify DeepCopy isolates all slice and pointer fields on ManifestEvalSet.
	copiedManifest := manifest.DeepCopy()
	copiedManifest.EvalSets[0].SetupCommand[0] = "sh"
	copiedManifest.EvalSets[0].ResetCommand[0] = "sh"
	*copiedManifest.EvalSets[0].SetupTimeoutSeconds = 10
	*copiedManifest.EvalSets[0].ResetTimeoutSeconds = 10
	copiedManifest.EvalSets[0].Resources[0].Limits[corev1.ResourceCPU] = resource.MustParse("1")
	if manifest.EvalSets[0].SetupCommand[0] != "bash" || manifest.EvalSets[0].ResetCommand[0] != "bash" {
		t.Errorf("DeepCopy shared SetupCommand or ResetCommand slice with original manifest")
	}
	if *manifest.EvalSets[0].SetupTimeoutSeconds != 900 || *manifest.EvalSets[0].ResetTimeoutSeconds != 120 {
		t.Errorf("DeepCopy shared SetupTimeoutSeconds or ResetTimeoutSeconds pointer with original manifest")
	}
	originalSetCPU := manifest.EvalSets[0].Resources[0].Limits[corev1.ResourceCPU]
	if originalSetCPU.Cmp(resource.MustParse("2")) != 0 {
		t.Errorf("DeepCopy shared TaskSet Resources Limits with original manifest: got %s, want 2", originalSetCPU.String())
	}
}

func TestParseManifest_TaskSetsRoundTripAndIdempotency(t *testing.T) {
	testCases := []struct {
		name              string
		manifestJSON      string
		expectedTaskCount int
		expectedTaskOrder []string
	}{
		{
			name: "top-level tasks and multiple taskSets",
			manifestJSON: `{
				"evals": [
					{ "id": "top/task-1", "spec": "top.py@task1" }
				],
				"evalSets": [
					{
						"name": "set-alpha",
						"image": "eval-alpha:v1",
						"workdir": "evals/alpha",
						"paths": ["alpha/**"],
						"cohort": "alpha",
						"setupCommand": ["bash", "setup-alpha.sh"],
						"setupTimeoutSeconds": 600,
						"resetCommand": ["bash", "reset-alpha.sh"],
						"resetTimeoutSeconds": 60,
						"maxSandboxes": 4,
						"resources": [
							{ "type": "sandbox", "limits": { "cpu": "2", "memory": "4Gi" } }
						],
						"evals": [
							{ "id": "alpha/task-1", "spec": "alpha.py@t1", "command": ["./run.sh", "1"] },
							{ "id": "alpha/task-2", "spec": "alpha.py@t2", "command": ["./run.sh", "2"], "timeoutSeconds": 300 }
						]
					},
					{
						"name": "set-beta",
						"image": "eval-beta:v1",
						"evals": [
							{ "id": "beta/task-1", "spec": "beta.py@t1" }
						]
					}
				]
			}`,
			expectedTaskCount: 4,
			expectedTaskOrder: []string{"top/task-1", "alpha/task-1", "alpha/task-2", "beta/task-1"},
		},
		{
			name: "taskSets only without top-level tasks",
			manifestJSON: `{
				"evalSets": [
					{
						"name": "only-set",
						"image": "eval-only:v1",
						"setupCommand": ["./setup.sh"],
						"evals": [
							{ "id": "only/task-1", "spec": "only.py@t1" },
							{ "id": "only/task-2", "spec": "only.py@t2" }
						]
					}
				]
			}`,
			expectedTaskCount: 2,
			expectedTaskOrder: []string{"only/task-1", "only/task-2"},
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			parsedManifest, err := ParseManifest([]byte(testCase.manifestJSON))
			if err != nil {
				t.Fatalf("ParseManifest failed: %v", err)
			}
			if err := ValidateManifest(parsedManifest); err != nil {
				t.Fatalf("ValidateManifest failed: %v", err)
			}

			// Re-running NormalizeManifest and ValidateManifest in memory must be idempotent.
			NormalizeManifest(parsedManifest)
			if err := ValidateManifest(parsedManifest); err != nil {
				t.Fatalf("second ValidateManifest failed: %v", err)
			}

			if len(parsedManifest.Evals) != testCase.expectedTaskCount {
				t.Fatalf("len(parsedManifest.Evals) = %d, want %d", len(parsedManifest.Evals), testCase.expectedTaskCount)
			}
			for i, expectedID := range testCase.expectedTaskOrder {
				if parsedManifest.Evals[i].ID != expectedID {
					t.Errorf("task[%d].ID = %q, want %q", i, parsedManifest.Evals[i].ID, expectedID)
				}
			}

			marshaledBytes, err := json.Marshal(parsedManifest)
			if err != nil {
				t.Fatalf("json.Marshal failed: %v", err)
			}

			reparsedManifest, err := ParseManifest(marshaledBytes)
			if err != nil {
				t.Fatalf("round-trip ParseManifest failed: %v", err)
			}
			if err := ValidateManifest(reparsedManifest); err != nil {
				t.Fatalf("round-trip ValidateManifest failed: %v", err)
			}

			if len(reparsedManifest.Evals) != testCase.expectedTaskCount {
				t.Fatalf("round-trip len(Tasks) = %d, want %d (task duplication detected)", len(reparsedManifest.Evals), testCase.expectedTaskCount)
			}
			if !reflect.DeepEqual(parsedManifest, reparsedManifest) {
				t.Errorf("round-trip manifest mismatch:\ngot:  %+v\nwant: %+v", reparsedManifest, parsedManifest)
			}
		})
	}
}

func TestValidateManifest_TaskSets(t *testing.T) {
	intPointer := func(value int) *int {
		return &value
	}

	validPrebuild := v1alpha1.ManifestPrebuild{
		Image:   "builder:v1",
		Command: []string{"./scripts/prebuild.sh"},
	}

	tests := []struct {
		name               string
		manifest           *v1alpha1.Manifest
		expectError        bool
		expectedSubstrings []string
	}{
		{
			name: "backward compatible manifest without taskSets",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{ID: "task-1", Spec: "eval.py@t1"},
				},
			},
			expectError: false,
		},
		{
			name: "backward compatible manifest with empty taskSets slice",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{ID: "task-1", Spec: "eval.py@t1"},
				},
				EvalSets: []v1alpha1.ManifestEvalSet{},
			},
			expectError: false,
		},
		{
			name: "valid direct struct taskSets normalized by ValidateManifest",
			manifest: &v1alpha1.Manifest{
				Prebuilds: map[string]v1alpha1.ManifestPrebuild{
					"kind-images": validPrebuild,
				},
				EvalSets: []v1alpha1.ManifestEvalSet{
					{
						Name:                "a",
						Image:               "eval:v1",
						Workdir:             "evals/set-a",
						Cohort:              "nightly",
						Prebuild:            "kind-images",
						Paths:               []string{"pkg/**"},
						SetupCommand:        []string{"bash", "-c", "echo setup", ""},
						SetupTimeoutSeconds: intPointer(v1alpha1.MinEvalTimeoutSeconds),
						ResetCommand:        []string{"bash", "-c", "echo reset"},
						ResetTimeoutSeconds: intPointer(v1alpha1.MaxEvalTimeoutSeconds),
						Resources: []v1alpha1.ManifestResource{
							{
								Type: v1alpha1.ResourceTypeSandbox,
								Limits: corev1.ResourceList{
									corev1.ResourceCPU:    resource.MustParse("16"),
									corev1.ResourceMemory: resource.MustParse("64Gi"),
								},
							},
							{
								Type: v1alpha1.ResourceTypeKindCluster,
								Limits: corev1.ResourceList{
									corev1.ResourceCPU:    resource.MustParse("6"),
									corev1.ResourceMemory: resource.MustParse("12Gi"),
								},
							},
							{
								Type: v1alpha1.ResourceTypeGCPProject,
							},
						},
						Evals: []v1alpha1.ManifestEval{
							{ID: "set-a/task-1", Spec: "eval.py@t1", Command: []string{"./run.sh"}},
							{ID: "set-a/task-2", Spec: "eval.py@t2", EvalSet: "a"},
						},
					},
					{
						Name: strings.Repeat("b", 63),
						Resources: []v1alpha1.ManifestResource{
							{Type: v1alpha1.ResourceTypeSandbox},
						},
						Evals: []v1alpha1.ManifestEval{
							{ID: "set-b/task-1", Spec: "eval.py@b1", Image: "task-override:v1"},
						},
					},
				},
			},
			expectError: false,
		},
		{
			name: "invalid taskSet name empty",
			manifest: &v1alpha1.Manifest{
				EvalSets: []v1alpha1.ManifestEvalSet{
					{
						Name:  "",
						Evals: []v1alpha1.ManifestEval{{ID: "t1", Spec: "eval.py@t1"}},
					},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"invalid name"},
		},
		{
			name: "invalid taskSet name uppercase",
			manifest: &v1alpha1.Manifest{
				EvalSets: []v1alpha1.ManifestEvalSet{
					{
						Name:  "Kind-Env",
						Evals: []v1alpha1.ManifestEval{{ID: "t1", Spec: "eval.py@t1"}},
					},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"Kind-Env", "invalid name"},
		},
		{
			name: "invalid taskSet name underscore",
			manifest: &v1alpha1.Manifest{
				EvalSets: []v1alpha1.ManifestEvalSet{
					{
						Name:  "kind_env",
						Evals: []v1alpha1.ManifestEval{{ID: "t1", Spec: "eval.py@t1"}},
					},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"kind_env", "invalid name"},
		},
		{
			name: "invalid taskSet name leading dash",
			manifest: &v1alpha1.Manifest{
				EvalSets: []v1alpha1.ManifestEvalSet{
					{
						Name:  "-kind",
						Evals: []v1alpha1.ManifestEval{{ID: "t1", Spec: "eval.py@t1"}},
					},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"-kind", "invalid name"},
		},
		{
			name: "invalid taskSet name trailing dash",
			manifest: &v1alpha1.Manifest{
				EvalSets: []v1alpha1.ManifestEvalSet{
					{
						Name:  "kind-",
						Evals: []v1alpha1.ManifestEval{{ID: "t1", Spec: "eval.py@t1"}},
					},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"kind-", "invalid name"},
		},
		{
			name: "invalid taskSet name slash",
			manifest: &v1alpha1.Manifest{
				EvalSets: []v1alpha1.ManifestEvalSet{
					{
						Name:  "kind/env",
						Evals: []v1alpha1.ManifestEval{{ID: "t1", Spec: "eval.py@t1"}},
					},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"kind/env", "invalid name"},
		},
		{
			name: "invalid taskSet name exceeding 63 chars",
			manifest: &v1alpha1.Manifest{
				EvalSets: []v1alpha1.ManifestEvalSet{
					{
						Name:  strings.Repeat("a", 64),
						Evals: []v1alpha1.ManifestEval{{ID: "t1", Spec: "eval.py@t1"}},
					},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"invalid name"},
		},
		{
			name: "duplicate taskSet names",
			manifest: &v1alpha1.Manifest{
				EvalSets: []v1alpha1.ManifestEvalSet{
					{
						Name:  "dup-set",
						Evals: []v1alpha1.ManifestEval{{ID: "t1", Spec: "eval.py@t1"}},
					},
					{
						Name:  "dup-set",
						Evals: []v1alpha1.ManifestEval{{ID: "t2", Spec: "eval.py@t2"}},
					},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"duplicate evalSet name", "dup-set"},
		},
		{
			name: "empty taskSet with no top-level tasks",
			manifest: &v1alpha1.Manifest{
				EvalSets: []v1alpha1.ManifestEvalSet{
					{Name: "empty-set"},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"empty-set", "no evals"},
		},
		{
			name: "empty taskSet alongside top-level tasks",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{ID: "top-task", Spec: "eval.py@top"},
				},
				EvalSets: []v1alpha1.ManifestEvalSet{
					{Name: "empty-set", Evals: []v1alpha1.ManifestEval{}},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"empty-set", "no evals"},
		},
		{
			name: "empty taskSet alongside populated taskSet",
			manifest: &v1alpha1.Manifest{
				EvalSets: []v1alpha1.ManifestEvalSet{
					{
						Name:  "populated-set",
						Evals: []v1alpha1.ManifestEval{{ID: "t1", Spec: "eval.py@t1"}},
					},
					{
						Name: "empty-second-set",
					},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"empty-second-set", "no evals"},
		},
		{
			name: "undefined prebuild on taskSet with nil prebuilds",
			manifest: &v1alpha1.Manifest{
				EvalSets: []v1alpha1.ManifestEvalSet{
					{
						Name:     "kind-env",
						Prebuild: "missing-prebuild",
						Evals:    []v1alpha1.ManifestEval{{ID: "t1", Spec: "eval.py@t1"}},
					},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"kind-env", "undefined prebuild", "missing-prebuild"},
		},
		{
			name: "undefined prebuild on taskSet when other prebuilds exist",
			manifest: &v1alpha1.Manifest{
				Prebuilds: map[string]v1alpha1.ManifestPrebuild{
					"other-prebuild": validPrebuild,
				},
				EvalSets: []v1alpha1.ManifestEvalSet{
					{
						Name:     "kind-env",
						Prebuild: "missing-prebuild",
						Evals:    []v1alpha1.ManifestEval{{ID: "t1", Spec: "eval.py@t1"}},
					},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"kind-env", "undefined prebuild", "missing-prebuild"},
		},
		{
			name: "taskSet resource with empty type",
			manifest: &v1alpha1.Manifest{
				EvalSets: []v1alpha1.ManifestEvalSet{
					{
						Name:      "bad-resource",
						Resources: []v1alpha1.ManifestResource{{Type: ""}},
						Evals:     []v1alpha1.ManifestEval{{ID: "t1", Spec: "eval.py@t1"}},
					},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"bad-resource", "empty type"},
		},
		{
			name: "taskSet gcp-project resource with limits",
			manifest: &v1alpha1.Manifest{
				EvalSets: []v1alpha1.ManifestEvalSet{
					{
						Name: "gcp-limits",
						Resources: []v1alpha1.ManifestResource{
							{
								Type:   v1alpha1.ResourceTypeGCPProject,
								Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")},
							},
						},
						Evals: []v1alpha1.ManifestEval{{ID: "t1", Spec: "eval.py@t1"}},
					},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"gcp-limits", "limits"},
		},
		{
			name: "taskSet sandbox resource with cpu over cap",
			manifest: &v1alpha1.Manifest{
				EvalSets: []v1alpha1.ManifestEvalSet{
					{
						Name:  "over-cpu",
						Image: "eval:v1",
						Resources: []v1alpha1.ManifestResource{
							{
								Type:   v1alpha1.ResourceTypeSandbox,
								Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("17")},
							},
						},
						Evals: []v1alpha1.ManifestEval{{ID: "t1", Spec: "eval.py@t1"}},
					},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"over-cpu", "cpu", "17"},
		},
		{
			name: "taskSet kind-cluster resource with memory over cap",
			manifest: &v1alpha1.Manifest{
				EvalSets: []v1alpha1.ManifestEvalSet{
					{
						Name:  "over-memory",
						Image: "eval:v1",
						Resources: []v1alpha1.ManifestResource{
							{
								Type:   v1alpha1.ResourceTypeKindCluster,
								Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("65Gi")},
							},
						},
						Evals: []v1alpha1.ManifestEval{{ID: "t1", Spec: "eval.py@t1"}},
					},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"over-memory", "memory", "65Gi"},
		},
		{
			name: "taskSet sandbox resource with unsupported limit key",
			manifest: &v1alpha1.Manifest{
				EvalSets: []v1alpha1.ManifestEvalSet{
					{
						Name:  "bad-key",
						Image: "eval:v1",
						Resources: []v1alpha1.ManifestResource{
							{
								Type:   v1alpha1.ResourceTypeSandbox,
								Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
							},
						},
						Evals: []v1alpha1.ManifestEval{{ID: "t1", Spec: "eval.py@t1"}},
					},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"bad-key", "nvidia.com/gpu"},
		},
		{
			name: "taskSet setupTimeoutSeconds below minimum",
			manifest: &v1alpha1.Manifest{
				EvalSets: []v1alpha1.ManifestEvalSet{
					{
						Name:                "bad-setup-timeout",
						Image:               "eval:v1",
						SetupCommand:        []string{"./setup.sh"},
						SetupTimeoutSeconds: intPointer(0),
						Evals:               []v1alpha1.ManifestEval{{ID: "t1", Spec: "eval.py@t1"}},
					},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"bad-setup-timeout", "setupTimeoutSeconds", "0"},
		},
		{
			name: "taskSet setupTimeoutSeconds above maximum",
			manifest: &v1alpha1.Manifest{
				EvalSets: []v1alpha1.ManifestEvalSet{
					{
						Name:                "excess-setup-timeout",
						Image:               "eval:v1",
						SetupCommand:        []string{"./setup.sh"},
						SetupTimeoutSeconds: intPointer(v1alpha1.MaxEvalTimeoutSeconds + 1),
						Evals:               []v1alpha1.ManifestEval{{ID: "t1", Spec: "eval.py@t1"}},
					},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"excess-setup-timeout", "setupTimeoutSeconds", "7201"},
		},
		{
			name: "taskSet resetTimeoutSeconds below minimum",
			manifest: &v1alpha1.Manifest{
				EvalSets: []v1alpha1.ManifestEvalSet{
					{
						Name:                "bad-reset-timeout",
						Image:               "eval:v1",
						ResetCommand:        []string{"./reset.sh"},
						ResetTimeoutSeconds: intPointer(-5),
						Evals:               []v1alpha1.ManifestEval{{ID: "t1", Spec: "eval.py@t1"}},
					},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"bad-reset-timeout", "resetTimeoutSeconds", "-5"},
		},
		{
			name: "taskSet resetTimeoutSeconds above maximum",
			manifest: &v1alpha1.Manifest{
				EvalSets: []v1alpha1.ManifestEvalSet{
					{
						Name:                "excess-reset-timeout",
						Image:               "eval:v1",
						ResetCommand:        []string{"./reset.sh"},
						ResetTimeoutSeconds: intPointer(v1alpha1.MaxEvalTimeoutSeconds + 1),
						Evals:               []v1alpha1.ManifestEval{{ID: "t1", Spec: "eval.py@t1"}},
					},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"excess-reset-timeout", "resetTimeoutSeconds", "7201"},
		},
		{
			name: "taskSet maxSandboxes zero",
			manifest: &v1alpha1.Manifest{
				EvalSets: []v1alpha1.ManifestEvalSet{
					{
						Name:         "zero-max-sandboxes",
						Image:        "eval:v1",
						MaxSandboxes: intPointer(0),
						Evals:        []v1alpha1.ManifestEval{{ID: "t1", Spec: "eval.py@t1"}},
					},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"zero-max-sandboxes", "maxSandboxes", "0"},
		},
		{
			name: "taskSet maxSandboxes negative",
			manifest: &v1alpha1.Manifest{
				EvalSets: []v1alpha1.ManifestEvalSet{
					{
						Name:         "negative-max-sandboxes",
						Image:        "eval:v1",
						MaxSandboxes: intPointer(-3),
						Evals:        []v1alpha1.ManifestEval{{ID: "t1", Spec: "eval.py@t1"}},
					},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"negative-max-sandboxes", "maxSandboxes", "-3"},
		},
		{
			name: "taskSet setupCommand without image",
			manifest: &v1alpha1.Manifest{
				EvalSets: []v1alpha1.ManifestEvalSet{
					{
						Name:         "setup-no-image",
						SetupCommand: []string{"./setup.sh"},
						Evals:        []v1alpha1.ManifestEval{{ID: "t1", Spec: "eval.py@t1"}},
					},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"setup-no-image", "setupCommand", "image"},
		},
		{
			name: "taskSet setupCommand with whitespace image",
			manifest: &v1alpha1.Manifest{
				EvalSets: []v1alpha1.ManifestEvalSet{
					{
						Name:         "setup-blank-image",
						Image:        "   ",
						SetupCommand: []string{"./setup.sh"},
						Evals:        []v1alpha1.ManifestEval{{ID: "t1", Spec: "eval.py@t1"}},
					},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"setup-blank-image", "setupCommand", "image"},
		},
		{
			name: "taskSet setupCommand with blank executable",
			manifest: &v1alpha1.Manifest{
				EvalSets: []v1alpha1.ManifestEvalSet{
					{
						Name:         "setup-blank-exec",
						Image:        "eval:v1",
						SetupCommand: []string{"   ", "arg"},
						Evals:        []v1alpha1.ManifestEval{{ID: "t1", Spec: "eval.py@t1"}},
					},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"setup-blank-exec", "setupCommand", "executable"},
		},
		{
			name: "taskSet resetCommand without image",
			manifest: &v1alpha1.Manifest{
				EvalSets: []v1alpha1.ManifestEvalSet{
					{
						Name:         "reset-no-image",
						ResetCommand: []string{"./reset.sh"},
						Evals:        []v1alpha1.ManifestEval{{ID: "t1", Spec: "eval.py@t1"}},
					},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"reset-no-image", "resetCommand", "image"},
		},
		{
			name: "taskSet resetCommand with blank executable",
			manifest: &v1alpha1.Manifest{
				EvalSets: []v1alpha1.ManifestEvalSet{
					{
						Name:         "reset-blank-exec",
						Image:        "eval:v1",
						ResetCommand: []string{""},
						Evals:        []v1alpha1.ManifestEval{{ID: "t1", Spec: "eval.py@t1"}},
					},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"reset-blank-exec", "resetCommand", "executable"},
		},
		{
			name: "taskSet invalid workdir traversal",
			manifest: &v1alpha1.Manifest{
				EvalSets: []v1alpha1.ManifestEvalSet{
					{
						Name:    "bad-workdir",
						Workdir: "../outside",
						Evals:   []v1alpha1.ManifestEval{{ID: "t1", Spec: "eval.py@t1", Workdir: "safe"}},
					},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"bad-workdir", "workdir"},
		},
		{
			name: "taskSet invalid path pattern",
			manifest: &v1alpha1.Manifest{
				EvalSets: []v1alpha1.ManifestEvalSet{
					{
						Name:  "bad-paths",
						Paths: []string{"pkg/["},
						Evals: []v1alpha1.ManifestEval{{ID: "t1", Spec: "eval.py@t1", Paths: []string{"pkg/**"}}},
					},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"bad-paths", "path pattern"},
		},
		{
			name: "taskSet invalid cohort",
			manifest: &v1alpha1.Manifest{
				EvalSets: []v1alpha1.ManifestEvalSet{
					{
						Name:   "bad-cohort",
						Cohort: "-invalid",
						Evals:  []v1alpha1.ManifestEval{{ID: "t1", Spec: "eval.py@t1", Cohort: "valid"}},
					},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"bad-cohort", "cohort"},
		},
		{
			name: "nested task with mismatched taskSet name",
			manifest: &v1alpha1.Manifest{
				EvalSets: []v1alpha1.ManifestEvalSet{
					{
						Name: "set-a",
						Evals: []v1alpha1.ManifestEval{
							{ID: "t1", Spec: "eval.py@t1", EvalSet: "set-b"},
						},
					},
					{
						Name: "set-b",
						Evals: []v1alpha1.ManifestEval{
							{ID: "t2", Spec: "eval.py@t2"},
						},
					},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"t1", "set-a", "mismatched evalSet", "set-b"},
		},
		{
			name: "top-level task referencing unknown taskSet",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{ID: "orphan-task", Spec: "eval.py@t1", EvalSet: "missing-set"},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"orphan-task", "undefined evalSet", "missing-set"},
		},
		{
			name: "top-level task referencing whitespace taskSet",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{ID: "blank-set-task", Spec: "eval.py@t1", EvalSet: "   "},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"blank-set-task", "undefined evalSet"},
		},
		{
			name: "duplicate task ID between top-level and taskSet",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{ID: "shared-id", Spec: "eval.py@top"},
				},
				EvalSets: []v1alpha1.ManifestEvalSet{
					{
						Name:  "set-a",
						Evals: []v1alpha1.ManifestEval{{ID: "shared-id", Spec: "eval.py@nested"}},
					},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"duplicate eval id", "shared-id"},
		},
		{
			name: "duplicate task ID across two taskSets",
			manifest: &v1alpha1.Manifest{
				EvalSets: []v1alpha1.ManifestEvalSet{
					{
						Name:  "set-a",
						Evals: []v1alpha1.ManifestEval{{ID: "dup-id", Spec: "eval.py@a"}},
					},
					{
						Name:  "set-b",
						Evals: []v1alpha1.ManifestEval{{ID: "dup-id", Spec: "eval.py@b"}},
					},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"duplicate eval id", "dup-id"},
		},
		{
			name: "duplicate task ID within same taskSet",
			manifest: &v1alpha1.Manifest{
				EvalSets: []v1alpha1.ManifestEvalSet{
					{
						Name: "set-a",
						Evals: []v1alpha1.ManifestEval{
							{ID: "dup-in-set", Spec: "eval.py@a"},
							{ID: "dup-in-set", Spec: "eval.py@b"},
						},
					},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"duplicate eval id", "dup-in-set"},
		},
		{
			name: "inherited sandbox resource without image fails validation",
			manifest: &v1alpha1.Manifest{
				EvalSets: []v1alpha1.ManifestEvalSet{
					{
						Name:      "sandbox-no-image",
						Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
						Evals:     []v1alpha1.ManifestEval{{ID: "t1", Spec: "eval.py@t1"}},
					},
				},
			},
			expectError:        true,
			expectedSubstrings: []string{"t1", "sandbox resource without image"},
		},
		{
			name: "total tasks across top-level and taskSets exceeding MaxEvals",
			manifest: func() *v1alpha1.Manifest {
				topTasks := make([]v1alpha1.ManifestEval, MaxEvals/2)
				for i := range topTasks {
					topTasks[i] = v1alpha1.ManifestEval{
						ID:   fmt.Sprintf("top-%d", i),
						Spec: "eval.py@top",
					}
				}
				setTasks := make([]v1alpha1.ManifestEval, MaxEvals/2+1)
				for i := range setTasks {
					setTasks[i] = v1alpha1.ManifestEval{
						ID:   fmt.Sprintf("set-%d", i),
						Spec: "eval.py@set",
					}
				}
				return &v1alpha1.Manifest{
					Evals: topTasks,
					EvalSets: []v1alpha1.ManifestEvalSet{
						{Name: "large-set", Evals: setTasks},
					},
				}
			}(),
			expectError:        true,
			expectedSubstrings: []string{"exceeding maximum allowed"},
		},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			err := ValidateManifest(testCase.manifest)
			if !testCase.expectError {
				if err != nil {
					t.Fatalf("ValidateManifest unexpected error: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("ValidateManifest expected error, got nil")
			}
			errorMessage := err.Error()
			for _, expectedSubstring := range testCase.expectedSubstrings {
				if !strings.Contains(errorMessage, expectedSubstring) {
					t.Errorf("error %q should contain %q", errorMessage, expectedSubstring)
				}
			}
		})
	}
}

func TestParseAndValidateManifest_MismatchedNestedTaskSet(t *testing.T) {
	manifestJSON := []byte(`{
		"evalSets": [
			{
				"name": "set-a",
				"image": "eval:v1",
				"evals": [
					{ "id": "task-1", "spec": "eval.py@t1", "evalSet": "set-b" }
				]
			},
			{
				"name": "set-b",
				"image": "eval:v1",
				"evals": [
					{ "id": "task-2", "spec": "eval.py@t2" }
				]
			}
		]
	}`)

	manifest, err := ParseManifest(manifestJSON)
	if err != nil {
		t.Fatalf("ParseManifest failed: %v", err)
	}
	err = ValidateManifest(manifest)
	if err == nil {
		t.Fatalf("ValidateManifest expected mismatched taskSet error after ParseManifest, got nil")
	}
	for _, expectedSubstring := range []string{"task-1", "set-a", "mismatched evalSet", "set-b"} {
		if !strings.Contains(err.Error(), expectedSubstring) {
			t.Errorf("error %q should contain %q", err.Error(), expectedSubstring)
		}
	}
}

func TestParseManifest_NoLegacyTasksOrTaskSetsFallback(t *testing.T) {
	tests := []struct {
		name         string
		manifestJSON string
	}{
		{
			name:         "legacy tasks key is ignored",
			manifestJSON: `{"tasks":[{"id":"legacy/eval","spec":"eval.py@legacy"}]}`,
		},
		{
			name:         "legacy taskSets key is ignored",
			manifestJSON: `{"taskSets":[{"name":"legacy-set","tasks":[{"id":"legacy/eval","spec":"eval.py@legacy"}]}]}`,
		},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			manifest, err := ParseManifest([]byte(testCase.manifestJSON))
			if err != nil {
				t.Fatalf("ParseManifest unexpected error: %v", err)
			}
			if len(manifest.Evals) != 0 || len(manifest.EvalSets) != 0 {
				t.Fatalf("expected legacy keys to be ignored, got %d evals and %d evalSets", len(manifest.Evals), len(manifest.EvalSets))
			}
			err = ValidateManifest(manifest)
			if err == nil || !strings.Contains(err.Error(), "manifest contains no evals") {
				t.Fatalf("ValidateManifest error = %v, want error containing %q", err, "manifest contains no evals")
			}
		})
	}
}

func TestDockerResourceLimits(t *testing.T) {
	t.Run("parsed and validated from manifest JSON", func(t *testing.T) {
		manifestJSON := []byte(`{
			"evals": [
				{
					"id": "docker/custom",
					"spec": "eval.py@docker",
					"image": "docker-eval:v1",
					"command": ["./run.sh"],
					"resources": [
						{ "type": "sandbox" },
						{ "type": "docker", "limits": { "cpu": "2", "memory": "4Gi" } }
					]
				}
			]
		}`)

		manifest, err := ParseManifest(manifestJSON)
		if err != nil {
			t.Fatalf("ParseManifest failed: %v", err)
		}
		if err := ValidateManifest(manifest); err != nil {
			t.Fatalf("ValidateManifest failed: %v", err)
		}
		if err := ValidateEvalResources(manifest.Evals[0]); err != nil {
			t.Fatalf("ValidateEvalResources failed: %v", err)
		}
		limits := DockerResourceLimits(manifest.Evals[0])
		if got := limits[corev1.ResourceCPU]; got.Cmp(resource.MustParse("2")) != 0 {
			t.Errorf("docker cpu = %v, want 2", got)
		}
		if got := limits[corev1.ResourceMemory]; got.Cmp(resource.MustParse("4Gi")) != 0 {
			t.Errorf("docker memory = %v, want 4Gi", got)
		}
	})

	t.Run("merges limits across docker and kind-cluster without losing smaller-than-default override", func(t *testing.T) {
		eval := v1alpha1.ManifestEval{
			ID: "combined",
			Resources: []v1alpha1.ManifestResource{
				{Type: v1alpha1.ResourceTypeSandbox},
				{Type: v1alpha1.ResourceTypeDocker, Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")}},
				{Type: v1alpha1.ResourceTypeKindCluster, Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("12Gi")}},
			},
		}
		limits := DockerResourceLimits(eval)
		if got := limits[corev1.ResourceCPU]; got.Cmp(resource.MustParse("2")) != 0 {
			t.Errorf("combined cpu = %v, want 2", got)
		}
		if got := limits[corev1.ResourceMemory]; got.Cmp(resource.MustParse("12Gi")) != 0 {
			t.Errorf("combined memory = %v, want 12Gi", got)
		}
	})
}

func TestValidateManifest_RepoCheckoutVerifyPathsAndSandboxWorkdir(t *testing.T) {
	sandboxResources := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}
	validAgent := &v1alpha1.ManifestEvalAgent{InstructionPath: "/out/instruction.md"}

	testCases := []struct {
		name        string
		manifest    *v1alpha1.Manifest
		expectError bool
	}{
		{
			name: "sandbox agent eval with verify-only, verifyPaths, and absolute workdir",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{
						ID:           "tb/task1",
						Spec:         "tb/task1",
						Image:        "tb:v1",
						Workdir:      "/app",
						RepoCheckout: v1alpha1.RepoCheckoutVerifyOnly,
						VerifyPaths:  []string{"task1/tests", "scripts/verify.sh"},
						Command:      []string{"bash", SandboxRepoDirectory + "/task1/tests/test.sh"},
						Resources:    sandboxResources,
						Agent:        validAgent,
					},
				},
			},
			expectError: false,
		},
		{
			name: "sandbox agent eval with verify-only and container /workspace workdir allowed",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{
						ID:           "tb/prove-plus-comm",
						Spec:         "tb/prove-plus-comm",
						Image:        "tb:v1",
						Workdir:      "/workspace",
						RepoCheckout: v1alpha1.RepoCheckoutVerifyOnly,
						VerifyPaths:  []string{"examples/terminal-bench"},
						Command:      []string{"bash", SandboxRepoDirectory + "/examples/terminal-bench/run-task.sh"},
						Resources:    sandboxResources,
						Agent:        validAgent,
					},
				},
			},
			expectError: false,
		},
		{
			name: "sandbox eval with repoCheckout none and absolute workdir",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{
						ID:           "img/task1",
						Spec:         "img/task1",
						Image:        "tb:v1",
						Workdir:      "/app",
						RepoCheckout: v1alpha1.RepoCheckoutNone,
						Command:      []string{"pytest"},
						Resources:    sandboxResources,
					},
				},
			},
			expectError: false,
		},
		{
			name: "verifyPaths rejected with repoCheckout always",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{
						ID:           "code/task1",
						Spec:         "code/task1",
						Image:        "dev:v1",
						Workdir:      "sub/dir",
						RepoCheckout: v1alpha1.RepoCheckoutAlways,
						VerifyPaths:  []string{"grading/tests"},
						Command:      []string{"pytest", "grading/tests"},
						Resources:    sandboxResources,
						Agent:        validAgent,
					},
				},
			},
			expectError: true,
		},
		{
			name: "verifyPaths rejected when repoCheckout omitted",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{
						ID:          "code/task2",
						Spec:        "code/task2",
						Image:       "dev:v1",
						VerifyPaths: []string{"grading/tests"},
						Command:     []string{"pytest", "grading/tests"},
						Resources:   sandboxResources,
						Agent:       validAgent,
					},
				},
			},
			expectError: true,
		},
		{
			name: "workdir targeting SandboxRepoDirectory rejected with repoCheckout verify-only",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{
						ID:           "repo-workdir-verify-only",
						Spec:         "repo-workdir-verify-only",
						Image:        "tb:v1",
						Workdir:      SandboxRepoDirectory,
						RepoCheckout: v1alpha1.RepoCheckoutVerifyOnly,
						Command:      []string{"pytest"},
						Resources:    sandboxResources,
						Agent:        validAgent,
					},
				},
			},
			expectError: true,
		},
		{
			name: "workdir subpath under SandboxRepoDirectory rejected with repoCheckout none",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{
						ID:           "repo-subpath-none",
						Spec:         "repo-subpath-none",
						Image:        "tb:v1",
						Workdir:      SandboxRepoDirectory + "/subdir",
						RepoCheckout: v1alpha1.RepoCheckoutNone,
						Command:      []string{"pytest"},
						Resources:    sandboxResources,
					},
				},
			},
			expectError: true,
		},
		{
			name: "invalid repoCheckout enum rejected",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{
						ID:           "task1",
						Spec:         "task1",
						Image:        "tb:v1",
						RepoCheckout: "lazy",
						Resources:    sandboxResources,
					},
				},
			},
			expectError: true,
		},
		{
			name: "repoCheckout none rejected on non-sandbox eval",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{
						ID:           "inspect1",
						Spec:         "eval.py@t1",
						RepoCheckout: v1alpha1.RepoCheckoutNone,
					},
				},
			},
			expectError: true,
		},
		{
			name: "repoCheckout verify-only rejected without agent",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{
						ID:           "cmd-only",
						Spec:         "cmd-only",
						Image:        "tb:v1",
						RepoCheckout: v1alpha1.RepoCheckoutVerifyOnly,
						Command:      []string{"pytest"},
						Resources:    sandboxResources,
					},
				},
			},
			expectError: true,
		},
		{
			name: "verifyPaths rejected without agent",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{
						ID:          "cmd-only",
						Spec:        "cmd-only",
						Image:       "tb:v1",
						VerifyPaths: []string{"tests"},
						Command:     []string{"pytest"},
						Resources:   sandboxResources,
					},
				},
			},
			expectError: true,
		},
		{
			name: "verifyPaths rejected with repoCheckout none",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{
						ID:           "agent-none",
						Spec:         "agent-none",
						Image:        "tb:v1",
						RepoCheckout: v1alpha1.RepoCheckoutNone,
						VerifyPaths:  []string{"tests"},
						Command:      []string{"pytest"},
						Resources:    sandboxResources,
						Agent:        validAgent,
					},
				},
			},
			expectError: true,
		},
		{
			name: "verifyPaths leading dash after clean rejected",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{
						ID:           "agent-dash-flag",
						Spec:         "agent-dash-flag",
						Image:        "tb:v1",
						RepoCheckout: v1alpha1.RepoCheckoutVerifyOnly,
						VerifyPaths:  []string{"./--checkpoint=1"},
						Command:      []string{"pytest"},
						Resources:    sandboxResources,
						Agent:        validAgent,
					},
				},
			},
			expectError: true,
		},
		{
			name: "verifyPaths traversal rejected",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{
						ID:           "agent-traversal",
						Spec:         "agent-traversal",
						Image:        "tb:v1",
						RepoCheckout: v1alpha1.RepoCheckoutVerifyOnly,
						VerifyPaths:  []string{"../secret"},
						Command:      []string{"pytest"},
						Resources:    sandboxResources,
						Agent:        validAgent,
					},
				},
			},
			expectError: true,
		},
		{
			name: "verifyPaths .git rejected",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{
						ID:           "agent-git",
						Spec:         "agent-git",
						Image:        "tb:v1",
						RepoCheckout: v1alpha1.RepoCheckoutVerifyOnly,
						VerifyPaths:  []string{".git/config"},
						Command:      []string{"pytest"},
						Resources:    sandboxResources,
						Agent:        validAgent,
					},
				},
			},
			expectError: true,
		},
		{
			name: "verifyPaths duplicate rejected",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{
						ID:           "agent-dup",
						Spec:         "agent-dup",
						Image:        "tb:v1",
						RepoCheckout: v1alpha1.RepoCheckoutVerifyOnly,
						VerifyPaths:  []string{"tests/unit", "tests/./unit"},
						Command:      []string{"pytest"},
						Resources:    sandboxResources,
						Agent:        validAgent,
					},
				},
			},
			expectError: true,
		},
		{
			name: "relative workdir rejected with repoCheckout none",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{
						ID:           "rel-none",
						Spec:         "rel-none",
						Image:        "tb:v1",
						Workdir:      "subdir",
						RepoCheckout: v1alpha1.RepoCheckoutNone,
						Command:      []string{"pytest"},
						Resources:    sandboxResources,
					},
				},
			},
			expectError: true,
		},
		{
			name: "relative workdir rejected with repoCheckout verify-only",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{
						ID:           "rel-verify-only",
						Spec:         "rel-verify-only",
						Image:        "tb:v1",
						Workdir:      "subdir",
						RepoCheckout: v1alpha1.RepoCheckoutVerifyOnly,
						Command:      []string{"pytest"},
						Resources:    sandboxResources,
						Agent:        validAgent,
					},
				},
			},
			expectError: true,
		},
		{
			name: "absolute workdir with traversal rejected on sandbox eval",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{
						ID:        "abs-traversal",
						Spec:      "abs-traversal",
						Image:     "tb:v1",
						Workdir:   "/app/../etc",
						Command:   []string{"pytest"},
						Resources: sandboxResources,
					},
				},
			},
			expectError: true,
		},
		{
			name: "evalSet inherits repoCheckout, verifyPaths, and absolute workdir",
			manifest: &v1alpha1.Manifest{
				EvalSets: []v1alpha1.ManifestEvalSet{
					{
						Name:         "tb-set",
						Image:        "tb:v1",
						Workdir:      "/app",
						RepoCheckout: v1alpha1.RepoCheckoutVerifyOnly,
						VerifyPaths:  []string{"shared/tests"},
						Resources:    sandboxResources,
						Evals: []v1alpha1.ManifestEval{
							{
								ID:      "tb-set/task1",
								Spec:    "tb/task1",
								Command: []string{"bash", SandboxRepoDirectory + "/shared/tests/test.sh"},
								Agent:   validAgent,
							},
							{
								ID:           "tb-set/task2",
								Spec:         "tb/task2",
								Workdir:      "/srv",
								RepoCheckout: v1alpha1.RepoCheckoutNone,
								Command:      []string{"pytest"},
							},
						},
					},
				},
			},
			expectError: false,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			err := ValidateManifest(testCase.manifest)
			if testCase.expectError {
				if err == nil {
					t.Fatalf("expected validation error, got nil")
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected validation error: %v", err)
			}
			if testCase.name == "evalSet inherits repoCheckout, verifyPaths, and absolute workdir" {
				first := testCase.manifest.Evals[0]
				if first.Workdir != "/app" || first.RepoCheckout != v1alpha1.RepoCheckoutVerifyOnly || len(first.VerifyPaths) != 1 || first.VerifyPaths[0] != "shared/tests" {
					t.Errorf("unexpected inherited fields on first eval: %+v", first)
				}
				second := testCase.manifest.Evals[1]
				if second.Workdir != "/srv" || second.RepoCheckout != v1alpha1.RepoCheckoutNone {
					t.Errorf("unexpected overridden fields on second eval: %+v", second)
				}
			}
		})
	}
}
