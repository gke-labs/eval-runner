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
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/buildkitcache"
	"github.com/gke-labs/eval-runner/pkg/kindbootstrap"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

func TestSandboxNameForRun(t *testing.T) {
	tests := []struct {
		runName  string
		expected string
	}{
		{
			runName:  "my-run",
			expected: "discovery-my-run",
		},
		{
			runName:  "support-agent-abc123",
			expected: "discovery-support-agent-abc123",
		},
	}

	for _, tc := range tests {
		got := SandboxNameForRun(tc.runName)
		if got != tc.expected {
			t.Errorf("SandboxNameForRun(%q) = %q; want %q", tc.runName, got, tc.expected)
		}
		if len(got) > 63 {
			t.Errorf("SandboxNameForRun(%q) length %d > 63", tc.runName, len(got))
		}
	}

	// Long run name test
	longRunName := strings.Repeat("long-run-name-test-part", 5) // > 100 chars
	gotLong := SandboxNameForRun(longRunName)
	if len(gotLong) > 63 {
		t.Errorf("SandboxNameForRun for long name exceeded 63 chars: length = %d", len(gotLong))
	}
	if !strings.HasPrefix(gotLong, "discovery-") {
		t.Errorf("SandboxNameForRun for long name missing prefix: %s", gotLong)
	}
}

func TestBuildSandbox(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-run-123",
			Namespace: "eval-runner",
			UID:       types.UID("1111-2222-3333"),
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "git://git-server/repo.git",
				Commit: "abc1234",
			},
		},
	}

	sb := BuildSandbox(run, "eval-runner-sandbox", AuthTokenDigest("test"))

	if sb.Name != "discovery-test-run-123" {
		t.Errorf("Unexpected sandbox name: %s", sb.Name)
	}
	if sb.Namespace != "eval-runner-sandbox" {
		t.Errorf("Unexpected sandbox namespace: %s", sb.Namespace)
	}

	// Labels
	if sb.Labels[LabelRunName] != run.Name {
		t.Errorf("Missing/incorrect %s label: %s", LabelRunName, sb.Labels[LabelRunName])
	}
	if sb.Labels[LabelRunNamespace] != run.Namespace {
		t.Errorf("Missing/incorrect %s label: %s", LabelRunNamespace, sb.Labels[LabelRunNamespace])
	}
	if sb.Labels[LabelRunUID] != string(run.UID) {
		t.Errorf("Missing/incorrect %s label: %s", LabelRunUID, sb.Labels[LabelRunUID])
	}
	if sb.Labels[LabelRole] != "discovery" {
		t.Errorf("Missing/incorrect %s label: %s", LabelRole, sb.Labels[LabelRole])
	}
	if sb.Labels[LabelSandbox] != "true" {
		t.Errorf("Missing/incorrect %s label: %s", LabelSandbox, sb.Labels[LabelSandbox])
	}
	if sb.Spec.PodTemplate.ObjectMeta.Labels[LabelSandbox] != "true" {
		t.Errorf("Missing/incorrect pod template %s label: %s", LabelSandbox, sb.Spec.PodTemplate.ObjectMeta.Labels[LabelSandbox])
	}

	// Zero-privilege checks (concept §3.2)
	podSpec := sb.Spec.PodTemplate.Spec
	if podSpec.AutomountServiceAccountToken == nil || *podSpec.AutomountServiceAccountToken != false {
		t.Errorf("AutomountServiceAccountToken must be false, got: %v", podSpec.AutomountServiceAccountToken)
	}

	if podSpec.SecurityContext == nil {
		t.Fatalf("Pod SecurityContext is nil")
	}
	if podSpec.SecurityContext.RunAsNonRoot == nil || !*podSpec.SecurityContext.RunAsNonRoot {
		t.Errorf("RunAsNonRoot must be true")
	}
	if podSpec.SecurityContext.RunAsUser == nil || *podSpec.SecurityContext.RunAsUser == 0 {
		t.Errorf("RunAsUser must be non-zero (non-root)")
	}
	if podSpec.SecurityContext.SeccompProfile == nil || podSpec.SecurityContext.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Errorf("Pod SeccompProfile must be RuntimeDefault, got: %v", podSpec.SecurityContext.SeccompProfile)
	}

	// InitContainers check (topology B injection)
	if len(podSpec.InitContainers) != 1 {
		t.Fatalf("Expected 1 initContainer, got %d", len(podSpec.InitContainers))
	}
	initC := podSpec.InitContainers[0]
	if initC.Name != SandboxdInitContainerName {
		t.Errorf("Expected initContainer name %s, got %s", SandboxdInitContainerName, initC.Name)
	}
	if initC.Image != SandboxdImage {
		t.Errorf("Expected sandboxd image %s, got %s", SandboxdImage, initC.Image)
	}
	if initC.SecurityContext == nil || initC.SecurityContext.RunAsNonRoot == nil || !*initC.SecurityContext.RunAsNonRoot {
		t.Errorf("InitContainer must run as non-root")
	}

	// App container check
	if len(podSpec.Containers) != 1 {
		t.Fatalf("Expected 1 container, got %d", len(podSpec.Containers))
	}
	c := podSpec.Containers[0]
	if c.Image != DiscoveryImage {
		t.Errorf("Expected pinned image %s, got %s", DiscoveryImage, c.Image)
	}

	if c.SecurityContext == nil {
		t.Fatalf("Container SecurityContext is nil")
	}
	if c.SecurityContext.AllowPrivilegeEscalation == nil || *c.SecurityContext.AllowPrivilegeEscalation {
		t.Errorf("AllowPrivilegeEscalation must be false")
	}
	if c.SecurityContext.RunAsNonRoot == nil || !*c.SecurityContext.RunAsNonRoot {
		t.Errorf("Container RunAsNonRoot must be true")
	}
	if c.SecurityContext.Capabilities == nil || len(c.SecurityContext.Capabilities.Drop) != 1 || c.SecurityContext.Capabilities.Drop[0] != "ALL" {
		t.Errorf("Expected Drop ALL capabilities, got: %v", c.SecurityContext.Capabilities)
	}
	if c.SecurityContext.SeccompProfile == nil || c.SecurityContext.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Errorf("Container SeccompProfile must be RuntimeDefault, got: %v", c.SecurityContext.SeccompProfile)
	}

	// Command should run sandboxd
	if len(c.Command) == 0 || !strings.Contains(c.Command[0], "sandboxd") {
		t.Errorf("Expected container command to run sandboxd, got: %v", c.Command)
	}

	// Ports: 8080 (REST), 9090 (gRPC), and 8081 (health)
	if len(c.Ports) != 3 {
		t.Fatalf("Expected 3 container ports, got %d", len(c.Ports))
	}
	var has8080, has9090, has8081 bool
	for _, p := range c.Ports {
		if p.ContainerPort == 8080 {
			has8080 = true
		}
		if p.ContainerPort == 9090 {
			has9090 = true
		}
		if p.ContainerPort == 8081 {
			has8081 = true
		}
	}
	if !has8080 || !has9090 || !has8081 {
		t.Errorf("Expected ports 8080, 9090, and 8081, got: %v", c.Ports)
	}

	// Readiness probe
	if c.ReadinessProbe == nil || c.ReadinessProbe.HTTPGet == nil {
		t.Fatalf("Expected HTTPGet readiness probe")
	}
	if c.ReadinessProbe.HTTPGet.Path != "/v1/health" || c.ReadinessProbe.HTTPGet.Port.IntValue() != 8081 {
		t.Errorf("Expected readiness probe GET /v1/health on 8081, got: %+v", c.ReadinessProbe.HTTPGet)
	}

	// Resources checks
	expectedCPURequest := resource.MustParse("100m")
	expectedMemoryRequest := resource.MustParse("128Mi")
	expectedDiscoveryCPULimit := resource.MustParse("2")
	expectedMemoryLimit := resource.MustParse("512Mi")
	expectedSandboxdInitCPULimit := resource.MustParse("500m")

	if c.Resources.Requests.Cpu().Cmp(expectedCPURequest) != 0 {
		t.Errorf("Expected discovery container CPU request %v, got %v", expectedCPURequest, c.Resources.Requests.Cpu())
	}
	if c.Resources.Requests.Memory().Cmp(expectedMemoryRequest) != 0 {
		t.Errorf("Expected discovery container Memory request %v, got %v", expectedMemoryRequest, c.Resources.Requests.Memory())
	}
	if c.Resources.Limits.Cpu().Cmp(expectedDiscoveryCPULimit) != 0 {
		t.Errorf("Expected discovery container CPU limit %v, got %v", expectedDiscoveryCPULimit, c.Resources.Limits.Cpu())
	}
	if c.Resources.Limits.Memory().Cmp(expectedMemoryLimit) != 0 {
		t.Errorf("Expected discovery container Memory limit %v, got %v", expectedMemoryLimit, c.Resources.Limits.Memory())
	}
	if initC.Resources.Requests.Cpu().Cmp(expectedCPURequest) != 0 {
		t.Errorf("Expected %s init container CPU request %v, got %v", SandboxdInitContainerName, expectedCPURequest, initC.Resources.Requests.Cpu())
	}
	if initC.Resources.Requests.Memory().Cmp(expectedMemoryRequest) != 0 {
		t.Errorf("Expected %s init container Memory request %v, got %v", SandboxdInitContainerName, expectedMemoryRequest, initC.Resources.Requests.Memory())
	}
	if initC.Resources.Limits.Cpu().Cmp(expectedSandboxdInitCPULimit) != 0 {
		t.Errorf("Expected %s init container CPU limit %v, got %v", SandboxdInitContainerName, expectedSandboxdInitCPULimit, initC.Resources.Limits.Cpu())
	}
	if initC.Resources.Limits.Memory().Cmp(expectedMemoryLimit) != 0 {
		t.Errorf("Expected %s init container Memory limit %v, got %v", SandboxdInitContainerName, expectedMemoryLimit, initC.Resources.Limits.Memory())
	}

	// Volumes
	if len(podSpec.Volumes) != 4 {
		t.Fatalf("Expected 4 volumes, got %d", len(podSpec.Volumes))
	}

	// Negative assertion: discovery sandbox container has no EnvFrom
	if len(c.EnvFrom) != 0 {
		t.Errorf("Discovery container must not have EnvFrom, got: %+v", c.EnvFrom)
	}
}

func TestBuildSandbox_WithAuthToken(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-run-auth",
			Namespace: "eval-runner",
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL: "git://git-server/repo.git",
			},
		},
	}

	token := "test-secret-token-12345"
	digest := AuthTokenDigest(token)
	if digest == "" || len(digest) != 64 {
		t.Fatalf("Expected 64-char hex digest, got %q", digest)
	}

	sb := BuildSandbox(run, "eval-runner-sandbox", digest)
	containers := sb.Spec.PodTemplate.Spec.Containers
	if len(containers) != 1 {
		t.Fatalf("Expected 1 container, got %d", len(containers))
	}

	cmd := containers[0].Command
	expectedFlag := "--auth-token-sha256=" + digest
	var found bool
	for _, arg := range cmd {
		if arg == expectedFlag {
			found = true
			break
		}
	}
	if !found {
		t.Errorf("Expected command to contain %q, got: %v", expectedFlag, cmd)
	}
}

func TestAuthSecretNameForRun(t *testing.T) {
	name := AuthSecretNameForRun("short-name")
	if name != "discovery-auth-short-name" {
		t.Errorf("Unexpected secret name: %s", name)
	}

	longName := strings.Repeat("a", 100)
	gotLong := AuthSecretNameForRun(longName)
	if len(gotLong) > 63 {
		t.Errorf("Secret name exceeds 63 characters: %d (%s)", len(gotLong), gotLong)
	}
	if !strings.HasPrefix(gotLong, "discovery-auth-") {
		t.Errorf("Secret name missing prefix: %s", gotLong)
	}
}

func TestEvalAuthSecretNameForRun(t *testing.T) {
	name := EvalAuthSecretNameForRun("short-run", "docs/readme_comprehension")
	if len(name) > 63 {
		t.Errorf("Eval auth secret name exceeds 63 characters: %d (%s)", len(name), name)
	}
	if !strings.HasPrefix(name, "eval-auth-") {
		t.Errorf("Eval auth secret name missing prefix: %s", name)
	}
}

func TestBuildSandbox_EmptyAuthTokenPanics(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-run-empty-token",
			Namespace: "eval-runner",
		},
	}
	defer func() {
		if r := recover(); r == nil {
			t.Errorf("Expected BuildSandbox to panic on empty authTokenDigest")
		}
	}()
	BuildSandbox(run, "eval-runner-sandbox", "")
}

func TestEvalSandboxNameForRun(t *testing.T) {
	name1 := EvalSandboxNameForRun("my-run", "docs/readme_comprehension")
	if len(name1) > 63 {
		t.Errorf("EvalSandboxNameForRun exceeded 63 chars: %d", len(name1))
	}
	if !strings.HasPrefix(name1, "eval-my-run-") {
		t.Errorf("Expected prefix 'eval-my-run-', got %s", name1)
	}

	// Long run name and task ID
	longRun := strings.Repeat("a", 50)
	longTask := strings.Repeat("b", 50)
	name2 := EvalSandboxNameForRun(longRun, longTask)
	if len(name2) > 63 {
		t.Errorf("EvalSandboxNameForRun for long names exceeded 63 chars: %d", len(name2))
	}
}

func TestEvalSessionNameForRun(t *testing.T) {
	nameAttempt0 := EvalSessionNameForRun("my-run", "terminal-bench/hello-world", 0)
	if len(nameAttempt0) > 63 {
		t.Errorf("EvalSessionNameForRun exceeded 63 chars: %d (%s)", len(nameAttempt0), nameAttempt0)
	}
	if !strings.HasPrefix(nameAttempt0, "session-my-run-") {
		t.Errorf("Expected prefix 'session-my-run-', got %s", nameAttempt0)
	}
	nameAttempt1 := EvalSessionNameForRun("my-run", "terminal-bench/hello-world", 1)
	if nameAttempt0 == nameAttempt1 {
		t.Errorf("Expected distinct session names across attempts, both got %s", nameAttempt0)
	}

	longRun := strings.Repeat("a", 50)
	longTask := strings.Repeat("b", 50)
	longName := EvalSessionNameForRun(longRun, longTask, 0)
	if len(longName) > 63 {
		t.Errorf("EvalSessionNameForRun for long names exceeded 63 chars: %d (%s)", len(longName), longName)
	}
}

func TestBuildEvalSandbox_NoModelSecretInjected(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-run",
			Namespace: "eval-runner",
			UID:       types.UID("run-uid-123"),
		},
	}

	token := "sample-task-auth-token-12345"
	digest := AuthTokenDigest(token)

	sb := BuildEvalSandbox(run, "docs/readme_comprehension", EvalSandboxConfig{
		Namespace:         "eval-runner-sandbox",
		SampleRunnerImage: "sample-runner:e2e",
		AuthTokenDigest:   digest,
	})

	if sb.Labels[LabelRole] != RoleSample {
		t.Errorf("Expected role %s, got %s", RoleSample, sb.Labels[LabelRole])
	}
	if sb.Labels[LabelSandbox] != "true" {
		t.Errorf("Expected sandbox label 'true', got %s", sb.Labels[LabelSandbox])
	}
	if sb.Annotations[AnnotationEvalID] != "docs/readme_comprehension" {
		t.Errorf("Expected task ID annotation, got %s", sb.Annotations[AnnotationEvalID])
	}

	c := sb.Spec.PodTemplate.Spec.Containers[0]
	if c.Image != "sample-runner:e2e" {
		t.Errorf("Expected image sample-runner:e2e, got %s", c.Image)
	}
	if len(c.EnvFrom) != 0 {
		t.Errorf("Expected no EnvFrom in task sandbox container, got: %v", c.EnvFrom)
	}
	for _, envVar := range c.Env {
		if envVar.ValueFrom != nil {
			t.Errorf("Expected literal value without ValueFrom in task sandbox container: %s", envVar.Name)
		}
	}
	var foundGeminiKey bool
	for _, envVar := range c.Env {
		if envVar.Name == "GEMINI_API_KEY" {
			foundGeminiKey = true
			if envVar.Value != PlaceholderModelCredential {
				t.Errorf("Expected GEMINI_API_KEY = %q, got %q", PlaceholderModelCredential, envVar.Value)
			}
		}
	}
	if !foundGeminiKey {
		t.Errorf("Expected placeholder GEMINI_API_KEY in sample-runner task container")
	}

	expectedFlag := "--auth-token-sha256=" + digest
	var foundFlag bool
	for _, arg := range c.Command {
		if arg == expectedFlag {
			foundFlag = true
			break
		}
	}
	if !foundFlag {
		t.Errorf("Expected command to contain %q, got: %v", expectedFlag, c.Command)
	}
}

func TestBuildEvalSandbox_PlaceholderModelCredentials(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-run-credentials",
			Namespace: "eval-runner",
		},
	}
	digest := AuthTokenDigest("dummy-token")

	// Case 1: Sample-runner task gets placeholder credentials for model SDKs
	sampleRunnerSandbox := BuildEvalSandbox(run, "docs/readme_comprehension", EvalSandboxConfig{
		Namespace:         "eval-runner-sandbox",
		SampleRunnerImage: "sample-runner:latest",
		AuthTokenDigest:   digest,
		SandboxEval:       false,
	})

	sampleContainer := sampleRunnerSandbox.Spec.PodTemplate.Spec.Containers[0]
	if len(sampleContainer.EnvFrom) != 0 {
		t.Errorf("Expected no EnvFrom in sample-runner container, got %v", sampleContainer.EnvFrom)
	}
	if len(sampleContainer.Env) != len(PlaceholderModelCredentialEnvironmentVariables) {
		t.Fatalf("Expected %d placeholder environment variables, got %d", len(PlaceholderModelCredentialEnvironmentVariables), len(sampleContainer.Env))
	}

	envMap := make(map[string]corev1.EnvVar)
	for _, environmentVariable := range sampleContainer.Env {
		envMap[environmentVariable.Name] = environmentVariable
	}
	for _, expectedName := range PlaceholderModelCredentialEnvironmentVariables {
		environmentVariable, exists := envMap[expectedName]
		if !exists {
			t.Errorf("Expected placeholder environment variable %q to be present", expectedName)
			continue
		}
		if environmentVariable.Value != PlaceholderModelCredential {
			t.Errorf("Expected environment variable %q = %q, got %q", expectedName, PlaceholderModelCredential, environmentVariable.Value)
		}
		if environmentVariable.ValueFrom != nil {
			t.Errorf("Expected environment variable %q to have literal value without ValueFrom, got: %+v", expectedName, environmentVariable.ValueFrom)
		}
	}

	// Verify no Secret volume exists
	for _, volume := range sampleRunnerSandbox.Spec.PodTemplate.Spec.Volumes {
		if volume.Secret != nil && strings.Contains(volume.Secret.SecretName, "model") {
			t.Errorf("Expected no model secret volume in sample-runner pod, got: %s", volume.Secret.SecretName)
		}
	}

	// Case 2: Sandbox task (non-sample-runner) is unchanged and has no placeholder credentials
	sandboxTask := BuildEvalSandbox(run, "terminal-bench/regex-log", EvalSandboxConfig{
		Namespace:       "eval-runner-sandbox",
		Image:           "custom-sandbox:latest",
		AuthTokenDigest: digest,
		SandboxEval:     true,
	})

	sandboxContainer := sandboxTask.Spec.PodTemplate.Spec.Containers[0]
	if len(sandboxContainer.Env) != 0 {
		t.Errorf("Expected no environment variables injected for sandbox task, got: %v", sandboxContainer.Env)
	}
}

func TestBuildEvalSandbox_EmptyAuthTokenPanics(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-run",
			Namespace: "eval-runner",
		},
	}
	defer func() {
		if r := recover(); r == nil {
			t.Errorf("Expected BuildEvalSandbox to panic on empty authTokenDigest")
		}
	}()
	BuildEvalSandbox(run, "docs/readme_comprehension", EvalSandboxConfig{
		AuthTokenDigest: "",
	})
}

func TestBuildEvalSandbox_NoGCSCredentialsOrVolumes(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-run",
			Namespace: "eval-runner",
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/gke-labs/eval-runner.git",
				Commit: "abcdef123456",
			},
			Model: "mockllm/model",
		},
	}

	sb := BuildEvalSandbox(run, "docs/readme_comprehension", EvalSandboxConfig{
		Namespace:         "eval-runner-sandbox",
		SampleRunnerImage: "sample-runner:latest",
		AuthTokenDigest:   AuthTokenDigest("dummy-token"),
	})

	podSpec := sb.Spec.PodTemplate.Spec

	// 1. Verify AutomountServiceAccountToken is explicitly false
	if podSpec.AutomountServiceAccountToken == nil || *podSpec.AutomountServiceAccountToken {
		t.Errorf("Expected AutomountServiceAccountToken to be false")
	}

	// 2. Verify ServiceAccountName is empty
	if podSpec.ServiceAccountName != "" {
		t.Errorf("Expected ServiceAccountName to be empty, got %q", podSpec.ServiceAccountName)
	}

	// 3. Verify no GCS or cloud credential volumes exist
	allowedVolumes := map[string]bool{
		"sandboxd-bin": true,
		"workspace":    true,
		"sandbox-tls":  true,
		"sandbox-ca":   true,
	}
	for _, v := range podSpec.Volumes {
		if !allowedVolumes[v.Name] {
			t.Errorf("Unexpected volume %q in sandbox pod spec; only sandboxd-bin, workspace, sandbox-tls, and sandbox-ca should exist", v.Name)
		}
		if v.Projected != nil {
			t.Errorf("Volume %q projects projected credentials into untrusted sandbox", v.Name)
		}
	}

	// 4. Verify no GCS credential env vars exist in any container
	allContainers := append(podSpec.InitContainers, podSpec.Containers...)
	for _, c := range allContainers {
		for _, env := range c.Env {
			name := strings.ToUpper(env.Name)
			if strings.Contains(name, "GOOGLE") || strings.Contains(name, "GCS") || strings.Contains(name, "BUCKET") || strings.Contains(name, "CREDENTIAL") {
				t.Errorf("Sandbox container %q contains prohibited cloud credential env var %q", c.Name, env.Name)
			}
		}
		for _, vm := range c.VolumeMounts {
			if !allowedVolumes[vm.Name] {
				t.Errorf("Sandbox container %q has unexpected volume mount %q", c.Name, vm.Name)
			}
		}
	}
}

func TestBuildEvalSandbox_ImageSelection(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-run",
			Namespace: "eval-runner",
		},
	}
	digest := AuthTokenDigest("dummy-token")

	// Case 1: Task image specified
	sandboxCustom := BuildEvalSandbox(run, "task-custom", EvalSandboxConfig{
		Namespace:         "eval-runner-sandbox",
		SampleRunnerImage: "sample-runner:default",
		Image:             "my-task-image:v1",
		AuthTokenDigest:   digest,
	})
	if image := sandboxCustom.Spec.PodTemplate.Spec.Containers[0].Image; image != "my-task-image:v1" {
		t.Errorf("Expected task image 'my-task-image:v1', got %q", image)
	}
	if len(sandboxCustom.Spec.PodTemplate.Spec.InitContainers) != 1 {
		t.Fatalf("Expected 1 init container, got %d", len(sandboxCustom.Spec.PodTemplate.Spec.InitContainers))
	}
	if initContainerName := sandboxCustom.Spec.PodTemplate.Spec.InitContainers[0].Name; initContainerName != SandboxdInitContainerName {
		t.Errorf("Expected init container name %q, got %q", SandboxdInitContainerName, initContainerName)
	}

	// Case 2: Task image empty, uses SampleRunnerImage
	sandboxDefaultSample := BuildEvalSandbox(run, "task-default", EvalSandboxConfig{
		Namespace:         "eval-runner-sandbox",
		SampleRunnerImage: "sample-runner:custom",
		AuthTokenDigest:   digest,
	})
	if image := sandboxDefaultSample.Spec.PodTemplate.Spec.Containers[0].Image; image != "sample-runner:custom" {
		t.Errorf("Expected sample runner image 'sample-runner:custom', got %q", image)
	}
	if initContainerName := sandboxDefaultSample.Spec.PodTemplate.Spec.InitContainers[0].Name; initContainerName != SandboxdInitContainerName {
		t.Errorf("Expected init container name %q, got %q", SandboxdInitContainerName, initContainerName)
	}

	// Case 3: Both empty, falls back to DefaultSampleRunnerImage
	sandboxBuiltinDefault := BuildEvalSandbox(run, "task-fallback", EvalSandboxConfig{
		Namespace:       "eval-runner-sandbox",
		AuthTokenDigest: digest,
	})
	if image := sandboxBuiltinDefault.Spec.PodTemplate.Spec.Containers[0].Image; image != DefaultSampleRunnerImage {
		t.Errorf("Expected fallback image %q, got %q", DefaultSampleRunnerImage, image)
	}
}

func TestBuildEvalSandbox_RepoCheckoutInitContainer(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-run",
			Namespace: "eval-runner",
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "git://git-server/repo.git",
				Commit: "abcdef123456",
			},
		},
	}
	digest := AuthTokenDigest("dummy-token")

	// Case 1: CloneRepo is true, init container is present
	sandboxWithCheckout := BuildEvalSandbox(run, "task-sandbox", EvalSandboxConfig{
		Namespace:          "eval-runner-sandbox",
		Image:              "custom-task-image:v1",
		AuthTokenDigest:    digest,
		CloneRepo:          true,
		StepTimeoutSeconds: 60,
	})

	if len(sandboxWithCheckout.Spec.PodTemplate.Spec.InitContainers) != 2 {
		t.Fatalf("Expected 2 init containers, got %d", len(sandboxWithCheckout.Spec.PodTemplate.Spec.InitContainers))
	}

	sandboxdInitContainer := sandboxWithCheckout.Spec.PodTemplate.Spec.InitContainers[0]
	if sandboxdInitContainer.Name != SandboxdInitContainerName {
		t.Errorf("Expected first init container name %q, got %q", SandboxdInitContainerName, sandboxdInitContainer.Name)
	}
	if sandboxdInitContainer.Image != SandboxdImage {
		t.Errorf("Expected first init container image %q, got %q", SandboxdImage, sandboxdInitContainer.Image)
	}
	if len(sandboxdInitContainer.VolumeMounts) != 1 || sandboxdInitContainer.VolumeMounts[0].Name != "sandboxd-bin" {
		t.Errorf("Expected sandboxd-bin volume mount on install-sandboxd, got %+v", sandboxdInitContainer.VolumeMounts)
	}

	checkoutInitContainer := sandboxWithCheckout.Spec.PodTemplate.Spec.InitContainers[1]
	if checkoutInitContainer.Name != RepoCheckoutInitContainerName {
		t.Errorf("Expected second init container name %q, got %q", RepoCheckoutInitContainerName, checkoutInitContainer.Name)
	}
	if checkoutInitContainer.Image != GitCheckoutImage {
		t.Errorf("Expected second init container image %q, got %q", GitCheckoutImage, checkoutInitContainer.Image)
	}

	// Assert mount: workspace volume mounted at SandboxWorkspaceRoot (not /workspace)
	foundWorkspaceMount := false
	for _, volumeMount := range checkoutInitContainer.VolumeMounts {
		if volumeMount.MountPath == "/workspace" {
			t.Errorf("Unexpected mount at /workspace on checkout-repo init container: %+v", volumeMount)
		}
		if volumeMount.Name == "workspace" && volumeMount.MountPath == SandboxWorkspaceRoot {
			foundWorkspaceMount = true
			break
		}
	}
	if !foundWorkspaceMount {
		t.Errorf("Expected workspace volume mounted at %q, got %+v", SandboxWorkspaceRoot, checkoutInitContainer.VolumeMounts)
	}

	// Assert security context is unchanged and matches install-sandboxd / pod security context
	securityContext := checkoutInitContainer.SecurityContext
	if securityContext == nil {
		t.Fatalf("Expected security context on checkout init container")
	}
	if securityContext.AllowPrivilegeEscalation == nil || *securityContext.AllowPrivilegeEscalation {
		t.Errorf("Expected allowPrivilegeEscalation false")
	}
	if securityContext.RunAsNonRoot == nil || !*securityContext.RunAsNonRoot {
		t.Errorf("Expected runAsNonRoot true")
	}
	if securityContext.RunAsUser == nil || *securityContext.RunAsUser != 1000 {
		t.Errorf("Expected runAsUser 1000")
	}
	if securityContext.RunAsGroup == nil || *securityContext.RunAsGroup != 1000 {
		t.Errorf("Expected runAsGroup 1000")
	}
	if securityContext.SeccompProfile == nil || securityContext.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Errorf("Expected RuntimeDefault seccomp profile")
	}
	if securityContext.Capabilities == nil || len(securityContext.Capabilities.Drop) != 1 || securityContext.Capabilities.Drop[0] != "ALL" {
		t.Errorf("Expected drop ALL capabilities")
	}

	// Assert resources: low requests for scheduling density and 2 CPU limit to avoid git index-pack throttling
	expectedCPURequest := resource.MustParse("100m")
	expectedMemoryRequest := resource.MustParse("128Mi")
	expectedCheckoutCPULimit := resource.MustParse("2")
	expectedMemoryLimit := resource.MustParse("512Mi")
	if checkoutInitContainer.Resources.Requests.Cpu().Cmp(expectedCPURequest) != 0 {
		t.Errorf("Expected %s CPU request %v, got %v", RepoCheckoutInitContainerName, expectedCPURequest, checkoutInitContainer.Resources.Requests.Cpu())
	}
	if checkoutInitContainer.Resources.Requests.Memory().Cmp(expectedMemoryRequest) != 0 {
		t.Errorf("Expected %s Memory request %v, got %v", RepoCheckoutInitContainerName, expectedMemoryRequest, checkoutInitContainer.Resources.Requests.Memory())
	}
	if checkoutInitContainer.Resources.Limits.Cpu().Cmp(expectedCheckoutCPULimit) != 0 {
		t.Errorf("Expected %s CPU limit %v, got %v", RepoCheckoutInitContainerName, expectedCheckoutCPULimit, checkoutInitContainer.Resources.Limits.Cpu())
	}
	if checkoutInitContainer.Resources.Limits.Memory().Cmp(expectedMemoryLimit) != 0 {
		t.Errorf("Expected %s Memory limit %v, got %v", RepoCheckoutInitContainerName, expectedMemoryLimit, checkoutInitContainer.Resources.Limits.Memory())
	}

	// Case 2: CloneRepo is false, checkout init container is not present
	sandboxWithoutCheckout := BuildEvalSandbox(run, "task-inspect", EvalSandboxConfig{
		Namespace:       "eval-runner-sandbox",
		Image:           "custom-task-image:v1",
		AuthTokenDigest: digest,
		CloneRepo:       false,
	})
	if len(sandboxWithoutCheckout.Spec.PodTemplate.Spec.InitContainers) != 1 {
		t.Fatalf("Expected 1 init container when CloneRepo is false, got %d", len(sandboxWithoutCheckout.Spec.PodTemplate.Spec.InitContainers))
	}
	if sandboxWithoutCheckout.Spec.PodTemplate.Spec.InitContainers[0].Name != SandboxdInitContainerName {
		t.Errorf("Expected only install-sandboxd init container, got %q", sandboxWithoutCheckout.Spec.PodTemplate.Spec.InitContainers[0].Name)
	}
}

func TestBuildEvalSandbox_SecurityContext_SandboxVsInspect(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-run",
			Namespace: "eval-runner",
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "git://git-server/repo.git",
				Commit: "abcdef123456",
			},
		},
	}
	digest := AuthTokenDigest("dummy-token")

	// Case 1: Sandbox task (SandboxEval = true, CloneRepo = true)
	sandboxTask := BuildEvalSandbox(run, "task-sandbox", EvalSandboxConfig{
		Namespace:          "eval-runner-sandbox",
		Image:              "alpine:3.21",
		AuthTokenDigest:    digest,
		CloneRepo:          true,
		StepTimeoutSeconds: 60,
		SandboxEval:        true,
	})

	// Pod security context on sandbox task:
	// - FSGroup stays
	// - RuntimeDefault seccomp profile stays
	// - runAsUser, runAsGroup, runAsNonRoot are NOT set
	podSecurityContext := sandboxTask.Spec.PodTemplate.Spec.SecurityContext
	if podSecurityContext == nil {
		t.Fatalf("Expected pod security context on sandbox task")
	}
	if podSecurityContext.RunAsUser != nil {
		t.Errorf("Expected pod runAsUser nil on sandbox task, got %v", *podSecurityContext.RunAsUser)
	}
	if podSecurityContext.RunAsGroup != nil {
		t.Errorf("Expected pod runAsGroup nil on sandbox task, got %v", *podSecurityContext.RunAsGroup)
	}
	if podSecurityContext.RunAsNonRoot != nil {
		t.Errorf("Expected pod runAsNonRoot nil on sandbox task, got %v", *podSecurityContext.RunAsNonRoot)
	}
	if podSecurityContext.FSGroup == nil || *podSecurityContext.FSGroup != 1000 {
		t.Errorf("Expected pod FSGroup 1000 on sandbox task, got %v", podSecurityContext.FSGroup)
	}
	if podSecurityContext.SeccompProfile == nil || podSecurityContext.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Errorf("Expected pod RuntimeDefault seccomp profile on sandbox task")
	}

	// Task container security context on sandbox task:
	// - no runAsUser, runAsGroup, runAsNonRoot
	// - no capability drop
	// - no allowPrivilegeEscalation setting
	// - keeps RuntimeDefault seccomp profile
	taskContainer := sandboxTask.Spec.PodTemplate.Spec.Containers[0]
	taskSecurityContext := taskContainer.SecurityContext
	if taskSecurityContext == nil {
		t.Fatalf("Expected task container security context on sandbox task")
	}
	if taskSecurityContext.RunAsUser != nil {
		t.Errorf("Expected task container runAsUser nil on sandbox task, got %v", *taskSecurityContext.RunAsUser)
	}
	if taskSecurityContext.RunAsGroup != nil {
		t.Errorf("Expected task container runAsGroup nil on sandbox task, got %v", *taskSecurityContext.RunAsGroup)
	}
	if taskSecurityContext.RunAsNonRoot != nil {
		t.Errorf("Expected task container runAsNonRoot nil on sandbox task, got %v", *taskSecurityContext.RunAsNonRoot)
	}
	if taskSecurityContext.Capabilities != nil {
		t.Errorf("Expected task container capabilities nil on sandbox task, got %+v", taskSecurityContext.Capabilities)
	}
	if taskSecurityContext.AllowPrivilegeEscalation != nil {
		t.Errorf("Expected task container allowPrivilegeEscalation nil on sandbox task, got %v", *taskSecurityContext.AllowPrivilegeEscalation)
	}
	if taskSecurityContext.SeccompProfile == nil || taskSecurityContext.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Errorf("Expected task container RuntimeDefault seccomp profile on sandbox task")
	}

	// Both init containers keep their non-root security context
	if len(sandboxTask.Spec.PodTemplate.Spec.InitContainers) != 2 {
		t.Fatalf("Expected 2 init containers on sandbox task with CloneRepo, got %d", len(sandboxTask.Spec.PodTemplate.Spec.InitContainers))
	}
	for _, initContainer := range sandboxTask.Spec.PodTemplate.Spec.InitContainers {
		initSecurityContext := initContainer.SecurityContext
		if initSecurityContext == nil {
			t.Fatalf("Expected security context on init container %s", initContainer.Name)
		}
		if initSecurityContext.RunAsNonRoot == nil || !*initSecurityContext.RunAsNonRoot {
			t.Errorf("Expected runAsNonRoot true on init container %s", initContainer.Name)
		}
		if initSecurityContext.RunAsUser == nil || *initSecurityContext.RunAsUser != 1000 {
			t.Errorf("Expected runAsUser 1000 on init container %s", initContainer.Name)
		}
		if initSecurityContext.RunAsGroup == nil || *initSecurityContext.RunAsGroup != 1000 {
			t.Errorf("Expected runAsGroup 1000 on init container %s", initContainer.Name)
		}
		if initSecurityContext.AllowPrivilegeEscalation == nil || *initSecurityContext.AllowPrivilegeEscalation {
			t.Errorf("Expected allowPrivilegeEscalation false on init container %s", initContainer.Name)
		}
		if initSecurityContext.Capabilities == nil || len(initSecurityContext.Capabilities.Drop) != 1 || initSecurityContext.Capabilities.Drop[0] != "ALL" {
			t.Errorf("Expected drop ALL capabilities on init container %s", initContainer.Name)
		}
		if initSecurityContext.SeccompProfile == nil || initSecurityContext.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
			t.Errorf("Expected RuntimeDefault seccomp profile on init container %s", initContainer.Name)
		}
	}

	// Case 2: Inspect task (SandboxEval = false)
	inspectTask := BuildEvalSandbox(run, "task-inspect", EvalSandboxConfig{
		Namespace:       "eval-runner-sandbox",
		Image:           "custom-task-image:v1",
		AuthTokenDigest: digest,
		CloneRepo:       false,
		SandboxEval:     false,
	})

	// Pod security context on inspect task: unchanged
	inspectPodSecurityContext := inspectTask.Spec.PodTemplate.Spec.SecurityContext
	if inspectPodSecurityContext == nil {
		t.Fatalf("Expected pod security context on inspect task")
	}
	if inspectPodSecurityContext.RunAsUser == nil || *inspectPodSecurityContext.RunAsUser != 1000 {
		t.Errorf("Expected pod runAsUser 1000 on inspect task")
	}
	if inspectPodSecurityContext.RunAsGroup == nil || *inspectPodSecurityContext.RunAsGroup != 1000 {
		t.Errorf("Expected pod runAsGroup 1000 on inspect task")
	}
	if inspectPodSecurityContext.RunAsNonRoot == nil || !*inspectPodSecurityContext.RunAsNonRoot {
		t.Errorf("Expected pod runAsNonRoot true on inspect task")
	}
	if inspectPodSecurityContext.FSGroup == nil || *inspectPodSecurityContext.FSGroup != 1000 {
		t.Errorf("Expected pod FSGroup 1000 on inspect task")
	}
	if inspectPodSecurityContext.SeccompProfile == nil || inspectPodSecurityContext.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Errorf("Expected pod RuntimeDefault seccomp profile on inspect task")
	}

	// Task container security context on inspect task: unchanged
	inspectContainer := inspectTask.Spec.PodTemplate.Spec.Containers[0]
	inspectSecurityContext := inspectContainer.SecurityContext
	if inspectSecurityContext == nil {
		t.Fatalf("Expected container security context on inspect task")
	}
	if inspectSecurityContext.RunAsUser == nil || *inspectSecurityContext.RunAsUser != 1000 {
		t.Errorf("Expected runAsUser 1000 on inspect task container")
	}
	if inspectSecurityContext.RunAsGroup == nil || *inspectSecurityContext.RunAsGroup != 1000 {
		t.Errorf("Expected runAsGroup 1000 on inspect task container")
	}
	if inspectSecurityContext.RunAsNonRoot == nil || !*inspectSecurityContext.RunAsNonRoot {
		t.Errorf("Expected runAsNonRoot true on inspect task container")
	}
	if inspectSecurityContext.AllowPrivilegeEscalation == nil || *inspectSecurityContext.AllowPrivilegeEscalation {
		t.Errorf("Expected allowPrivilegeEscalation false on inspect task container")
	}
	if inspectSecurityContext.Capabilities == nil || len(inspectSecurityContext.Capabilities.Drop) != 1 || inspectSecurityContext.Capabilities.Drop[0] != "ALL" {
		t.Errorf("Expected drop ALL capabilities on inspect task container")
	}
	if inspectSecurityContext.SeccompProfile == nil || inspectSecurityContext.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Errorf("Expected RuntimeDefault seccomp profile on inspect task container")
	}

	// install-sandboxd init container is byte-for-byte identical between sandbox and inspect tasks
	if !reflect.DeepEqual(sandboxTask.Spec.PodTemplate.Spec.InitContainers[0], inspectTask.Spec.PodTemplate.Spec.InitContainers[0]) {
		t.Errorf("Expected install-sandboxd init container to be byte-for-byte identical between sandbox and inspect tasks")
	}
}

func TestRepoCheckoutScript(t *testing.T) {
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skip("sh not found on PATH")
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-run",
			Namespace: "eval-runner",
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "git://example.com/repo.git",
				Commit: "test-commit",
			},
		},
	}
	sandbox := BuildEvalSandbox(run, "task-test", EvalSandboxConfig{
		Namespace:       "eval-runner-sandbox",
		AuthTokenDigest: AuthTokenDigest("dummy-token"),
		CloneRepo:       true,
	})
	if len(sandbox.Spec.PodTemplate.Spec.InitContainers) != 2 {
		t.Fatalf("Expected 2 init containers, got %d", len(sandbox.Spec.PodTemplate.Spec.InitContainers))
	}
	checkoutScript := sandbox.Spec.PodTemplate.Spec.InitContainers[1].Command[2]

	temporaryDirectory := t.TempDir()
	binDirectory := filepath.Join(temporaryDirectory, "bin")
	if err := os.MkdirAll(binDirectory, 0755); err != nil {
		t.Fatalf("failed to create bin directory: %v", err)
	}

	fakeGitPath := filepath.Join(binDirectory, "git")
	fakeGitScript := `#!/bin/sh
if [ -n "$GIT_CALL_LOG" ]; then
    echo "$*" >> "$GIT_CALL_LOG"
fi
if [ "$1" = "init" ]; then
    target="$2"
    mkdir -p "$target"
    exit 0
fi
if [ "$1" = "-C" ] && [ "$3" = "fetch" ]; then
    target="$2"
    url="$7"
    commit="$8"
    if [ "$url" = "reject-shallow-fetch" ]; then
        mkdir -p "$target/partial_state"
        echo "error: Server does not allow request for unadvertised object $commit" >&2
        exit 128
    fi
    if [ "$url" = "timeout-fetch" ]; then
        exit 124
    fi
    if [ "$url" = "fail-clone" ] || [ "$url" = "fail-clone-retry" ] || [ "$url" = "retry-clone" ] || [ "$url" = "timeout-clone" ]; then
        echo "error: Server does not allow request for unadvertised object $commit" >&2
        exit 128
    fi
    if [ "$commit" = "fail-checkout" ] || [ "$commit" = "timeout-checkout" ]; then
        echo "error: Server does not allow request for unadvertised object $commit" >&2
        exit 128
    fi
    exit 0
fi
if [ "$1" = "clone" ]; then
    url="$3"
    target="$4"
    if [ "$url" = "fail-clone" ]; then
        echo "fatal: repository 'fail-clone' not found" >&2
        exit 128
    fi
    if [ "$url" = "fail-clone-retry" ]; then
        echo "fatal: unable to look up git-server (port 9418) (Try again)" >&2
        exit 128
    fi
    if [ "$url" = "retry-clone" ]; then
        attempt_marker="$target.attempt"
        if [ ! -f "$attempt_marker" ]; then
            touch "$attempt_marker"
            mkdir -p "$target/partial_state"
            echo "fatal: unable to look up git-server (port 9418) (Try again)" >&2
            exit 128
        fi
        rm -f "$attempt_marker"
        mkdir -p "$target"
        exit 0
    fi
    if [ "$url" = "timeout-clone" ]; then
        exit 124
    fi
    mkdir -p "$target"
    exit 0
fi
if [ "$1" = "-C" ] && [ "$3" = "checkout" ]; then
    commit="$4"
    if [ "$commit" = "--detach" ]; then
        if [ "$REPO_COMMIT" = "fail-shallow-checkout" ]; then
            echo "error: pathspec 'FETCH_HEAD' did not match any file(s) known to git" >&2
            exit 1
        fi
        if [ "$REPO_COMMIT" = "timeout-shallow-checkout" ]; then
            exit 124
        fi
        exit 0
    fi
    if [ "$commit" = "fail-checkout" ]; then
        echo "error: pathspec 'fail-checkout' did not match any file(s) known to git" >&2
        exit 1
    fi
    if [ "$commit" = "timeout-checkout" ]; then
        exit 124
    fi
    exit 0
fi
exit 0
`
	if err := os.WriteFile(fakeGitPath, []byte(fakeGitScript), 0755); err != nil {
		t.Fatalf("failed to write fake git: %v", err)
	}

	testCases := []struct {
		name                 string
		repositoryURL        string
		repositoryCommit     string
		timeoutSeconds       string
		cloneRetrySeconds    string
		expectedExitCode     int
		expectedMessagePart  string
		expectRepoDirCreated bool
		expectedCallsContain []string
		forbiddenCalls       []string
	}{
		{
			name:                 "ShallowFetchSuccess",
			repositoryURL:        "https://example.com/valid/repo.git",
			repositoryCommit:     "0123456789abcdef0123456789abcdef01234567",
			expectedExitCode:     0,
			expectRepoDirCreated: true,
			expectedCallsContain: []string{
				"fetch --depth 1 -- https://example.com/valid/repo.git 0123456789abcdef0123456789abcdef01234567",
				"checkout --detach FETCH_HEAD",
			},
			forbiddenCalls: []string{"clone --"},
		},
		{
			name:                 "ShallowFetchFallbackToFullClone",
			repositoryURL:        "reject-shallow-fetch",
			repositoryCommit:     "0123456789abcdef0123456789abcdef01234567",
			expectedExitCode:     0,
			expectRepoDirCreated: true,
			expectedCallsContain: []string{
				"fetch --depth 1 -- reject-shallow-fetch 0123456789abcdef0123456789abcdef01234567",
				"clone -- reject-shallow-fetch",
				"checkout 0123456789abcdef0123456789abcdef01234567",
			},
			forbiddenCalls: []string{"checkout --detach FETCH_HEAD"},
		},
		{
			name:                "ShallowFetchTimeoutDoesNotFallbackToClone",
			repositoryURL:       "timeout-fetch",
			repositoryCommit:    "0123456789abcdef0123456789abcdef01234567",
			expectedExitCode:    124,
			expectedMessagePart: "step git clone failed: sandbox did not report completion",
			forbiddenCalls:      []string{"clone --"},
		},
		{
			name:                "ShallowCheckoutFailure",
			repositoryURL:       "https://example.com/valid/repo.git",
			repositoryCommit:    "fail-shallow-checkout",
			expectedExitCode:    1,
			expectedMessagePart: "step git checkout failed with exit code 1",
			forbiddenCalls:      []string{"clone --"},
		},
		{
			name:                "ShallowCheckoutTimeout",
			repositoryURL:       "https://example.com/valid/repo.git",
			repositoryCommit:    "timeout-shallow-checkout",
			expectedExitCode:    124,
			expectedMessagePart: "step git checkout failed: sandbox did not report completion",
			forbiddenCalls:      []string{"clone --"},
		},
		{
			name:                 "EmptyCommitUsesFullClone",
			repositoryURL:        "https://example.com/valid/repo.git",
			repositoryCommit:     "",
			expectedExitCode:     0,
			expectRepoDirCreated: true,
			expectedCallsContain: []string{"clone -- https://example.com/valid/repo.git"},
			forbiddenCalls:       []string{"fetch --depth 1"},
		},
		{
			name:                 "RetrySuccess",
			repositoryURL:        "retry-clone",
			repositoryCommit:     "v1.0.0",
			timeoutSeconds:       "5",
			cloneRetrySeconds:    "5",
			expectedExitCode:     0,
			expectRepoDirCreated: true,
		},
		{
			name:                 "RetrySuccessWithoutStepTimeout",
			repositoryURL:        "retry-clone",
			repositoryCommit:     "v1.0.0",
			cloneRetrySeconds:    "5",
			expectedExitCode:     0,
			expectRepoDirCreated: true,
		},
		{
			name:                "RetryExhausted",
			repositoryURL:       "fail-clone-retry",
			repositoryCommit:    "main",
			cloneRetrySeconds:   "1",
			expectedExitCode:    128,
			expectedMessagePart: "step git clone failed with exit code 128",
		},
		{
			name:                "PlainCloneFailure",
			repositoryURL:       "fail-clone",
			repositoryCommit:    "main",
			cloneRetrySeconds:   "1",
			expectedExitCode:    128,
			expectedMessagePart: "step git clone failed with exit code 128",
		},
		{
			name:                "CloneTimeout",
			repositoryURL:       "timeout-clone",
			repositoryCommit:    "main",
			expectedExitCode:    124,
			expectedMessagePart: "step git clone failed: sandbox did not report completion",
		},
		{
			name:                "PlainCheckoutFailure",
			repositoryURL:       "https://example.com/valid/repo.git",
			repositoryCommit:    "fail-checkout",
			expectedExitCode:    1,
			expectedMessagePart: "step git checkout failed with exit code 1",
		},
		{
			name:                "CheckoutTimeout",
			repositoryURL:       "https://example.com/valid/repo.git",
			repositoryCommit:    "timeout-checkout",
			expectedExitCode:    124,
			expectedMessagePart: "step git checkout failed: sandbox did not report completion",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			caseDirectory := t.TempDir()
			workspaceDirectory := filepath.Join(caseDirectory, "workspace")
			if err := os.MkdirAll(workspaceDirectory, 0755); err != nil {
				t.Fatalf("failed to create workspace: %v", err)
			}
			terminationLogPath := filepath.Join(caseDirectory, "termination-log")
			gitCallLogPath := filepath.Join(caseDirectory, "git-calls.log")

			command := exec.Command("sh", "-c", checkoutScript)
			envVars := append(os.Environ(),
				"PATH="+binDirectory+":"+os.Getenv("PATH"),
				"WORKSPACE_ROOT="+workspaceDirectory,
				"TERMINATION_LOG="+terminationLogPath,
				"GIT_CALL_LOG="+gitCallLogPath,
				"REPO_URL="+tc.repositoryURL,
				"REPO_COMMIT="+tc.repositoryCommit,
			)
			if tc.timeoutSeconds != "" {
				envVars = append(envVars, "TIMEOUT_SECONDS="+tc.timeoutSeconds)
			}
			if tc.cloneRetrySeconds != "" {
				envVars = append(envVars, "CLONE_RETRY_SECONDS="+tc.cloneRetrySeconds)
			}
			command.Env = envVars

			output, err := command.CombinedOutput()
			exitCode := 0
			if err != nil {
				if exitError, ok := err.(*exec.ExitError); ok {
					exitCode = exitError.ExitCode()
				} else {
					t.Fatalf("unexpected execution error: %v", err)
				}
			}

			if exitCode != tc.expectedExitCode {
				t.Errorf("expected exit code %d, got %d (output: %s)", tc.expectedExitCode, exitCode, string(output))
			}

			if tc.expectedMessagePart != "" {
				logBytes, readErr := os.ReadFile(terminationLogPath)
				if readErr != nil {
					t.Fatalf("failed to read termination log: %v", readErr)
				}
				logContent := string(logBytes)
				if !strings.Contains(logContent, tc.expectedMessagePart) {
					t.Errorf("expected termination log to contain %q, got %q", tc.expectedMessagePart, logContent)
				}
			}

			callLogBytes, _ := os.ReadFile(gitCallLogPath)
			callLog := string(callLogBytes)
			for _, expectedCall := range tc.expectedCallsContain {
				if !strings.Contains(callLog, expectedCall) {
					t.Errorf("expected git calls to contain %q, got:\n%s", expectedCall, callLog)
				}
			}
			for _, forbiddenCall := range tc.forbiddenCalls {
				if strings.Contains(callLog, forbiddenCall) {
					t.Errorf("did not expect git calls to contain %q, got:\n%s", forbiddenCall, callLog)
				}
			}

			if tc.expectRepoDirCreated {
				repoDirectory := filepath.Join(workspaceDirectory, "repo")
				if info, statErr := os.Stat(repoDirectory); statErr != nil || !info.IsDir() {
					t.Errorf("expected repo directory to be created at %q, err: %v", repoDirectory, statErr)
				}
				partialStatePath := filepath.Join(repoDirectory, "partial_state")
				if _, statErr := os.Stat(partialStatePath); statErr == nil {
					t.Errorf("expected partial clone to be cleaned up, but %q still exists", partialStatePath)
				}
			}
		})
	}
}

func TestRepoCheckoutScriptWithRealGit(t *testing.T) {
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skip("sh not found on PATH")
	}
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not found on PATH")
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-run-real-git",
			Namespace: "eval-runner",
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "git://example.com/repo.git",
				Commit: "test-commit",
			},
		},
	}
	sandbox := BuildEvalSandbox(run, "task-real-git", EvalSandboxConfig{
		Namespace:       "eval-runner-sandbox",
		AuthTokenDigest: AuthTokenDigest("dummy-token"),
		CloneRepo:       true,
	})
	checkoutScript := sandbox.Spec.PodTemplate.Spec.InitContainers[1].Command[2]

	runGit := func(t *testing.T, args ...string) string {
		t.Helper()
		command := exec.Command("git", args...)
		output, err := command.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v failed: %v\noutput: %s", args, err, string(output))
		}
		return strings.TrimSpace(string(output))
	}

	sourceDirectory := t.TempDir()
	workDirectory := filepath.Join(sourceDirectory, "work")
	bareDirectory := filepath.Join(sourceDirectory, "origin.git")

	runGit(t, "init", "-b", "main", workDirectory)
	runGit(t, "-C", workDirectory, "config", "user.email", "test@example.com")
	runGit(t, "-C", workDirectory, "config", "user.name", "Test")

	if err := os.WriteFile(filepath.Join(workDirectory, "version.txt"), []byte("commit-1\n"), 0644); err != nil {
		t.Fatalf("failed to write commit 1 file: %v", err)
	}
	runGit(t, "-C", workDirectory, "add", "version.txt")
	runGit(t, "-C", workDirectory, "commit", "-m", "commit 1")
	firstCommit := runGit(t, "-C", workDirectory, "rev-parse", "HEAD")

	if err := os.WriteFile(filepath.Join(workDirectory, "version.txt"), []byte("commit-2\n"), 0644); err != nil {
		t.Fatalf("failed to write commit 2 file: %v", err)
	}
	runGit(t, "-C", workDirectory, "commit", "-am", "commit 2")
	secondCommit := runGit(t, "-C", workDirectory, "rev-parse", "HEAD")

	runGit(t, "clone", "--bare", workDirectory, bareDirectory)

	testCases := []struct {
		name               string
		allowAnySHA1InWant string
		extraEnv           []string
		targetCommit       string
		expectedHead       string
		expectedContent    string
		expectedCommitList string
		expectedShallow    string
	}{
		{
			name:               "ShallowFetchSingleCommit",
			allowAnySHA1InWant: "true",
			targetCommit:       secondCommit,
			expectedHead:       secondCommit,
			expectedContent:    "commit-2\n",
			expectedCommitList: "1",
			expectedShallow:    "true",
		},
		{
			name:               "FallbackToFullCloneWhenServerRejectsUnadvertisedSHA",
			allowAnySHA1InWant: "false",
			extraEnv:           []string{"GIT_CONFIG_COUNT=1", "GIT_CONFIG_KEY_0=protocol.version", "GIT_CONFIG_VALUE_0=0"},
			targetCommit:       firstCommit,
			expectedHead:       firstCommit,
			expectedContent:    "commit-1\n",
			expectedCommitList: "1",
			expectedShallow:    "false",
		},
		{
			name:               "FallbackToFullCloneForShortSHA",
			allowAnySHA1InWant: "true",
			targetCommit:       firstCommit[:7],
			expectedHead:       firstCommit,
			expectedContent:    "commit-1\n",
			expectedCommitList: "1",
			expectedShallow:    "false",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			runGit(t, "-C", bareDirectory, "config", "uploadpack.allowAnySHA1InWant", tc.allowAnySHA1InWant)

			caseDirectory := t.TempDir()
			workspaceDirectory := filepath.Join(caseDirectory, "workspace")
			if err := os.MkdirAll(workspaceDirectory, 0755); err != nil {
				t.Fatalf("failed to create workspace: %v", err)
			}
			terminationLogPath := filepath.Join(caseDirectory, "termination-log")

			command := exec.Command("sh", "-c", checkoutScript)
			command.Env = append(os.Environ(),
				"WORKSPACE_ROOT="+workspaceDirectory,
				"TERMINATION_LOG="+terminationLogPath,
				"REPO_URL=file://"+bareDirectory,
				"REPO_COMMIT="+tc.targetCommit,
			)
			command.Env = append(command.Env, tc.extraEnv...)
			if output, err := command.CombinedOutput(); err != nil {
				t.Fatalf("checkout script failed: %v\noutput: %s", err, string(output))
			}

			repoDirectory := filepath.Join(workspaceDirectory, "repo")
			headCommit := runGit(t, "-C", repoDirectory, "rev-parse", "HEAD")
			if headCommit != tc.expectedHead {
				t.Errorf("expected HEAD %s, got %s", tc.expectedHead, headCommit)
			}

			commitCount := runGit(t, "-C", repoDirectory, "rev-list", "--count", "HEAD")
			if commitCount != tc.expectedCommitList {
				t.Errorf("expected rev-list count %s, got %s", tc.expectedCommitList, commitCount)
			}

			contentBytes, err := os.ReadFile(filepath.Join(repoDirectory, "version.txt"))
			if err != nil {
				t.Fatalf("failed to read checked-out file: %v", err)
			}
			if string(contentBytes) != tc.expectedContent {
				t.Errorf("expected file content %q, got %q", tc.expectedContent, string(contentBytes))
			}

			isShallow := runGit(t, "-C", repoDirectory, "rev-parse", "--is-shallow-repository")
			if isShallow != tc.expectedShallow {
				t.Errorf("expected --is-shallow-repository=%q, got %q", tc.expectedShallow, isShallow)
			}
		})
	}
}

func TestBuildEvalSandbox_ResourceLimits_Explicit(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-run-resources",
			Namespace: "eval-runner",
		},
	}
	token := "auth-token-12345"
	digest := AuthTokenDigest(token)

	cpuLimit := resource.MustParse("2")
	memoryLimit := resource.MustParse("4Gi")

	sb := BuildEvalSandbox(run, "custom-task", EvalSandboxConfig{
		Namespace:       "eval-runner-sandbox",
		AuthTokenDigest: digest,
		Limits: corev1.ResourceList{
			corev1.ResourceCPU:    cpuLimit,
			corev1.ResourceMemory: memoryLimit,
		},
	})

	podSpec := sb.Spec.PodTemplate.Spec
	if len(podSpec.Containers) == 0 {
		t.Fatalf("Expected at least 1 container in pod spec")
	}

	taskContainer := podSpec.Containers[0]
	// Assert limits match explicit values
	if taskContainer.Resources.Limits.Cpu().Cmp(cpuLimit) != 0 {
		t.Errorf("Expected task container CPU limit %v, got %v", cpuLimit, taskContainer.Resources.Limits.Cpu())
	}
	if taskContainer.Resources.Limits.Memory().Cmp(memoryLimit) != 0 {
		t.Errorf("Expected task container Memory limit %v, got %v", memoryLimit, taskContainer.Resources.Limits.Memory())
	}

	// Assert requests remain the 100m / 128Mi default
	expectedCPURequest := resource.MustParse("100m")
	expectedMemoryRequest := resource.MustParse("128Mi")
	if taskContainer.Resources.Requests.Cpu().Cmp(expectedCPURequest) != 0 {
		t.Errorf("Expected task container CPU request %v, got %v", expectedCPURequest, taskContainer.Resources.Requests.Cpu())
	}
	if taskContainer.Resources.Requests.Memory().Cmp(expectedMemoryRequest) != 0 {
		t.Errorf("Expected task container Memory request %v, got %v", expectedMemoryRequest, taskContainer.Resources.Requests.Memory())
	}

	// Assert init containers keep their default limits (500m / 512Mi)
	defaultCPULimit := resource.MustParse("500m")
	defaultMemoryLimit := resource.MustParse("512Mi")
	for _, initContainer := range podSpec.InitContainers {
		if initContainer.Resources.Limits.Cpu().Cmp(defaultCPULimit) != 0 {
			t.Errorf("Init container %s CPU limit should be %v, got %v", initContainer.Name, defaultCPULimit, initContainer.Resources.Limits.Cpu())
		}
		if initContainer.Resources.Limits.Memory().Cmp(defaultMemoryLimit) != 0 {
			t.Errorf("Init container %s Memory limit should be %v, got %v", initContainer.Name, defaultMemoryLimit, initContainer.Resources.Limits.Memory())
		}
	}
}

func TestBuildEvalSandbox_ResourceLimits_DefaultsWhenAbsent(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-run-default-resources",
			Namespace: "eval-runner",
		},
	}
	token := "auth-token-12345"
	digest := AuthTokenDigest(token)

	sandbox := BuildEvalSandbox(run, "default-task", EvalSandboxConfig{
		Namespace:       "eval-runner-sandbox",
		AuthTokenDigest: digest,
	})

	podSpec := sandbox.Spec.PodTemplate.Spec
	if len(podSpec.Containers) == 0 {
		t.Fatalf("Expected at least 1 container in pod spec")
	}

	taskContainer := podSpec.Containers[0]
	defaultCPULimit := resource.MustParse("500m")
	defaultMemoryLimit := resource.MustParse("512Mi")

	if taskContainer.Resources.Limits.Cpu().Cmp(defaultCPULimit) != 0 {
		t.Errorf("Expected default task container CPU limit %v, got %v", defaultCPULimit, taskContainer.Resources.Limits.Cpu())
	}
	if taskContainer.Resources.Limits.Memory().Cmp(defaultMemoryLimit) != 0 {
		t.Errorf("Expected default task container Memory limit %v, got %v", defaultMemoryLimit, taskContainer.Resources.Limits.Memory())
	}
}

func TestBuildEvalSandbox_ServicePortalIntercept(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-run-service-portal",
			Namespace: "eval-runner",
		},
	}
	token := "auth-token-12345"
	digest := AuthTokenDigest(token)

	t.Run("intercept enabled adds label and CA env vars to sandbox and pod template", func(t *testing.T) {
		runWithRepo := run.DeepCopy()
		runWithRepo.Spec.Repo.URL = "https://github.com/example/repo.git"
		sb := BuildEvalSandbox(runWithRepo, "task-1", EvalSandboxConfig{
			Namespace:              "eval-runner-sandbox",
			AuthTokenDigest:        digest,
			CloneRepo:              true,
			ServicePortalIntercept: true,
		})

		if got := sb.Labels[LabelServicePortalIntercept]; got != "true" {
			t.Errorf("expected sandbox label %q=%q, got %q", LabelServicePortalIntercept, "true", got)
		}
		if got := sb.Spec.PodTemplate.ObjectMeta.Labels[LabelServicePortalIntercept]; got != "true" {
			t.Errorf("expected pod template label %q=%q, got %q", LabelServicePortalIntercept, "true", got)
		}

		agentEnv := make(map[string]string)
		for _, env := range sb.Spec.PodTemplate.Spec.Containers[0].Env {
			agentEnv[env.Name] = env.Value
		}
		for _, want := range ServicePortalCAEnvironmentVariables() {
			if got := agentEnv[want.Name]; got != want.Value {
				t.Errorf("agent env %s = %q, want %q", want.Name, got, want.Value)
			}
		}

		var checkoutEnv map[string]string
		for _, initContainer := range sb.Spec.PodTemplate.Spec.InitContainers {
			if initContainer.Name == RepoCheckoutInitContainerName {
				checkoutEnv = make(map[string]string)
				for _, env := range initContainer.Env {
					checkoutEnv[env.Name] = env.Value
				}
			}
		}
		if checkoutEnv == nil {
			t.Fatalf("expected %s init container to be present", RepoCheckoutInitContainerName)
		}
		if got := checkoutEnv["GIT_SSL_CAINFO"]; got != ServicePortalCACertificatePath {
			t.Errorf("checkout-repo env GIT_SSL_CAINFO = %q, want %q", got, ServicePortalCACertificatePath)
		}
	})

	t.Run("intercept disabled leaves label and CA env vars absent", func(t *testing.T) {
		runWithRepo := run.DeepCopy()
		runWithRepo.Spec.Repo.URL = "https://github.com/example/repo.git"
		sb := BuildEvalSandbox(runWithRepo, "task-1", EvalSandboxConfig{
			Namespace:              "eval-runner-sandbox",
			AuthTokenDigest:        digest,
			CloneRepo:              true,
			ServicePortalIntercept: false,
		})

		if _, exists := sb.Labels[LabelServicePortalIntercept]; exists {
			t.Errorf("expected sandbox label %q to be absent", LabelServicePortalIntercept)
		}
		if _, exists := sb.Spec.PodTemplate.ObjectMeta.Labels[LabelServicePortalIntercept]; exists {
			t.Errorf("expected pod template label %q to be absent", LabelServicePortalIntercept)
		}
		for _, env := range sb.Spec.PodTemplate.Spec.Containers[0].Env {
			for _, caEnv := range ServicePortalCAEnvironmentVariables() {
				if env.Name == caEnv.Name {
					t.Errorf("expected agent env %s to be absent when intercept disabled", caEnv.Name)
				}
			}
		}
		for _, initContainer := range sb.Spec.PodTemplate.Spec.InitContainers {
			if initContainer.Name == RepoCheckoutInitContainerName {
				for _, env := range initContainer.Env {
					if env.Name == "GIT_SSL_CAINFO" {
						t.Errorf("expected checkout-repo env GIT_SSL_CAINFO to be absent when intercept disabled")
					}
				}
			}
		}
	})
}

func TestBuildEvalSandbox_KindCluster(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-run-kind",
			Namespace: "eval-runner",
		},
	}
	digest := AuthTokenDigest("auth-token-kind")

	t.Run("kind-cluster enabled adds nodeSelector, dind sidecar, and DOCKER_HOST", func(t *testing.T) {
		sandbox := BuildEvalSandbox(run, "kind-task", EvalSandboxConfig{
			Namespace:       "eval-runner-sandbox",
			Image:           "kube-agents-eval:v1",
			AuthTokenDigest: digest,
			SandboxEval:     true,
			KindCluster:     true,
		})

		podSpec := sandbox.Spec.PodTemplate.Spec

		expectedNodeSelector := map[string]string{
			KindNodeSelectorLabel: "true",
		}
		if !reflect.DeepEqual(podSpec.NodeSelector, expectedNodeSelector) {
			t.Errorf("NodeSelector = %v, want %v", podSpec.NodeSelector, expectedNodeSelector)
		}

		if len(podSpec.Containers) != 2 {
			t.Fatalf("len(Containers) = %d, want 2", len(podSpec.Containers))
		}

		taskContainer := podSpec.Containers[0]
		if taskContainer.Name != EvalContainerName {
			t.Errorf("Containers[0].Name = %q, want %q", taskContainer.Name, EvalContainerName)
		}
		dockerHostFound := false
		for _, environmentVariable := range taskContainer.Env {
			if environmentVariable.Name == "DOCKER_HOST" {
				dockerHostFound = true
				if environmentVariable.Value != DockerInDockerHost {
					t.Errorf("DOCKER_HOST = %q, want %q", environmentVariable.Value, DockerInDockerHost)
				}
			}
		}
		if !dockerHostFound {
			t.Errorf("expected task container env to contain DOCKER_HOST=%q", DockerInDockerHost)
		}

		sidecarContainer := podSpec.Containers[1]
		if sidecarContainer.Name != DockerInDockerContainerName {
			t.Errorf("sidecar Name = %q, want %q", sidecarContainer.Name, DockerInDockerContainerName)
		}
		if sidecarContainer.Image != DockerInDockerImage {
			t.Errorf("sidecar Image = %q, want %q", sidecarContainer.Image, DockerInDockerImage)
		}
		if sidecarContainer.SecurityContext == nil || sidecarContainer.SecurityContext.Privileged == nil || !*sidecarContainer.SecurityContext.Privileged {
			t.Errorf("sidecar SecurityContext.Privileged = %v, want true", sidecarContainer.SecurityContext)
		}

		tlsCertDirFound := false
		for _, environmentVariable := range sidecarContainer.Env {
			if environmentVariable.Name == "DOCKER_TLS_CERTDIR" {
				tlsCertDirFound = true
				if environmentVariable.Value != "" {
					t.Errorf("DOCKER_TLS_CERTDIR = %q, want empty string", environmentVariable.Value)
				}
			}
		}
		if !tlsCertDirFound {
			t.Errorf("expected sidecar env to contain DOCKER_TLS_CERTDIR=\"\"")
		}

		dockerPortFound := false
		for _, port := range sidecarContainer.Ports {
			if port.ContainerPort == DockerInDockerPort && port.Protocol == corev1.ProtocolTCP {
				dockerPortFound = true
			}
		}
		if !dockerPortFound {
			t.Errorf("expected sidecar Ports to expose TCP port %d, got %+v", DockerInDockerPort, sidecarContainer.Ports)
		}

		if sidecarContainer.ReadinessProbe == nil || sidecarContainer.ReadinessProbe.TCPSocket == nil || sidecarContainer.ReadinessProbe.TCPSocket.Port.IntVal != DockerInDockerPort {
			t.Errorf("expected sidecar TCP readiness probe on port %d, got %+v", DockerInDockerPort, sidecarContainer.ReadinessProbe)
		}

		expectedCPURequest := resource.MustParse(DefaultDockerInDockerCPURequest)
		expectedMemoryRequest := resource.MustParse(DefaultDockerInDockerMemoryRequest)
		expectedEphemeralStorageRequest := resource.MustParse(DefaultDockerInDockerEphemeralStorageRequest)
		expectedCPULimit := resource.MustParse("4")
		expectedMemoryLimit := resource.MustParse("8Gi")

		if sidecarContainer.Resources.Requests.Cpu().Cmp(expectedCPURequest) != 0 {
			t.Errorf("sidecar CPU request = %v, want %v", sidecarContainer.Resources.Requests.Cpu(), expectedCPURequest)
		}
		if sidecarContainer.Resources.Requests.Memory().Cmp(expectedMemoryRequest) != 0 {
			t.Errorf("sidecar Memory request = %v, want %v", sidecarContainer.Resources.Requests.Memory(), expectedMemoryRequest)
		}
		if sidecarContainer.Resources.Requests.StorageEphemeral().Cmp(expectedEphemeralStorageRequest) != 0 {
			t.Errorf("sidecar EphemeralStorage request = %v, want %v", sidecarContainer.Resources.Requests.StorageEphemeral(), expectedEphemeralStorageRequest)
		}
		if sidecarContainer.Resources.Limits.Cpu().Cmp(expectedCPULimit) != 0 {
			t.Errorf("sidecar CPU limit = %v, want %v", sidecarContainer.Resources.Limits.Cpu(), expectedCPULimit)
		}
		if sidecarContainer.Resources.Limits.Memory().Cmp(expectedMemoryLimit) != 0 {
			t.Errorf("sidecar Memory limit = %v, want %v", sidecarContainer.Resources.Limits.Memory(), expectedMemoryLimit)
		}
	})

	t.Run("kind-cluster honors custom limits and falls back to defaults for omitted keys", func(t *testing.T) {
		testCases := []struct {
			name                  string
			kindClusterLimits     corev1.ResourceList
			expectedCPURequest    string
			expectedMemoryRequest string
			expectedCPULimit      string
			expectedMemoryLimit   string
		}{
			{
				name: "custom cpu and memory",
				kindClusterLimits: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("8"),
					corev1.ResourceMemory: resource.MustParse("16Gi"),
				},
				expectedCPURequest:    DefaultDockerInDockerCPURequest,
				expectedMemoryRequest: DefaultDockerInDockerMemoryRequest,
				expectedCPULimit:      "8",
				expectedMemoryLimit:   "16Gi",
			},
			{
				name: "custom cpu only falls back to default memory",
				kindClusterLimits: corev1.ResourceList{
					corev1.ResourceCPU: resource.MustParse("6"),
				},
				expectedCPURequest:    DefaultDockerInDockerCPURequest,
				expectedMemoryRequest: DefaultDockerInDockerMemoryRequest,
				expectedCPULimit:      "6",
				expectedMemoryLimit:   DefaultDockerInDockerMemoryLimit,
			},
			{
				name: "custom memory only falls back to default cpu",
				kindClusterLimits: corev1.ResourceList{
					corev1.ResourceMemory: resource.MustParse("12Gi"),
				},
				expectedCPURequest:    DefaultDockerInDockerCPURequest,
				expectedMemoryRequest: DefaultDockerInDockerMemoryRequest,
				expectedCPULimit:      DefaultDockerInDockerCPULimit,
				expectedMemoryLimit:   "12Gi",
			},
			{
				name: "custom limits smaller than default requests clamp requests to limits",
				kindClusterLimits: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("1"),
					corev1.ResourceMemory: resource.MustParse("2Gi"),
				},
				expectedCPURequest:    "1",
				expectedMemoryRequest: "2Gi",
				expectedCPULimit:      "1",
				expectedMemoryLimit:   "2Gi",
			},
		}

		expectedEphemeralStorageRequest := resource.MustParse(DefaultDockerInDockerEphemeralStorageRequest)
		taskLimits := corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("2"),
			corev1.ResourceMemory: resource.MustParse("4Gi"),
		}

		for _, testCase := range testCases {
			t.Run(testCase.name, func(t *testing.T) {
				sandbox := BuildEvalSandbox(run, "kind-custom-limits-task", EvalSandboxConfig{
					Namespace:       "eval-runner-sandbox",
					Image:           "kube-agents-eval:v1",
					AuthTokenDigest: digest,
					SandboxEval:     true,
					KindCluster:     true,
					DockerLimits:    testCase.kindClusterLimits,
					Limits:          taskLimits,
				})

				containers := sandbox.Spec.PodTemplate.Spec.Containers
				if len(containers) != 2 {
					t.Fatalf("len(Containers) = %d, want 2", len(containers))
				}

				taskContainer := containers[0]
				if taskContainer.Resources.Limits.Cpu().Cmp(resource.MustParse("2")) != 0 {
					t.Errorf("task CPU limit = %v, want 2", taskContainer.Resources.Limits.Cpu())
				}
				if taskContainer.Resources.Limits.Memory().Cmp(resource.MustParse("4Gi")) != 0 {
					t.Errorf("task Memory limit = %v, want 4Gi", taskContainer.Resources.Limits.Memory())
				}

				sidecarContainer := containers[1]
				if sidecarContainer.Resources.Requests.Cpu().Cmp(resource.MustParse(testCase.expectedCPURequest)) != 0 {
					t.Errorf("sidecar CPU request = %v, want %s", sidecarContainer.Resources.Requests.Cpu(), testCase.expectedCPURequest)
				}
				if sidecarContainer.Resources.Requests.Memory().Cmp(resource.MustParse(testCase.expectedMemoryRequest)) != 0 {
					t.Errorf("sidecar Memory request = %v, want %s", sidecarContainer.Resources.Requests.Memory(), testCase.expectedMemoryRequest)
				}
				if sidecarContainer.Resources.Requests.StorageEphemeral().Cmp(expectedEphemeralStorageRequest) != 0 {
					t.Errorf("sidecar EphemeralStorage request = %v, want %v", sidecarContainer.Resources.Requests.StorageEphemeral(), expectedEphemeralStorageRequest)
				}
				if sidecarContainer.Resources.Limits.Cpu().Cmp(resource.MustParse(testCase.expectedCPULimit)) != 0 {
					t.Errorf("sidecar CPU limit = %v, want %s", sidecarContainer.Resources.Limits.Cpu(), testCase.expectedCPULimit)
				}
				if sidecarContainer.Resources.Limits.Memory().Cmp(resource.MustParse(testCase.expectedMemoryLimit)) != 0 {
					t.Errorf("sidecar Memory limit = %v, want %s", sidecarContainer.Resources.Limits.Memory(), testCase.expectedMemoryLimit)
				}
			})
		}
	})

	t.Run("non-kind sandbox leaves nodeSelector, dind sidecar, DOCKER_HOST, and security contexts unchanged", func(t *testing.T) {
		for _, sandboxTask := range []bool{false, true} {
			sandbox := BuildEvalSandbox(run, "regular-task", EvalSandboxConfig{
				Namespace:       "eval-runner-sandbox",
				Image:           "regular-eval:v1",
				AuthTokenDigest: digest,
				SandboxEval:     sandboxTask,
				KindCluster:     false,
			})

			podSpec := sandbox.Spec.PodTemplate.Spec
			if len(podSpec.NodeSelector) != 0 {
				t.Errorf("SandboxEval=%v: expected empty NodeSelector, got %v", sandboxTask, podSpec.NodeSelector)
			}
			if len(podSpec.Containers) != 1 {
				t.Fatalf("SandboxEval=%v: len(Containers) = %d, want 1", sandboxTask, len(podSpec.Containers))
			}
			for _, environmentVariable := range podSpec.Containers[0].Env {
				if environmentVariable.Name == "DOCKER_HOST" {
					t.Errorf("SandboxEval=%v: expected DOCKER_HOST to be absent on non-kind sandbox", sandboxTask)
				}
			}
			if !sandboxTask {
				if podSpec.SecurityContext == nil || podSpec.SecurityContext.RunAsNonRoot == nil || !*podSpec.SecurityContext.RunAsNonRoot {
					t.Errorf("expected non-sandbox task pod SecurityContext.RunAsNonRoot to remain true")
				}
				taskSecurityContext := podSpec.Containers[0].SecurityContext
				if taskSecurityContext == nil || taskSecurityContext.AllowPrivilegeEscalation == nil || *taskSecurityContext.AllowPrivilegeEscalation {
					t.Errorf("expected non-sandbox task container AllowPrivilegeEscalation to remain false")
				}
			} else {
				taskSecurityContext := podSpec.Containers[0].SecurityContext
				if taskSecurityContext == nil || taskSecurityContext.Privileged != nil {
					t.Errorf("expected non-kind sandbox task container Privileged to remain nil, got %+v", taskSecurityContext)
				}
			}
		}
	})
}

func TestBuildEvalSandbox_RegistryServicePortal(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-registry-run",
			Namespace: "eval-runner",
			UID:       "uid-registry-1",
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/example/kube-agents.git",
				Commit: "abcdef123456",
			},
		},
	}
	digest := AuthTokenDigest("token-registry")
	const registryHost = "registry-service-portal.eval-runner-service-portals.svc"

	t.Run("injects EVAL_IMAGE_REGISTRY without DinD --insecure-registry when enabled on kind-cluster sandbox", func(t *testing.T) {
		sandbox := BuildEvalSandbox(run, "kind-registry-task", EvalSandboxConfig{
			Namespace:       "eval-runner-sandbox",
			Image:           "kube-agents-eval:v1",
			AuthTokenDigest: digest,
			SandboxEval:     true,
			KindCluster:     true,
			ImageRegistry:   registryHost,
		})

		podSpec := sandbox.Spec.PodTemplate.Spec
		if len(podSpec.Containers) != 2 {
			t.Fatalf("len(Containers) = %d, want 2", len(podSpec.Containers))
		}

		taskContainer := podSpec.Containers[0]
		foundRegistryEnvironmentVariable := false
		for _, environmentVariable := range taskContainer.Env {
			if environmentVariable.Name == EvalImageRegistryEnvironmentVariable {
				foundRegistryEnvironmentVariable = true
				if environmentVariable.Value != registryHost {
					t.Errorf("%s = %q, want %q", EvalImageRegistryEnvironmentVariable, environmentVariable.Value, registryHost)
				}
			}
		}
		if !foundRegistryEnvironmentVariable {
			t.Errorf("expected task container env to contain %s=%q", EvalImageRegistryEnvironmentVariable, registryHost)
		}

		sidecarContainer := podSpec.Containers[1]
		if sidecarContainer.Name != DockerInDockerContainerName {
			t.Fatalf("sidecar Name = %q, want %q", sidecarContainer.Name, DockerInDockerContainerName)
		}
		if len(sidecarContainer.Args) != 0 {
			t.Errorf("expected empty sidecar Args (HTTPS via service portal), got %v", sidecarContainer.Args)
		}
	})

	t.Run("injects EVAL_IMAGE_REGISTRY on non-kind task sandboxes when enabled", func(t *testing.T) {
		for _, sandboxTask := range []bool{false, true} {
			sandbox := BuildEvalSandbox(run, "regular-registry-task", EvalSandboxConfig{
				Namespace:       "eval-runner-sandbox",
				Image:           "regular-eval:v1",
				AuthTokenDigest: digest,
				SandboxEval:     sandboxTask,
				KindCluster:     false,
				ImageRegistry:   registryHost,
			})

			podSpec := sandbox.Spec.PodTemplate.Spec
			if len(podSpec.Containers) != 1 {
				t.Fatalf("SandboxEval=%v: len(Containers) = %d, want 1", sandboxTask, len(podSpec.Containers))
			}

			foundRegistryEnvironmentVariable := false
			for _, environmentVariable := range podSpec.Containers[0].Env {
				if environmentVariable.Name == EvalImageRegistryEnvironmentVariable {
					foundRegistryEnvironmentVariable = true
					if environmentVariable.Value != registryHost {
						t.Errorf("SandboxEval=%v: %s = %q, want %q", sandboxTask, EvalImageRegistryEnvironmentVariable, environmentVariable.Value, registryHost)
					}
				}
			}
			if !foundRegistryEnvironmentVariable {
				t.Errorf("SandboxEval=%v: expected task container env to contain %s=%q", sandboxTask, EvalImageRegistryEnvironmentVariable, registryHost)
			}
		}
	})

	t.Run("omits EVAL_IMAGE_REGISTRY and DinD args when disabled", func(t *testing.T) {
		for _, kindCluster := range []bool{false, true} {
			sandbox := BuildEvalSandbox(run, "disabled-registry-task", EvalSandboxConfig{
				Namespace:       "eval-runner-sandbox",
				Image:           "regular-eval:v1",
				AuthTokenDigest: digest,
				SandboxEval:     true,
				KindCluster:     kindCluster,
				ImageRegistry:   "",
			})

			podSpec := sandbox.Spec.PodTemplate.Spec
			for _, environmentVariable := range podSpec.Containers[0].Env {
				if environmentVariable.Name == EvalImageRegistryEnvironmentVariable {
					t.Errorf("KindCluster=%v: expected %s to be absent when ImageRegistry is empty", kindCluster, EvalImageRegistryEnvironmentVariable)
				}
			}
			if kindCluster {
				if len(podSpec.Containers) != 2 {
					t.Fatalf("KindCluster=true: len(Containers) = %d, want 2", len(podSpec.Containers))
				}
				if len(podSpec.Containers[1].Args) != 0 {
					t.Errorf("expected empty sidecar Args when ImageRegistry is empty, got %v", podSpec.Containers[1].Args)
				}
			}
		}
	})
}

func TestBuildPrebuildSandbox(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "my-prebuild-run",
			Namespace: "eval-runner",
			UID:       "uid-prebuild-1",
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/example/repo.git",
				Commit: "abcdef1234567890",
			},
		},
	}

	prebuild := v1alpha1.ManifestPrebuild{
		Image:   "builder:v1",
		Command: []string{"./scripts/prebuild.sh"},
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
					corev1.ResourceCPU:    resource.MustParse("6"),
					corev1.ResourceMemory: resource.MustParse("12Gi"),
				},
			},
		},
	}

	sandbox := BuildPrebuildSandbox(run, "kind-images", EvalSandboxConfig{
		Namespace:              "eval-runner-sandbox",
		ControllerInstance:     "controller-1",
		Image:                  prebuild.Image,
		AuthTokenDigest:        AuthTokenDigest("secret-token"),
		CloneRepo:              true,
		KindCluster:            true,
		DockerLimits:           PrebuildDockerResourceLimits(prebuild),
		Limits:                 PrebuildResourceLimits(prebuild),
		ServicePortalIntercept: true,
	})

	if sandbox.Name != PrebuildSandboxNameForRun(run.Name, "kind-images") {
		t.Errorf("sandbox.Name = %q, want %q", sandbox.Name, PrebuildSandboxNameForRun(run.Name, "kind-images"))
	}
	if len(sandbox.Name) > 63 {
		t.Errorf("sandbox.Name exceeds 63 chars: %q", sandbox.Name)
	}
	if sandbox.Labels[LabelRole] != RolePrebuild {
		t.Errorf("LabelRole = %q, want %q", sandbox.Labels[LabelRole], RolePrebuild)
	}
	if sandbox.Labels[LabelSandbox] != "true" {
		t.Errorf("LabelSandbox = %q, want true", sandbox.Labels[LabelSandbox])
	}
	if sandbox.Labels[LabelServicePortalIntercept] != "true" {
		t.Errorf("LabelServicePortalIntercept = %q, want true", sandbox.Labels[LabelServicePortalIntercept])
	}
	if sandbox.Annotations[AnnotationPrebuildName] != "kind-images" {
		t.Errorf("AnnotationPrebuildName = %q, want kind-images", sandbox.Annotations[AnnotationPrebuildName])
	}
	if sandbox.Annotations[AnnotationControllerInstance] != "controller-1" {
		t.Errorf("AnnotationControllerInstance = %q, want controller-1", sandbox.Annotations[AnnotationControllerInstance])
	}

	podSpec := sandbox.Spec.PodTemplate.Spec
	if len(podSpec.InitContainers) != 2 || podSpec.InitContainers[1].Name != RepoCheckoutInitContainerName {
		t.Fatalf("expected repo checkout init container, got %+v", podSpec.InitContainers)
	}
	if len(podSpec.Containers) != 2 || podSpec.Containers[1].Name != DockerInDockerContainerName {
		t.Fatalf("expected agent and dind containers, got %d containers", len(podSpec.Containers))
	}
	if podSpec.Containers[0].Image != "builder:v1" {
		t.Errorf("agent image = %q, want builder:v1", podSpec.Containers[0].Image)
	}
	if gotCPU := podSpec.Containers[0].Resources.Limits[corev1.ResourceCPU]; gotCPU.String() != "2" {
		t.Errorf("agent CPU limit = %q, want 2", gotCPU.String())
	}
	if gotMemory := podSpec.Containers[0].Resources.Limits[corev1.ResourceMemory]; gotMemory.String() != "4Gi" {
		t.Errorf("agent memory limit = %q, want 4Gi", gotMemory.String())
	}
	if gotDindCPU := podSpec.Containers[1].Resources.Limits[corev1.ResourceCPU]; gotDindCPU.String() != "6" {
		t.Errorf("dind CPU limit = %q, want 6", gotDindCPU.String())
	}
	if gotDindMemory := podSpec.Containers[1].Resources.Limits[corev1.ResourceMemory]; gotDindMemory.String() != "12Gi" {
		t.Errorf("dind memory limit = %q, want 12Gi", gotDindMemory.String())
	}
	if podSpec.NodeSelector[KindNodeSelectorLabel] != "true" {
		t.Errorf("expected kind node selector, got %v", podSpec.NodeSelector)
	}

	longRunName := strings.Repeat("a", 55)
	longPrebuildName := strings.Repeat("b", 55)
	if name := PrebuildSandboxNameForRun(longRunName, longPrebuildName); len(name) > 63 {
		t.Errorf("long PrebuildSandboxNameForRun exceeds 63 chars: len=%d (%q)", len(name), name)
	}
	if secretName := PrebuildAuthSecretNameForRun(longRunName, longPrebuildName); len(secretName) > 63 {
		t.Errorf("long PrebuildAuthSecretNameForRun exceeds 63 chars: len=%d (%q)", len(secretName), secretName)
	}
}

func TestBuildEvalSetSandbox(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "my-taskset-run",
			Namespace: "eval-runner",
			UID:       "uid-taskset-1",
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/example/repo.git",
				Commit: "abcdef1234567890",
			},
		},
	}

	evalSet := v1alpha1.ManifestEvalSet{
		Name:  "kind-suite",
		Image: "suite-runner:v2",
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
					corev1.ResourceCPU:    resource.MustParse("6"),
					corev1.ResourceMemory: resource.MustParse("12Gi"),
				},
			},
		},
	}

	sandbox := BuildEvalSetSandbox(run, evalSet.Name, "1", EvalSandboxConfig{
		Namespace:              "eval-runner-sandbox",
		ControllerInstance:     "controller-1",
		Image:                  evalSet.Image,
		AuthTokenDigest:        AuthTokenDigest("secret-token"),
		CloneRepo:              true,
		KindCluster:            true,
		DockerLimits:           EvalSetDockerResourceLimits(evalSet),
		Limits:                 EvalSetResourceLimits(evalSet),
		ServicePortalIntercept: true,
		ImageRegistry:          "registry.service-portal.local",
	})

	if sandbox.Name != EvalSetSandboxNameForRun(run.Name, evalSet.Name, "1") {
		t.Errorf("sandbox.Name = %q, want %q", sandbox.Name, EvalSetSandboxNameForRun(run.Name, evalSet.Name, "1"))
	}
	if len(sandbox.Name) > 63 {
		t.Errorf("sandbox.Name exceeds 63 chars: %q", sandbox.Name)
	}
	if sandbox.Labels[LabelRole] != RoleEvalSet {
		t.Errorf("LabelRole = %q, want %q", sandbox.Labels[LabelRole], RoleEvalSet)
	}
	if sandbox.Labels[LabelServicePortalIntercept] != "true" {
		t.Errorf("LabelServicePortalIntercept = %q, want true", sandbox.Labels[LabelServicePortalIntercept])
	}
	if sandbox.Annotations[AnnotationEvalSetName] != "kind-suite" {
		t.Errorf("AnnotationEvalSetName = %q, want kind-suite", sandbox.Annotations[AnnotationEvalSetName])
	}
	if sandbox.Annotations[AnnotationEvalSetSandboxID] != "1" {
		t.Errorf("AnnotationEvalSetSandboxID = %q, want 1", sandbox.Annotations[AnnotationEvalSetSandboxID])
	}
	if sandbox.Annotations[AnnotationControllerInstance] != "controller-1" {
		t.Errorf("AnnotationControllerInstance = %q, want controller-1", sandbox.Annotations[AnnotationControllerInstance])
	}

	podSpec := sandbox.Spec.PodTemplate.Spec
	if len(podSpec.Containers) != 2 || podSpec.Containers[1].Name != DockerInDockerContainerName {
		t.Fatalf("expected agent and dind containers, got %d containers", len(podSpec.Containers))
	}
	if podSpec.Containers[0].Image != "suite-runner:v2" {
		t.Errorf("agent image = %q, want suite-runner:v2", podSpec.Containers[0].Image)
	}
	if gotCPU := podSpec.Containers[0].Resources.Limits[corev1.ResourceCPU]; gotCPU.String() != "2" {
		t.Errorf("agent CPU limit = %q, want 2", gotCPU.String())
	}
	if gotDindCPU := podSpec.Containers[1].Resources.Limits[corev1.ResourceCPU]; gotDindCPU.String() != "6" {
		t.Errorf("dind CPU limit = %q, want 6", gotDindCPU.String())
	}
	foundRegistryEnv := false
	for _, envVar := range podSpec.Containers[0].Env {
		if envVar.Name == EvalImageRegistryEnvironmentVariable && envVar.Value == "registry.service-portal.local" {
			foundRegistryEnv = true
		}
	}
	if !foundRegistryEnv {
		t.Errorf("expected %s=registry.service-portal.local in container env", EvalImageRegistryEnvironmentVariable)
	}

	if EvalSetSandboxNameForRun(run.Name, evalSet.Name, "1") == EvalSetSandboxNameForRun(run.Name, evalSet.Name, "2") {
		t.Errorf("expected distinct sandbox names for different sandboxIDs")
	}

	longRunName := strings.Repeat("a", 55)
	longTaskSetName := strings.Repeat("b", 55)
	if name := EvalSetSandboxNameForRun(longRunName, longTaskSetName, "42"); len(name) > 63 {
		t.Errorf("long EvalSetSandboxNameForRun exceeds 63 chars: len=%d (%q)", len(name), name)
	}
	if secretName := EvalSetAuthSecretNameForRun(longRunName, longTaskSetName, "42"); len(secretName) > 63 {
		t.Errorf("long EvalSetAuthSecretNameForRun exceeds 63 chars: len=%d (%q)", len(secretName), secretName)
	}
}

func TestBuildEvalSandbox_KindBootstrap(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-kind-bootstrap-run",
			Namespace: "eval-runner",
		},
	}
	digest := AuthTokenDigest("token-kind-bootstrap")

	testCases := []struct {
		name                   string
		kindCluster            bool
		servicePortalIntercept bool
		wantBootstrap          bool
	}{
		{
			name:                   "kind-cluster with service portal intercept mounts bootstrap assets and env vars",
			kindCluster:            true,
			servicePortalIntercept: true,
			wantBootstrap:          true,
		},
		{
			name:                   "kind-cluster without service portal intercept omits bootstrap assets and env vars",
			kindCluster:            true,
			servicePortalIntercept: false,
			wantBootstrap:          false,
		},
		{
			name:                   "non-kind sandbox with service portal intercept omits bootstrap assets and env vars",
			kindCluster:            false,
			servicePortalIntercept: true,
			wantBootstrap:          false,
		},
		{
			name:                   "non-kind sandbox without service portal intercept omits bootstrap assets and env vars",
			kindCluster:            false,
			servicePortalIntercept: false,
			wantBootstrap:          false,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			sandbox := BuildEvalSandbox(run, "kind-bootstrap-task", EvalSandboxConfig{
				Namespace:              "eval-runner-sandbox",
				Image:                  "kube-agents-eval:v1",
				AuthTokenDigest:        digest,
				SandboxEval:            true,
				KindCluster:            testCase.kindCluster,
				ServicePortalIntercept: testCase.servicePortalIntercept,
			})

			podSpec := sandbox.Spec.PodTemplate.Spec
			taskContainer := podSpec.Containers[0]

			environmentVariables := make(map[string]string, len(taskContainer.Env))
			for _, environmentVariable := range taskContainer.Env {
				environmentVariables[environmentVariable.Name] = environmentVariable.Value
			}

			var bootstrapMount *corev1.VolumeMount
			for index := range taskContainer.VolumeMounts {
				if taskContainer.VolumeMounts[index].Name == kindbootstrap.VolumeName {
					bootstrapMount = &taskContainer.VolumeMounts[index]
				}
			}

			var bootstrapVolume *corev1.Volume
			for index := range podSpec.Volumes {
				if podSpec.Volumes[index].Name == kindbootstrap.VolumeName {
					bootstrapVolume = &podSpec.Volumes[index]
				}
			}

			if testCase.wantBootstrap {
				for _, wantVariable := range kindbootstrap.EnvironmentVariables() {
					if got := environmentVariables[wantVariable.Name]; got != wantVariable.Value {
						t.Errorf("task env %s = %q, want %q", wantVariable.Name, got, wantVariable.Value)
					}
				}
				if bootstrapMount == nil {
					t.Fatalf("expected volumeMount %q to be present", kindbootstrap.VolumeName)
				}
				if bootstrapMount.MountPath != kindbootstrap.MountPath || !bootstrapMount.ReadOnly {
					t.Errorf("bootstrap volumeMount = %+v, want MountPath=%q ReadOnly=true", *bootstrapMount, kindbootstrap.MountPath)
				}
				if bootstrapVolume == nil || bootstrapVolume.ConfigMap == nil {
					t.Fatalf("expected ConfigMap volume %q to be present", kindbootstrap.VolumeName)
				}
				if bootstrapVolume.ConfigMap.Name != kindbootstrap.ConfigMapName {
					t.Errorf("bootstrap ConfigMap volume Name = %q, want %q", bootstrapVolume.ConfigMap.Name, kindbootstrap.ConfigMapName)
				}
				if len(podSpec.Containers) != 2 {
					t.Fatalf("expected dind sidecar container, got %d containers", len(podSpec.Containers))
				}
				for _, sidecarMount := range podSpec.Containers[1].VolumeMounts {
					if sidecarMount.Name == kindbootstrap.VolumeName {
						t.Errorf("did not expect bootstrap mount on dind sidecar container")
					}
				}
			} else {
				for _, unexpectedVariable := range kindbootstrap.EnvironmentVariables() {
					if _, exists := environmentVariables[unexpectedVariable.Name]; exists {
						t.Errorf("expected task env %s to be absent", unexpectedVariable.Name)
					}
				}
				if bootstrapMount != nil {
					t.Errorf("expected bootstrap volumeMount to be absent, got %+v", *bootstrapMount)
				}
				if bootstrapVolume != nil {
					t.Errorf("expected bootstrap ConfigMap volume to be absent, got %+v", *bootstrapVolume)
				}
			}
		})
	}
}

func TestBuildPrebuildSandbox_BuildKitCache(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "prebuild-buildkit-run", Namespace: "eval-runner"},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/kube-agents.git", Commit: "abcdef123456"},
		},
	}
	digest := AuthTokenDigest("token-buildkit-cache")
	scope := buildkitcache.Scope{
		Repository: "registry-service-portal.eval-runner-service-portals.svc/buildkit-cache/gke-labs_kube-agents/kind-images",
		Mode:       buildkitcache.ModeReadWrite,
	}

	t.Run("injects 3 BuildKit env vars and mounts daemon.json into DinD sidecar", func(t *testing.T) {
		sandbox := BuildPrebuildSandbox(run, "kind-images", EvalSandboxConfig{
			Namespace:              "eval-runner-sandbox",
			Image:                  "builder:v1",
			AuthTokenDigest:        digest,
			KindCluster:            true,
			ServicePortalIntercept: true,
			BuildKitCache:          &scope,
		})

		podSpec := sandbox.Spec.PodTemplate.Spec
		agentEnv := make(map[string]string, len(podSpec.Containers[0].Env))
		for _, envVar := range podSpec.Containers[0].Env {
			agentEnv[envVar.Name] = envVar.Value
		}
		if agentEnv[buildkitcache.DockerBuildKitEnvironmentVariable] != "1" ||
			agentEnv[buildkitcache.EvalBuildKitCacheRepoEnvironmentVariable] != scope.Repository ||
			agentEnv[buildkitcache.EvalBuildKitCacheModeEnvironmentVariable] != string(buildkitcache.ModeReadWrite) {
			t.Fatalf("unexpected BuildKit env vars: %+v", agentEnv)
		}

		var dindMount *corev1.VolumeMount
		for i := range podSpec.Containers[1].VolumeMounts {
			if podSpec.Containers[1].VolumeMounts[i].MountPath == kindbootstrap.DockerDaemonConfigMountPath {
				dindMount = &podSpec.Containers[1].VolumeMounts[i]
			}
		}
		if dindMount == nil ||
			dindMount.Name != kindbootstrap.VolumeName ||
			dindMount.SubPath != kindbootstrap.DockerDaemonConfigKey ||
			!dindMount.ReadOnly {
			t.Fatalf("expected read-only dind daemon.json mount from %s, got %+v", kindbootstrap.VolumeName, dindMount)
		}

		kindBootstrapVolumes := 0
		for _, volume := range podSpec.Volumes {
			if volume.Name == kindbootstrap.VolumeName && volume.ConfigMap != nil && volume.ConfigMap.Name == kindbootstrap.ConfigMapName {
				kindBootstrapVolumes++
			}
		}
		if kindBootstrapVolumes != 1 {
			t.Errorf("expected exactly 1 %s ConfigMap volume, got %d", kindbootstrap.VolumeName, kindBootstrapVolumes)
		}
	})

	t.Run("omits BuildKit wiring when scope is nil or non-kind", func(t *testing.T) {
		for _, config := range []EvalSandboxConfig{
			{Namespace: "eval-runner-sandbox", Image: "builder:v1", AuthTokenDigest: digest, KindCluster: true},
			{Namespace: "eval-runner-sandbox", Image: "builder:v1", AuthTokenDigest: digest, KindCluster: false, BuildKitCache: &scope},
		} {
			sandbox := BuildPrebuildSandbox(run, "kind-images", config)
			for _, envVar := range sandbox.Spec.PodTemplate.Spec.Containers[0].Env {
				if envVar.Name == buildkitcache.EvalBuildKitCacheRepoEnvironmentVariable {
					t.Errorf("expected %s to be absent", envVar.Name)
				}
			}
			for _, volume := range sandbox.Spec.PodTemplate.Spec.Volumes {
				if volume.Name == kindbootstrap.VolumeName {
					t.Errorf("expected %s volume to be absent", kindbootstrap.VolumeName)
				}
			}
		}
	})
}

func TestBuildEvalSandbox_GKEClusterKubeconfig(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-gke-run",
			Namespace: "eval-runner",
		},
	}
	digest := AuthTokenDigest("token-gke")
	gkeConfig := &GKEClusterConfig{
		Project:  "eval-fleet-1",
		Location: "us-central1",
		Name:     "seeded-1",
		Endpoint: "https://gke-seeded-1.us-central1.gke.goog",
	}

	sandbox := BuildEvalSetSandbox(run, "seeded-fleet", "1", EvalSandboxConfig{
		Namespace:              "eval-runner-sandbox",
		Image:                  "kube-agents-eval:v1",
		AuthTokenDigest:        digest,
		SandboxEval:            true,
		ServicePortalIntercept: true,
		GKECluster:             gkeConfig,
	})

	podSpec := sandbox.Spec.PodTemplate.Spec
	taskContainer := podSpec.Containers[0]

	envMap := make(map[string]string, len(taskContainer.Env))
	for _, envVar := range taskContainer.Env {
		envMap[envVar.Name] = envVar.Value
	}
	wantEnv := map[string]string{
		"KUBECONFIG":           GKEKubeconfigPath,
		"GKE_CLUSTER_NAME":     "seeded-1",
		"GKE_CLUSTER_LOCATION": "us-central1",
		"GKE_CLUSTER_PROJECT":  "eval-fleet-1",
		"GKE_CLUSTER_ENDPOINT": "https://gke-seeded-1.us-central1.gke.goog",
	}
	for key, wantValue := range wantEnv {
		if got := envMap[key]; got != wantValue {
			t.Errorf("task env %s = %q, want %q", key, got, wantValue)
		}
	}

	var kubeconfigMount *corev1.VolumeMount
	for index := range taskContainer.VolumeMounts {
		if taskContainer.VolumeMounts[index].Name == GKEKubeconfigVolumeName {
			kubeconfigMount = &taskContainer.VolumeMounts[index]
		}
	}
	if kubeconfigMount == nil || kubeconfigMount.MountPath != GKEKubeconfigDirectory || !kubeconfigMount.ReadOnly {
		t.Fatalf("expected read-only gke-kubeconfig mount at %q, got %+v", GKEKubeconfigDirectory, kubeconfigMount)
	}

	var kubeconfigVolume *corev1.Volume
	for index := range podSpec.Volumes {
		if podSpec.Volumes[index].Name == GKEKubeconfigVolumeName {
			kubeconfigVolume = &podSpec.Volumes[index]
		}
	}
	if kubeconfigVolume == nil || kubeconfigVolume.EmptyDir == nil {
		t.Fatalf("expected EmptyDir volume %q, got %+v", GKEKubeconfigVolumeName, kubeconfigVolume)
	}

	if len(podSpec.InitContainers) != 1 || podSpec.InitContainers[0].Name != SandboxdInitContainerName {
		t.Fatalf("expected kubeconfig writing folded into single %q initContainer, got %d initContainers", SandboxdInitContainerName, len(podSpec.InitContainers))
	}
	initContainer := &podSpec.InitContainers[0]
	if !strings.Contains(initContainer.Command[2], GKEKubeconfigPath) {
		t.Errorf("sandboxd-init command missing kubeconfig write to %q: %v", GKEKubeconfigPath, initContainer.Command)
	}
	var kubeconfigData string
	for _, envVar := range initContainer.Env {
		if envVar.Name == "KUBECONFIG_DATA" {
			kubeconfigData = envVar.Value
		}
	}
	if !strings.Contains(kubeconfigData, `server: "https://gke-seeded-1.us-central1.gke.goog"`) {
		t.Errorf("kubeconfig missing server URL:\n%s", kubeconfigData)
	}
	if !strings.Contains(kubeconfigData, `certificate-authority: "/etc/service-portal/ca/tls.crt"`) {
		t.Errorf("kubeconfig missing service-portal CA path:\n%s", kubeconfigData)
	}
	if !strings.Contains(kubeconfigData, `token: "service-portal-placeholder"`) {
		t.Errorf("kubeconfig missing placeholder token:\n%s", kubeconfigData)
	}
	if !strings.Contains(kubeconfigData, `current-context: "seeded-1"`) {
		t.Errorf("kubeconfig missing current-context:\n%s", kubeconfigData)
	}
}

func TestBuildWorkloadSandbox_EvalModelEnv(t *testing.T) {
	baseConfig := EvalSandboxConfig{
		Namespace:         "eval-runner-sandbox",
		Image:             "kube-agents-eval:v1",
		SampleRunnerImage: "sample-runner:latest",
		AuthTokenDigest:   AuthTokenDigest("dummy-token"),
		SandboxEval:       true,
	}
	testCases := []struct {
		name      string
		model     string
		role      string
		inspect   bool
		wantValue string
	}{
		{name: "command-only eval trims model", model: "  google/gemini-2.5-pro  ", role: RoleSample, wantValue: "google/gemini-2.5-pro"},
		{name: "inspect eval sets model", model: "google/gemini-2.5-pro", role: RoleSample, inspect: true, wantValue: "google/gemini-2.5-pro"},
		{name: "evalSet sandbox trims model", model: "  google/gemini-2.5-pro  ", role: RoleEvalSet, wantValue: "google/gemini-2.5-pro"},
		{name: "prebuild sandbox omits model", model: "google/gemini-2.5-pro", role: RolePrebuild},
		{name: "eval sandbox omits whitespace model", model: "   ", role: RoleSample},
		{name: "evalSet sandbox omits empty model", model: "", role: RoleEvalSet},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			run := &v1alpha1.Run{
				ObjectMeta: metav1.ObjectMeta{Name: "model-run", Namespace: "eval-runner"},
				Spec: v1alpha1.RunSpec{
					Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/kube-agents.git", Commit: "abc1234"},
					Model: testCase.model,
				},
			}
			config := baseConfig
			config.SandboxEval = !testCase.inspect
			var envVars []corev1.EnvVar
			switch testCase.role {
			case RoleSample:
				envVars = BuildEvalSandbox(run, "k8s/debug-pod", config).Spec.PodTemplate.Spec.Containers[0].Env
			case RoleEvalSet:
				envVars = BuildEvalSetSandbox(run, "cluster-suite", "1", config).Spec.PodTemplate.Spec.Containers[0].Env
			case RolePrebuild:
				envVars = BuildPrebuildSandbox(run, "kind-images", config).Spec.PodTemplate.Spec.Containers[0].Env
			}
			var gotValue string
			var gotSet bool
			for _, envVar := range envVars {
				if envVar.Name == EvalModelEnvironmentVariable {
					gotValue, gotSet = envVar.Value, true
				}
			}
			wantSet := testCase.wantValue != ""
			if gotSet != wantSet || gotValue != testCase.wantValue {
				t.Errorf("%s = (%q, %v), want (%q, %v)", EvalModelEnvironmentVariable, gotValue, gotSet, testCase.wantValue, wantSet)
			}
		})
	}
}

func TestBuildWorkloadSandbox_Docker(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "docker-eval-run",
			Namespace: "eval-runner",
			UID:       "uid-docker-1",
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/example/compose-bench.git",
				Commit: "abcdef1234567890",
			},
		},
	}

	t.Run("standalone docker eval sets DOCKER_* env and workspace mount without kind coupling", func(t *testing.T) {
		sandbox := BuildEvalSandbox(run, "compose/multi-container", EvalSandboxConfig{
			Namespace:              "eval-runner-sandbox",
			Image:                  "compose-eval:v1",
			AuthTokenDigest:        AuthTokenDigest("token-docker"),
			SandboxEval:            true,
			Docker:                 true,
			ServicePortalIntercept: true,
		})

		podSpec := sandbox.Spec.PodTemplate.Spec
		if len(podSpec.NodeSelector) != 0 {
			t.Errorf("standalone docker sandbox must not set NodeSelector, got %v", podSpec.NodeSelector)
		}
		if len(podSpec.Containers) != 2 || podSpec.Containers[1].Name != DockerInDockerContainerName {
			t.Fatalf("expected 2 containers with %q sidecar, got %d", DockerInDockerContainerName, len(podSpec.Containers))
		}

		envByName := make(map[string]string, len(podSpec.Containers[0].Env))
		for _, envVar := range podSpec.Containers[0].Env {
			envByName[envVar.Name] = envVar.Value
		}
		if got, ok := envByName["DOCKER_HOST"]; !ok || got != DockerInDockerHost {
			t.Errorf("DOCKER_HOST = (%q, %v), want (%q, true)", got, ok, DockerInDockerHost)
		}
		if got, ok := envByName["DOCKER_TLS_VERIFY"]; !ok || got != "" {
			t.Errorf("DOCKER_TLS_VERIFY = (%q, %v), want (\"\", true)", got, ok)
		}
		if got, ok := envByName["DOCKER_CERT_PATH"]; !ok || got != "" {
			t.Errorf("DOCKER_CERT_PATH = (%q, %v), want (\"\", true)", got, ok)
		}
		for _, kindEnv := range kindbootstrap.EnvironmentVariables() {
			if _, exists := envByName[kindEnv.Name]; exists {
				t.Errorf("standalone docker sandbox must not inject kind env var %s", kindEnv.Name)
			}
		}
		for _, mount := range podSpec.Containers[0].VolumeMounts {
			if mount.Name == kindbootstrap.VolumeName {
				t.Errorf("standalone docker sandbox must not mount %s volume on eval container", kindbootstrap.VolumeName)
			}
		}
		for _, volume := range podSpec.Volumes {
			if volume.Name == kindbootstrap.VolumeName {
				t.Errorf("standalone docker sandbox must not declare %s volume", kindbootstrap.VolumeName)
			}
		}

		workspaceMounted := false
		for _, mount := range podSpec.Containers[1].VolumeMounts {
			if mount.MountPath == "/workspace" {
				t.Errorf("dind sidecar must not mount /workspace, got %+v", mount)
			}
			if mount.Name == "workspace" && mount.MountPath == SandboxWorkspaceRoot && !mount.ReadOnly {
				workspaceMounted = true
			}
		}
		if !workspaceMounted {
			t.Errorf("expected dind sidecar to mount workspace at %q, got %+v", SandboxWorkspaceRoot, podSpec.Containers[1].VolumeMounts)
		}
		for _, container := range append(append([]corev1.Container{}, podSpec.InitContainers...), podSpec.Containers...) {
			for _, mount := range container.VolumeMounts {
				if mount.MountPath == "/workspace" {
					t.Errorf("container %q must not mount /workspace, got %+v", container.Name, mount)
				}
			}
		}
		if !slices.Contains(podSpec.Containers[0].Command, "--root-dir="+SandboxWorkspaceRoot) {
			t.Errorf("expected eval container command to contain --root-dir=%s, got %v", SandboxWorkspaceRoot, podSpec.Containers[0].Command)
		}
	})

	t.Run("docker prebuild with BuildKit cache mounts daemon.json only without kind coupling", func(t *testing.T) {
		scope := buildkitcache.Scope{
			Repository: "registry-example-compose-bench-12345678.eval-runner-service-portals.svc/buildkit-cache/example_compose-bench/images",
			Mode:       buildkitcache.ModeReadWrite,
		}
		sandbox := BuildPrebuildSandbox(run, "images", EvalSandboxConfig{
			Namespace:              "eval-runner-sandbox",
			Image:                  "builder:v1",
			AuthTokenDigest:        AuthTokenDigest("token-prebuild"),
			Docker:                 true,
			ServicePortalIntercept: true,
			BuildKitCache:          &scope,
		})

		podSpec := sandbox.Spec.PodTemplate.Spec
		if len(podSpec.NodeSelector) != 0 {
			t.Errorf("docker prebuild must not set NodeSelector, got %v", podSpec.NodeSelector)
		}
		for _, envVar := range podSpec.Containers[0].Env {
			for _, kindEnv := range kindbootstrap.EnvironmentVariables() {
				if envVar.Name == kindEnv.Name {
					t.Errorf("docker prebuild must not inject kind env var %s", kindEnv.Name)
				}
			}
		}

		var foundDaemonMount bool
		for _, mount := range podSpec.Containers[1].VolumeMounts {
			if mount.MountPath == kindbootstrap.DockerDaemonConfigMountPath && mount.SubPath == kindbootstrap.DockerDaemonConfigKey && mount.ReadOnly {
				foundDaemonMount = true
			}
		}
		if !foundDaemonMount {
			t.Errorf("expected daemon.json mounted on docker prebuild dind sidecar, got %+v", podSpec.Containers[1].VolumeMounts)
		}
		var bootstrapVolume *corev1.Volume
		for i := range podSpec.Volumes {
			if podSpec.Volumes[i].Name == kindbootstrap.VolumeName {
				bootstrapVolume = &podSpec.Volumes[i]
			}
		}
		if bootstrapVolume == nil || len(bootstrapVolume.ConfigMap.Items) != 1 || bootstrapVolume.ConfigMap.Items[0].Key != kindbootstrap.DockerDaemonConfigKey {
			t.Errorf("expected ConfigMap volume with only daemon.json item, got %+v", bootstrapVolume)
		}
	})
}
