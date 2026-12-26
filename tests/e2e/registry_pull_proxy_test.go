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

package e2e

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/buildkitcache"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/registryportal"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/klog/v2"
	sigsyaml "sigs.k8s.io/yaml"
)

func assertRegistryPullProxyTolerations(t *testing.T, subject string, tolerations []corev1.Toleration) {
	t.Helper()

	controlPlaneTaint := &corev1.Taint{
		Key:    "node-role.kubernetes.io/control-plane",
		Effect: corev1.TaintEffectNoSchedule,
	}
	dindNodeTaint := &corev1.Taint{
		Key:    discovery.KindNodeSelectorLabel,
		Value:  "true",
		Effect: corev1.TaintEffectNoSchedule,
	}

	toleratesDinDTaint := false
	for i := range tolerations {
		if tolerations[i].ToleratesTaint(klog.Background(), controlPlaneTaint, false) {
			t.Errorf("%s tolerates %s:%s via %+v", subject, controlPlaneTaint.Key, controlPlaneTaint.Effect, tolerations[i])
		}
		if tolerations[i].ToleratesTaint(klog.Background(), dindNodeTaint, false) {
			toleratesDinDTaint = true
		}
	}
	if !toleratesDinDTaint {
		t.Errorf("%s does not tolerate %s=%s:%s (tolerations: %+v)", subject, dindNodeTaint.Key, dindNodeTaint.Value, dindNodeTaint.Effect, tolerations)
	}
}

func TestRegistryPullProxyManifestTolerations(t *testing.T) {
	manifestPath := filepath.Join(findRepoRoot(t), "k8s", "registry-service-portal.yaml")
	data, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatalf("read %s: %v", manifestPath, err)
	}

	yamlReader := yaml.NewYAMLReader(bufio.NewReader(bytes.NewReader(data)))
	var daemonSet *appsv1.DaemonSet
	for {
		document, err := yamlReader.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("read yaml document from %s: %v", manifestPath, err)
		}

		var typeMeta metav1.TypeMeta
		if err := sigsyaml.Unmarshal(document, &typeMeta); err != nil {
			continue
		}
		if typeMeta.Kind != "DaemonSet" {
			continue
		}

		var parsedDaemonSet appsv1.DaemonSet
		if err := sigsyaml.UnmarshalStrict(document, &parsedDaemonSet); err != nil {
			t.Fatalf("unmarshal DaemonSet from %s: %v", manifestPath, err)
		}
		if parsedDaemonSet.Name == "eval-runner-registry-proxy" {
			daemonSet = &parsedDaemonSet
		}
	}
	if daemonSet == nil {
		t.Fatalf("DaemonSet eval-runner-registry-proxy not found in %s", manifestPath)
	}

	assertRegistryPullProxyTolerations(t, "daemonset/eval-runner-registry-proxy", daemonSet.Spec.Template.Spec.Tolerations)
}

func TestRegistryPullProxyEndToEnd(t *testing.T) {
	if os.Getenv("RUN_E2E") == "" {
		t.Skip("skipping e2e test: RUN_E2E is not set")
	}

	harness := GetSharedHarness(t)

	// Confirm the loopback pull-proxy DaemonSet is running on the kind node(s),
	// tolerates dedicated DinD worker nodes, and does not tolerate tainted
	// control-plane nodes.
	harness.runCmd("kubectl", "-n", registryportal.DefaultPullProxyNamespace, "rollout", "status", "daemonset/eval-runner-registry-proxy", "--timeout=90s")
	proxyPodsJSON := harness.runCmd(
		"kubectl", "get", "pods", "-n", registryportal.DefaultPullProxyNamespace,
		"-l", "app=eval-runner-registry-proxy", "-o", "json",
	)
	var proxyPods corev1.PodList
	if err := json.Unmarshal([]byte(proxyPodsJSON), &proxyPods); err != nil {
		t.Fatalf("unmarshal registry pull-proxy pods: %v", err)
	}
	if len(proxyPods.Items) == 0 {
		t.Fatalf("expected at least one running eval-runner-registry-proxy pod")
	}
	proxyPodNodes := make(map[string]bool, len(proxyPods.Items))
	for _, pod := range proxyPods.Items {
		proxyPodNodes[pod.Spec.NodeName] = true
		assertRegistryPullProxyTolerations(t, "registry pull-proxy pod "+pod.Name, pod.Spec.Tolerations)
	}
	dindNodeNames := strings.Fields(harness.runCmd(
		"kubectl", "get", "nodes",
		"-l", discovery.KindNodeSelectorLabel+"=true",
		"-o", "jsonpath={.items[*].metadata.name}",
	))
	if len(dindNodeNames) == 0 {
		t.Fatalf("expected at least one node labeled %s=true", discovery.KindNodeSelectorLabel)
	}
	for _, nodeName := range dindNodeNames {
		if !proxyPodNodes[nodeName] {
			t.Errorf("expected eval-runner-registry-proxy pod on DinD node %s, scheduled nodes: %v", nodeName, proxyPodNodes)
		}
	}

	// Capture original registryServicePortalEnabled value so we restore it cleanly.
	originalConfigOutput := harness.runCmd(
		"kubectl", "get", "configmap", "eval-runner-config", "-n", "eval-runner",
		"-o", "jsonpath={.data.registryServicePortalEnabled}",
	)
	originalEnabled := strings.TrimSpace(originalConfigOutput)

	runName := "registry-pull-proxy-e2e"
	repoURL := "http://git-server.eval-runner-sandbox.svc/prebuilt-image.git"
	commit := harness.GetGitServerCommit("eval-runner-sandbox", "prebuilt-image.git")
	t.Logf("prebuilt-image fixture repository commit: %s", commit)

	t.Cleanup(func() {
		restoreValue := any(nil)
		if originalEnabled != "" {
			restoreValue = originalEnabled
		}
		if restorePatch, err := json.Marshal(map[string]any{
			"data": map[string]any{
				"registryServicePortalEnabled": restoreValue,
			},
		}); err == nil {
			_ = exec.Command("kubectl", "patch", "configmap", "eval-runner-config", "-n", "eval-runner", "--type=merge", "-p", string(restorePatch)).Run()
		}
		_ = exec.Command("kubectl", "delete", "run", runName, "-n", "eval-runner", "--ignore-not-found").Run()
		harness.WaitForAllSandboxesDeleted("eval-runner-sandbox", 60*time.Second)
	})

	// Enable registryServicePortalEnabled=true in eval-runner-config and wait for controller reload.
	enablePatch, err := json.Marshal(map[string]any{
		"data": map[string]string{
			"registryServicePortalEnabled": "true",
		},
	})
	if err != nil {
		t.Fatalf("marshal ConfigMap patch: %v", err)
	}
	harness.runCmd("kubectl", "patch", "configmap", "eval-runner-config", "-n", "eval-runner", "--type=merge", "-p", string(enablePatch))

	reloadDeadline := time.Now().Add(30 * time.Second)
	reloaded := false
	for time.Now().Before(reloadDeadline) {
		logs, logErr := exec.Command("kubectl", "logs", "-n", "eval-runner", "deployment/eval-runner-controller", "--tail=80").CombinedOutput()
		if logErr == nil && strings.Contains(string(logs), "registryServicePortalEnabled=true") {
			reloaded = true
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	if !reloaded {
		t.Fatalf("controller did not reload registryServicePortalEnabled=true within 30s")
	}

	// Derive the expected per-repo registry service name and 127.0.0.1 pull prefix for this repo.
	expectedRunForNaming := &v1alpha1.Run{
		Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: repoURL, Commit: commit}},
	}
	repoKey := buildkitcache.RepoKey(expectedRunForNaming)
	expectedServiceName := registryportal.ServiceName(repoKey)
	expectedPullPrefix := registryportal.PullRegistryPrefix(repoKey, registryportal.DefaultNamespace, registryportal.DefaultPullProxyPort)

	runManifest := fmt.Sprintf(`
apiVersion: evalrunner.gke-labs.dev/v1alpha1
kind: Run
metadata:
  name: %s
  namespace: eval-runner
spec:
  repo:
    url: %s
    commit: %s
  model: mockllm/model
  limit: 1
`, runName, repoURL, commit)
	harness.KubectlApplyContent(runManifest)

	// Poll the Run until Completed, observing the eval pod's 127.0.0.1 pull-proxy image reference.
	const evalID = "registry/prebuilt_pull"
	evalSandboxName := discovery.EvalSandboxNameForRun(runName, evalID)
	var observedPodImage string
	var completedRun *v1alpha1.Run
	deadline := time.Now().Add(300 * time.Second)
	for time.Now().Before(deadline) {
		if observedPodImage == "" {
			podOutput, podErr := exec.Command("kubectl", "get", "pod", evalSandboxName, "-n", "eval-runner-sandbox", "-o", "json").Output()
			if podErr == nil {
				var pod corev1.Pod
				if json.Unmarshal(podOutput, &pod) == nil && len(pod.Spec.Containers) > 0 {
					observedPodImage = pod.Spec.Containers[0].Image
					t.Logf("Observed eval pod %s pulling container image %s", evalSandboxName, observedPodImage)
				}
			}
		}

		runOutput, runErr := exec.Command("kubectl", "get", "run", runName, "-n", "eval-runner", "-o", "json").Output()
		if runErr == nil {
			var currentRun v1alpha1.Run
			if json.Unmarshal(runOutput, &currentRun) == nil {
				if currentRun.Status.Phase == v1alpha1.RunPhaseCompleted || currentRun.Status.Phase == v1alpha1.RunPhaseFailed {
					completedRun = &currentRun
					break
				}
			}
		}
		time.Sleep(250 * time.Millisecond)
	}
	if completedRun == nil {
		runYAML, _ := exec.Command("kubectl", "get", "run", runName, "-n", "eval-runner", "-o", "yaml").CombinedOutput()
		podsOutput, _ := exec.Command("kubectl", "get", "pods", "-A").CombinedOutput()
		t.Fatalf("Timed out waiting for Run %s to complete.\nRun:\n%s\nPods:\n%s", runName, string(runYAML), string(podsOutput))
	}
	if completedRun.Status.Phase != v1alpha1.RunPhaseCompleted {
		runYAML, _ := exec.Command("kubectl", "get", "run", runName, "-n", "eval-runner", "-o", "yaml").CombinedOutput()
		proxyLogs, _ := exec.Command("kubectl", "logs", "-n", registryportal.DefaultPullProxyNamespace, "daemonset/eval-runner-registry-proxy", "--tail=100").CombinedOutput()
		t.Fatalf("Run %s ended in phase %s, want Completed.\nRun:\n%s\nProxy logs:\n%s", runName, completedRun.Status.Phase, string(runYAML), string(proxyLogs))
	}

	// Verify the synthetic prebuild succeeded and the eval passed using the freshly built image.
	if len(completedRun.Status.Prebuilds) != 1 || completedRun.Status.Prebuilds[0].Phase != v1alpha1.PrebuildPhaseCompleted {
		t.Fatalf("unexpected Prebuilds status: %+v", completedRun.Status.Prebuilds)
	}
	if len(completedRun.Status.Evals) != 1 {
		t.Fatalf("expected 1 eval in Run status, got %d", len(completedRun.Status.Evals))
	}
	evalStatus := completedRun.Status.Evals[0]
	if evalStatus.Phase != v1alpha1.EvalPhaseCompleted || evalStatus.Samples != 1 || evalStatus.Successes != 1 {
		t.Fatalf("unexpected eval status: %+v", evalStatus)
	}
	if observedPodImage == "" {
		t.Fatalf("did not observe eval pod %s image while Run was executing", evalSandboxName)
	}
	if !strings.HasPrefix(observedPodImage, expectedPullPrefix+"/") {
		t.Errorf("eval pod image = %q, want prefix %q", observedPodImage, expectedPullPrefix+"/")
	}

	// Verify live read-only and SSRF invariants against 127.0.0.1:25000 on the kind node.
	nodeContainer := harness.clusterName + "-control-plane"
	checkStatus := func(method string, path string) string {
		t.Helper()
		output := harness.runCmd(
			"docker", "exec", nodeContainer,
			"curl", "-sS", "-o", "/dev/null", "-w", "%{http_code}",
			"-X", method,
			"http://"+registryportal.DefaultPullProxyListenAddress+path,
		)
		return strings.TrimSpace(output)
	}

	if status := checkStatus("GET", "/v2/"); status != "200" {
		t.Errorf("GET /v2/ on node loopback = %s, want 200", status)
	}
	for _, method := range []string{"POST", "PUT", "PATCH", "DELETE"} {
		path := fmt.Sprintf("/v2/%s/%s/eval-images/%s/prebuilt-env/blobs/uploads/", registryportal.DefaultNamespace, expectedServiceName, repoKey)
		if status := checkStatus(method, path); status != "405" {
			t.Errorf("%s %s on node loopback = %s, want 405", method, path, status)
		}
	}
	if status := checkStatus("GET", fmt.Sprintf("/v2/eval-runner/%s/eval-images/test/manifests/latest", expectedServiceName)); status != "403" {
		t.Errorf("cross-namespace SSRF GET status = %s, want 403", status)
	}
	if status := checkStatus("GET", fmt.Sprintf("/v2/%s/eval-runner-model-cache/eval-images/test/manifests/latest", registryportal.DefaultNamespace)); status != "404" {
		t.Errorf("non-registry service GET status = %s, want 404", status)
	}
	manifestPath := fmt.Sprintf("/v2/%s/%s/eval-images/%s/prebuilt-env/manifests/%s", registryportal.DefaultNamespace, expectedServiceName, repoKey, commit)
	manifestStatus := strings.TrimSpace(harness.runCmd(
		"docker", "exec", nodeContainer,
		"curl", "-sS", "-o", "/dev/null", "-w", "%{http_code}",
		"-H", "Accept: application/vnd.oci.image.index.v1+json, application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.v2+json, application/vnd.docker.distribution.manifest.list.v2+json",
		"http://"+registryportal.DefaultPullProxyListenAddress+manifestPath,
	))
	if manifestStatus != "200" {
		t.Errorf("GET pushed manifest %s via pull proxy = %s, want 200", manifestPath, manifestStatus)
	}

	// Verify the proxy binds strictly to 127.0.0.1 and is unreachable on the node's non-loopback IP.
	nodeIP := strings.TrimSpace(harness.runCmd(
		"kubectl", "get", "node", nodeContainer,
		"-o", `jsonpath={.status.addresses[?(@.type=="InternalIP")].address}`,
	))
	if nodeIP == "" {
		t.Fatalf("failed to resolve InternalIP for node %s", nodeContainer)
	}
	nonLoopbackCommand := exec.Command(
		"docker", "exec", nodeContainer,
		"curl", "-sS", "--max-time", "3",
		fmt.Sprintf("http://%s:%d/v2/", nodeIP, registryportal.DefaultPullProxyPort),
	)
	if output, err := nonLoopbackCommand.CombinedOutput(); err == nil {
		t.Errorf("pull proxy unexpectedly accepted connection on non-loopback node IP %s:%d (output: %s)", nodeIP, registryportal.DefaultPullProxyPort, string(output))
	}
}
