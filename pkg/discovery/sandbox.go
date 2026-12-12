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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/buildkitcache"
	"github.com/gke-labs/eval-runner/pkg/kindbootstrap"
	"github.com/gke-labs/eval-runner/pkg/pki"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
)

const (
	// DefaultSandboxNamespace is the namespace where sandboxes run.
	DefaultSandboxNamespace = "eval-runner-sandbox"

	// DefaultControllerNamespace is the namespace where eval-runner controller runs.
	DefaultControllerNamespace = "eval-runner"

	// SandboxdImage is the pinned image containing the sandboxd binary.
	SandboxdImage = "gcr.io/justinsb-knotai-dev/sandboxd:0d9e0d2@sha256:01efbe0c568ec76e73e0c1c9337a77f61f8b45e2b06efb39ec256c568d782609"

	// SandboxdRESTPort is the port on which sandboxd serves its REST FilesystemService API.
	// It avoids common application ports like 8080 so eval workloads (such as web servers
	// under test) can bind them freely, while staying below the Linux ephemeral port range
	// (32768-60999).
	SandboxdRESTPort = 28080

	// SandboxdGRPCPort is the port on which sandboxd serves its gRPC ProcessService API.
	SandboxdGRPCPort = 9090

	// SandboxdHealthPort is the plaintext port on which sandboxd serves GET /v1/health.
	SandboxdHealthPort = 8081

	// GitCheckoutImage is the pinned image used to checkout repositories in sandbox evals.
	GitCheckoutImage = "alpine/git:v2.47.2"

	// DiscoveryImage is the pinned image used for discovery sandboxes.
	DiscoveryImage = "alpine/git:v2.47.2"

	// DiscoveryContainerName is the container name in the discovery sandbox.
	DiscoveryContainerName = "agent"

	// EvalContainerName is the container name for the evaluated eval in the eval sandbox.
	EvalContainerName = DiscoveryContainerName

	// SandboxdInitContainerName is the init container name that injects sandboxd.
	SandboxdInitContainerName = "install-sandboxd"

	// RepoCheckoutInitContainerName is the init container name that checks out the repository.
	RepoCheckoutInitContainerName = "checkout-repo"

	// DefaultRepositoryCloneRetrySeconds is the default retry window in seconds for repository clone attempts in eval sandboxes.
	DefaultRepositoryCloneRetrySeconds = 60

	// LabelRunName tracks the name of the Run that owns the sandbox.
	LabelRunName = "evalrunner.gke-labs.dev/run-name"

	// LabelRunNamespace tracks the namespace of the Run.
	LabelRunNamespace = "evalrunner.gke-labs.dev/run-namespace"

	// LabelRunUID tracks the UID of the Run for garbage collection.
	LabelRunUID = "evalrunner.gke-labs.dev/run-uid"

	// LabelRole indicates the role of the sandbox.
	LabelRole = "evalrunner.gke-labs.dev/role"

	// LabelSandbox indicates whether the pod is a sandbox managed by eval-runner.
	LabelSandbox = "evalrunner.gke-labs.dev/sandbox"

	// RoleDiscovery is the role value for discovery sandboxes.
	RoleDiscovery = "discovery"

	// RoleSample is the role value for sample execution sandboxes.
	RoleSample = "sample"

	// RolePrebuild is the role value for manifest prebuild sandboxes.
	RolePrebuild = "prebuild"

	// RoleEvalSet is the role value for reusable warm evalSet sandboxes.
	RoleEvalSet = "evalset"

	// DefaultSampleRunnerImage is the default image used for sample sandboxes.
	DefaultSampleRunnerImage = "sample-runner:latest"

	// AnnotationEvalID tracks the original eval ID on the sandbox.
	AnnotationEvalID = "evalrunner.gke-labs.dev/eval-id"

	// AnnotationPrebuildName tracks the manifest prebuild name on a prebuild sandbox.
	AnnotationPrebuildName = "evalrunner.gke-labs.dev/prebuild-name"

	// AnnotationEvalSetName tracks the manifest evalSet name on a warm evalSet sandbox.
	AnnotationEvalSetName = "evalrunner.gke-labs.dev/eval-set-name"

	// AnnotationEvalSetSandboxID tracks the pool sandbox identifier on a warm evalSet sandbox.
	AnnotationEvalSetSandboxID = "evalrunner.gke-labs.dev/eval-set-sandbox-id"

	// AnnotationControllerInstance tracks the controller instance that created the sandbox.
	AnnotationControllerInstance = "evalrunner.gke-labs.dev/controller-instance"

	// AnnotationEvalAttempt tracks the attempt number (restarts count) of the eval when the sandbox was created.
	AnnotationEvalAttempt = "evalrunner.gke-labs.dev/eval-attempt"

	// AnnotationModelCacheMode optionally overrides the cluster-wide model cache mode
	// ("off", "record", or "replay") for an individual Run and its child Sessions.
	AnnotationModelCacheMode = "evalrunner.gke-labs.dev/model-cache-mode"

	// LabelServicePortalIntercept is the pod label opting the sandbox into NRI service portal interception.
	LabelServicePortalIntercept = "service-portal.gke.io/intercept"

	// ServicePortalCACertificatePath is the container path where service-portal-nri-plugin
	// mounts the node's interception CA certificate inside intercepted containers.
	ServicePortalCACertificatePath = "/etc/service-portal/ca/tls.crt"

	// PlaceholderModelCredential is a recognisable, non-functional placeholder string injected
	// as a plain literal value into sample-runner pods so evaluation SDKs construct and send model
	// requests normally without hanging. Authentic credentials belong exclusively to the controller
	// and service portals, and are never mounted into task pods. When a service portal is deployed,
	// it swaps the placeholder for authentic credentials on egress. Without a service portal, the
	// upstream provider promptly rejects the placeholder with an authentication error.
	PlaceholderModelCredential = "placeholder-model-credential"

	// KindNodeSelectorLabel is the node label selecting dedicated nodes for kind-cluster evals.
	KindNodeSelectorLabel = "eval-runner.gke-labs.dev/kind"

	// DockerInDockerContainerName is the sidecar container name providing Docker for docker and kind-cluster evals.
	DockerInDockerContainerName = "dind"

	// DockerInDockerImage is the pinned Docker-in-Docker sidecar image for docker and kind-cluster evals.
	DockerInDockerImage = "docker:27-dind"

	// DockerInDockerPort is the plaintext Docker daemon TCP port exposed by the dind sidecar on loopback.
	DockerInDockerPort int32 = 2375

	// DockerInDockerHost is the DOCKER_HOST value injected into docker and kind-cluster eval containers.
	DockerInDockerHost = "tcp://127.0.0.1:2375"

	// EvalImageRegistryEnvironmentVariable is the environment variable injected into task
	// sandboxes pointing at the in-cluster OCI registry service portal hostname when enabled.
	EvalImageRegistryEnvironmentVariable = "EVAL_IMAGE_REGISTRY"

	// EvalImagesEnvironmentVariable is the environment variable injected into eval and evalSet
	// sandboxes carrying a JSON map of declared Manifest.Images names to their built registry references.
	EvalImagesEnvironmentVariable = "EVAL_IMAGES"

	// EvalModelEnvironmentVariable is the environment variable injected into eval and evalSet
	// sandboxes carrying Run.spec.model when set.
	EvalModelEnvironmentVariable = "EVAL_MODEL"

	// DefaultDockerInDockerCPURequest is the default CPU request for the dind sidecar container.
	DefaultDockerInDockerCPURequest = "2"

	// DefaultDockerInDockerMemoryRequest is the default memory request for the dind sidecar container.
	DefaultDockerInDockerMemoryRequest = "4Gi"

	// DefaultDockerInDockerEphemeralStorageRequest is the default ephemeral-storage request for the dind sidecar container.
	DefaultDockerInDockerEphemeralStorageRequest = "20Gi"

	// DefaultDockerInDockerCPULimit is the default CPU limit for the dind sidecar container.
	DefaultDockerInDockerCPULimit = "4"

	// DefaultDockerInDockerMemoryLimit is the default memory limit for the dind sidecar container.
	DefaultDockerInDockerMemoryLimit = "8Gi"

	// GKEKubeconfigVolumeName is the emptyDir volume name holding the rendered GKE kubeconfig.
	GKEKubeconfigVolumeName = "gke-kubeconfig"

	// GKEKubeconfigDirectory is the mount directory for the read-only GKE kubeconfig inside task containers.
	GKEKubeconfigDirectory = "/var/run/eval-runner/kubeconfig"

	// GKEKubeconfigPath is the KUBECONFIG path mounted read-only inside gke-cluster task containers.
	GKEKubeconfigPath = "/var/run/eval-runner/kubeconfig/config"

	// GKEAccessTokenPlaceholder is the non-secret Bearer token written into the sandbox kubeconfig;
	// the service portal replaces it on egress with a short-lived impersonated OAuth2 access token.
	GKEAccessTokenPlaceholder = "service-portal-placeholder"

	// DockerConfigVolumeName is the volume name holding Docker config.json mounted read-only
	// into synthetic image-build prebuild sandboxes for authenticated registry pushes.
	DockerConfigVolumeName = "docker-config"

	// DockerConfigDirectory is the read-only mount directory for Docker config.json inside
	// synthetic image-build prebuild sandboxes.
	DockerConfigDirectory = "/var/run/eval-runner/docker-config"

	// DockerConfigEnvironmentVariable is the Docker CLI environment variable selecting the
	// directory containing config.json.
	DockerConfigEnvironmentVariable = "DOCKER_CONFIG"
)

// PlaceholderModelCredentialEnvironmentVariables is the table of model credential environment
// variable names injected into sample-runner pods with PlaceholderModelCredential.
// It includes the variable(s) read by the Gemini SDK used by Inspect evals, and is easily
// extensible for other providers.
var PlaceholderModelCredentialEnvironmentVariables = []string{
	"GEMINI_API_KEY",
	"OPENAI_API_KEY",
	"ANTHROPIC_API_KEY",
}

// SampleRunnerPlaceholderEnvironmentVariables returns the placeholder model credential environment
// variables injected into sample-runner pods.
func SampleRunnerPlaceholderEnvironmentVariables() []corev1.EnvVar {
	environmentVariables := make([]corev1.EnvVar, len(PlaceholderModelCredentialEnvironmentVariables))
	for i, name := range PlaceholderModelCredentialEnvironmentVariables {
		environmentVariables[i] = corev1.EnvVar{
			Name:  name,
			Value: PlaceholderModelCredential,
		}
	}
	return environmentVariables
}

// ServicePortalCAEnvironmentVariables returns client-library CA bundle environment variables
// pointing at ServicePortalCACertificatePath. service-portal-nri-plugin injects SSL_CERT_FILE
// automatically, while tools such as git (GnuTLS libcurl), curl, Python requests (tiktoken),
// and Node.js read their own CA bundle variables.
func ServicePortalCAEnvironmentVariables() []corev1.EnvVar {
	return []corev1.EnvVar{
		{Name: "GIT_SSL_CAINFO", Value: ServicePortalCACertificatePath},
		{Name: "CURL_CA_BUNDLE", Value: ServicePortalCACertificatePath},
		{Name: "REQUESTS_CA_BUNDLE", Value: ServicePortalCACertificatePath},
		{Name: "NODE_EXTRA_CA_CERTS", Value: ServicePortalCACertificatePath},
	}
}

// DockerInDockerEnvironmentVariables returns the DOCKER_* environment variables injected into
// eval containers wired to the loopback plaintext Docker-in-Docker sidecar. Clearing
// DOCKER_TLS_VERIFY and DOCKER_CERT_PATH ensures docker and docker compose talk plaintext to
// 127.0.0.1:2375 even if the base image sets TLS defaults.
func DockerInDockerEnvironmentVariables() []corev1.EnvVar {
	return []corev1.EnvVar{
		{Name: "DOCKER_HOST", Value: DockerInDockerHost},
		{Name: "DOCKER_TLS_VERIFY", Value: ""},
		{Name: "DOCKER_CERT_PATH", Value: ""},
	}
}

// AuthTokenDigest calculates the hex SHA-256 digest of the given bearer token.
func AuthTokenDigest(token string) string {
	h := sha256.Sum256([]byte(token))
	return hex.EncodeToString(h[:])
}

// AuthSecretNameForRun deterministically generates a valid Kubernetes resource name
// for a Run's discovery auth Secret (DNS-1123 label, max 63 characters).
func AuthSecretNameForRun(runName string) string {
	prefix := "discovery-auth-"
	fullName := prefix + runName
	if len(fullName) <= 63 {
		return fullName
	}

	h := sha256.Sum256([]byte(runName))
	hashSuffix := "-" + hex.EncodeToString(h[:4]) // 9 chars: -12345678
	maxPrefixLen := 63 - len(hashSuffix)
	return fullName[:maxPrefixLen] + hashSuffix
}

// EvalAuthSecretNameForRun deterministically generates a valid Kubernetes resource name
// for a Run's eval auth Secret (DNS-1123 label, max 63 characters).
func EvalAuthSecretNameForRun(runName, evalID string) string {
	prefix := "eval-auth-"
	sanitized := strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			return r
		}
		if r >= 'A' && r <= 'Z' {
			return r + ('a' - 'A')
		}
		return '-'
	}, evalID)
	sanitized = strings.Trim(sanitized, "-")

	h := sha256.Sum256([]byte(runName + "/" + evalID))
	hashSuffix := "-" + hex.EncodeToString(h[:4])

	fullName := prefix + runName + "-" + sanitized + hashSuffix
	if len(fullName) <= 63 {
		return fullName
	}

	maxBaseLen := 63 - len(hashSuffix)
	base := prefix + runName + "-" + sanitized
	if len(base) > maxBaseLen {
		base = base[:maxBaseLen]
		base = strings.TrimRight(base, "-")
	}
	return base + hashSuffix
}

// EvalSandboxNameForRun deterministically generates a valid Kubernetes resource name
// for a Run's eval execution sandbox (DNS-1123 label, max 63 characters).
func EvalSandboxNameForRun(runName, evalID string) string {
	prefix := "eval-"
	sanitized := strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			return r
		}
		if r >= 'A' && r <= 'Z' {
			return r + ('a' - 'A')
		}
		return '-'
	}, evalID)
	sanitized = strings.Trim(sanitized, "-")

	h := sha256.Sum256([]byte(evalID))
	hashSuffix := "-" + hex.EncodeToString(h[:4]) // -12345678 (9 chars)

	fullName := prefix + runName + "-" + sanitized + hashSuffix
	if len(fullName) <= 63 {
		return fullName
	}

	maxBaseLen := 63 - len(hashSuffix)
	base := prefix + runName + "-" + sanitized
	if len(base) > maxBaseLen {
		base = base[:maxBaseLen]
		base = strings.TrimRight(base, "-")
	}
	return base + hashSuffix
}

// EvalSessionNameForRun deterministically generates a valid Kubernetes resource name
// for a Run's controller-hosted agent Session (DNS-1123 label, max 63 characters).
func EvalSessionNameForRun(runName, evalID string, attempt int) string {
	attemptText := strconv.Itoa(attempt)
	hashInput := runName + "/" + evalID + "/" + attemptText
	namePart := evalID + "-a" + attemptText
	return namedResourceForRun("session-", runName, namePart, hashInput)
}

// PrebuildAuthSecretNameForRun deterministically generates a valid Kubernetes resource name
// for a Run's prebuild auth Secret (DNS-1123 label, max 63 characters).
func PrebuildAuthSecretNameForRun(runName, prebuildName string) string {
	return namedResourceForRun("prebuild-auth-", runName, prebuildName, runName+"/"+prebuildName)
}

// PrebuildSandboxNameForRun deterministically generates a valid Kubernetes resource name
// for a Run's prebuild execution sandbox (DNS-1123 label, max 63 characters).
func PrebuildSandboxNameForRun(runName, prebuildName string) string {
	return namedResourceForRun("prebuild-", runName, prebuildName, prebuildName)
}

// EvalSetAuthSecretNameForRun deterministically generates a valid Kubernetes resource name
// for a Run's warm evalSet sandbox auth Secret (DNS-1123 label, max 63 characters).
func EvalSetAuthSecretNameForRun(runName, evalSetName, sandboxID string) string {
	identifier := evalSetName + "-" + sandboxID
	return namedResourceForRun("evalset-auth-", runName, identifier, runName+"/"+evalSetName+"/"+sandboxID)
}

// EvalSetSandboxNameForRun deterministically generates a valid Kubernetes resource name
// for a Run's warm evalSet sandbox (DNS-1123 label, max 63 characters).
func EvalSetSandboxNameForRun(runName, evalSetName, sandboxID string) string {
	identifier := evalSetName + "-" + sandboxID
	return namedResourceForRun("evalset-", runName, identifier, evalSetName+"/"+sandboxID)
}

func namedResourceForRun(prefix, runName, identifier, hashInput string) string {
	sanitized := strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			return r
		}
		if r >= 'A' && r <= 'Z' {
			return r + ('a' - 'A')
		}
		return '-'
	}, identifier)
	sanitized = strings.Trim(sanitized, "-")

	sum := sha256.Sum256([]byte(hashInput))
	hashSuffix := "-" + hex.EncodeToString(sum[:4])

	fullName := prefix + runName + "-" + sanitized + hashSuffix
	if len(fullName) <= 63 {
		return fullName
	}

	maxBaseLen := 63 - len(hashSuffix)
	base := prefix + runName + "-" + sanitized
	if len(base) > maxBaseLen {
		base = base[:maxBaseLen]
		base = strings.TrimRight(base, "-")
	}
	return base + hashSuffix
}

// GKEClusterConfig describes a leased GKE cluster wired into an eval or evalSet sandbox.
type GKEClusterConfig struct {
	Project  string
	Location string
	Name     string
	Endpoint string
}

// RenderGKEKubeconfig renders a deterministic, zero-secret kubeconfig YAML file pointing
// kubectl and Kubernetes client libraries at endpoint with a placeholder Bearer token
// swapped by the service portal on egress.
func RenderGKEKubeconfig(clusterName, endpoint, caCertificatePath string) string {
	var builder strings.Builder
	builder.WriteString("apiVersion: v1\n")
	builder.WriteString("kind: Config\n")
	fmt.Fprintf(&builder, "current-context: %q\n", clusterName)
	builder.WriteString("clusters:\n")
	fmt.Fprintf(&builder, "- name: %q\n", clusterName)
	builder.WriteString("  cluster:\n")
	fmt.Fprintf(&builder, "    server: %q\n", endpoint)
	if caCertificatePath != "" {
		fmt.Fprintf(&builder, "    certificate-authority: %q\n", caCertificatePath)
	}
	builder.WriteString("contexts:\n")
	fmt.Fprintf(&builder, "- name: %q\n", clusterName)
	builder.WriteString("  context:\n")
	fmt.Fprintf(&builder, "    cluster: %q\n", clusterName)
	builder.WriteString("    user: service-portal\n")
	builder.WriteString("users:\n")
	builder.WriteString("- name: service-portal\n")
	builder.WriteString("  user:\n")
	fmt.Fprintf(&builder, "    token: %q\n", GKEAccessTokenPlaceholder)
	return builder.String()
}

// EvalSandboxConfig configures eval and prebuild sandbox creation.
type EvalSandboxConfig struct {
	Namespace              string
	ControllerInstance     string
	EvalAttempt            int
	SampleRunnerImage      string
	Image                  string
	AuthTokenDigest        string
	ServerCertSecret       string
	CAConfigMap            string
	SandboxdImage          string
	CloneRepo              bool
	StepTimeoutSeconds     int
	SandboxEval            bool
	Docker                 bool
	DockerLimits           corev1.ResourceList
	KindCluster            bool
	GKECluster             *GKEClusterConfig
	Limits                 corev1.ResourceList
	ServicePortalIntercept bool
	ImageRegistry          string
	ResolvedImages         map[string]string
	BuildKitCache          *buildkitcache.Scope
	DockerConfigSecret     string
}

// BuildEvalSandbox constructs the Sandbox CR for executing an eval for a Run.
func BuildEvalSandbox(run *v1alpha1.Run, evalID string, cfg EvalSandboxConfig) *sandboxv1beta1.Sandbox {
	annotations := map[string]string{
		AnnotationEvalID:      evalID,
		AnnotationEvalAttempt: strconv.Itoa(cfg.EvalAttempt),
	}
	return buildWorkloadSandbox(run, EvalSandboxNameForRun(run.Name, evalID), RoleSample, annotations, cfg)
}

// BuildPrebuildSandbox constructs the Sandbox CR for executing a manifest prebuild for a Run.
func BuildPrebuildSandbox(run *v1alpha1.Run, prebuildName string, cfg EvalSandboxConfig) *sandboxv1beta1.Sandbox {
	annotations := map[string]string{
		AnnotationPrebuildName: prebuildName,
	}
	cfg.SandboxEval = true
	return buildWorkloadSandbox(run, PrebuildSandboxNameForRun(run.Name, prebuildName), RolePrebuild, annotations, cfg)
}

// BuildEvalSetSandbox constructs the Sandbox CR for a reusable warm evalSet sandbox for a Run.
func BuildEvalSetSandbox(run *v1alpha1.Run, evalSetName, sandboxID string, cfg EvalSandboxConfig) *sandboxv1beta1.Sandbox {
	annotations := map[string]string{
		AnnotationEvalSetName:      evalSetName,
		AnnotationEvalSetSandboxID: sandboxID,
	}
	cfg.SandboxEval = true
	return buildWorkloadSandbox(run, EvalSetSandboxNameForRun(run.Name, evalSetName, sandboxID), RoleEvalSet, annotations, cfg)
}

func buildWorkloadSandbox(
	run *v1alpha1.Run,
	sandboxName string,
	role string,
	baseAnnotations map[string]string,
	cfg EvalSandboxConfig,
) *sandboxv1beta1.Sandbox {
	if cfg.AuthTokenDigest == "" {
		panic("authTokenDigest is required")
	}
	sandboxNamespace := cfg.Namespace
	if sandboxNamespace == "" {
		sandboxNamespace = DefaultSandboxNamespace
	}
	image := cfg.Image
	if image == "" {
		image = cfg.SampleRunnerImage
	}
	if image == "" {
		image = DefaultSampleRunnerImage
	}
	limits := cfg.Limits
	if limits == nil {
		limits = corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse(v1alpha1.DefaultEvalCPULimit),
			corev1.ResourceMemory: resource.MustParse(v1alpha1.DefaultEvalMemoryLimit),
		}
	}
	sbName := sandboxName
	serverCertSecret := cfg.ServerCertSecret
	if serverCertSecret == "" {
		serverCertSecret = pki.ServerSecretName(sbName)
	}
	caConfigMap := cfg.CAConfigMap
	if caConfigMap == "" {
		caConfigMap = pki.DefaultCAConfigMapName
	}
	sandboxdImg := cfg.SandboxdImage
	if sandboxdImg == "" {
		sandboxdImg = SandboxdImage
	}

	automountToken := false
	runAsNonRoot := true
	runAsUser := int64(1000)
	runAsGroup := int64(1000)
	allowPrivilegeEscalation := false
	seccompProfile := corev1.SeccompProfile{
		Type: corev1.SeccompProfileTypeRuntimeDefault,
	}

	podSecurityContext := &corev1.PodSecurityContext{
		FSGroup:        &runAsGroup,
		SeccompProfile: &seccompProfile,
	}
	var evalSecurityContext *corev1.SecurityContext
	if cfg.SandboxEval {
		evalSecurityContext = &corev1.SecurityContext{
			SeccompProfile: &seccompProfile,
		}
	} else {
		podSecurityContext.RunAsNonRoot = &runAsNonRoot
		podSecurityContext.RunAsUser = &runAsUser
		podSecurityContext.RunAsGroup = &runAsGroup
		evalSecurityContext = &corev1.SecurityContext{
			AllowPrivilegeEscalation: &allowPrivilegeEscalation,
			RunAsNonRoot:             &runAsNonRoot,
			RunAsUser:                &runAsUser,
			RunAsGroup:               &runAsGroup,
			Capabilities: &corev1.Capabilities{
				Drop: []corev1.Capability{"ALL"},
			},
			SeccompProfile: &seccompProfile,
		}
	}

	labels := map[string]string{
		LabelRunName:      run.Name,
		LabelRunNamespace: run.Namespace,
		LabelRole:         role,
		LabelSandbox:      "true",
	}
	if run.UID != "" {
		labels[LabelRunUID] = string(run.UID)
	}
	if cfg.ServicePortalIntercept {
		labels[LabelServicePortalIntercept] = "true"
	}

	annotations := make(map[string]string, len(baseAnnotations)+1)
	for key, value := range baseAnnotations {
		annotations[key] = value
	}
	if cfg.ControllerInstance != "" {
		annotations[AnnotationControllerInstance] = cfg.ControllerInstance
	}

	cmd := []string{
		"/sandboxd-bin/sandboxd",
		"--root-dir=/workspace",
		fmt.Sprintf("--rest-port=%d", SandboxdRESTPort),
		fmt.Sprintf("--grpc-port=%d", SandboxdGRPCPort),
		fmt.Sprintf("--health-port=%d", SandboxdHealthPort),
		"--auth-token-sha256=" + cfg.AuthTokenDigest,
		"--tls-cert-file=/sandbox-tls/tls.crt",
		"--tls-key-file=/sandbox-tls/tls.key",
		"--tls-client-ca-file=/sandbox-ca/ca.crt",
		"--require-client-cert",
	}

	initContainers := []corev1.Container{
		{
			Name:  SandboxdInitContainerName,
			Image: sandboxdImg,
			Command: []string{
				"/bin/sh",
				"-c",
				"cp /usr/local/bin/sandboxd /sandboxd-bin/sandboxd",
			},
			SecurityContext: &corev1.SecurityContext{
				AllowPrivilegeEscalation: &allowPrivilegeEscalation,
				RunAsNonRoot:             &runAsNonRoot,
				RunAsUser:                &runAsUser,
				RunAsGroup:               &runAsGroup,
				Capabilities: &corev1.Capabilities{
					Drop: []corev1.Capability{"ALL"},
				},
				SeccompProfile: &seccompProfile,
			},
			Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("100m"),
					corev1.ResourceMemory: resource.MustParse("128Mi"),
				},
				Limits: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("500m"),
					corev1.ResourceMemory: resource.MustParse("512Mi"),
				},
			},
			VolumeMounts: []corev1.VolumeMount{
				{
					Name:      "sandboxd-bin",
					MountPath: "/sandboxd-bin",
				},
			},
		},
	}

	if cfg.CloneRepo && run.Spec.Repo.URL != "" {
		var checkoutEnv []corev1.EnvVar
		checkoutEnv = append(checkoutEnv, corev1.EnvVar{
			Name:  "REPO_URL",
			Value: run.Spec.Repo.URL,
		})
		if run.Spec.Repo.Commit != "" {
			checkoutEnv = append(checkoutEnv, corev1.EnvVar{
				Name:  "REPO_COMMIT",
				Value: run.Spec.Repo.Commit,
			})
		}
		if cfg.StepTimeoutSeconds > 0 {
			checkoutEnv = append(checkoutEnv, corev1.EnvVar{
				Name:  "TIMEOUT_SECONDS",
				Value: strconv.Itoa(cfg.StepTimeoutSeconds),
			})
		}
		if cfg.ServicePortalIntercept {
			checkoutEnv = append(checkoutEnv, corev1.EnvVar{
				Name:  "GIT_SSL_CAINFO",
				Value: ServicePortalCACertificatePath,
			})
		}

		checkoutScript := `status=0
workspace_root="${WORKSPACE_ROOT:-/workspace}"
repo_dir="$workspace_root/repo"
termination_log="${TERMINATION_LOG:-/dev/termination-log}"
clone_retry_seconds="${CLONE_RETRY_SECONDS:-` + strconv.Itoa(DefaultRepositoryCloneRetrySeconds) + `}"

if [ -n "$TIMEOUT_SECONDS" ] && [ "$TIMEOUT_SECONDS" -gt 0 ] 2>/dev/null; then
    timeout_prefix="timeout $TIMEOUT_SECONDS"
    if [ "$TIMEOUT_SECONDS" -lt "$clone_retry_seconds" ]; then
        clone_retry_seconds="$TIMEOUT_SECONDS"
    fi
else
    timeout_prefix=""
fi

start_time=$(date +%s)
deadline=$((start_time + clone_retry_seconds))

seconds_remaining() {
    current_time=$(date +%s)
    echo $((deadline - current_time))
}

shallow_fetched=0
while :; do
    rm -rf "$repo_dir"
    if [ -n "$REPO_COMMIT" ]; then
        output=$($timeout_prefix git init "$repo_dir" 2>&1)
        status=$?
        if [ "$status" -eq 0 ]; then
            output=$($timeout_prefix git -C "$repo_dir" fetch --depth 1 -- "$REPO_URL" "$REPO_COMMIT" 2>&1)
            status=$?
            if [ "$status" -eq 0 ]; then
                shallow_fetched=1
                break
            fi
            if [ "$status" -eq 124 ] || [ "$status" -eq 143 ]; then
                break
            fi
        elif [ "$status" -eq 124 ] || [ "$status" -eq 143 ]; then
            break
        fi
        rm -rf "$repo_dir"
    fi

    output=$($timeout_prefix git clone -- "$REPO_URL" "$repo_dir" 2>&1)
    status=$?
    if [ "$status" -eq 0 ] || [ "$status" -eq 124 ] || [ "$status" -eq 143 ]; then
        break
    fi

    if [ $(seconds_remaining) -le 0 ]; then
        break
    fi

    rm -rf "$repo_dir"
    sleep 1
done

if [ "$status" -ne 0 ]; then
    rm -rf "$repo_dir"
    if [ "$status" -eq 124 ] || [ "$status" -eq 143 ]; then
        echo "step git clone failed: sandbox did not report completion" > "$termination_log" 2>/dev/null || true
    else
        tail_output=$(echo "$output" | tail -n 20)
        echo "step git clone failed with exit code $status: $tail_output" > "$termination_log" 2>/dev/null || true
    fi
    echo "$output" >&2
    exit "$status"
fi

if [ "$shallow_fetched" -eq 1 ] || [ -n "$REPO_COMMIT" ]; then
    if [ "$shallow_fetched" -eq 1 ]; then
        output=$($timeout_prefix git -C "$repo_dir" checkout --detach FETCH_HEAD 2>&1)
        status=$?
    else
        output=$($timeout_prefix git -C "$repo_dir" checkout "$REPO_COMMIT" 2>&1)
        status=$?
    fi
    if [ "$status" -ne 0 ]; then
        if [ "$status" -eq 124 ] || [ "$status" -eq 143 ]; then
            echo "step git checkout failed: sandbox did not report completion" > "$termination_log" 2>/dev/null || true
        else
            tail_output=$(echo "$output" | tail -n 20)
            echo "step git checkout failed with exit code $status: $tail_output" > "$termination_log" 2>/dev/null || true
        fi
        echo "$output" >&2
        exit "$status"
    fi
fi
`

		initContainers = append(initContainers, corev1.Container{
			Name:    RepoCheckoutInitContainerName,
			Image:   GitCheckoutImage,
			Command: []string{"/bin/sh", "-c", checkoutScript},
			Env:     checkoutEnv,
			SecurityContext: &corev1.SecurityContext{
				AllowPrivilegeEscalation: &allowPrivilegeEscalation,
				RunAsNonRoot:             &runAsNonRoot,
				RunAsUser:                &runAsUser,
				RunAsGroup:               &runAsGroup,
				Capabilities: &corev1.Capabilities{
					Drop: []corev1.Capability{"ALL"},
				},
				SeccompProfile: &seccompProfile,
			},
			Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("100m"),
					corev1.ResourceMemory: resource.MustParse("128Mi"),
				},
				Limits: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("2"),
					corev1.ResourceMemory: resource.MustParse("512Mi"),
				},
			},
			VolumeMounts: []corev1.VolumeMount{
				{
					Name:      "workspace",
					MountPath: "/workspace",
				},
			},
		})
	}

	hasDocker := cfg.Docker || cfg.KindCluster
	var dockerConfigSecret string
	if role == RolePrebuild && hasDocker {
		dockerConfigSecret = strings.TrimSpace(cfg.DockerConfigSecret)
	}

	if cfg.GKECluster != nil && strings.TrimSpace(cfg.GKECluster.Endpoint) != "" {
		clusterName := strings.TrimSpace(cfg.GKECluster.Name)
		if clusterName == "" {
			clusterName = "gke-cluster"
		}
		caCertificatePath := ""
		if cfg.ServicePortalIntercept {
			caCertificatePath = ServicePortalCACertificatePath
		}
		kubeconfigData := RenderGKEKubeconfig(clusterName, strings.TrimSpace(cfg.GKECluster.Endpoint), caCertificatePath)
		initContainers[0].Command[2] += " && printf '%s' \"$KUBECONFIG_DATA\" > " + GKEKubeconfigPath + " && chmod 0444 " + GKEKubeconfigPath
		initContainers[0].Env = append(initContainers[0].Env, corev1.EnvVar{
			Name:  "KUBECONFIG_DATA",
			Value: kubeconfigData,
		})
		initContainers[0].VolumeMounts = append(initContainers[0].VolumeMounts, corev1.VolumeMount{
			Name:      GKEKubeconfigVolumeName,
			MountPath: GKEKubeconfigDirectory,
		})
	}

	var evalEnvironmentVariables []corev1.EnvVar
	if !cfg.SandboxEval {
		evalEnvironmentVariables = SampleRunnerPlaceholderEnvironmentVariables()
	}
	if cfg.ServicePortalIntercept {
		evalEnvironmentVariables = append(evalEnvironmentVariables, ServicePortalCAEnvironmentVariables()...)
	}
	buildKitCacheEnabled := hasDocker && cfg.BuildKitCache != nil && cfg.BuildKitCache.IsEnabled()
	if hasDocker {
		evalEnvironmentVariables = append(evalEnvironmentVariables, DockerInDockerEnvironmentVariables()...)
		if dockerConfigSecret != "" {
			evalEnvironmentVariables = append(evalEnvironmentVariables, corev1.EnvVar{
				Name:  DockerConfigEnvironmentVariable,
				Value: DockerConfigDirectory,
			})
		}
		if buildKitCacheEnabled {
			evalEnvironmentVariables = append(evalEnvironmentVariables, cfg.BuildKitCache.EnvironmentVariables()...)
		}
	}
	if cfg.KindCluster && cfg.ServicePortalIntercept {
		evalEnvironmentVariables = append(evalEnvironmentVariables, kindbootstrap.EnvironmentVariables()...)
	}
	if cfg.GKECluster != nil && strings.TrimSpace(cfg.GKECluster.Endpoint) != "" {
		evalEnvironmentVariables = append(evalEnvironmentVariables,
			corev1.EnvVar{Name: "KUBECONFIG", Value: GKEKubeconfigPath},
			corev1.EnvVar{Name: "GKE_CLUSTER_NAME", Value: strings.TrimSpace(cfg.GKECluster.Name)},
			corev1.EnvVar{Name: "GKE_CLUSTER_LOCATION", Value: strings.TrimSpace(cfg.GKECluster.Location)},
			corev1.EnvVar{Name: "GKE_CLUSTER_PROJECT", Value: strings.TrimSpace(cfg.GKECluster.Project)},
			corev1.EnvVar{Name: "GKE_CLUSTER_ENDPOINT", Value: strings.TrimSpace(cfg.GKECluster.Endpoint)},
		)
	}
	imageRegistry := strings.TrimSpace(cfg.ImageRegistry)
	if imageRegistry != "" {
		evalEnvironmentVariables = append(evalEnvironmentVariables, corev1.EnvVar{
			Name:  EvalImageRegistryEnvironmentVariable,
			Value: imageRegistry,
		})
	}
	if len(cfg.ResolvedImages) > 0 {
		encodedImages, err := json.Marshal(cfg.ResolvedImages)
		if err != nil {
			panic(fmt.Sprintf("marshal resolved images: %v", err))
		}
		evalEnvironmentVariables = append(evalEnvironmentVariables, corev1.EnvVar{
			Name:  EvalImagesEnvironmentVariable,
			Value: string(encodedImages),
		})
	}
	if role != RolePrebuild && run != nil {
		if model := strings.TrimSpace(run.Spec.Model); model != "" {
			evalEnvironmentVariables = append(evalEnvironmentVariables, corev1.EnvVar{
				Name:  EvalModelEnvironmentVariable,
				Value: model,
			})
		}
	}

	sandbox := &sandboxv1beta1.Sandbox{
		TypeMeta: metav1.TypeMeta{
			APIVersion: sandboxv1beta1.GroupVersion.String(),
			Kind:       "Sandbox",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:        sbName,
			Namespace:   sandboxNamespace,
			Labels:      labels,
			Annotations: annotations,
		},
		Spec: sandboxv1beta1.SandboxSpec{
			SandboxBlueprint: sandboxv1beta1.SandboxBlueprint{
				PodTemplate: sandboxv1beta1.PodTemplate{
					ObjectMeta: sandboxv1beta1.PodMetadata{
						Labels:      labels,
						Annotations: annotations,
					},
					Spec: corev1.PodSpec{
						AutomountServiceAccountToken: &automountToken,
						SecurityContext:              podSecurityContext,
						RestartPolicy:                corev1.RestartPolicyNever,
						InitContainers:               initContainers,
						Containers: []corev1.Container{
							{
								Name:    EvalContainerName,
								Image:   image,
								Env:     evalEnvironmentVariables,
								Command: cmd,
								Ports: []corev1.ContainerPort{
									{
										Name:          "rest",
										ContainerPort: SandboxdRESTPort,
										Protocol:      corev1.ProtocolTCP,
									},
									{
										Name:          "grpc",
										ContainerPort: SandboxdGRPCPort,
										Protocol:      corev1.ProtocolTCP,
									},
									{
										Name:          "health",
										ContainerPort: SandboxdHealthPort,
										Protocol:      corev1.ProtocolTCP,
									},
								},
								ReadinessProbe: &corev1.Probe{
									ProbeHandler: corev1.ProbeHandler{
										HTTPGet: &corev1.HTTPGetAction{
											Path: "/v1/health",
											Port: intstr.FromInt(SandboxdHealthPort),
										},
									},
									InitialDelaySeconds: 1,
									PeriodSeconds:       1,
									TimeoutSeconds:      2,
									SuccessThreshold:    1,
									FailureThreshold:    3,
								},
								SecurityContext: evalSecurityContext,
								Resources: corev1.ResourceRequirements{
									Requests: corev1.ResourceList{
										corev1.ResourceCPU:    resource.MustParse("100m"),
										corev1.ResourceMemory: resource.MustParse("128Mi"),
									},
									Limits: limits.DeepCopy(),
								},
								VolumeMounts: []corev1.VolumeMount{
									{
										Name:      "sandboxd-bin",
										MountPath: "/sandboxd-bin",
										ReadOnly:  true,
									},
									{
										Name:      "workspace",
										MountPath: "/workspace",
									},
									{
										Name:      "workspace",
										MountPath: "/out",
										SubPath:   "out",
									},
									{
										Name:      "workspace",
										MountPath: "/logs/verifier",
										SubPath:   "logs/verifier",
									},
									{
										Name:      "sandbox-tls",
										MountPath: "/sandbox-tls",
										ReadOnly:  true,
									},
									{
										Name:      "sandbox-ca",
										MountPath: "/sandbox-ca",
										ReadOnly:  true,
									},
								},
							},
						},
						Volumes: []corev1.Volume{
							{
								Name: "sandboxd-bin",
								VolumeSource: corev1.VolumeSource{
									EmptyDir: &corev1.EmptyDirVolumeSource{},
								},
							},
							{
								Name: "workspace",
								VolumeSource: corev1.VolumeSource{
									EmptyDir: &corev1.EmptyDirVolumeSource{},
								},
							},
							{
								Name: "sandbox-tls",
								VolumeSource: corev1.VolumeSource{
									Secret: &corev1.SecretVolumeSource{
										SecretName:  serverCertSecret,
										DefaultMode: ptr.To(int32(0400)),
									},
								},
							},
							{
								Name: "sandbox-ca",
								VolumeSource: corev1.VolumeSource{
									ConfigMap: &corev1.ConfigMapVolumeSource{
										LocalObjectReference: corev1.LocalObjectReference{
											Name: caConfigMap,
										},
										DefaultMode: ptr.To(int32(0444)),
									},
								},
							},
						},
					},
				},
			},
		},
	}

	if cfg.GKECluster != nil && strings.TrimSpace(cfg.GKECluster.Endpoint) != "" {
		sandbox.Spec.PodTemplate.Spec.Containers[0].VolumeMounts = append(
			sandbox.Spec.PodTemplate.Spec.Containers[0].VolumeMounts,
			corev1.VolumeMount{
				Name:      GKEKubeconfigVolumeName,
				MountPath: GKEKubeconfigDirectory,
				ReadOnly:  true,
			},
		)
		sandbox.Spec.PodTemplate.Spec.Volumes = append(
			sandbox.Spec.PodTemplate.Spec.Volumes,
			corev1.Volume{
				Name: GKEKubeconfigVolumeName,
				VolumeSource: corev1.VolumeSource{
					EmptyDir: &corev1.EmptyDirVolumeSource{},
				},
			},
		)
	}
	if dockerConfigSecret != "" {
		sandbox.Spec.PodTemplate.Spec.Containers[0].VolumeMounts = append(
			sandbox.Spec.PodTemplate.Spec.Containers[0].VolumeMounts,
			corev1.VolumeMount{
				Name:      DockerConfigVolumeName,
				MountPath: DockerConfigDirectory,
				ReadOnly:  true,
			},
		)
		sandbox.Spec.PodTemplate.Spec.Volumes = append(
			sandbox.Spec.PodTemplate.Spec.Volumes,
			corev1.Volume{
				Name: DockerConfigVolumeName,
				VolumeSource: corev1.VolumeSource{
					Secret: &corev1.SecretVolumeSource{
						SecretName: dockerConfigSecret,
						Items: []corev1.KeyToPath{
							{
								Key:  corev1.DockerConfigJsonKey,
								Path: "config.json",
								Mode: ptr.To(int32(0400)),
							},
						},
					},
				},
			},
		)
	}

	if cfg.KindCluster {
		sandbox.Spec.PodTemplate.Spec.NodeSelector = map[string]string{
			KindNodeSelectorLabel: "true",
		}
	}

	if hasDocker {
		dindSidecar := buildDockerInDockerSidecarContainer(cfg.DockerLimits)
		var kindBootstrapItems []corev1.KeyToPath
		if cfg.KindCluster && cfg.ServicePortalIntercept {
			sandbox.Spec.PodTemplate.Spec.Containers[0].VolumeMounts = append(
				sandbox.Spec.PodTemplate.Spec.Containers[0].VolumeMounts,
				corev1.VolumeMount{
					Name:      kindbootstrap.VolumeName,
					MountPath: kindbootstrap.MountPath,
					ReadOnly:  true,
				},
			)
			kindBootstrapItems = append(kindBootstrapItems,
				corev1.KeyToPath{
					Key:  kindbootstrap.KindConfigKey,
					Path: kindbootstrap.KindConfigKey,
					Mode: ptr.To(int32(0444)),
				},
				corev1.KeyToPath{
					Key:  kindbootstrap.ServicePortalCAPolicyKey,
					Path: kindbootstrap.ServicePortalCAPolicyKey,
					Mode: ptr.To(int32(0444)),
				},
				corev1.KeyToPath{
					Key:  kindbootstrap.TrustServicePortalScriptKey,
					Path: kindbootstrap.TrustServicePortalScriptKey,
					Mode: ptr.To(int32(0555)),
				},
			)
		}
		if buildKitCacheEnabled {
			dindSidecar.VolumeMounts = append(
				dindSidecar.VolumeMounts,
				corev1.VolumeMount{
					Name:      kindbootstrap.VolumeName,
					MountPath: kindbootstrap.DockerDaemonConfigMountPath,
					SubPath:   kindbootstrap.DockerDaemonConfigKey,
					ReadOnly:  true,
				},
			)
			kindBootstrapItems = append(kindBootstrapItems,
				corev1.KeyToPath{
					Key:  kindbootstrap.DockerDaemonConfigKey,
					Path: kindbootstrap.DockerDaemonConfigKey,
					Mode: ptr.To(int32(0444)),
				},
			)
		}
		if len(kindBootstrapItems) > 0 {
			sandbox.Spec.PodTemplate.Spec.Volumes = append(
				sandbox.Spec.PodTemplate.Spec.Volumes,
				corev1.Volume{
					Name: kindbootstrap.VolumeName,
					VolumeSource: corev1.VolumeSource{
						ConfigMap: &corev1.ConfigMapVolumeSource{
							LocalObjectReference: corev1.LocalObjectReference{
								Name: kindbootstrap.ConfigMapName,
							},
							DefaultMode: ptr.To(int32(0444)),
							Items:       kindBootstrapItems,
						},
					},
				},
			)
		}
		sandbox.Spec.PodTemplate.Spec.Containers = append(
			sandbox.Spec.PodTemplate.Spec.Containers,
			dindSidecar,
		)
	}

	return sandbox
}

// buildDockerInDockerSidecarContainer returns the privileged Docker-in-Docker sidecar
// container attached to sandboxes declaring the docker or kind-cluster resource.
func buildDockerInDockerSidecarContainer(customLimits corev1.ResourceList) corev1.Container {
	limits := corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse(DefaultDockerInDockerCPULimit),
		corev1.ResourceMemory: resource.MustParse(DefaultDockerInDockerMemoryLimit),
	}
	if quantity, ok := customLimits[corev1.ResourceCPU]; ok && !quantity.IsZero() {
		limits[corev1.ResourceCPU] = quantity.DeepCopy()
	}
	if quantity, ok := customLimits[corev1.ResourceMemory]; ok && !quantity.IsZero() {
		limits[corev1.ResourceMemory] = quantity.DeepCopy()
	}

	cpuRequest := resource.MustParse(DefaultDockerInDockerCPURequest)
	if cpuLimit := limits[corev1.ResourceCPU]; cpuRequest.Cmp(cpuLimit) > 0 {
		cpuRequest = cpuLimit.DeepCopy()
	}
	memoryRequest := resource.MustParse(DefaultDockerInDockerMemoryRequest)
	if memoryLimit := limits[corev1.ResourceMemory]; memoryRequest.Cmp(memoryLimit) > 0 {
		memoryRequest = memoryLimit.DeepCopy()
	}

	return corev1.Container{
		Name:  DockerInDockerContainerName,
		Image: DockerInDockerImage,
		Env: []corev1.EnvVar{
			{
				Name:  "DOCKER_TLS_CERTDIR",
				Value: "",
			},
		},
		Ports: []corev1.ContainerPort{
			{
				Name:          "docker",
				ContainerPort: DockerInDockerPort,
				Protocol:      corev1.ProtocolTCP,
			},
		},
		ReadinessProbe: &corev1.Probe{
			ProbeHandler: corev1.ProbeHandler{
				TCPSocket: &corev1.TCPSocketAction{
					Port: intstr.FromInt32(DockerInDockerPort),
				},
			},
			InitialDelaySeconds: 1,
			PeriodSeconds:       1,
			TimeoutSeconds:      2,
			SuccessThreshold:    1,
			FailureThreshold:    3,
		},
		SecurityContext: &corev1.SecurityContext{
			Privileged: ptr.To(true),
		},
		Resources: corev1.ResourceRequirements{
			Requests: corev1.ResourceList{
				corev1.ResourceCPU:              cpuRequest,
				corev1.ResourceMemory:           memoryRequest,
				corev1.ResourceEphemeralStorage: resource.MustParse(DefaultDockerInDockerEphemeralStorageRequest),
			},
			Limits: limits,
		},
		VolumeMounts: []corev1.VolumeMount{
			{
				Name:      "workspace",
				MountPath: "/workspace",
			},
		},
	}
}

// SandboxNameForRun deterministically generates a valid Kubernetes resource name
// for a Run's discovery sandbox (DNS-1123 label, max 63 characters).
func SandboxNameForRun(runName string) string {
	prefix := "discovery-"
	fullName := prefix + runName
	if len(fullName) <= 63 {
		return fullName
	}

	h := sha256.Sum256([]byte(runName))
	hashSuffix := "-" + hex.EncodeToString(h[:4]) // 9 chars: -12345678
	maxPrefixLen := 63 - len(hashSuffix)
	return fullName[:maxPrefixLen] + hashSuffix
}

// SandboxOptions configures optional settings for BuildSandbox.
type SandboxOptions struct {
	ServerCertSecret string
	CAConfigMap      string
	SandboxdImage    string
}

// BuildSandbox constructs the Sandbox CR for discovering tasks for a Run.
// The pod spec implements deployment topology B (injecting sandboxd binary into rootfs)
// and concept §3.2 "empty resources = zero privilege":
// - automountServiceAccountToken: false
// - non-root user (UID 1000)
// - no extra capabilities (drop ALL)
// - RuntimeDefault seccomp profile
// - pinned images
// - resource requests and limits
// - sandboxd gRPC (9090) and REST (28080) ports exposed
// - readiness probe targeting sandboxd /v1/health on plaintext port 8081
// - mutual TLS (mTLS) with controller CA and per-sandbox server cert Secret
func BuildSandbox(run *v1alpha1.Run, sandboxNamespace string, authTokenDigest string, opts ...SandboxOptions) *sandboxv1beta1.Sandbox {
	if authTokenDigest == "" {
		panic("authTokenDigest is required")
	}
	if sandboxNamespace == "" {
		sandboxNamespace = DefaultSandboxNamespace
	}

	var opt SandboxOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	sbName := SandboxNameForRun(run.Name)
	serverCertSecret := opt.ServerCertSecret
	if serverCertSecret == "" {
		serverCertSecret = pki.ServerSecretName(sbName)
	}
	caConfigMap := opt.CAConfigMap
	if caConfigMap == "" {
		caConfigMap = pki.DefaultCAConfigMapName
	}
	sandboxdImg := opt.SandboxdImage
	if sandboxdImg == "" {
		sandboxdImg = SandboxdImage
	}

	automountToken := false
	runAsNonRoot := true
	runAsUser := int64(1000)
	runAsGroup := int64(1000)
	allowPrivilegeEscalation := false
	seccompProfile := corev1.SeccompProfile{
		Type: corev1.SeccompProfileTypeRuntimeDefault,
	}

	labels := map[string]string{
		LabelRunName:      run.Name,
		LabelRunNamespace: run.Namespace,
		LabelRole:         "discovery",
		LabelSandbox:      "true",
	}
	if run.UID != "" {
		labels[LabelRunUID] = string(run.UID)
	}

	cmd := []string{
		"/sandboxd-bin/sandboxd",
		"--root-dir=/workspace",
		fmt.Sprintf("--rest-port=%d", SandboxdRESTPort),
		fmt.Sprintf("--grpc-port=%d", SandboxdGRPCPort),
		fmt.Sprintf("--health-port=%d", SandboxdHealthPort),
		"--auth-token-sha256=" + authTokenDigest,
		"--tls-cert-file=/sandbox-tls/tls.crt",
		"--tls-key-file=/sandbox-tls/tls.key",
		"--tls-client-ca-file=/sandbox-ca/ca.crt",
		"--require-client-cert",
	}

	return &sandboxv1beta1.Sandbox{
		TypeMeta: metav1.TypeMeta{
			APIVersion: sandboxv1beta1.GroupVersion.String(),
			Kind:       "Sandbox",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      SandboxNameForRun(run.Name),
			Namespace: sandboxNamespace,
			Labels:    labels,
		},
		Spec: sandboxv1beta1.SandboxSpec{
			SandboxBlueprint: sandboxv1beta1.SandboxBlueprint{
				PodTemplate: sandboxv1beta1.PodTemplate{
					ObjectMeta: sandboxv1beta1.PodMetadata{
						Labels: labels,
					},
					Spec: corev1.PodSpec{
						AutomountServiceAccountToken: &automountToken,
						SecurityContext: &corev1.PodSecurityContext{
							RunAsNonRoot:   &runAsNonRoot,
							RunAsUser:      &runAsUser,
							RunAsGroup:     &runAsGroup,
							FSGroup:        &runAsGroup,
							SeccompProfile: &seccompProfile,
						},
						RestartPolicy: corev1.RestartPolicyNever,
						InitContainers: []corev1.Container{
							{
								Name:  SandboxdInitContainerName,
								Image: sandboxdImg,
								Command: []string{
									"/bin/sh",
									"-c",
									"cp /usr/local/bin/sandboxd /sandboxd-bin/sandboxd",
								},
								SecurityContext: &corev1.SecurityContext{
									AllowPrivilegeEscalation: &allowPrivilegeEscalation,
									RunAsNonRoot:             &runAsNonRoot,
									RunAsUser:                &runAsUser,
									RunAsGroup:               &runAsGroup,
									Capabilities: &corev1.Capabilities{
										Drop: []corev1.Capability{"ALL"},
									},
									SeccompProfile: &seccompProfile,
								},
								Resources: corev1.ResourceRequirements{
									Requests: corev1.ResourceList{
										corev1.ResourceCPU:    resource.MustParse("100m"),
										corev1.ResourceMemory: resource.MustParse("128Mi"),
									},
									Limits: corev1.ResourceList{
										corev1.ResourceCPU:    resource.MustParse("500m"),
										corev1.ResourceMemory: resource.MustParse("512Mi"),
									},
								},
								VolumeMounts: []corev1.VolumeMount{
									{
										Name:      "sandboxd-bin",
										MountPath: "/sandboxd-bin",
									},
								},
							},
						},
						Containers: []corev1.Container{
							{
								Name:    DiscoveryContainerName,
								Image:   DiscoveryImage,
								Command: cmd,
								Ports: []corev1.ContainerPort{
									{
										Name:          "rest",
										ContainerPort: SandboxdRESTPort,
										Protocol:      corev1.ProtocolTCP,
									},
									{
										Name:          "grpc",
										ContainerPort: SandboxdGRPCPort,
										Protocol:      corev1.ProtocolTCP,
									},
									{
										Name:          "health",
										ContainerPort: SandboxdHealthPort,
										Protocol:      corev1.ProtocolTCP,
									},
								},
								ReadinessProbe: &corev1.Probe{
									ProbeHandler: corev1.ProbeHandler{
										HTTPGet: &corev1.HTTPGetAction{
											Path: "/v1/health",
											Port: intstr.FromInt(SandboxdHealthPort),
										},
									},
									InitialDelaySeconds: 1,
									PeriodSeconds:       1,
									TimeoutSeconds:      2,
									SuccessThreshold:    1,
									FailureThreshold:    3,
								},
								SecurityContext: &corev1.SecurityContext{
									AllowPrivilegeEscalation: &allowPrivilegeEscalation,
									RunAsNonRoot:             &runAsNonRoot,
									RunAsUser:                &runAsUser,
									RunAsGroup:               &runAsGroup,
									Capabilities: &corev1.Capabilities{
										Drop: []corev1.Capability{"ALL"},
									},
									SeccompProfile: &seccompProfile,
								},
								Resources: corev1.ResourceRequirements{
									Requests: corev1.ResourceList{
										corev1.ResourceCPU:    resource.MustParse("100m"),
										corev1.ResourceMemory: resource.MustParse("128Mi"),
									},
									Limits: corev1.ResourceList{
										corev1.ResourceCPU:    resource.MustParse("2"),
										corev1.ResourceMemory: resource.MustParse("512Mi"),
									},
								},
								VolumeMounts: []corev1.VolumeMount{
									{
										Name:      "sandboxd-bin",
										MountPath: "/sandboxd-bin",
										ReadOnly:  true,
									},
									{
										Name:      "workspace",
										MountPath: "/workspace",
									},
									{
										Name:      "sandbox-tls",
										MountPath: "/sandbox-tls",
										ReadOnly:  true,
									},
									{
										Name:      "sandbox-ca",
										MountPath: "/sandbox-ca",
										ReadOnly:  true,
									},
								},
							},
						},
						Volumes: []corev1.Volume{
							{
								Name: "sandboxd-bin",
								VolumeSource: corev1.VolumeSource{
									EmptyDir: &corev1.EmptyDirVolumeSource{},
								},
							},
							{
								Name: "workspace",
								VolumeSource: corev1.VolumeSource{
									EmptyDir: &corev1.EmptyDirVolumeSource{},
								},
							},
							{
								Name: "sandbox-tls",
								VolumeSource: corev1.VolumeSource{
									Secret: &corev1.SecretVolumeSource{
										SecretName:  serverCertSecret,
										DefaultMode: ptr.To(int32(0400)),
									},
								},
							},
							{
								Name: "sandbox-ca",
								VolumeSource: corev1.VolumeSource{
									ConfigMap: &corev1.ConfigMapVolumeSource{
										LocalObjectReference: corev1.LocalObjectReference{
											Name: caConfigMap,
										},
										DefaultMode: ptr.To(int32(0444)),
									},
								},
							},
						},
					},
				},
			},
		},
	}
}

// SandboxRESTPort returns the TCP port on which sandboxd serves its REST API in pod,
// reading the "rest" container port and falling back to SandboxdRESTPort if absent.
func SandboxRESTPort(pod *corev1.Pod) int {
	if pod != nil {
		for _, container := range pod.Spec.Containers {
			for _, port := range container.Ports {
				if port.Name == "rest" && port.ContainerPort > 0 {
					return int(port.ContainerPort)
				}
			}
		}
	}
	return SandboxdRESTPort
}
