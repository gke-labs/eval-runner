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
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/buildkitcache"
	"github.com/gke-labs/eval-runner/pkg/configkeys"
	"github.com/gke-labs/eval-runner/pkg/modelcache"
	"github.com/gke-labs/eval-runner/pkg/modelclient/gemini"
	"github.com/gke-labs/eval-runner/pkg/options"
	"github.com/gke-labs/eval-runner/pkg/registryportal"
	serviceportalclient "github.com/gke-labs/service-portals/pkg/client"
	portalsv1 "github.com/gke-labs/service-portals/pkg/portals/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	// DefaultModelCredentialsSecretName is the Secret in the controller's namespace
	// holding model API keys for agent tasks and service portal credential injection.
	DefaultModelCredentialsSecretName = "model-credentials"

	// DefaultServicePortalsNamespace is the default Kubernetes namespace where
	// ecosystem caching service portals run.
	DefaultServicePortalsNamespace = "eval-runner-service-portals"

	// DefaultServicePortalBindTimeout is the bounded per-reconcile timeout for a single
	// ServicePortalClient.Bind or Get RPC so one slow pod does not stall a reconcile worker.
	DefaultServicePortalBindTimeout = 10 * time.Second

	// defaultGCPAccessTokenLifetime is the assumed lifetime of a short-lived GCP OAuth2
	// access token when the minter does not return an explicit expiration timestamp.
	defaultGCPAccessTokenLifetime = time.Hour

	// defaultServicePortalTokenRefreshLeadTime is how far before a short-lived GCP or GKE
	// OAuth2 secret's ExpiresAt timestamp the controller proactively re-mints and re-binds it
	// (15 minutes before expiry => 45 minutes into a standard 60-minute GCP token).
	defaultServicePortalTokenRefreshLeadTime = 15 * time.Minute

	servicePortalCredentialURIScheme = "secret://"

	gcpAccessTokenHost           = "*.googleapis.com"
	gcpAccessTokenHeader         = "Authorization"
	gcpAccessTokenPrefix         = "Bearer "
	gcpAccessTokenCredentialName = "gcp-access-token"

	gkeAccessTokenHeader         = "Authorization"
	gkeAccessTokenPrefix         = "Bearer "
	gkeAccessTokenCredentialName = "gke-access-token"
)

var gcpAccessTokenHosts = []string{
	gcpAccessTokenHost,
	"*.gke.goog",
	"*.us-central1.gke.goog",
	"*.us-east1.gke.goog",
	"*.us-east4.gke.goog",
	"*.us-west1.gke.goog",
	"*.europe-west1.gke.goog",
	"*.europe-west4.gke.goog",
	"*.asia-east1.gke.goog",
	"*.pkg.dev",
}

// ServicePortalClient binds egress policies and companion secrets to sandbox pods
// and reads persisted binding and secret metadata.
type ServicePortalClient interface {
	Bind(ctx context.Context, request *portalsv1.BindRequest) error
	Get(ctx context.Context, podUID string) (*portalsv1.GetResponse, error)
}

// DefaultServicePortalAllowedHosts defines the default allowed hostnames for task sandboxes behind the service portal:
// - Model APIs (*.googleapis.com)
// - Git hosts (github.com, *.github.com, *.githubusercontent.com)
// - Python package repositories and tokenizer assets (pypi.org, *.pypi.org, files.pythonhosted.org, *.pythonhosted.org, openaipublic.blob.core.windows.net)
// - Tool and package distributors for Terminal-Bench tasks (astral.sh, *.astral.sh, deb.debian.org, security.debian.org, *.debian.org, archive.ubuntu.com, security.ubuntu.com, ports.ubuntu.com, *.ubuntu.com)
var DefaultServicePortalAllowedHosts = []string{
	"*.googleapis.com",
	"github.com",
	"*.github.com",
	"*.githubusercontent.com",
	"pypi.org",
	"*.pypi.org",
	"files.pythonhosted.org",
	"*.pythonhosted.org",
	"openaipublic.blob.core.windows.net",
	"astral.sh",
	"*.astral.sh",
	"deb.debian.org",
	"security.debian.org",
	"*.debian.org",
	"archive.ubuntu.com",
	"security.ubuntu.com",
	"ports.ubuntu.com",
	"*.ubuntu.com",
}

// DefaultServicePortalAllowedHTTPHosts defines the default allowed hostnames for task sandboxes over cleartext HTTP behind the service portal:
// - Debian package mirrors (deb.debian.org, security.debian.org, *.debian.org)
// - Ubuntu package mirrors (archive.ubuntu.com, security.ubuntu.com, ports.ubuntu.com, *.ubuntu.com)
var DefaultServicePortalAllowedHTTPHosts = []string{
	"deb.debian.org",
	"security.debian.org",
	"*.debian.org",
	"archive.ubuntu.com",
	"security.ubuntu.com",
	"ports.ubuntu.com",
	"*.ubuntu.com",
}

// ServicePortalControllerOptions configures the Service Portal Controller connection,
// allowed egress host lists, and model endpoint routing.
// When nested under a field named ServicePortal, pkg/options binds its fields with the
// servicePortal / --service-portal- / EVALRUNNER_SERVICE_PORTAL_ prefix.
type ServicePortalControllerOptions struct {
	// ControllerAddress is the host:port address of the Service Portal Controller.
	ControllerAddress string `desc:"Address of the Service Portal Controller (host:port)"`

	// ControllerCAFile is the file path to the CA certificate verifying the controller's TLS certificate.
	ControllerCAFile string `desc:"Path to CA certificate file for verifying Service Portal Controller TLS certificate"`

	// TokenFile is the file path to the projected service account token.
	TokenFile string `desc:"Path to projected service account token file for authenticating with Service Portal Controller"`

	// AllowedHosts is the list of allowed FQDN egress hostnames for the service portal.
	AllowedHosts []string `desc:"Comma-separated allowed HTTPS egress hostnames for the service portal"`

	// AllowedHTTPHosts is the list of allowed cleartext HTTP egress hostnames for the service portal.
	AllowedHTTPHosts []string `desc:"Comma-separated allowed cleartext HTTP egress hostnames for the service portal"`

	// ModelBaseURL optionally overrides the model API base URL for sample-runner tasks
	// and targets the service portal credential replacement rule at that endpoint.
	ModelBaseURL string `desc:"Optional custom model API base URL routed through the service portal"`

	// ModelCacheBackendURL optionally sets Effects.BackendUrl on the model credential rule
	// so matching LLM API traffic is forwarded (with injected credentials) through a modelcache HTTPHandler.
	ModelCacheBackendURL string `desc:"Optional model cache HTTP reverse-proxy backend URL routed via service-portals BackendUrl"`
}

var _ options.Defaulter = (*ServicePortalControllerOptions)(nil)

// InitDefaults populates non-zero built-in default values for service portal controller options.
func (servicePortalOptions *ServicePortalControllerOptions) InitDefaults() {
	servicePortalOptions.AllowedHosts = append([]string(nil), DefaultServicePortalAllowedHosts...)
	servicePortalOptions.AllowedHTTPHosts = append([]string(nil), DefaultServicePortalAllowedHTTPHosts...)
}

// Normalize trims strings, applies disabled sentinels, and normalizes host lists.
func (servicePortalOptions *ServicePortalControllerOptions) Normalize() {
	servicePortalOptions.ControllerAddress = strings.TrimSpace(servicePortalOptions.ControllerAddress)
	servicePortalOptions.ControllerCAFile = strings.TrimSpace(servicePortalOptions.ControllerCAFile)
	servicePortalOptions.TokenFile = strings.TrimSpace(servicePortalOptions.TokenFile)
	servicePortalOptions.AllowedHosts = normalizeHostList(servicePortalOptions.AllowedHosts)
	servicePortalOptions.AllowedHTTPHosts = normalizeHostList(servicePortalOptions.AllowedHTTPHosts)
	servicePortalOptions.ModelBaseURL = normalizeServicePortalString(servicePortalOptions.ModelBaseURL)
	servicePortalOptions.ModelCacheBackendURL = normalizeServicePortalString(servicePortalOptions.ModelCacheBackendURL)
}

// Validate reports an error if the service portal controller configuration is invalid.
func (servicePortalOptions ServicePortalControllerOptions) Validate() error {
	if servicePortalOptions.ControllerAddress != "" {
		if servicePortalOptions.ControllerCAFile == "" {
			return errors.New("service portal CA file is required when controller address is set")
		}
		if servicePortalOptions.TokenFile == "" {
			return errors.New("service portal token file is required when controller address is set")
		}
	}
	if strings.TrimSpace(servicePortalOptions.ModelBaseURL) != "" {
		if _, _, _, err := parseServicePortalModelBaseURL(servicePortalOptions.ModelBaseURL); err != nil {
			return err
		}
	}
	if strings.TrimSpace(servicePortalOptions.ModelCacheBackendURL) != "" {
		if _, _, _, err := parseServicePortalModelBaseURL(servicePortalOptions.ModelCacheBackendURL); err != nil {
			return fmt.Errorf("invalid %s: %w", configkeys.ConfigMapKeyServicePortalModelCacheBackendURL, err)
		}
	}
	return nil
}

// Clone returns an independent copy of ServicePortalControllerOptions.
func (servicePortalOptions ServicePortalControllerOptions) Clone() ServicePortalControllerOptions {
	servicePortalOptions.AllowedHosts = cloneStringSlice(servicePortalOptions.AllowedHosts)
	servicePortalOptions.AllowedHTTPHosts = cloneStringSlice(servicePortalOptions.AllowedHTTPHosts)
	return servicePortalOptions
}

// CachingServicePortalOptions configures in-cluster ecosystem caching service portals.
// Embedded without a prefix so pkg/options binds its fields directly.
type CachingServicePortalOptions struct {
	// GoproxyServicePortalEnabled forwards proxy.golang.org HTTPS traffic to the in-cluster Go proxy service portal.
	GoproxyServicePortalEnabled bool `desc:"Enable forwarding proxy.golang.org HTTPS traffic to the in-cluster Go proxy service portal"`

	// RegistryServicePortalEnabled enables the in-cluster OCI registry service portal for task sandboxes.
	RegistryServicePortalEnabled bool `desc:"Enable the in-cluster OCI registry service portal for task sandboxes"`

	// HTTPCacheServicePortalEnabled forwards package and tool download HTTP/HTTPS traffic to the in-cluster HTTP cache service portal.
	HTTPCacheServicePortalEnabled bool `desc:"Enable forwarding package and tool download HTTP/HTTPS traffic to the in-cluster HTTP cache service portal"`

	// OCICacheServicePortalEnabled forwards OCI container registry HTTPS traffic to the in-cluster OCI cache service portal.
	OCICacheServicePortalEnabled bool `desc:"Enable forwarding OCI container registry HTTPS traffic to the in-cluster OCI cache service portal"`

	// ServicePortalsNamespace is the Kubernetes namespace where ecosystem caching service portals run.
	// Defaults to DefaultServicePortalsNamespace when empty.
	ServicePortalsNamespace string `desc:"Namespace where ecosystem caching service portals run"`
}

var _ options.Defaulter = (*CachingServicePortalOptions)(nil)

// InitDefaults populates non-zero built-in default values for caching service portal options.
func (cachingOptions *CachingServicePortalOptions) InitDefaults() {
	cachingOptions.ServicePortalsNamespace = DefaultServicePortalsNamespace
}

// Normalize restores the default namespace when whitespace-only.
func (cachingOptions *CachingServicePortalOptions) Normalize() {
	cachingOptions.ServicePortalsNamespace = normalizeRequiredString(cachingOptions.ServicePortalsNamespace, DefaultServicePortalsNamespace)
}

// Validate reports an error if the caching service portal configuration is invalid.
func (cachingOptions CachingServicePortalOptions) Validate() error {
	if trimmedNamespace := strings.TrimSpace(cachingOptions.ServicePortalsNamespace); trimmedNamespace != "" {
		if errs := validation.IsDNS1123Label(trimmedNamespace); len(errs) > 0 {
			return fmt.Errorf("invalid %s %q: %s", configkeys.ConfigMapKeyServicePortalsNamespace, cachingOptions.ServicePortalsNamespace, strings.Join(errs, ", "))
		}
	}
	return nil
}

// ServicePortalOptions configures settings for the Service Portal Controller, allowed egress
// hosts, and in-cluster ecosystem caching service portals.
type ServicePortalOptions struct {
	ServicePortalControllerOptions
	CachingServicePortalOptions

	// imageRegistryPush is a per-policy runtime setting populated only for synthetic
	// image-build prebuilds targeting an external imageRegistry so the push target
	// bypasses the read-only ocicache-service-portal and supports custom HTTPS ports.
	imageRegistryPush string
}

var _ options.Defaulter = (*ServicePortalOptions)(nil)

// InitDefaults populates built-in default values for service portal options.
func (servicePortalOptions *ServicePortalOptions) InitDefaults() {
	servicePortalOptions.ServicePortalControllerOptions.InitDefaults()
	servicePortalOptions.CachingServicePortalOptions.InitDefaults()
}

// EffectiveServicePortalsNamespace returns the normalized Kubernetes namespace where
// ecosystem service portals run, defaulting to DefaultServicePortalsNamespace when empty.
func (options ServicePortalOptions) EffectiveServicePortalsNamespace() string {
	trimmedNamespace := strings.TrimSpace(options.ServicePortalsNamespace)
	if trimmedNamespace == "" {
		return DefaultServicePortalsNamespace
	}
	return trimmedNamespace
}

// RegistryServicePortalHostForRepoKey returns the cluster-internal DNS hostname of the
// per-repository in-cluster OCI registry service portal (<service>.<namespace>.svc)
// when RegistryServicePortalEnabled is true and repoKey is non-empty, or "" otherwise.
func (options ServicePortalOptions) RegistryServicePortalHostForRepoKey(repoKey string) string {
	if !options.RegistryServicePortalEnabled {
		return ""
	}
	return registryportal.ServiceHost(repoKey, options.EffectiveServicePortalsNamespace())
}

// RegistryServicePortalHostForRun returns the cluster-internal DNS hostname of the
// isolated per-repository OCI registry service portal for run when RegistryServicePortalEnabled
// is true, or "" when disabled or when run has no resolvable repository identity.
func (options ServicePortalOptions) RegistryServicePortalHostForRun(run *v1alpha1.Run) string {
	if !options.RegistryServicePortalEnabled || run == nil {
		return ""
	}
	return registryportal.ServiceHost(buildkitcache.RepoKey(run), options.EffectiveServicePortalsNamespace())
}

type cachingServicePortal struct {
	enabled        func(options ServicePortalOptions) bool
	httpHostnames  func(options ServicePortalOptions) []string
	httpsHostnames func(options ServicePortalOptions) []string
	serviceName    string
	servicePort    int32
}

var builtInCachingServicePortals = []cachingServicePortal{
	{
		enabled: func(options ServicePortalOptions) bool {
			return options.GoproxyServicePortalEnabled
		},
		httpsHostnames: func(_ ServicePortalOptions) []string {
			return []string{"proxy.golang.org"}
		},
		serviceName: "goproxy-service-portal",
		servicePort: 8080,
	},
	{
		enabled: func(options ServicePortalOptions) bool {
			return options.HTTPCacheServicePortalEnabled
		},
		httpHostnames: func(_ ServicePortalOptions) []string {
			return []string{
				"deb.debian.org",
				"security.debian.org",
				"archive.ubuntu.com",
				"security.ubuntu.com",
			}
		},
		httpsHostnames: func(_ ServicePortalOptions) []string {
			return []string{
				"deb.debian.org",
				"security.debian.org",
				"archive.ubuntu.com",
				"security.ubuntu.com",
				"dl.k8s.io",
				"get.helm.sh",
				"astral.sh",
				"pypi.org",
				"files.pythonhosted.org",
			}
		},
		serviceName: "httpcache-service-portal",
		servicePort: 8080,
	},
	{
		enabled: func(options ServicePortalOptions) bool {
			return options.OCICacheServicePortalEnabled
		},
		httpsHostnames: func(_ ServicePortalOptions) []string {
			return []string{
				"ghcr.io",
				"registry-1.docker.io",
				"registry.k8s.io",
				"gcr.io",
				"quay.io",
				"*.pkg.dev",
			}
		},
		serviceName: "ocicache-service-portal",
		servicePort: 8080,
	},
}

func (servicePortal cachingServicePortal) backendURL(namespace string) string {
	trimmedNamespace := strings.TrimSpace(namespace)
	if trimmedNamespace == "" {
		trimmedNamespace = DefaultServicePortalsNamespace
	}
	return fmt.Sprintf("http://%s.%s.svc:%d", servicePortal.serviceName, trimmedNamespace, servicePortal.servicePort)
}

// ServicePortalModelCredential describes how a model provider's API credential is
// injected on egress by the service portal.
type ServicePortalModelCredential struct {
	Host           string
	Protocol       string
	Port           int32
	Header         string
	Prefix         string
	SecretKey      string
	CredentialName string
}

var modelCredentialProviders = []struct {
	matches    func(model string) bool
	credential ServicePortalModelCredential
}{
	{
		matches: isGoogleModel,
		credential: ServicePortalModelCredential{
			Host:           "generativelanguage.googleapis.com",
			Protocol:       "https",
			Header:         "x-goog-api-key",
			SecretKey:      "GEMINI_API_KEY",
			CredentialName: "gemini-api-key",
		},
	},
	{
		matches: func(model string) bool {
			return strings.HasPrefix(strings.ToLower(strings.TrimSpace(model)), "openai/")
		},
		credential: ServicePortalModelCredential{
			Host:           "api.openai.com",
			Protocol:       "https",
			Header:         "Authorization",
			Prefix:         "Bearer ",
			SecretKey:      "OPENAI_API_KEY",
			CredentialName: "openai-api-key",
		},
	},
	{
		matches: func(model string) bool {
			return strings.HasPrefix(strings.ToLower(strings.TrimSpace(model)), "anthropic/")
		},
		credential: ServicePortalModelCredential{
			Host:           "api.anthropic.com",
			Protocol:       "https",
			Header:         "x-api-key",
			SecretKey:      "ANTHROPIC_API_KEY",
			CredentialName: "anthropic-api-key",
		},
	},
}

func isGoogleModel(model string) bool {
	trimmed := strings.ToLower(strings.TrimSpace(model))
	return strings.HasPrefix(trimmed, "google/") || gemini.IsGeminiModel(model)
}

func parseServicePortalModelBaseURL(rawURL string) (protocol string, host string, port int32, err error) {
	parsed, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return "", "", 0, fmt.Errorf("invalid service portal model base URL %q: %w", rawURL, err)
	}
	scheme := strings.ToLower(parsed.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", "", 0, fmt.Errorf("invalid service portal model base URL %q: scheme must be http or https", rawURL)
	}
	if parsed.User != nil {
		return "", "", 0, fmt.Errorf("invalid service portal model base URL %q: userinfo is not allowed", rawURL)
	}
	hostname := strings.TrimSuffix(strings.ToLower(parsed.Hostname()), ".")
	if hostname == "" {
		return "", "", 0, fmt.Errorf("invalid service portal model base URL %q: hostname is required", rawURL)
	}
	var parsedPort int32
	if portText := parsed.Port(); portText != "" {
		portNumber, parseErr := strconv.ParseUint(portText, 10, 16)
		if parseErr != nil || portNumber == 0 {
			return "", "", 0, fmt.Errorf("invalid service portal model base URL %q: invalid port %q", rawURL, portText)
		}
		parsedPort = int32(portNumber)
	}
	return scheme, hostname, parsedPort, nil
}

// ModelCredentialForModel returns the service portal credential mapping for a real model.
// Mock and unrecognized models return ok=false.
func ModelCredentialForModel(model string, modelBaseURL string) (ServicePortalModelCredential, bool, error) {
	if strings.TrimSpace(model) == "" || isMockModel(model) {
		return ServicePortalModelCredential{}, false, nil
	}
	for _, provider := range modelCredentialProviders {
		if provider.matches(model) {
			credential := provider.credential
			if strings.TrimSpace(modelBaseURL) != "" {
				protocol, host, port, err := parseServicePortalModelBaseURL(modelBaseURL)
				if err != nil {
					return ServicePortalModelCredential{}, false, err
				}
				credential.Protocol = protocol
				credential.Host = host
				credential.Port = port
			}
			return credential, true, nil
		}
	}
	return ServicePortalModelCredential{}, false, nil
}

// ClientOptions returns the serviceportalclient.Options corresponding to the service portal configuration.
func (options ServicePortalOptions) ClientOptions() serviceportalclient.Options {
	return serviceportalclient.Options{
		ControllerAddr: options.ControllerAddress,
		CAFile:         options.ControllerCAFile,
		TokenFile:      options.TokenFile,
	}
}

// Validate reports an error if the service portal configuration is invalid.
func (options ServicePortalOptions) Validate() error {
	if err := options.ServicePortalControllerOptions.Validate(); err != nil {
		return err
	}
	return options.CachingServicePortalOptions.Validate()
}

type leasedSandboxResources struct {
	gcpProject         string
	gkeCluster         string
	gkeClusterEndpoint string
}

func resourcesRequire(resources []v1alpha1.ManifestResource, resourceType string) bool {
	for _, resource := range resources {
		if resource.Type == resourceType {
			return true
		}
	}
	return false
}

func imageRegistryPushEgressRules(imageRegistry string) (bypassOCICacheHosts []string, allowHosts []string, customPortRule *portalsv1.EgressRule) {
	pushHost, pushPort := parseImageRegistryHostPort(imageRegistry)
	if pushHost == "" {
		return nil, nil, nil
	}
	if pushPort > 0 && pushPort != 443 {
		return nil, nil, &portalsv1.EgressRule{
			Https: &portalsv1.HttpsRule{
				Hostnames: []string{pushHost},
				Ports:     &portalsv1.Ports{Numbers: []int32{pushPort}},
			},
		}
	}
	allowHosts, bypassOCICacheHosts = imageRegistryDirectPushHosts(pushHost)
	return bypassOCICacheHosts, allowHosts, nil
}

// buildServicePortalEgressPolicy constructs an EgressPolicy proto for the given service portal options,
// optional Run (for isolated per-repository OCI registry routing), optional model credential rule,
// and optional leased GCP/GKE sandbox resources.
func buildServicePortalEgressPolicy(
	options ServicePortalOptions,
	run *v1alpha1.Run,
	modelCredential *ServicePortalModelCredential,
	leased *leasedSandboxResources,
) *portalsv1.EgressPolicy {
	var gcpProject, gkeClusterEndpoint string
	if leased != nil {
		gcpProject = strings.TrimSpace(leased.gcpProject)
		gkeClusterEndpoint = strings.TrimSpace(leased.gkeClusterEndpoint)
	}
	hasGCPAccessToken := gcpProject != ""
	httpHosts := append([]string(nil), options.AllowedHTTPHosts...)
	httpsHosts := append([]string(nil), options.AllowedHosts...)
	bypassOCICacheHosts, pushAllowHosts, imageRegistryRule := imageRegistryPushEgressRules(options.imageRegistryPush)

	var cachingServicePortalRules []*portalsv1.EgressRule
	for _, cachingServicePortal := range builtInCachingServicePortals {
		if !cachingServicePortal.enabled(options) {
			continue
		}
		backendURL := cachingServicePortal.backendURL(options.ServicePortalsNamespace)
		if cachingServicePortal.httpHostnames != nil {
			httpRuleHostnames := cachingServicePortal.httpHostnames(options)
			if len(httpRuleHostnames) > 0 {
				for _, hostname := range httpRuleHostnames {
					normalizedHostname := strings.TrimSuffix(strings.ToLower(strings.TrimSpace(hostname)), ".")
					httpHosts = filterOutHostname(httpHosts, normalizedHostname)
				}
				cachingServicePortalRules = append(cachingServicePortalRules, &portalsv1.EgressRule{
					Http: &portalsv1.HttpRule{
						Hostnames: append([]string(nil), httpRuleHostnames...),
						Effects: &portalsv1.HttpRuleEffects{
							BackendUrl: backendURL,
						},
					},
				})
			}
		}
		if cachingServicePortal.httpsHostnames != nil {
			httpsRuleHostnames := cachingServicePortal.httpsHostnames(options)
			if hasGCPAccessToken {
				for _, gcpHost := range gcpAccessTokenHosts {
					httpsRuleHostnames = filterOutHostname(httpsRuleHostnames, gcpHost)
				}
			}
			for _, bypassHost := range bypassOCICacheHosts {
				httpsRuleHostnames = filterOutHostname(httpsRuleHostnames, bypassHost)
			}
			if len(httpsRuleHostnames) > 0 {
				for _, hostname := range httpsRuleHostnames {
					normalizedHostname := strings.TrimSuffix(strings.ToLower(strings.TrimSpace(hostname)), ".")
					httpsHosts = filterOutHostname(httpsHosts, normalizedHostname)
				}
				cachingServicePortalRules = append(cachingServicePortalRules, &portalsv1.EgressRule{
					Https: &portalsv1.HttpsRule{
						Hostnames: append([]string(nil), httpsRuleHostnames...),
						Effects: &portalsv1.HttpRuleEffects{
							BackendUrl: backendURL,
						},
					},
				})
			}
		}
	}

	if registryHost := options.RegistryServicePortalHostForRun(run); registryHost != "" {
		registryBackendURL := registryportal.BackendURL(buildkitcache.RepoKey(run), options.EffectiveServicePortalsNamespace())
		normalizedRegistryHost := strings.TrimSuffix(strings.ToLower(strings.TrimSpace(registryHost)), ".")
		httpsHosts = filterOutHostname(httpsHosts, normalizedRegistryHost)
		cachingServicePortalRules = append(cachingServicePortalRules, &portalsv1.EgressRule{
			Https: &portalsv1.HttpsRule{
				Hostnames: []string{registryHost},
				Effects: &portalsv1.HttpRuleEffects{
					BackendUrl: registryBackendURL,
				},
			},
		})
	}

	for _, allowHost := range pushAllowHosts {
		httpsHosts = appendUniqueHostname(httpsHosts, allowHost)
	}

	var gcpCredentialRule *portalsv1.EgressRule
	if hasGCPAccessToken {
		gcpHosts := append([]string(nil), gcpAccessTokenHosts...)
		seenGCPHosts := make(map[string]struct{}, len(gcpHosts))
		for _, gcpHost := range gcpHosts {
			seenGCPHosts[gcpHost] = struct{}{}
		}
		var remainingHTTPSHosts []string
		for _, host := range httpsHosts {
			normalizedHost := strings.TrimSuffix(strings.ToLower(strings.TrimSpace(host)), ".")
			if _, exists := seenGCPHosts[normalizedHost]; exists {
				continue
			}
			if isGKELocationWildcardHost(normalizedHost) {
				seenGCPHosts[normalizedHost] = struct{}{}
				gcpHosts = append(gcpHosts, normalizedHost)
				continue
			}
			remainingHTTPSHosts = append(remainingHTTPSHosts, host)
		}
		httpsHosts = remainingHTTPSHosts
		gcpCredentialRule = &portalsv1.EgressRule{
			Https: &portalsv1.HttpsRule{
				Hostnames: gcpHosts,
				Effects: &portalsv1.HttpRuleEffects{
					ReplaceHeaders: []*portalsv1.CredentialHeader{
						{
							Header:        gcpAccessTokenHeader,
							Prefix:        gcpAccessTokenPrefix,
							CredentialUri: servicePortalCredentialURIScheme + gcpAccessTokenCredentialName,
						},
					},
				},
			},
		}
	}

	var gkeCredentialRule *portalsv1.EgressRule
	if gkeClusterEndpoint != "" {
		if _, gkeHost, gkePort, parseErr := parseGKEClusterEndpoint(gkeClusterEndpoint); parseErr == nil && gkeHost != "" {
			if gkePort == 0 || gkePort == 443 {
				httpsHosts = filterOutHostname(httpsHosts, gkeHost)
			}
			var ports *portalsv1.Ports
			if gkePort > 0 && gkePort != 443 {
				ports = &portalsv1.Ports{Numbers: []int32{gkePort}}
			}
			gkeCredentialRule = &portalsv1.EgressRule{
				Https: &portalsv1.HttpsRule{
					Hostnames: []string{gkeHost},
					Ports:     ports,
					Effects: &portalsv1.HttpRuleEffects{
						ReplaceHeaders: []*portalsv1.CredentialHeader{
							{
								Header:        gkeAccessTokenHeader,
								Prefix:        gkeAccessTokenPrefix,
								CredentialUri: servicePortalCredentialURIScheme + gkeAccessTokenCredentialName,
							},
						},
					},
				},
			}
		}
	}

	var credentialRule *portalsv1.EgressRule
	if modelCredential != nil {
		credentialHost := strings.TrimSuffix(strings.ToLower(strings.TrimSpace(modelCredential.Host)), ".")
		isHTTP := strings.EqualFold(modelCredential.Protocol, "http")
		effectivePort := modelCredential.Port
		if effectivePort == 0 {
			if isHTTP {
				effectivePort = 80
			} else {
				effectivePort = 443
			}
		}
		// Remove exact duplicates on the same port from the plain allow lists so EgressPolicy.Validate() sees no ties.
		if effectivePort == 80 {
			httpHosts = filterOutHostname(httpHosts, credentialHost)
		}
		if effectivePort == 443 {
			httpsHosts = filterOutHostname(httpsHosts, credentialHost)
		}

		effects := &portalsv1.HttpRuleEffects{
			BackendUrl: strings.TrimSpace(options.ModelCacheBackendURL),
			ReplaceHeaders: []*portalsv1.CredentialHeader{
				{
					Header:        modelCredential.Header,
					Prefix:        modelCredential.Prefix,
					CredentialUri: servicePortalCredentialURIScheme + modelCredential.CredentialName,
				},
			},
		}
		var ports *portalsv1.Ports
		if modelCredential.Port > 0 {
			ports = &portalsv1.Ports{Numbers: []int32{modelCredential.Port}}
		}
		if isHTTP {
			credentialRule = &portalsv1.EgressRule{
				Http: &portalsv1.HttpRule{
					Hostnames: []string{credentialHost},
					Ports:     ports,
					Effects:   effects,
				},
			}
		} else {
			credentialRule = &portalsv1.EgressRule{
				Https: &portalsv1.HttpsRule{
					Hostnames: []string{credentialHost},
					Ports:     ports,
					Effects:   effects,
				},
			}
		}
	}

	if len(httpHosts) == 0 && len(httpsHosts) == 0 && len(cachingServicePortalRules) == 0 && imageRegistryRule == nil && gcpCredentialRule == nil && gkeCredentialRule == nil && credentialRule == nil {
		return &portalsv1.EgressPolicy{}
	}
	var rules []*portalsv1.EgressRule
	if len(httpHosts) > 0 {
		rules = append(rules, &portalsv1.EgressRule{
			Http: &portalsv1.HttpRule{
				Hostnames: httpHosts,
			},
		})
	}
	if len(httpsHosts) > 0 {
		rules = append(rules, &portalsv1.EgressRule{
			Https: &portalsv1.HttpsRule{
				Hostnames: httpsHosts,
			},
		})
	}
	rules = append(rules, cachingServicePortalRules...)
	if imageRegistryRule != nil {
		rules = append(rules, imageRegistryRule)
	}
	if gcpCredentialRule != nil {
		rules = append(rules, gcpCredentialRule)
	}
	if gkeCredentialRule != nil {
		rules = append(rules, gkeCredentialRule)
	}
	if credentialRule != nil {
		rules = append(rules, credentialRule)
	}
	return &portalsv1.EgressPolicy{
		Rules: rules,
	}
}

func isGKELocationWildcardHost(normalizedHost string) bool {
	location, ok := strings.CutPrefix(normalizedHost, "*.")
	if !ok {
		return false
	}
	location, ok = strings.CutSuffix(location, ".gke.goog")
	return ok && location != "" && !strings.ContainsAny(location, ".*")
}

func appendUniqueHostname(hosts []string, candidate string) []string {
	normalizedCandidate := strings.TrimSuffix(strings.ToLower(strings.TrimSpace(candidate)), ".")
	if normalizedCandidate == "" {
		return hosts
	}
	for _, host := range hosts {
		if strings.TrimSuffix(strings.ToLower(strings.TrimSpace(host)), ".") == normalizedCandidate {
			return hosts
		}
	}
	return append(hosts, normalizedCandidate)
}

func filterOutHostname(hosts []string, target string) []string {
	if len(hosts) == 0 {
		return nil
	}
	var filtered []string
	for _, host := range hosts {
		normalized := strings.TrimSuffix(strings.ToLower(strings.TrimSpace(host)), ".")
		if normalized == target {
			continue
		}
		filtered = append(filtered, host)
	}
	return filtered
}

func isValidHTTPHeaderValue(value string) bool {
	for i := 0; i < len(value); i++ {
		character := value[i]
		if character != '\t' && (character < ' ' || character == 0x7f) {
			return false
		}
	}
	return true
}

func redactSecrets(message string, secrets map[string][]byte) string {
	for _, secretBytes := range secrets {
		if len(secretBytes) == 0 {
			continue
		}
		message = strings.ReplaceAll(message, string(secretBytes), "[REDACTED]")
	}
	return message
}

func redactPortalSecrets(message string, secrets map[string]*portalsv1.Secret) string {
	for _, secret := range secrets {
		secretBytes := secret.GetValue()
		if len(secretBytes) == 0 {
			continue
		}
		message = strings.ReplaceAll(message, string(secretBytes), "[REDACTED]")
	}
	return message
}

func (r *RunReconciler) readControllerModelCredential(
	ctx context.Context,
	credential ServicePortalModelCredential,
) ([]byte, bool, error) {
	return readModelCredentialFromSecret(ctx, r.uncachedReader(), r.controllerNamespace(), credential)
}

func readModelCredentialFromSecret(
	ctx context.Context,
	reader client.Reader,
	namespace string,
	credential ServicePortalModelCredential,
) ([]byte, bool, error) {
	var secret corev1.Secret
	err := reader.Get(ctx, types.NamespacedName{
		Namespace: namespace,
		Name:      DefaultModelCredentialsSecretName,
	}, &secret)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("failed to read model credential secret %s/%s for host %q header %q: %w",
			namespace, DefaultModelCredentialsSecretName, credential.Host, credential.Header, err)
	}
	rawValue, ok := secret.Data[credential.SecretKey]
	if !ok {
		return nil, false, nil
	}
	trimmed := strings.TrimSpace(string(rawValue))
	if trimmed == "" {
		return nil, false, nil
	}
	if !isValidHTTPHeaderValue(trimmed) {
		return nil, false, fmt.Errorf("invalid model credential in secret %s/%s key %q for host %q header %q: value contains invalid HTTP header characters",
			namespace, DefaultModelCredentialsSecretName, credential.SecretKey, credential.Host, credential.Header)
	}
	return []byte(trimmed), true, nil
}

func (r *RunReconciler) mintGCPAccessToken(ctx context.Context, projectID string) (*portalsv1.Secret, error) {
	trimmedProjectID := strings.TrimSpace(projectID)
	if trimmedProjectID == "" {
		return nil, fmt.Errorf("failed to mint gcp access token for host %q header %q: task has no assigned gcp project", gcpAccessTokenHost, gcpAccessTokenHeader)
	}
	minter, err := r.gcpAccessTokenMinter(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to create gcp access token minter for project %q host %q header %q: %s", trimmedProjectID, gcpAccessTokenHost, gcpAccessTokenHeader, redactGCPTokens(err.Error()))
	}
	token, err := minter.MintAccessToken(ctx, trimmedProjectID)
	if err != nil {
		return nil, fmt.Errorf("failed to mint gcp access token for project %q host %q header %q: %s", trimmedProjectID, gcpAccessTokenHost, gcpAccessTokenHeader, redactGCPTokens(err.Error()))
	}
	trimmed := strings.TrimSpace(token.AccessToken)
	if trimmed == "" {
		return nil, fmt.Errorf("failed to mint gcp access token for project %q host %q header %q: token is empty", trimmedProjectID, gcpAccessTokenHost, gcpAccessTokenHeader)
	}
	if !isValidHTTPHeaderValue(trimmed) {
		return nil, fmt.Errorf("invalid gcp access token for project %q host %q header %q: value contains invalid HTTP header characters", trimmedProjectID, gcpAccessTokenHost, gcpAccessTokenHeader)
	}
	expiresAt := token.ExpiresAt
	if expiresAt.IsZero() {
		expiresAt = r.now().Add(defaultGCPAccessTokenLifetime)
	}
	return &portalsv1.Secret{
		Value: []byte(trimmed),
		Metadata: &portalsv1.SecretMetadata{
			ExpiresAt: timestamppb.New(expiresAt.UTC()),
		},
	}, nil
}

func clonePortalSecret(secret *portalsv1.Secret) *portalsv1.Secret {
	if secret == nil {
		return nil
	}
	cloned := &portalsv1.Secret{
		Value: append([]byte(nil), secret.GetValue()...),
	}
	if metadata := secret.GetMetadata(); metadata != nil {
		clonedMetadata := &portalsv1.SecretMetadata{}
		if expiresAt := metadata.GetExpiresAt(); expiresAt != nil {
			clonedMetadata.ExpiresAt = timestamppb.New(expiresAt.AsTime())
		}
		if len(metadata.GetAnnotations()) > 0 {
			clonedMetadata.Annotations = make(map[string]string, len(metadata.GetAnnotations()))
			for key, value := range metadata.GetAnnotations() {
				clonedMetadata.Annotations[key] = value
			}
		}
		cloned.Metadata = clonedMetadata
	}
	return cloned
}

func (r *RunReconciler) prepareServicePortalBinding(
	ctx context.Context,
	run *v1alpha1.Run,
	subject string,
	options ServicePortalOptions,
	requiredResources []v1alpha1.ManifestResource,
	leased *leasedSandboxResources,
) (*portalsv1.EgressPolicy, map[string]*portalsv1.Secret, *ServicePortalModelCredential, error) {
	activeModelCredential, secrets, err := r.resolveServicePortalModelCredential(ctx, run, options)
	if err != nil {
		return nil, nil, activeModelCredential, err
	}

	var leasedResources leasedSandboxResources
	if leased != nil {
		leasedResources = *leased
	}

	var bound leasedSandboxResources
	var mintedGCPToken *portalsv1.Secret
	if resourcesRequire(requiredResources, v1alpha1.ResourceTypeGCPProject) {
		gcpProject := strings.TrimSpace(leasedResources.gcpProject)
		if gcpProject == "" {
			return nil, nil, activeModelCredential, fmt.Errorf("failed to mint gcp access token for %s: no assigned gcp project", subject)
		}
		accessTokenSecret, err := r.mintGCPAccessToken(ctx, gcpProject)
		if err != nil {
			return nil, nil, activeModelCredential, err
		}
		if secrets == nil {
			secrets = make(map[string]*portalsv1.Secret, 2)
		}
		secrets[gcpAccessTokenCredentialName] = accessTokenSecret
		bound.gcpProject = gcpProject
		mintedGCPToken = accessTokenSecret
	}

	if resourcesRequire(requiredResources, v1alpha1.ResourceTypeGKECluster) {
		gkeCluster := strings.TrimSpace(leasedResources.gkeCluster)
		gkeClusterEndpoint := strings.TrimSpace(leasedResources.gkeClusterEndpoint)
		if gkeCluster == "" || gkeClusterEndpoint == "" {
			return nil, nil, activeModelCredential, fmt.Errorf("failed to mint gke access token for %s: no assigned gke cluster", subject)
		}
		entry, parseErr := ParseGKEClusterPoolEntry(gkeCluster)
		if parseErr != nil {
			return nil, nil, activeModelCredential, fmt.Errorf("failed to parse assigned gke cluster for %s: %w", subject, parseErr)
		}
		var gkeToken *portalsv1.Secret
		if bound.gcpProject != "" && bound.gcpProject == entry.Project {
			gkeToken = clonePortalSecret(mintedGCPToken)
		} else {
			gkeToken, err = r.mintGCPAccessToken(ctx, entry.Project)
			if err != nil {
				return nil, nil, activeModelCredential, err
			}
		}
		if secrets == nil {
			secrets = make(map[string]*portalsv1.Secret, 1)
		}
		secrets[gkeAccessTokenCredentialName] = gkeToken
		bound.gkeCluster = gkeCluster
		bound.gkeClusterEndpoint = gkeClusterEndpoint
	}

	r.cfgMu.RLock()
	configuredImageRegistry := r.Config.ImageRegistry
	r.cfgMu.RUnlock()
	policy := buildServicePortalEgressPolicy(withConfiguredImageRegistryHost(options, configuredImageRegistry), run, activeModelCredential, &bound)
	return policy, secrets, activeModelCredential, nil
}

func (r *RunReconciler) servicePortalPolicyForImageBuildPrebuild(run *v1alpha1.Run) *portalsv1.EgressPolicy {
	r.cfgMu.RLock()
	servicePortal := r.Config.ServicePortal
	configuredImageRegistry := strings.TrimSpace(r.Config.ImageRegistry)
	r.cfgMu.RUnlock()
	servicePortal.imageRegistryPush = configuredImageRegistry
	return buildServicePortalEgressPolicy(servicePortal, run, nil, nil)
}

func (r *RunReconciler) servicePortalPolicyForPrebuild(run *v1alpha1.Run) *portalsv1.EgressPolicy {
	r.cfgMu.RLock()
	servicePortal := r.Config.ServicePortal
	configuredImageRegistry := r.Config.ImageRegistry
	r.cfgMu.RUnlock()
	return buildServicePortalEgressPolicy(withConfiguredImageRegistryHost(servicePortal, configuredImageRegistry), run, nil, nil)
}

func withConfiguredImageRegistryHost(options ServicePortalOptions, imageRegistry string) ServicePortalOptions {
	host := imageRegistryHostname(imageRegistry)
	if host == "" {
		return options
	}
	cloned := options
	cloned.AllowedHosts = appendUniqueHostname(cloneStringSlice(options.AllowedHosts), host)
	return cloned
}

func (r *RunReconciler) resolveServicePortalModelCredential(
	ctx context.Context,
	run *v1alpha1.Run,
	options ServicePortalOptions,
) (*ServicePortalModelCredential, map[string]*portalsv1.Secret, error) {
	credential, hasCredential, err := ModelCredentialForModel(run.Spec.Model, options.ModelBaseURL)
	if err != nil {
		return nil, nil, err
	}
	if !hasCredential {
		return nil, nil, nil
	}
	if strings.TrimSpace(options.ModelCacheBackendURL) != "" {
		runName := strings.TrimSpace(run.Name)
		if runName == "" {
			return &credential, nil, fmt.Errorf("cannot build service portal model cache token for host %q header %q: run name is empty", credential.Host, credential.Header)
		}
		runToken := modelcache.FormatRunToken(runName)
		if !isValidHTTPHeaderValue(runToken) {
			return &credential, nil, fmt.Errorf("invalid service portal model cache token for host %q header %q: value contains invalid HTTP header characters", credential.Host, credential.Header)
		}
		return &credential, map[string]*portalsv1.Secret{
			credential.CredentialName: {Value: []byte(runToken)},
		}, nil
	}
	secretValue, found, err := r.readControllerModelCredential(ctx, credential)
	if err != nil {
		return &credential, nil, err
	}
	if !found {
		return nil, nil, nil
	}
	return &credential, map[string]*portalsv1.Secret{
		credential.CredentialName: {Value: secretValue},
	}, nil
}

func (r *RunReconciler) servicePortalPolicy() *portalsv1.EgressPolicy {
	r.cfgMu.RLock()
	servicePortal := r.Config.ServicePortal
	r.cfgMu.RUnlock()
	return buildServicePortalEgressPolicy(servicePortal, nil, nil, nil)
}

// ServicePortalModelBaseURL returns the active servicePortalModelBaseURL override.
func (r *RunReconciler) ServicePortalModelBaseURL() string {
	return r.servicePortalModelBaseURL()
}

func (r *RunReconciler) servicePortalModelBaseURL() string {
	r.cfgMu.RLock()
	modelBaseURL := r.Config.ServicePortal.ModelBaseURL
	r.cfgMu.RUnlock()
	return modelBaseURL
}

func (r *RunReconciler) bindServicePortalPolicy(
	ctx context.Context,
	podUID string,
	policy *portalsv1.EgressPolicy,
	secrets map[string]*portalsv1.Secret,
	modelCredential *ServicePortalModelCredential,
) error {
	if policy == nil {
		policy = r.servicePortalPolicy()
	}
	request := &portalsv1.BindRequest{
		PodUid:  podUID,
		Policy:  policy,
		Secrets: secrets,
		Wait:    true,
	}
	if err := r.ServicePortalClient.Bind(ctx, request); err != nil {
		message := redactPortalSecrets(err.Error(), secrets)
		if modelCredential != nil {
			return fmt.Errorf("service portal bind failed for host %q header %q: %s", modelCredential.Host, modelCredential.Header, message)
		}
		return fmt.Errorf("service portal bind failed: %s", message)
	}
	return nil
}

func (r *RunReconciler) servicePortalBindTimeout() time.Duration {
	if r.ServicePortalBindTimeout > 0 {
		return r.ServicePortalBindTimeout
	}
	return DefaultServicePortalBindTimeout
}

func (r *RunReconciler) servicePortalTokenRefreshLeadTime() time.Duration {
	if r.ServicePortalTokenRefreshLeadTime > 0 {
		return r.ServicePortalTokenRefreshLeadTime
	}
	return defaultServicePortalTokenRefreshLeadTime
}

func requiredServicePortalOAuthSecretNames(requiredResources []v1alpha1.ManifestResource) []string {
	var names []string
	if resourcesRequire(requiredResources, v1alpha1.ResourceTypeGCPProject) {
		names = append(names, gcpAccessTokenCredentialName)
	}
	if resourcesRequire(requiredResources, v1alpha1.ResourceTypeGKECluster) {
		names = append(names, gkeAccessTokenCredentialName)
	}
	return names
}

func taskRequiredServicePortalOAuthSecretNames(manifestTask *v1alpha1.ManifestEval) []string {
	if manifestTask == nil {
		return nil
	}
	return requiredServicePortalOAuthSecretNames(manifestTask.Resources)
}

func earliestSecretMetadataExpiresAt(
	metadata map[string]*portalsv1.SecretMetadata,
	secretNames []string,
) (time.Time, bool) {
	if len(secretNames) == 0 {
		return time.Time{}, false
	}
	var earliest time.Time
	for _, name := range secretNames {
		secretMetadata, ok := metadata[name]
		if !ok || secretMetadata == nil || secretMetadata.GetExpiresAt() == nil {
			return time.Time{}, false
		}
		expiresAt := secretMetadata.GetExpiresAt().AsTime()
		if expiresAt.IsZero() {
			return time.Time{}, false
		}
		if earliest.IsZero() || expiresAt.Before(earliest) {
			earliest = expiresAt
		}
	}
	return earliest, !earliest.IsZero()
}

func earliestBoundSecretExpiresAt(
	secrets map[string]*portalsv1.Secret,
	secretNames []string,
) (time.Time, bool) {
	if len(secretNames) == 0 {
		return time.Time{}, false
	}
	var earliest time.Time
	for _, name := range secretNames {
		secret, ok := secrets[name]
		if !ok || secret == nil || secret.GetMetadata() == nil || secret.GetMetadata().GetExpiresAt() == nil {
			return time.Time{}, false
		}
		expiresAt := secret.GetMetadata().GetExpiresAt().AsTime()
		if expiresAt.IsZero() {
			return time.Time{}, false
		}
		if earliest.IsZero() || expiresAt.Before(earliest) {
			earliest = expiresAt
		}
	}
	return earliest, !earliest.IsZero()
}

// needsServicePortalTokenRefresh reports whether a pod's short-lived OAuth2 secret is missing
// expiration metadata or is within leadTime of expiring.
func needsServicePortalTokenRefresh(
	expiresAt time.Time,
	now time.Time,
	leadTime time.Duration,
) bool {
	if expiresAt.IsZero() {
		return true
	}
	return !now.Before(expiresAt.Add(-leadTime))
}

func servicePortalTokenRefreshDelay(
	expiresAt time.Time,
	now time.Time,
	leadTime time.Duration,
) (time.Duration, bool) {
	if expiresAt.IsZero() {
		return 0, false
	}
	remaining := expiresAt.Add(-leadTime).Sub(now)
	if remaining <= 0 {
		remaining = time.Second
	}
	return remaining, true
}

func (r *RunReconciler) inspectServicePortalOAuthTokenExpiry(
	ctx context.Context,
	run *v1alpha1.Run,
	podUID string,
	requiredSecretNames []string,
) (time.Time, bool, error) {
	if len(requiredSecretNames) == 0 {
		return time.Time{}, false, nil
	}
	getContext, getCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.servicePortalBindTimeout())
	defer getCancel()
	response, err := r.ServicePortalClient.Get(getContext, podUID)
	if err != nil {
		return time.Time{}, false, fmt.Errorf("service portal get failed: %w", err)
	}
	if response == nil || !response.GetBound() {
		return time.Time{}, true, nil
	}
	earliestExpiresAt, ok := earliestSecretMetadataExpiresAt(response.GetSecretMetadata(), requiredSecretNames)
	if !ok {
		return time.Time{}, true, nil
	}
	if needsServicePortalTokenRefresh(earliestExpiresAt, r.now(), r.servicePortalTokenRefreshLeadTime()) {
		return earliestExpiresAt, true, nil
	}
	return earliestExpiresAt, false, nil
}

func (r *RunReconciler) isServicePortalPolicyPresent(
	ctx context.Context,
	run *v1alpha1.Run,
	podUID string,
) (bool, error) {
	getContext, getCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.servicePortalBindTimeout())
	defer getCancel()
	response, err := r.ServicePortalClient.Get(getContext, podUID)
	if err != nil {
		return false, fmt.Errorf("service portal get failed: %w", err)
	}
	return response != nil && response.GetBound(), nil
}

// isServicePortalPodBound reports whether the given pod UID matches the CRD-persisted bound pod UID.
func isServicePortalPodBound(boundPodUID string, pod *corev1.Pod) bool {
	return pod != nil && pod.UID != "" && boundPodUID == string(pod.UID)
}

// isPodReadyForServicePortalBind reports whether the pod has a UID and has been scheduled
// to a node. service-portal-controller resolves pods by Spec.NodeName and portal-node-agent
// supports pre-binding by pod UID before RunPodSandbox / PodIP assignment, allowing policies
// to be synced before init containers (such as checkout-repo) execute.
func isPodReadyForServicePortalBind(pod *corev1.Pod) bool {
	return pod != nil && pod.UID != "" && pod.Spec.NodeName != ""
}
