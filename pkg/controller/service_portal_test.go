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
	"errors"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/gke-labs/eval-runner/pkg/modelcache"
	"github.com/gke-labs/eval-runner/pkg/registryportal"
	portalsv1 "github.com/gke-labs/service-portals/pkg/portals/v1"
	"golang.org/x/oauth2"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestBuildServicePortalEgressPolicy(t *testing.T) {
	testCases := []struct {
		name           string
		options        ServicePortalOptions
		wantHTTPHosts  []string
		wantHTTPSHosts []string
	}{
		{
			name:           "empty hosts produces empty policy",
			options:        ServicePortalOptions{},
			wantHTTPHosts:  nil,
			wantHTTPSHosts: nil,
		},
		{
			name: "only https hosts produces https rule only",
			options: ServicePortalOptions{
				AllowedHosts: []string{"*.googleapis.com", "github.com"},
			},
			wantHTTPHosts:  nil,
			wantHTTPSHosts: []string{"*.googleapis.com", "github.com"},
		},
		{
			name: "only http hosts produces http rule only",
			options: ServicePortalOptions{
				AllowedHTTPHosts: []string{"deb.debian.org", "archive.ubuntu.com"},
			},
			wantHTTPHosts:  []string{"deb.debian.org", "archive.ubuntu.com"},
			wantHTTPSHosts: nil,
		},
		{
			name: "both http and https hosts configure their respective rules",
			options: ServicePortalOptions{
				AllowedHosts:     []string{"*.googleapis.com", "github.com"},
				AllowedHTTPHosts: []string{"deb.debian.org", "archive.ubuntu.com"},
			},
			wantHTTPHosts:  []string{"deb.debian.org", "archive.ubuntu.com"},
			wantHTTPSHosts: []string{"*.googleapis.com", "github.com"},
		},
		{
			name: "defaults produce package mirrors for http and all default hosts for https",
			options: ServicePortalOptions{
				AllowedHosts:     DefaultServicePortalAllowedHosts,
				AllowedHTTPHosts: DefaultServicePortalAllowedHTTPHosts,
			},
			wantHTTPHosts:  DefaultServicePortalAllowedHTTPHosts,
			wantHTTPSHosts: DefaultServicePortalAllowedHosts,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			policy := buildServicePortalEgressPolicy(tc.options, nil, nil, nil)
			if err := policy.Validate(); err != nil {
				t.Fatalf("policy failed validation: %v", err)
			}
			var gotHTTPHosts []string
			var gotHTTPSHosts []string
			for _, rule := range policy.GetRules() {
				if rule.GetHttp() != nil {
					gotHTTPHosts = rule.GetHttp().GetHostnames()
				}
				if rule.GetHttps() != nil {
					gotHTTPSHosts = rule.GetHttps().GetHostnames()
				}
			}
			if !reflect.DeepEqual(gotHTTPHosts, tc.wantHTTPHosts) {
				t.Errorf("got HTTP hostnames %v, want %v", gotHTTPHosts, tc.wantHTTPHosts)
			}
			if !reflect.DeepEqual(gotHTTPSHosts, tc.wantHTTPSHosts) {
				t.Errorf("got HTTPS hostnames %v, want %v", gotHTTPSHosts, tc.wantHTTPSHosts)
			}
		})
	}
}

func TestBuildServicePortalEgressPolicy_GoProxyServicePortal(t *testing.T) {
	const defaultGoProxyBackendURL = "http://goproxy-service-portal.eval-runner-service-portals.svc:8080"

	t.Run("enabled with default namespace forwards proxy.golang.org when not in AllowedHosts", func(t *testing.T) {
		options := ServicePortalOptions{
			AllowedHosts:                []string{"github.com", "*.googleapis.com"},
			GoproxyServicePortalEnabled: true,
		}
		policy := buildServicePortalEgressPolicy(options, nil, nil, nil)
		if err := policy.Validate(); err != nil {
			t.Fatalf("policy failed validation: %v", err)
		}

		goProxyRule := policy.Match(portalsv1.ProtocolHTTPS, "proxy.golang.org", 443)
		if goProxyRule == nil || goProxyRule.GetHttps() == nil {
			t.Fatalf("expected HTTPS rule matching proxy.golang.org, got %v", goProxyRule)
		}
		if got := goProxyRule.GetHttps().GetEffects().GetBackendUrl(); got != defaultGoProxyBackendURL {
			t.Fatalf("got BackendUrl=%q, want %q", got, defaultGoProxyBackendURL)
		}

		githubRule := policy.Match(portalsv1.ProtocolHTTPS, "github.com", 443)
		if githubRule == nil || githubRule.GetHttps() == nil {
			t.Fatalf("expected HTTPS rule matching github.com, got %v", githubRule)
		}
		if got := githubRule.GetHttps().GetEffects().GetBackendUrl(); got != "" {
			t.Fatalf("expected github.com rule without BackendUrl, got %q", got)
		}
	})

	t.Run("enabled deduplicates proxy.golang.org from AllowedHosts without validation ties", func(t *testing.T) {
		testCases := []struct {
			name         string
			allowedHosts []string
		}{
			{
				name:         "mixed with other allowed hosts",
				allowedHosts: []string{"github.com", "proxy.golang.org", "*.googleapis.com"},
			},
			{
				name:         "uppercase with trailing dot",
				allowedHosts: []string{"github.com", "PROXY.GOLANG.ORG."},
			},
			{
				name:         "only host in AllowedHosts",
				allowedHosts: []string{"proxy.golang.org"},
			},
			{
				name:         "empty AllowedHosts",
				allowedHosts: nil,
			},
		}

		for _, testCase := range testCases {
			t.Run(testCase.name, func(t *testing.T) {
				options := ServicePortalOptions{
					AllowedHosts:                testCase.allowedHosts,
					GoproxyServicePortalEnabled: true,
				}
				policy := buildServicePortalEgressPolicy(options, nil, nil, nil)
				if err := policy.Validate(); err != nil {
					t.Fatalf("policy failed validation: %v", err)
				}
				goProxyRule := policy.Match(portalsv1.ProtocolHTTPS, "proxy.golang.org", 443)
				if goProxyRule == nil || goProxyRule.GetHttps() == nil {
					t.Fatalf("expected HTTPS rule matching proxy.golang.org, got %v", goProxyRule)
				}
				if got := goProxyRule.GetHttps().GetEffects().GetBackendUrl(); got != defaultGoProxyBackendURL {
					t.Fatalf("got BackendUrl=%q, want %q", got, defaultGoProxyBackendURL)
				}
			})
		}
	})

	t.Run("enabled respects custom ServicePortalsNamespace", func(t *testing.T) {
		options := ServicePortalOptions{
			AllowedHosts:                []string{"github.com", "proxy.golang.org"},
			GoproxyServicePortalEnabled: true,
			ServicePortalsNamespace:     "custom-service-portals",
		}
		policy := buildServicePortalEgressPolicy(options, nil, nil, nil)
		if err := policy.Validate(); err != nil {
			t.Fatalf("policy failed validation: %v", err)
		}

		wantBackendURL := "http://goproxy-service-portal.custom-service-portals.svc:8080"
		goProxyRule := policy.Match(portalsv1.ProtocolHTTPS, "proxy.golang.org", 443)
		if goProxyRule == nil || goProxyRule.GetHttps() == nil {
			t.Fatalf("expected HTTPS rule matching proxy.golang.org, got %v", goProxyRule)
		}
		if got := goProxyRule.GetHttps().GetEffects().GetBackendUrl(); got != wantBackendURL {
			t.Fatalf("got BackendUrl=%q, want %q", got, wantBackendURL)
		}
	})

	t.Run("disabled leaves behavior unchanged", func(t *testing.T) {
		optionsWithHost := ServicePortalOptions{
			AllowedHosts:                []string{"github.com", "proxy.golang.org"},
			GoproxyServicePortalEnabled: false,
		}
		policyWithHost := buildServicePortalEgressPolicy(optionsWithHost, nil, nil, nil)
		if err := policyWithHost.Validate(); err != nil {
			t.Fatalf("policy failed validation: %v", err)
		}
		goProxyRule := policyWithHost.Match(portalsv1.ProtocolHTTPS, "proxy.golang.org", 443)
		if goProxyRule == nil || goProxyRule.GetHttps() == nil {
			t.Fatalf("expected plain HTTPS rule matching proxy.golang.org, got %v", goProxyRule)
		}
		if goProxyRule.GetHttps().GetEffects() != nil {
			t.Fatalf("expected no effects when GoproxyServicePortalEnabled is false, got %+v", goProxyRule.GetHttps().GetEffects())
		}

		optionsWithoutHost := ServicePortalOptions{
			AllowedHosts:                []string{"github.com"},
			GoproxyServicePortalEnabled: false,
		}
		policyWithoutHost := buildServicePortalEgressPolicy(optionsWithoutHost, nil, nil, nil)
		if err := policyWithoutHost.Validate(); err != nil {
			t.Fatalf("policy failed validation: %v", err)
		}
		if matched := policyWithoutHost.Match(portalsv1.ProtocolHTTPS, "proxy.golang.org", 443); matched != nil {
			t.Fatalf("expected proxy.golang.org not to match when absent from AllowedHosts and disabled, got %v", matched)
		}
	})

	t.Run("coexists with model credential and GCP access token rules", func(t *testing.T) {
		credential, ok, err := ModelCredentialForModel("google/gemini-2.5-flash", "")
		if err != nil || !ok {
			t.Fatalf("ModelCredentialForModel failed: ok=%v err=%v", ok, err)
		}
		options := ServicePortalOptions{
			AllowedHosts:                append([]string{"proxy.golang.org"}, DefaultServicePortalAllowedHosts...),
			AllowedHTTPHosts:            DefaultServicePortalAllowedHTTPHosts,
			GoproxyServicePortalEnabled: true,
			ServicePortalsNamespace:     "eval-runner-service-portals",
		}
		policy := buildServicePortalEgressPolicy(options, nil, &credential, &leasedSandboxResources{
			gcpProject: "eval-proj-1",
		})
		if err := policy.Validate(); err != nil {
			t.Fatalf("policy failed validation: %v", err)
		}

		goProxyRule := policy.Match(portalsv1.ProtocolHTTPS, "proxy.golang.org", 443)
		if got := goProxyRule.GetHttps().GetEffects().GetBackendUrl(); got != defaultGoProxyBackendURL {
			t.Fatalf("got BackendUrl=%q, want %q", got, defaultGoProxyBackendURL)
		}
		modelRule := policy.Match(portalsv1.ProtocolHTTPS, "generativelanguage.googleapis.com", 443)
		if modelRule == nil || len(modelRule.GetHttps().GetEffects().GetReplaceHeaders()) != 1 {
			t.Fatalf("expected model credential rule, got %v", modelRule)
		}
		gcpRule := policy.Match(portalsv1.ProtocolHTTPS, "storage.googleapis.com", 443)
		if gcpRule == nil || len(gcpRule.GetHttps().GetEffects().GetReplaceHeaders()) != 1 {
			t.Fatalf("expected GCP credential rule, got %v", gcpRule)
		}
	})
}

func TestServicePortalOptions_RegistryServicePortalHost(t *testing.T) {
	const repoKey = "gke-labs_kube-agents"
	defaultHost := registryportal.ServiceHost(repoKey, DefaultServicePortalsNamespace)
	customHost := registryportal.ServiceHost(repoKey, "custom-service-portals")

	testCases := []struct {
		name     string
		options  ServicePortalOptions
		repoKey  string
		wantHost string
	}{
		{
			name:     "disabled returns empty string",
			options:  ServicePortalOptions{RegistryServicePortalEnabled: false},
			repoKey:  repoKey,
			wantHost: "",
		},
		{
			name:     "empty repo key returns empty string",
			options:  ServicePortalOptions{RegistryServicePortalEnabled: true},
			repoKey:  "",
			wantHost: "",
		},
		{
			name:     "enabled with empty namespace uses default namespace",
			options:  ServicePortalOptions{RegistryServicePortalEnabled: true},
			repoKey:  repoKey,
			wantHost: defaultHost,
		},
		{
			name: "enabled with whitespace namespace uses default namespace",
			options: ServicePortalOptions{
				RegistryServicePortalEnabled: true,
				ServicePortalsNamespace:      "   ",
			},
			repoKey:  repoKey,
			wantHost: defaultHost,
		},
		{
			name: "enabled with custom namespace trims whitespace",
			options: ServicePortalOptions{
				RegistryServicePortalEnabled: true,
				ServicePortalsNamespace:      " custom-service-portals ",
			},
			repoKey:  repoKey,
			wantHost: customHost,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			if got := testCase.options.RegistryServicePortalHostForRepoKey(testCase.repoKey); got != testCase.wantHost {
				t.Errorf("RegistryServicePortalHostForRepoKey(%q) = %q, want %q", testCase.repoKey, got, testCase.wantHost)
			}
		})
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Labels: map[string]string{
				consumer.LabelTargetRepo: repoKey,
				consumer.LabelRepo:       "fork_kube-agents",
			},
		},
		Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/fork/kube-agents.git"}},
	}
	options := ServicePortalOptions{RegistryServicePortalEnabled: true}
	if got := options.RegistryServicePortalHostForRun(run); got != defaultHost {
		t.Errorf("RegistryServicePortalHostForRun(fork PR) = %q, want %q", got, defaultHost)
	}
	if got := options.RegistryServicePortalHostForRun(nil); got != "" {
		t.Errorf("RegistryServicePortalHostForRun(nil) = %q, want empty", got)
	}
}

func TestBuildServicePortalEgressPolicy_RegistryServicePortal(t *testing.T) {
	const repoAKey = "gke-labs_repo-a"
	const repoBKey = "gke-labs_repo-b"
	repoARun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Labels: map[string]string{consumer.LabelTargetRepo: repoAKey},
		},
	}
	repoAHost := registryportal.ServiceHost(repoAKey, DefaultServicePortalsNamespace)
	repoBHost := registryportal.ServiceHost(repoBKey, DefaultServicePortalsNamespace)
	repoABackend := registryportal.BackendURL(repoAKey, DefaultServicePortalsNamespace)

	t.Run("isolates repo A from repo B while keeping ocicache shared", func(t *testing.T) {
		options := ServicePortalOptions{
			AllowedHosts:                 []string{"github.com", "*.googleapis.com"},
			AllowedHTTPHosts:             []string{"deb.debian.org"},
			RegistryServicePortalEnabled: true,
			OCICacheServicePortalEnabled: true,
		}
		policy := buildServicePortalEgressPolicy(options, repoARun, nil, nil)
		if err := policy.Validate(); err != nil {
			t.Fatalf("policy failed validation: %v", err)
		}

		registryRule := policy.Match(portalsv1.ProtocolHTTPS, repoAHost, 443)
		if registryRule == nil || registryRule.GetHttps() == nil {
			t.Fatalf("expected HTTPS rule matching %s:443, got %v", repoAHost, registryRule)
		}
		if gotBackendURL := registryRule.GetHttps().GetEffects().GetBackendUrl(); gotBackendURL != repoABackend {
			t.Fatalf("got BackendUrl %q, want %q", gotBackendURL, repoABackend)
		}
		// Repo A sandbox MUST NOT be able to reach repo B's registry or a legacy shared registry.
		if matchedRepoB := policy.Match(portalsv1.ProtocolHTTPS, repoBHost, 443); matchedRepoB != nil {
			t.Fatalf("expected repo B registry %s:443 to be denied for repo A, got %v", repoBHost, matchedRepoB)
		}
		if matchedShared := policy.Match(portalsv1.ProtocolHTTPS, "registry-service-portal.eval-runner-service-portals.svc", 443); matchedShared != nil {
			t.Fatalf("expected legacy shared registry not to match, got %v", matchedShared)
		}
		if matchedHTTP := policy.Match(portalsv1.ProtocolHTTP, repoAHost, 5000); matchedHTTP != nil {
			t.Fatalf("expected plain HTTP %s:5000 not to match, got %v", repoAHost, matchedHTTP)
		}
		// Upstream base-image caching via ocicache-service-portal remains shared across repos.
		ociCacheRule := policy.Match(portalsv1.ProtocolHTTPS, "ghcr.io", 443)
		if ociCacheRule == nil || ociCacheRule.GetHttps().GetEffects().GetBackendUrl() != "http://ocicache-service-portal.eval-runner-service-portals.svc:8080" {
			t.Fatalf("expected shared ocicache rule for ghcr.io, got %v", ociCacheRule)
		}
	})

	t.Run("enabled deduplicates registry host from AllowedHosts without validation ties", func(t *testing.T) {
		testCases := []struct {
			name         string
			allowedHosts []string
		}{
			{
				name:         "mixed with other allowed hosts",
				allowedHosts: []string{"github.com", repoAHost, "*.googleapis.com"},
			},
			{
				name:         "uppercase with trailing dot",
				allowedHosts: []string{"github.com", strings.ToUpper(repoAHost) + "."},
			},
			{
				name:         "only host in AllowedHosts",
				allowedHosts: []string{repoAHost},
			},
			{
				name:         "empty AllowedHosts",
				allowedHosts: nil,
			},
		}

		for _, testCase := range testCases {
			t.Run(testCase.name, func(t *testing.T) {
				options := ServicePortalOptions{
					AllowedHosts:                 testCase.allowedHosts,
					RegistryServicePortalEnabled: true,
				}
				policy := buildServicePortalEgressPolicy(options, repoARun, nil, nil)
				if err := policy.Validate(); err != nil {
					t.Fatalf("policy failed validation: %v", err)
				}
				registryRule := policy.Match(portalsv1.ProtocolHTTPS, repoAHost, 443)
				if registryRule == nil || registryRule.GetHttps().GetEffects().GetBackendUrl() != repoABackend {
					t.Fatalf("expected BackendUrl %q, got %v", repoABackend, registryRule)
				}
			})
		}
	})

	t.Run("enabled respects custom ServicePortalsNamespace", func(t *testing.T) {
		options := ServicePortalOptions{
			AllowedHosts:                 []string{"github.com"},
			RegistryServicePortalEnabled: true,
			ServicePortalsNamespace:      "custom-service-portals",
		}
		policy := buildServicePortalEgressPolicy(options, repoARun, nil, nil)
		if err := policy.Validate(); err != nil {
			t.Fatalf("policy failed validation: %v", err)
		}

		wantHost := registryportal.ServiceHost(repoAKey, "custom-service-portals")
		wantBackendURL := registryportal.BackendURL(repoAKey, "custom-service-portals")
		registryRule := policy.Match(portalsv1.ProtocolHTTPS, wantHost, 443)
		if registryRule == nil || registryRule.GetHttps() == nil {
			t.Fatalf("expected HTTPS rule matching %s:443, got %v", wantHost, registryRule)
		}
		if gotBackendURL := registryRule.GetHttps().GetEffects().GetBackendUrl(); gotBackendURL != wantBackendURL {
			t.Fatalf("got BackendUrl %q, want %q", gotBackendURL, wantBackendURL)
		}
		if matchedDefault := policy.Match(portalsv1.ProtocolHTTPS, repoAHost, 443); matchedDefault != nil {
			t.Fatalf("expected default namespace host %s not to match when custom namespace is set, got %v", repoAHost, matchedDefault)
		}
	})

	t.Run("disabled or unbound fails closed without registry forwarding rule", func(t *testing.T) {
		disabledOptions := ServicePortalOptions{
			AllowedHosts:                 DefaultServicePortalAllowedHosts,
			AllowedHTTPHosts:             DefaultServicePortalAllowedHTTPHosts,
			RegistryServicePortalEnabled: false,
		}
		disabledPolicy := buildServicePortalEgressPolicy(disabledOptions, repoARun, nil, nil)
		if err := disabledPolicy.Validate(); err != nil {
			t.Fatalf("policy failed validation: %v", err)
		}
		if matched := disabledPolicy.Match(portalsv1.ProtocolHTTPS, repoAHost, 443); matched != nil {
			t.Fatalf("expected %s:443 not to match when disabled, got %v", repoAHost, matched)
		}

		enabledWithoutBinding := ServicePortalOptions{
			AllowedHosts:                 DefaultServicePortalAllowedHosts,
			AllowedHTTPHosts:             DefaultServicePortalAllowedHTTPHosts,
			RegistryServicePortalEnabled: true,
		}
		unboundPolicy := buildServicePortalEgressPolicy(enabledWithoutBinding, nil, nil, nil)
		if err := unboundPolicy.Validate(); err != nil {
			t.Fatalf("unbound policy failed validation: %v", err)
		}
		if matched := unboundPolicy.Match(portalsv1.ProtocolHTTPS, repoAHost, 443); matched != nil {
			t.Fatalf("expected %s:443 not to match when no repository binding is supplied, got %v", repoAHost, matched)
		}
	})

	t.Run("coexists with goproxy, model credential, and GCP access token rules", func(t *testing.T) {
		credential, ok, err := ModelCredentialForModel("google/gemini-2.5-flash", "")
		if err != nil || !ok {
			t.Fatalf("ModelCredentialForModel failed: ok=%v err=%v", ok, err)
		}
		options := ServicePortalOptions{
			AllowedHosts:                 append([]string{"proxy.golang.org", repoAHost}, DefaultServicePortalAllowedHosts...),
			AllowedHTTPHosts:             DefaultServicePortalAllowedHTTPHosts,
			GoproxyServicePortalEnabled:  true,
			RegistryServicePortalEnabled: true,
			ServicePortalsNamespace:      "eval-runner-service-portals",
		}
		policy := buildServicePortalEgressPolicy(options, repoARun, &credential, &leasedSandboxResources{
			gcpProject: "eval-proj-1",
		})
		if err := policy.Validate(); err != nil {
			t.Fatalf("policy failed validation: %v", err)
		}

		registryRule := policy.Match(portalsv1.ProtocolHTTPS, repoAHost, 443)
		if registryRule == nil || registryRule.GetHttps().GetEffects().GetBackendUrl() != repoABackend {
			t.Fatalf("expected HTTPS registry rule with BackendUrl %q, got %v", repoABackend, registryRule)
		}
		goProxyRule := policy.Match(portalsv1.ProtocolHTTPS, "proxy.golang.org", 443)
		if goProxyRule == nil || goProxyRule.GetHttps().GetEffects().GetBackendUrl() == "" {
			t.Fatalf("expected Go proxy rule with BackendUrl, got %v", goProxyRule)
		}
		modelRule := policy.Match(portalsv1.ProtocolHTTPS, "generativelanguage.googleapis.com", 443)
		if modelRule == nil || len(modelRule.GetHttps().GetEffects().GetReplaceHeaders()) != 1 {
			t.Fatalf("expected model credential rule, got %v", modelRule)
		}
		gcpRule := policy.Match(portalsv1.ProtocolHTTPS, "storage.googleapis.com", 443)
		if gcpRule == nil || len(gcpRule.GetHttps().GetEffects().GetReplaceHeaders()) != 1 {
			t.Fatalf("expected GCP credential rule, got %v", gcpRule)
		}
	})
}

func assertPassthroughRuleExcludesHostnames(t *testing.T, policy *portalsv1.EgressPolicy, protocol portalsv1.Protocol, excludedHostnames []string) {
	t.Helper()
	excludedSet := make(map[string]struct{}, len(excludedHostnames))
	for _, hostname := range excludedHostnames {
		excludedSet[strings.TrimSuffix(strings.ToLower(strings.TrimSpace(hostname)), ".")] = struct{}{}
	}
	for _, rule := range policy.GetRules() {
		if protocol == portalsv1.ProtocolHTTP && rule.GetHttp() != nil && rule.GetHttp().GetEffects() == nil {
			for _, hostname := range rule.GetHttp().GetHostnames() {
				normalized := strings.TrimSuffix(strings.ToLower(strings.TrimSpace(hostname)), ".")
				if _, forbidden := excludedSet[normalized]; forbidden {
					t.Errorf("passthrough HTTP rule unexpectedly contains cached hostname %q", hostname)
				}
			}
		}
		if protocol == portalsv1.ProtocolHTTPS && rule.GetHttps() != nil && rule.GetHttps().GetEffects() == nil {
			for _, hostname := range rule.GetHttps().GetHostnames() {
				normalized := strings.TrimSuffix(strings.ToLower(strings.TrimSpace(hostname)), ".")
				if _, forbidden := excludedSet[normalized]; forbidden {
					t.Errorf("passthrough HTTPS rule unexpectedly contains cached hostname %q", hostname)
				}
			}
		}
	}
}

func TestBuildServicePortalEgressPolicy_HTTPCacheServicePortal(t *testing.T) {
	const defaultHTTPCacheBackendURL = "http://httpcache-service-portal.eval-runner-service-portals.svc:8080"

	expectedHTTPSHostnames := []string{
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
	expectedHTTPHostnames := []string{
		"deb.debian.org",
		"security.debian.org",
		"archive.ubuntu.com",
		"security.ubuntu.com",
	}
	httpsOnlyHostnames := []string{
		"dl.k8s.io",
		"get.helm.sh",
		"astral.sh",
		"pypi.org",
		"files.pythonhosted.org",
	}

	t.Run("disabled produces no extra httpcache rules", func(t *testing.T) {
		options := ServicePortalOptions{
			AllowedHosts:                  DefaultServicePortalAllowedHosts,
			AllowedHTTPHosts:              DefaultServicePortalAllowedHTTPHosts,
			HTTPCacheServicePortalEnabled: false,
		}
		policy := buildServicePortalEgressPolicy(options, nil, nil, nil)
		if err := policy.Validate(); err != nil {
			t.Fatalf("policy failed validation: %v", err)
		}
		if len(policy.GetRules()) != 2 {
			t.Fatalf("got %d rules, want 2 passthrough rules when disabled", len(policy.GetRules()))
		}
		for _, hostname := range []string{"deb.debian.org", "pypi.org", "github.com"} {
			matchedHTTPS := policy.Match(portalsv1.ProtocolHTTPS, hostname, 443)
			if matchedHTTPS == nil || matchedHTTPS.GetHttps() == nil {
				t.Fatalf("expected passthrough HTTPS rule for %s, got %v", hostname, matchedHTTPS)
			}
			if matchedHTTPS.GetHttps().GetEffects() != nil {
				t.Fatalf("expected no effects for HTTPS %s when disabled, got %+v", hostname, matchedHTTPS.GetHttps().GetEffects())
			}
		}
		for _, hostname := range expectedHTTPHostnames {
			matchedHTTP := policy.Match(portalsv1.ProtocolHTTP, hostname, 80)
			if matchedHTTP == nil || matchedHTTP.GetHttp() == nil {
				t.Fatalf("expected passthrough HTTP rule for %s, got %v", hostname, matchedHTTP)
			}
			if matchedHTTP.GetHttp().GetEffects() != nil {
				t.Fatalf("expected no effects for HTTP %s when disabled, got %+v", hostname, matchedHTTP.GetHttp().GetEffects())
			}
		}
		for _, hostname := range []string{"dl.k8s.io", "get.helm.sh"} {
			if matched := policy.Match(portalsv1.ProtocolHTTPS, hostname, 443); matched != nil {
				t.Fatalf("expected %s not to match when disabled and absent from AllowedHosts, got %v", hostname, matched)
			}
		}
	})

	t.Run("enabled routes HTTPS and APT HTTP hostnames and leaves github.com passthrough", func(t *testing.T) {
		options := ServicePortalOptions{
			AllowedHosts:                  DefaultServicePortalAllowedHosts,
			AllowedHTTPHosts:              DefaultServicePortalAllowedHTTPHosts,
			HTTPCacheServicePortalEnabled: true,
		}
		policy := buildServicePortalEgressPolicy(options, nil, nil, nil)
		if err := policy.Validate(); err != nil {
			t.Fatalf("policy failed validation: %v", err)
		}

		assertPassthroughRuleExcludesHostnames(t, policy, portalsv1.ProtocolHTTPS, expectedHTTPSHostnames)
		assertPassthroughRuleExcludesHostnames(t, policy, portalsv1.ProtocolHTTP, expectedHTTPHostnames)

		for _, hostname := range expectedHTTPSHostnames {
			matched := policy.Match(portalsv1.ProtocolHTTPS, hostname, 443)
			if matched == nil || matched.GetHttps() == nil {
				t.Fatalf("expected HTTPS rule matching %s, got %v", hostname, matched)
			}
			if gotBackendURL := matched.GetHttps().GetEffects().GetBackendUrl(); gotBackendURL != defaultHTTPCacheBackendURL {
				t.Fatalf("HTTPS %s BackendUrl = %q, want %q", hostname, gotBackendURL, defaultHTTPCacheBackendURL)
			}
		}

		for _, hostname := range expectedHTTPHostnames {
			matched := policy.Match(portalsv1.ProtocolHTTP, hostname, 80)
			if matched == nil || matched.GetHttp() == nil {
				t.Fatalf("expected HTTP rule matching %s, got %v", hostname, matched)
			}
			if gotBackendURL := matched.GetHttp().GetEffects().GetBackendUrl(); gotBackendURL != defaultHTTPCacheBackendURL {
				t.Fatalf("HTTP %s BackendUrl = %q, want %q", hostname, gotBackendURL, defaultHTTPCacheBackendURL)
			}
		}

		for _, hostname := range httpsOnlyHostnames {
			if matched := policy.Match(portalsv1.ProtocolHTTP, hostname, 80); matched != nil {
				t.Fatalf("expected plain HTTP %s:80 not to match, got %v", hostname, matched)
			}
		}

		githubRule := policy.Match(portalsv1.ProtocolHTTPS, "github.com", 443)
		if githubRule == nil || githubRule.GetHttps() == nil {
			t.Fatalf("expected HTTPS rule matching github.com, got %v", githubRule)
		}
		if gotBackendURL := githubRule.GetHttps().GetEffects().GetBackendUrl(); gotBackendURL != "" {
			t.Fatalf("expected github.com not to route through httpcache, got BackendUrl %q", gotBackendURL)
		}
		if matchedHTTPGitHub := policy.Match(portalsv1.ProtocolHTTP, "github.com", 80); matchedHTTPGitHub != nil {
			t.Fatalf("expected plain HTTP github.com:80 not to match, got %v", matchedHTTPGitHub)
		}
	})

	t.Run("enabled deduplicates normalized hostnames from AllowedHosts and AllowedHTTPHosts", func(t *testing.T) {
		testCases := []struct {
			name             string
			allowedHosts     []string
			allowedHTTPHosts []string
		}{
			{
				name:             "uppercase with trailing dots",
				allowedHosts:     []string{"github.com", "DEB.DEBIAN.ORG.", "PYPI.ORG.", "DL.K8S.IO."},
				allowedHTTPHosts: []string{"ARCHIVE.UBUNTU.COM.", "ports.ubuntu.com"},
			},
			{
				name:             "only cached hostnames in allow lists",
				allowedHosts:     append([]string(nil), expectedHTTPSHostnames...),
				allowedHTTPHosts: append([]string(nil), expectedHTTPHostnames...),
			},
			{
				name:             "empty allow lists",
				allowedHosts:     nil,
				allowedHTTPHosts: nil,
			},
		}

		for _, testCase := range testCases {
			t.Run(testCase.name, func(t *testing.T) {
				options := ServicePortalOptions{
					AllowedHosts:                  testCase.allowedHosts,
					AllowedHTTPHosts:              testCase.allowedHTTPHosts,
					HTTPCacheServicePortalEnabled: true,
				}
				policy := buildServicePortalEgressPolicy(options, nil, nil, nil)
				if err := policy.Validate(); err != nil {
					t.Fatalf("policy failed validation: %v", err)
				}
				assertPassthroughRuleExcludesHostnames(t, policy, portalsv1.ProtocolHTTPS, expectedHTTPSHostnames)
				assertPassthroughRuleExcludesHostnames(t, policy, portalsv1.ProtocolHTTP, expectedHTTPHostnames)

				for _, hostname := range expectedHTTPSHostnames {
					matched := policy.Match(portalsv1.ProtocolHTTPS, hostname, 443)
					if matched == nil || matched.GetHttps().GetEffects().GetBackendUrl() != defaultHTTPCacheBackendURL {
						t.Fatalf("HTTPS %s: expected BackendUrl %q, got %v", hostname, defaultHTTPCacheBackendURL, matched)
					}
				}
				for _, hostname := range expectedHTTPHostnames {
					matched := policy.Match(portalsv1.ProtocolHTTP, hostname, 80)
					if matched == nil || matched.GetHttp().GetEffects().GetBackendUrl() != defaultHTTPCacheBackendURL {
						t.Fatalf("HTTP %s: expected BackendUrl %q, got %v", hostname, defaultHTTPCacheBackendURL, matched)
					}
				}
			})
		}
	})

	t.Run("enabled respects custom ServicePortalsNamespace", func(t *testing.T) {
		options := ServicePortalOptions{
			AllowedHosts:                  DefaultServicePortalAllowedHosts,
			AllowedHTTPHosts:              DefaultServicePortalAllowedHTTPHosts,
			HTTPCacheServicePortalEnabled: true,
			ServicePortalsNamespace:       "custom-service-portals",
		}
		policy := buildServicePortalEgressPolicy(options, nil, nil, nil)
		if err := policy.Validate(); err != nil {
			t.Fatalf("policy failed validation: %v", err)
		}

		wantBackendURL := "http://httpcache-service-portal.custom-service-portals.svc:8080"
		httpsRule := policy.Match(portalsv1.ProtocolHTTPS, "dl.k8s.io", 443)
		if httpsRule == nil || httpsRule.GetHttps().GetEffects().GetBackendUrl() != wantBackendURL {
			t.Fatalf("HTTPS dl.k8s.io: expected BackendUrl %q, got %v", wantBackendURL, httpsRule)
		}
		httpRule := policy.Match(portalsv1.ProtocolHTTP, "deb.debian.org", 80)
		if httpRule == nil || httpRule.GetHttp().GetEffects().GetBackendUrl() != wantBackendURL {
			t.Fatalf("HTTP deb.debian.org: expected BackendUrl %q, got %v", wantBackendURL, httpRule)
		}
	})
}

func TestBuildServicePortalEgressPolicy_OCICacheServicePortal(t *testing.T) {
	const defaultOCICacheBackendURL = "http://ocicache-service-portal.eval-runner-service-portals.svc:8080"

	expectedHTTPSHostnames := []string{
		"ghcr.io",
		"registry-1.docker.io",
		"registry.k8s.io",
		"gcr.io",
		"quay.io",
		"*.pkg.dev",
	}
	expectedMatchedHTTPSHostnames := []string{
		"ghcr.io",
		"registry-1.docker.io",
		"registry.k8s.io",
		"gcr.io",
		"quay.io",
		"us-central1-docker.pkg.dev",
		"us-docker.pkg.dev",
	}

	t.Run("disabled produces no extra ocicache rules", func(t *testing.T) {
		options := ServicePortalOptions{
			AllowedHosts:                 []string{"github.com", "ghcr.io"},
			OCICacheServicePortalEnabled: false,
		}
		policy := buildServicePortalEgressPolicy(options, nil, nil, nil)
		if err := policy.Validate(); err != nil {
			t.Fatalf("policy failed validation: %v", err)
		}
		if len(policy.GetRules()) != 1 {
			t.Fatalf("got %d rules, want 1 passthrough rule when disabled", len(policy.GetRules()))
		}
		ghcrRule := policy.Match(portalsv1.ProtocolHTTPS, "ghcr.io", 443)
		if ghcrRule == nil || ghcrRule.GetHttps().GetEffects() != nil {
			t.Fatalf("expected plain passthrough rule for ghcr.io when disabled, got %v", ghcrRule)
		}
		if matched := policy.Match(portalsv1.ProtocolHTTPS, "registry.k8s.io", 443); matched != nil {
			t.Fatalf("expected registry.k8s.io not to match when disabled and absent from AllowedHosts, got %v", matched)
		}
		if matched := policy.Match(portalsv1.ProtocolHTTPS, "us-central1-docker.pkg.dev", 443); matched != nil {
			t.Fatalf("expected us-central1-docker.pkg.dev not to match when disabled and absent from AllowedHosts, got %v", matched)
		}
	})

	t.Run("enabled routes OCI registry HTTPS hostnames to ocicache backend", func(t *testing.T) {
		options := ServicePortalOptions{
			AllowedHosts:                 DefaultServicePortalAllowedHosts,
			AllowedHTTPHosts:             DefaultServicePortalAllowedHTTPHosts,
			OCICacheServicePortalEnabled: true,
		}
		policy := buildServicePortalEgressPolicy(options, nil, nil, nil)
		if err := policy.Validate(); err != nil {
			t.Fatalf("policy failed validation: %v", err)
		}

		assertPassthroughRuleExcludesHostnames(t, policy, portalsv1.ProtocolHTTPS, expectedHTTPSHostnames)

		for _, hostname := range expectedMatchedHTTPSHostnames {
			matched := policy.Match(portalsv1.ProtocolHTTPS, hostname, 443)
			if matched == nil || matched.GetHttps() == nil {
				t.Fatalf("expected HTTPS rule matching %s, got %v", hostname, matched)
			}
			if gotBackendURL := matched.GetHttps().GetEffects().GetBackendUrl(); gotBackendURL != defaultOCICacheBackendURL {
				t.Fatalf("HTTPS %s BackendUrl = %q, want %q", hostname, gotBackendURL, defaultOCICacheBackendURL)
			}
			if matchedHTTP := policy.Match(portalsv1.ProtocolHTTP, hostname, 80); matchedHTTP != nil {
				t.Fatalf("expected plain HTTP %s:80 not to match, got %v", hostname, matchedHTTP)
			}
		}

		if matchedApex := policy.Match(portalsv1.ProtocolHTTPS, "pkg.dev", 443); matchedApex != nil {
			t.Fatalf("expected apex pkg.dev not to match *.pkg.dev rule, got %v", matchedApex)
		}

		githubRule := policy.Match(portalsv1.ProtocolHTTPS, "github.com", 443)
		if githubRule == nil || githubRule.GetHttps().GetEffects().GetBackendUrl() != "" {
			t.Fatalf("expected github.com passthrough without BackendUrl, got %v", githubRule)
		}
	})

	t.Run("enabled deduplicates normalized hostnames from AllowedHosts", func(t *testing.T) {
		testCases := []struct {
			name         string
			allowedHosts []string
		}{
			{
				name:         "uppercase with trailing dots",
				allowedHosts: []string{"github.com", "GHCR.IO.", "REGISTRY-1.DOCKER.IO.", "quay.io", "*.PKG.DEV."},
			},
			{
				name:         "only OCI hostnames in AllowedHosts",
				allowedHosts: append([]string(nil), expectedHTTPSHostnames...),
			},
			{
				name:         "empty AllowedHosts",
				allowedHosts: nil,
			},
		}

		for _, testCase := range testCases {
			t.Run(testCase.name, func(t *testing.T) {
				options := ServicePortalOptions{
					AllowedHosts:                 testCase.allowedHosts,
					OCICacheServicePortalEnabled: true,
				}
				policy := buildServicePortalEgressPolicy(options, nil, nil, nil)
				if err := policy.Validate(); err != nil {
					t.Fatalf("policy failed validation: %v", err)
				}
				assertPassthroughRuleExcludesHostnames(t, policy, portalsv1.ProtocolHTTPS, expectedHTTPSHostnames)
				for _, hostname := range expectedMatchedHTTPSHostnames {
					matched := policy.Match(portalsv1.ProtocolHTTPS, hostname, 443)
					if matched == nil || matched.GetHttps().GetEffects().GetBackendUrl() != defaultOCICacheBackendURL {
						t.Fatalf("HTTPS %s: expected BackendUrl %q, got %v", hostname, defaultOCICacheBackendURL, matched)
					}
				}
			})
		}
	})

	t.Run("enabled respects custom ServicePortalsNamespace", func(t *testing.T) {
		options := ServicePortalOptions{
			AllowedHosts:                 []string{"github.com", "ghcr.io", "*.pkg.dev"},
			OCICacheServicePortalEnabled: true,
			ServicePortalsNamespace:      "custom-service-portals",
		}
		policy := buildServicePortalEgressPolicy(options, nil, nil, nil)
		if err := policy.Validate(); err != nil {
			t.Fatalf("policy failed validation: %v", err)
		}

		wantBackendURL := "http://ocicache-service-portal.custom-service-portals.svc:8080"
		for _, hostname := range expectedMatchedHTTPSHostnames {
			matched := policy.Match(portalsv1.ProtocolHTTPS, hostname, 443)
			if matched == nil || matched.GetHttps().GetEffects().GetBackendUrl() != wantBackendURL {
				t.Fatalf("HTTPS %s: expected BackendUrl %q, got %v", hostname, wantBackendURL, matched)
			}
		}
	})
}

func TestBuildServicePortalEgressPolicy_AllCachingServicePortalsCombined(t *testing.T) {
	const customNamespace = "custom-service-portals"
	const repoKey = "gke-labs_eval-runner"
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Labels: map[string]string{consumer.LabelTargetRepo: repoKey},
		},
	}
	registryHost := registryportal.ServiceHost(repoKey, customNamespace)

	credential, ok, err := ModelCredentialForModel("google/gemini-2.5-flash", "")
	if err != nil || !ok {
		t.Fatalf("ModelCredentialForModel failed: ok=%v err=%v", ok, err)
	}

	options := ServicePortalOptions{
		AllowedHosts: append(
			[]string{
				"proxy.golang.org",
				registryHost,
				"dl.k8s.io",
				"ghcr.io",
				"registry.k8s.io",
				"*.pkg.dev",
			},
			DefaultServicePortalAllowedHosts...,
		),
		AllowedHTTPHosts:              DefaultServicePortalAllowedHTTPHosts,
		GoproxyServicePortalEnabled:   true,
		RegistryServicePortalEnabled:  true,
		HTTPCacheServicePortalEnabled: true,
		OCICacheServicePortalEnabled:  true,
		ServicePortalsNamespace:       customNamespace,
	}

	policy := buildServicePortalEgressPolicy(options, run, &credential, &leasedSandboxResources{
		gcpProject: "eval-proj-1",
	})
	if err := policy.Validate(); err != nil {
		t.Fatalf("policy failed validation: %v", err)
	}

	allCachedHTTPSHostnames := []string{
		"proxy.golang.org",
		registryHost,
		"deb.debian.org",
		"security.debian.org",
		"archive.ubuntu.com",
		"security.ubuntu.com",
		"dl.k8s.io",
		"get.helm.sh",
		"astral.sh",
		"pypi.org",
		"files.pythonhosted.org",
		"ghcr.io",
		"registry-1.docker.io",
		"registry.k8s.io",
		"gcr.io",
		"quay.io",
		"*.pkg.dev",
	}
	allCachedHTTPHostnames := []string{
		"deb.debian.org",
		"security.debian.org",
		"archive.ubuntu.com",
		"security.ubuntu.com",
	}
	assertPassthroughRuleExcludesHostnames(t, policy, portalsv1.ProtocolHTTPS, allCachedHTTPSHostnames)
	assertPassthroughRuleExcludesHostnames(t, policy, portalsv1.ProtocolHTTP, allCachedHTTPHostnames)

	wantGoProxyBackend := "http://goproxy-service-portal.custom-service-portals.svc:8080"
	wantRegistryBackend := registryportal.BackendURL(repoKey, customNamespace)
	wantHTTPCacheBackend := "http://httpcache-service-portal.custom-service-portals.svc:8080"
	wantOCICacheBackend := "http://ocicache-service-portal.custom-service-portals.svc:8080"

	if got := policy.Match(portalsv1.ProtocolHTTPS, "proxy.golang.org", 443).GetHttps().GetEffects().GetBackendUrl(); got != wantGoProxyBackend {
		t.Errorf("proxy.golang.org BackendUrl = %q, want %q", got, wantGoProxyBackend)
	}
	if got := policy.Match(portalsv1.ProtocolHTTPS, registryHost, 443).GetHttps().GetEffects().GetBackendUrl(); got != wantRegistryBackend {
		t.Errorf("%s BackendUrl = %q, want %q", registryHost, got, wantRegistryBackend)
	}
	for _, hostname := range []string{"deb.debian.org", "security.debian.org", "archive.ubuntu.com", "security.ubuntu.com", "dl.k8s.io", "get.helm.sh", "astral.sh", "pypi.org", "files.pythonhosted.org"} {
		if got := policy.Match(portalsv1.ProtocolHTTPS, hostname, 443).GetHttps().GetEffects().GetBackendUrl(); got != wantHTTPCacheBackend {
			t.Errorf("HTTPS %s BackendUrl = %q, want %q", hostname, got, wantHTTPCacheBackend)
		}
	}
	for _, hostname := range allCachedHTTPHostnames {
		if got := policy.Match(portalsv1.ProtocolHTTP, hostname, 80).GetHttp().GetEffects().GetBackendUrl(); got != wantHTTPCacheBackend {
			t.Errorf("HTTP %s BackendUrl = %q, want %q", hostname, got, wantHTTPCacheBackend)
		}
	}
	for _, hostname := range []string{"ghcr.io", "registry-1.docker.io", "registry.k8s.io", "gcr.io", "quay.io"} {
		if got := policy.Match(portalsv1.ProtocolHTTPS, hostname, 443).GetHttps().GetEffects().GetBackendUrl(); got != wantOCICacheBackend {
			t.Errorf("HTTPS %s BackendUrl = %q, want %q", hostname, got, wantOCICacheBackend)
		}
	}

	githubRule := policy.Match(portalsv1.ProtocolHTTPS, "github.com", 443)
	if githubRule == nil || githubRule.GetHttps().GetEffects().GetBackendUrl() != "" {
		t.Errorf("expected github.com passthrough without BackendUrl, got %v", githubRule)
	}
	modelRule := policy.Match(portalsv1.ProtocolHTTPS, "generativelanguage.googleapis.com", 443)
	if modelRule == nil || len(modelRule.GetHttps().GetEffects().GetReplaceHeaders()) != 1 {
		t.Errorf("expected model credential rule, got %v", modelRule)
	}
	for _, hostname := range []string{"storage.googleapis.com", "gke-cluster.gke.goog", "us-central1-docker.pkg.dev"} {
		gcpRule := policy.Match(portalsv1.ProtocolHTTPS, hostname, 443)
		if gcpRule == nil || gcpRule.GetHttps().GetEffects() == nil {
			t.Fatalf("expected GCP credential rule for %s, got %v", hostname, gcpRule)
		}
		if gotBackend := gcpRule.GetHttps().GetEffects().GetBackendUrl(); gotBackend != "" {
			t.Errorf("HTTPS %s BackendUrl = %q, want empty (direct with gcp-access-token)", hostname, gotBackend)
		}
		headers := gcpRule.GetHttps().GetEffects().GetReplaceHeaders()
		if len(headers) != 1 || headers[0].CredentialUri != "secret://gcp-access-token" {
			t.Errorf("HTTPS %s ReplaceHeaders = %+v, want secret://gcp-access-token", hostname, headers)
		}
	}
}

func TestBuildServicePortalEgressPolicy_GCPAccessToken(t *testing.T) {
	assertGCPTokenRule := func(t *testing.T, policy *portalsv1.EgressPolicy, hostname string) {
		t.Helper()
		if !policy.CouldMatch(portalsv1.ProtocolHTTPS, hostname) {
			t.Errorf("expected CouldMatch(HTTPS, %s) to be true", hostname)
		}
		matched := policy.Match(portalsv1.ProtocolHTTPS, hostname, 443)
		if matched == nil || matched.GetHttps() == nil || matched.GetHttps().GetEffects() == nil {
			t.Fatalf("expected HTTPS rule with effects matching %s, got %v", hostname, matched)
		}
		effects := matched.GetHttps().GetEffects()
		if effects.GetBackendUrl() != "" {
			t.Errorf("%s BackendUrl = %q, want empty", hostname, effects.GetBackendUrl())
		}
		headers := effects.GetReplaceHeaders()
		if len(headers) != 1 ||
			headers[0].Header != "Authorization" ||
			headers[0].Prefix != "Bearer " ||
			headers[0].CredentialUri != "secret://gcp-access-token" {
			t.Errorf("%s ReplaceHeaders = %+v, want Authorization Bearer secret://gcp-access-token", hostname, headers)
		}
	}

	t.Run("matches googleapis, regional gke.goog, custom location wildcards, and pkg.dev and deduplicates from AllowedHosts", func(t *testing.T) {
		options := ServicePortalOptions{
			AllowedHosts: []string{
				"github.com",
				"*.GOOGLEAPIS.COM.",
				"*.GKE.GOOG.",
				"*.US-CENTRAL1.GKE.GOOG.",
				"*.ME-WEST1.GKE.GOOG.",
				"*.me-west1.gke.goog",
				"*.us-central1-a.gke.goog",
				"*.PKG.DEV.",
			},
		}
		policy := buildServicePortalEgressPolicy(options, nil, nil, &leasedSandboxResources{
			gcpProject: "eval-proj-1",
		})
		if err := policy.Validate(); err != nil {
			t.Fatalf("policy.Validate() failed: %v", err)
		}
		assertPassthroughRuleExcludesHostnames(t, policy, portalsv1.ProtocolHTTPS, []string{
			"*.googleapis.com",
			"*.gke.goog",
			"*.us-central1.gke.goog",
			"*.me-west1.gke.goog",
			"*.us-central1-a.gke.goog",
			"*.pkg.dev",
		})
		for _, hostname := range []string{
			"storage.googleapis.com",
			"gke-abc123.gke.goog",
			"gke-abc123-772114902664.us-central1.gke.goog",
			"gke-abc123-772114902664.europe-west1.gke.goog",
			"gke-xyz.me-west1.gke.goog",
			"gke-zonal.us-central1-a.gke.goog",
			"us-central1-docker.pkg.dev",
		} {
			assertGCPTokenRule(t, policy, hostname)
		}
		for _, unmatched := range []string{
			"googleapis.com",
			"gke.goog",
			"pkg.dev",
			"gke-xyz.australia-southeast1.gke.goog",
		} {
			if policy.CouldMatch(portalsv1.ProtocolHTTPS, unmatched) {
				t.Errorf("expected CouldMatch(HTTPS, %s) to be false", unmatched)
			}
			if matched := policy.Match(portalsv1.ProtocolHTTPS, unmatched, 443); matched != nil {
				t.Errorf("expected %s not to match wildcard rule, got %v", unmatched, matched)
			}
		}
	})

	t.Run("coexists with OCICacheServicePortalEnabled and exact-host GKEClusterEndpointURL", func(t *testing.T) {
		credential, ok, err := ModelCredentialForModel("google/gemini-2.5-flash", "")
		if err != nil || !ok {
			t.Fatalf("ModelCredentialForModel failed: ok=%v err=%v", ok, err)
		}
		const exactGKEHost = "gke-seeded-1-772114902664.us-central1.gke.goog"
		options := ServicePortalOptions{
			AllowedHosts: []string{
				"github.com",
				"*.googleapis.com",
				"*.gke.goog",
				"*.us-central1.gke.goog",
				"*.me-west1.gke.goog",
				"*.pkg.dev",
				exactGKEHost,
			},
			OCICacheServicePortalEnabled: true,
		}
		policy := buildServicePortalEgressPolicy(options, nil, &credential, &leasedSandboxResources{
			gcpProject:         "eval-proj-1",
			gkeClusterEndpoint: "https://" + exactGKEHost,
		})
		if err := policy.Validate(); err != nil {
			t.Fatalf("policy.Validate() failed: %v", err)
		}

		// GCP wildcard hosts inject gcp-access-token directly (including *.pkg.dev bypassing ocicache).
		for _, hostname := range []string{
			"cloudresourcemanager.googleapis.com",
			"gke-leased-cluster-772114902664.us-central1.gke.goog",
			"gke-leased-cluster-772114902664.me-west1.gke.goog",
			"us-central1-docker.pkg.dev",
		} {
			assertGCPTokenRule(t, policy, hostname)
		}

		// Non-pkg.dev OCI registries continue routing through ocicache-service-portal.
		const wantOCICacheBackend = "http://ocicache-service-portal.eval-runner-service-portals.svc:8080"
		for _, hostname := range []string{"ghcr.io", "registry-1.docker.io", "registry.k8s.io", "gcr.io", "quay.io"} {
			matched := policy.Match(portalsv1.ProtocolHTTPS, hostname, 443)
			if matched == nil || matched.GetHttps().GetEffects().GetBackendUrl() != wantOCICacheBackend {
				t.Errorf("HTTPS %s: expected BackendUrl %q, got %v", hostname, wantOCICacheBackend, matched)
			}
		}

		// Exact-host GKE cluster endpoint beats *.us-central1.gke.goog and injects gke-access-token.
		if !policy.CouldMatch(portalsv1.ProtocolHTTPS, exactGKEHost) {
			t.Errorf("expected CouldMatch(HTTPS, %s) to be true", exactGKEHost)
		}
		gkeRule := policy.Match(portalsv1.ProtocolHTTPS, exactGKEHost, 443)
		if gkeRule == nil || gkeRule.GetHttps().GetEffects() == nil {
			t.Fatalf("expected exact-host GKE rule, got %v", gkeRule)
		}
		gkeHeaders := gkeRule.GetHttps().GetEffects().GetReplaceHeaders()
		if len(gkeHeaders) != 1 || gkeHeaders[0].CredentialUri != "secret://gke-access-token" {
			t.Errorf("%s ReplaceHeaders = %+v, want secret://gke-access-token", exactGKEHost, gkeHeaders)
		}

		// Exact-host model endpoint beats *.googleapis.com and injects gemini-api-key.
		modelRule := policy.Match(portalsv1.ProtocolHTTPS, "generativelanguage.googleapis.com", 443)
		if modelRule == nil || modelRule.GetHttps().GetEffects() == nil {
			t.Fatalf("expected exact-host model rule, got %v", modelRule)
		}
		modelHeaders := modelRule.GetHttps().GetEffects().GetReplaceHeaders()
		if len(modelHeaders) != 1 || modelHeaders[0].CredentialUri != "secret://gemini-api-key" {
			t.Errorf("generativelanguage.googleapis.com ReplaceHeaders = %+v, want secret://gemini-api-key", modelHeaders)
		}

		// Non-gcp-project sandboxes continue routing *.pkg.dev through ocicache-service-portal
		// and leave custom *.me-west1.gke.goog hostnames as plain passthrough without credentials.
		nonGCPPolicy := buildServicePortalEgressPolicy(options, nil, nil, nil)
		if err := nonGCPPolicy.Validate(); err != nil {
			t.Fatalf("non-GCP policy.Validate() failed: %v", err)
		}
		pkgDevRule := nonGCPPolicy.Match(portalsv1.ProtocolHTTPS, "us-central1-docker.pkg.dev", 443)
		if pkgDevRule == nil || pkgDevRule.GetHttps().GetEffects().GetBackendUrl() != wantOCICacheBackend {
			t.Errorf("non-GCP us-central1-docker.pkg.dev: expected BackendUrl %q, got %v", wantOCICacheBackend, pkgDevRule)
		}
		nonGCPGKERule := nonGCPPolicy.Match(portalsv1.ProtocolHTTPS, "gke-xyz.me-west1.gke.goog", 443)
		if nonGCPGKERule == nil || nonGCPGKERule.GetHttps().GetEffects() != nil {
			t.Errorf("non-GCP gke-xyz.me-west1.gke.goog: expected plain passthrough rule, got %v", nonGCPGKERule)
		}
	})
}

func TestModelCredentialForModel(t *testing.T) {
	testCases := []struct {
		name         string
		model        string
		modelBaseURL string
		wantOK       bool
		wantErr      bool
		wantHost     string
		wantProtocol string
		wantHeader   string
		wantPrefix   string
		wantKey      string
		wantSecret   string
	}{
		{
			name:   "mock model has no credential",
			model:  "mockllm/model",
			wantOK: false,
		},
		{
			name:         "google gemini model",
			model:        "google/gemini-2.5-flash",
			wantOK:       true,
			wantHost:     "generativelanguage.googleapis.com",
			wantProtocol: "https",
			wantHeader:   "x-goog-api-key",
			wantKey:      "GEMINI_API_KEY",
			wantSecret:   "gemini-api-key",
		},
		{
			name:         "openai model",
			model:        "openai/gpt-4o",
			wantOK:       true,
			wantHost:     "api.openai.com",
			wantProtocol: "https",
			wantHeader:   "Authorization",
			wantPrefix:   "Bearer ",
			wantKey:      "OPENAI_API_KEY",
			wantSecret:   "openai-api-key",
		},
		{
			name:         "anthropic model",
			model:        "anthropic/claude-sonnet-4-5",
			wantOK:       true,
			wantHost:     "api.anthropic.com",
			wantProtocol: "https",
			wantHeader:   "x-api-key",
			wantKey:      "ANTHROPIC_API_KEY",
			wantSecret:   "anthropic-api-key",
		},
		{
			name:         "custom http stand-in model base URL overrides host and protocol",
			model:        "google/gemini-3.5-flash-lite",
			modelBaseURL: "http://model-standin.eval-runner-sandbox.svc.cluster.local",
			wantOK:       true,
			wantHost:     "model-standin.eval-runner-sandbox.svc.cluster.local",
			wantProtocol: "http",
			wantHeader:   "x-goog-api-key",
			wantKey:      "GEMINI_API_KEY",
			wantSecret:   "gemini-api-key",
		},
		{
			name:         "invalid model base URL returns error",
			model:        "google/gemini-2.5-flash",
			modelBaseURL: "ftp://invalid.example.com",
			wantErr:      true,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			credential, ok, err := ModelCredentialForModel(testCase.model, testCase.modelBaseURL)
			if testCase.wantErr {
				if err == nil {
					t.Fatalf("expected error, got nil")
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if ok != testCase.wantOK {
				t.Fatalf("got ok=%v, want %v", ok, testCase.wantOK)
			}
			if !ok {
				return
			}
			if credential.Host != testCase.wantHost ||
				credential.Protocol != testCase.wantProtocol ||
				credential.Header != testCase.wantHeader ||
				credential.Prefix != testCase.wantPrefix ||
				credential.SecretKey != testCase.wantKey ||
				credential.CredentialName != testCase.wantSecret {
				t.Fatalf("got credential %+v, want host=%s protocol=%s header=%s prefix=%q key=%s secret=%s",
					credential, testCase.wantHost, testCase.wantProtocol, testCase.wantHeader, testCase.wantPrefix, testCase.wantKey, testCase.wantSecret)
			}
		})
	}
}

func TestBuildServicePortalEgressPolicy_ModelCredential(t *testing.T) {
	realKey := "super-secret-model-api-key"
	resolveSecret := func(name string) ([]byte, error) {
		if name == "gemini-api-key" || name == "openai-api-key" {
			return []byte(realKey), nil
		}
		return nil, nil
	}

	t.Run("gemini exact rule overrides wildcard and replaces header only when present", func(t *testing.T) {
		credential, ok, err := ModelCredentialForModel("google/gemini-2.5-flash", "")
		if err != nil || !ok {
			t.Fatalf("ModelCredentialForModel failed: ok=%v err=%v", ok, err)
		}
		options := ServicePortalOptions{
			AllowedHosts:     append([]string{"generativelanguage.googleapis.com"}, DefaultServicePortalAllowedHosts...),
			AllowedHTTPHosts: DefaultServicePortalAllowedHTTPHosts,
		}
		policy := buildServicePortalEgressPolicy(options, nil, &credential, nil)
		if err := policy.Validate(); err != nil {
			t.Fatalf("policy failed upstream validation (tie check): %v", err)
		}

		// Model host with placeholder header -> replaced with real key.
		matchedRule := policy.Match(portalsv1.ProtocolHTTPS, "generativelanguage.googleapis.com", 443)
		if matchedRule == nil {
			t.Fatalf("expected policy to match generativelanguage.googleapis.com")
		}
		headersWithKey := http.Header{"X-Goog-Api-Key": []string{"placeholder-model-credential"}}
		if err := matchedRule.ApplyEffects(headersWithKey, resolveSecret); err != nil {
			t.Fatalf("ApplyEffects failed: %v", err)
		}
		if got := headersWithKey.Get("x-goog-api-key"); got != realKey {
			t.Fatalf("got x-goog-api-key=%q, want real key", got)
		}

		// Model host WITHOUT header -> forwarded without credential.
		headersWithoutKey := http.Header{"Content-Type": []string{"application/json"}}
		if err := matchedRule.ApplyEffects(headersWithoutKey, resolveSecret); err != nil {
			t.Fatalf("ApplyEffects without header failed: %v", err)
		}
		if got := headersWithoutKey.Get("x-goog-api-key"); got != "" {
			t.Fatalf("expected x-goog-api-key to remain absent, got %q", got)
		}

		// Another host (*.googleapis.com) -> forwarded without credential even if header is sent.
		otherRule := policy.Match(portalsv1.ProtocolHTTPS, "storage.googleapis.com", 443)
		if otherRule == nil {
			t.Fatalf("expected policy to match storage.googleapis.com")
		}
		otherHeaders := http.Header{"X-Goog-Api-Key": []string{"placeholder-model-credential"}}
		if err := otherRule.ApplyEffects(otherHeaders, resolveSecret); err != nil {
			t.Fatalf("ApplyEffects on other host failed: %v", err)
		}
		if got := otherHeaders.Get("x-goog-api-key"); got != "placeholder-model-credential" {
			t.Fatalf("expected other host header untouched, got %q", got)
		}
	})

	t.Run("openai rule prepends Bearer prefix", func(t *testing.T) {
		credential, ok, err := ModelCredentialForModel("openai/gpt-4o", "")
		if err != nil || !ok {
			t.Fatalf("ModelCredentialForModel failed: ok=%v err=%v", ok, err)
		}
		policy := buildServicePortalEgressPolicy(ServicePortalOptions{
			AllowedHosts: DefaultServicePortalAllowedHosts,
		}, nil, &credential, nil)
		if err := policy.Validate(); err != nil {
			t.Fatalf("policy failed upstream validation: %v", err)
		}
		matchedRule := policy.Match(portalsv1.ProtocolHTTPS, "api.openai.com", 443)
		if matchedRule == nil {
			t.Fatalf("expected policy to match api.openai.com")
		}
		headers := http.Header{"Authorization": []string{"Bearer placeholder-model-credential"}}
		if err := matchedRule.ApplyEffects(headers, resolveSecret); err != nil {
			t.Fatalf("ApplyEffects failed: %v", err)
		}
		if got := headers.Get("Authorization"); got != "Bearer "+realKey {
			t.Fatalf("got Authorization=%q, want Bearer <key>", got)
		}
	})

	t.Run("custom http stand-in deduplicates against AllowedHTTPHosts", func(t *testing.T) {
		credential, ok, err := ModelCredentialForModel("google/gemini-3.5-flash-lite", "http://model-standin.eval-runner-sandbox.svc.cluster.local")
		if err != nil || !ok {
			t.Fatalf("ModelCredentialForModel failed: ok=%v err=%v", ok, err)
		}
		options := ServicePortalOptions{
			AllowedHTTPHosts: []string{"model-standin.eval-runner-sandbox.svc.cluster.local", "other-standin.eval-runner-sandbox.svc.cluster.local"},
		}
		policy := buildServicePortalEgressPolicy(options, nil, &credential, nil)
		if err := policy.Validate(); err != nil {
			t.Fatalf("policy failed upstream validation: %v", err)
		}
		standinRule := policy.Match(portalsv1.ProtocolHTTP, "model-standin.eval-runner-sandbox.svc.cluster.local", 80)
		if standinRule == nil || standinRule.GetHttp().GetEffects() == nil {
			t.Fatalf("expected HTTP credential rule for stand-in host")
		}
		otherRule := policy.Match(portalsv1.ProtocolHTTP, "other-standin.eval-runner-sandbox.svc.cluster.local", 80)
		if otherRule == nil || otherRule.GetHttp().GetEffects() != nil {
			t.Fatalf("expected plain HTTP rule without effects for other host")
		}
	})
}

func TestPrepareServicePortalBinding(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme corev1: %v", err)
	}
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme v1alpha1: %v", err)
	}

	controllerSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      DefaultModelCredentialsSecretName,
			Namespace: "eval-runner",
		},
		Data: map[string][]byte{
			"GEMINI_API_KEY": []byte("real-controller-gemini-key\n"),
		},
	}
	sandboxSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      DefaultModelCredentialsSecretName,
			Namespace: "eval-runner-sandbox",
		},
		Data: map[string][]byte{
			"GEMINI_API_KEY": []byte("wrong-sandbox-namespace-key"),
		},
	}

	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(controllerSecret, sandboxSecret).Build()
	reconciler := &RunReconciler{
		Client:              fakeClient,
		APIReader:           fakeClient,
		ControllerNamespace: "eval-runner",
	}
	options := ServicePortalOptions{
		AllowedHosts:     DefaultServicePortalAllowedHosts,
		AllowedHTTPHosts: DefaultServicePortalAllowedHTTPHosts,
	}

	t.Run("sample-runner real model injects secret from controller namespace", func(t *testing.T) {
		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-1", Namespace: "eval-runner"},
			Spec:       v1alpha1.RunSpec{Model: "google/gemini-2.5-flash"},
		}
		policy, secrets, credential, err := reconciler.prepareServicePortalBinding(t.Context(), run, `task "docs/comprehension"`, options, nil, nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if credential == nil || credential.Host != "generativelanguage.googleapis.com" {
			t.Fatalf("expected gemini credential, got %+v", credential)
		}
		if got := string(secrets["gemini-api-key"].GetValue()); got != "real-controller-gemini-key" {
			t.Fatalf("expected trimmed controller secret, got %q", got)
		}
		if err := policy.Validate(); err != nil {
			t.Fatalf("generated policy invalid: %v", err)
		}
	})

	t.Run("sandbox task with real model receives model credential via service portal", func(t *testing.T) {
		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-2", Namespace: "eval-runner"},
			Spec:       v1alpha1.RunSpec{Model: "google/gemini-2.5-flash"},
		}
		sandboxResources := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}
		policy, secrets, credential, err := reconciler.prepareServicePortalBinding(t.Context(), run, `task "terminal-bench/task"`, options, sandboxResources, nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if credential == nil || credential.Host != "generativelanguage.googleapis.com" {
			t.Fatalf("expected gemini credential for sandbox task, got %+v", credential)
		}
		if got := string(secrets["gemini-api-key"].GetValue()); got != "real-controller-gemini-key" {
			t.Fatalf("expected controller model secret, got %q", got)
		}
		if secrets["gemini-api-key"].GetMetadata() != nil {
			t.Fatalf("expected static model secret to have nil metadata, got %+v", secrets["gemini-api-key"].GetMetadata())
		}
		if err := policy.Validate(); err != nil {
			t.Fatalf("generated policy invalid: %v", err)
		}
	})

	t.Run("sandbox task with gcp-project emits both generativelanguage and wildcard googleapis rules using impersonated token", func(t *testing.T) {
		const controllerToken = "controller-broad-oauth-token"
		const impersonatedToken = "ya29.impersonated-pool-proj-1-token"
		wantExpiry := time.Date(2026, 12, 6, 11, 0, 0, 0, time.UTC)
		minter := &fakeGCPAccessTokenMinter{
			tokensByProject: map[string]string{
				"pool-proj-1": impersonatedToken,
			},
			expiresAtByProject: map[string]time.Time{
				"pool-proj-1": wantExpiry,
			},
		}
		gcpReconciler := &RunReconciler{
			Client:               fakeClient,
			APIReader:            fakeClient,
			ControllerNamespace:  "eval-runner",
			GCPTokenSource:       oauth2.StaticTokenSource(&oauth2.Token{AccessToken: controllerToken}),
			GCPAccessTokenMinter: minter,
		}
		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-gcp-model", Namespace: "eval-runner"},
			Spec:       v1alpha1.RunSpec{Model: "google/gemini-2.5-flash"},
		}
		gcpResources := []v1alpha1.ManifestResource{
			{Type: v1alpha1.ResourceTypeSandbox},
			{Type: v1alpha1.ResourceTypeGCPProject},
		}
		policy, secrets, credential, err := gcpReconciler.prepareServicePortalBinding(
			t.Context(),
			run,
			`task "kube-agents/kind-cluster"`,
			options,
			gcpResources,
			&leasedSandboxResources{gcpProject: "pool-proj-1"},
		)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if err := policy.Validate(); err != nil {
			t.Fatalf("generated policy invalid: %v", err)
		}
		if credential == nil || credential.Host != "generativelanguage.googleapis.com" {
			t.Fatalf("expected gemini credential, got %+v", credential)
		}
		if got := string(secrets["gemini-api-key"].GetValue()); got != "real-controller-gemini-key" {
			t.Fatalf("gemini-api-key secret = %q, want real-controller-gemini-key", got)
		}
		if got := string(secrets["gcp-access-token"].GetValue()); got != impersonatedToken {
			t.Fatalf("gcp-access-token secret = %q, want impersonated token %q", got, impersonatedToken)
		}
		if got := string(secrets["gcp-access-token"].GetValue()); got == controllerToken {
			t.Fatalf("gcp-access-token must never use controller token")
		}
		gotExpiry := secrets["gcp-access-token"].GetMetadata().GetExpiresAt()
		if gotExpiry == nil || !gotExpiry.AsTime().Equal(wantExpiry) {
			t.Fatalf("gcp-access-token ExpiresAt = %v, want %v", gotExpiry, wantExpiry)
		}
		if !reflect.DeepEqual(minter.requestedProjects, []string{"pool-proj-1"}) {
			t.Fatalf("minter requestedProjects = %v, want [pool-proj-1]", minter.requestedProjects)
		}

		modelRule := policy.Match(portalsv1.ProtocolHTTPS, "generativelanguage.googleapis.com", 443)
		if modelRule == nil || modelRule.GetHttps() == nil || modelRule.GetHttps().GetEffects() == nil {
			t.Fatalf("expected exact-host rule for generativelanguage.googleapis.com, got %v", modelRule)
		}
		modelHeaders := modelRule.GetHttps().GetEffects().GetReplaceHeaders()
		if len(modelHeaders) != 1 || modelHeaders[0].Header != "x-goog-api-key" || modelHeaders[0].CredentialUri != "secret://gemini-api-key" {
			t.Fatalf("expected exact-host generativelanguage.googleapis.com to inject gemini-api-key, got %+v", modelHeaders)
		}

		gcpRule := policy.Match(portalsv1.ProtocolHTTPS, "cloudresourcemanager.googleapis.com", 443)
		if gcpRule == nil || gcpRule.GetHttps() == nil || gcpRule.GetHttps().GetEffects() == nil {
			t.Fatalf("expected wildcard *.googleapis.com rule, got %v", gcpRule)
		}
		gcpHeaders := gcpRule.GetHttps().GetEffects().GetReplaceHeaders()
		if len(gcpHeaders) != 1 || gcpHeaders[0].Header != "Authorization" || gcpHeaders[0].Prefix != "Bearer " || gcpHeaders[0].CredentialUri != "secret://gcp-access-token" {
			t.Fatalf("expected *.googleapis.com to inject gcp-access-token, got %+v", gcpHeaders)
		}
	})

	t.Run("gcp-project task fails closed when task GCPProject is empty", func(t *testing.T) {
		minter := &fakeGCPAccessTokenMinter{
			tokensByProject: map[string]string{
				"pool-proj-1": "ya29.impersonated-token",
			},
		}
		gcpReconciler := &RunReconciler{
			Client:               fakeClient,
			APIReader:            fakeClient,
			ControllerNamespace:  "eval-runner",
			GCPTokenSource:       oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "controller-broad-oauth-token"}),
			GCPAccessTokenMinter: minter,
		}
		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-gcp-empty-project", Namespace: "eval-runner"},
			Spec:       v1alpha1.RunSpec{Model: "mockllm/model"},
		}
		gcpResources := []v1alpha1.ManifestResource{
			{Type: v1alpha1.ResourceTypeSandbox},
			{Type: v1alpha1.ResourceTypeGCPProject},
		}
		policy, secrets, _, err := gcpReconciler.prepareServicePortalBinding(
			t.Context(),
			run,
			`task "kube-agents/kind-cluster"`,
			options,
			gcpResources,
			nil,
		)
		if err == nil {
			t.Fatal("expected error when task GCPProject is empty")
		}
		if policy != nil || secrets != nil {
			t.Fatalf("expected nil policy and secrets on fail-closed error, got policy=%v secrets=%v", policy, secrets)
		}
		if len(minter.requestedProjects) != 0 {
			t.Fatalf("expected minter not called when task GCPProject is empty, got %v", minter.requestedProjects)
		}
	})

	t.Run("gcp-project task fails closed when impersonation fails and redacts tokens", func(t *testing.T) {
		const leakedToken = "ya29.secret-impersonation-failure-token"
		minter := &fakeGCPAccessTokenMinter{
			mintErr: errors.New("iamcredentials denied request with token " + leakedToken),
		}
		gcpReconciler := &RunReconciler{
			Client:               fakeClient,
			APIReader:            fakeClient,
			ControllerNamespace:  "eval-runner",
			GCPTokenSource:       oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "controller-broad-oauth-token"}),
			GCPAccessTokenMinter: minter,
		}
		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-gcp-impersonation-fail", Namespace: "eval-runner"},
			Spec:       v1alpha1.RunSpec{Model: "mockllm/model"},
		}
		gcpResources := []v1alpha1.ManifestResource{
			{Type: v1alpha1.ResourceTypeSandbox},
			{Type: v1alpha1.ResourceTypeGCPProject},
		}
		policy, secrets, _, err := gcpReconciler.prepareServicePortalBinding(
			t.Context(),
			run,
			`task "kube-agents/kind-cluster"`,
			options,
			gcpResources,
			&leasedSandboxResources{gcpProject: "pool-proj-1"},
		)
		if err == nil {
			t.Fatal("expected error when impersonation fails")
		}
		if policy != nil || secrets != nil {
			t.Fatalf("expected nil policy and secrets on impersonation failure, got policy=%v secrets=%v", policy, secrets)
		}
		if strings.Contains(err.Error(), leakedToken) {
			t.Fatalf("expected token redacted from impersonation error, got %q", err.Error())
		}
		if !strings.Contains(err.Error(), "[REDACTED]") {
			t.Fatalf("expected [REDACTED] in impersonation error, got %q", err.Error())
		}
	})

	t.Run("mock model never receives model credential", func(t *testing.T) {
		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-3", Namespace: "eval-runner"},
			Spec:       v1alpha1.RunSpec{Model: "mockllm/model"},
		}
		_, secrets, credential, err := reconciler.prepareServicePortalBinding(t.Context(), run, `task "docs/comprehension"`, options, nil, nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if credential != nil || secrets != nil {
			t.Fatalf("expected no credential for mock model")
		}
	})

	t.Run("missing secret binds base policy without error", func(t *testing.T) {
		emptyClient := fake.NewClientBuilder().WithScheme(scheme).Build()
		emptyReconciler := &RunReconciler{
			Client:              emptyClient,
			APIReader:           emptyClient,
			ControllerNamespace: "eval-runner",
		}
		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-4", Namespace: "eval-runner"},
			Spec:       v1alpha1.RunSpec{Model: "google/gemini-2.5-flash"},
		}
		policy, secrets, credential, err := emptyReconciler.prepareServicePortalBinding(t.Context(), run, `task "docs/comprehension"`, options, nil, nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if credential != nil || secrets != nil {
			t.Fatalf("expected nil credential and secrets when Secret absent")
		}
		if err := policy.Validate(); err != nil {
			t.Fatalf("generated policy invalid: %v", err)
		}
	})

	t.Run("invalid header characters in secret fail without leaking secret value", func(t *testing.T) {
		badValue := "secret-part-one\nsecret-part-two"
		badSecret := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      DefaultModelCredentialsSecretName,
				Namespace: "eval-runner",
			},
			Data: map[string][]byte{
				"GEMINI_API_KEY": []byte(badValue),
			},
		}
		badClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(badSecret).Build()
		badReconciler := &RunReconciler{
			Client:              badClient,
			APIReader:           badClient,
			ControllerNamespace: "eval-runner",
		}
		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-5", Namespace: "eval-runner"},
			Spec:       v1alpha1.RunSpec{Model: "google/gemini-2.5-flash"},
		}
		_, _, _, err := badReconciler.prepareServicePortalBinding(t.Context(), run, `task "docs/comprehension"`, options, nil, nil)
		if err == nil {
			t.Fatalf("expected error for invalid header characters")
		}
		errText := err.Error()
		if !strings.Contains(errText, "generativelanguage.googleapis.com") || !strings.Contains(errText, "x-goog-api-key") {
			t.Errorf("expected error to name host and header, got %q", errText)
		}
		if strings.Contains(errText, "secret-part-one") || strings.Contains(errText, "secret-part-two") {
			t.Errorf("error must never leak secret value, got %q", errText)
		}
	})
}

func TestRedactSecrets(t *testing.T) {
	secrets := map[string][]byte{"gemini-api-key": []byte("very-sensitive-key")}
	got := redactSecrets("upstream rejected very-sensitive-key on bind", secrets)
	if strings.Contains(got, "very-sensitive-key") {
		t.Fatalf("expected secret redacted, got %q", got)
	}
	if !strings.Contains(got, "[REDACTED]") {
		t.Fatalf("expected [REDACTED] placeholder, got %q", got)
	}
}

func TestBuildServicePortalEgressPolicy_ModelCacheBackendURL(t *testing.T) {
	credential, ok, err := ModelCredentialForModel("google/gemini-2.5-flash", "")
	if err != nil || !ok {
		t.Fatalf("ModelCredentialForModel failed: ok=%v err=%v", ok, err)
	}
	options := ServicePortalOptions{
		AllowedHosts:         DefaultServicePortalAllowedHosts,
		AllowedHTTPHosts:     DefaultServicePortalAllowedHTTPHosts,
		ModelCacheBackendURL: "http://model-cache.eval-runner.svc:8090",
	}
	if err := options.Validate(); err != nil {
		t.Fatalf("Validate failed: %v", err)
	}
	policy := buildServicePortalEgressPolicy(options, nil, &credential, nil)
	if err := policy.Validate(); err != nil {
		t.Fatalf("policy.Validate failed: %v", err)
	}
	matched := policy.Match(portalsv1.ProtocolHTTPS, "generativelanguage.googleapis.com", 443)
	if matched == nil {
		t.Fatalf("expected policy match for generativelanguage.googleapis.com")
	}
	if got := matched.GetHttps().GetEffects().GetBackendUrl(); got != options.ModelCacheBackendURL {
		t.Errorf("BackendUrl = %q, want %q", got, options.ModelCacheBackendURL)
	}
	if len(matched.GetHttps().GetEffects().GetReplaceHeaders()) != 1 {
		t.Errorf("expected ReplaceHeaders alongside BackendUrl, got %v", matched.GetHttps().GetEffects().GetReplaceHeaders())
	}

	invalidOptions := ServicePortalOptions{ModelCacheBackendURL: "ftp://invalid.example"}
	if err := invalidOptions.Validate(); err == nil {
		t.Errorf("expected validation error for non-http(s) ModelCacheBackendURL")
	}
}

func TestPrepareServicePortalBinding_ModelCacheBackendURLPerRunToken(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme corev1: %v", err)
	}
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme v1alpha1: %v", err)
	}

	const realGeminiKey = "real-super-secret-gemini-key"
	const realOpenAIKey = "real-super-secret-openai-key"
	controllerSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      DefaultModelCredentialsSecretName,
			Namespace: "eval-runner",
		},
		Data: map[string][]byte{
			"GEMINI_API_KEY": []byte(realGeminiKey),
			"OPENAI_API_KEY": []byte(realOpenAIKey),
		},
	}
	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(controllerSecret).Build()
	reconciler := &RunReconciler{
		Client:              fakeClient,
		APIReader:           fakeClient,
		ControllerNamespace: "eval-runner",
	}

	t.Run("ModelCacheBackendURL set binds per-run token and never pushes real API key", func(t *testing.T) {
		options := ServicePortalOptions{
			AllowedHosts:         DefaultServicePortalAllowedHosts,
			AllowedHTTPHosts:     DefaultServicePortalAllowedHTTPHosts,
			ModelCacheBackendURL: "http://eval-runner-model-cache.eval-runner.svc:8090",
		}
		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-cache-1", Namespace: "eval-runner"},
			Spec:       v1alpha1.RunSpec{Model: "google/gemini-2.5-flash"},
		}
		policy, secrets, credential, err := reconciler.prepareServicePortalBinding(t.Context(), run, `task "docs/comprehension"`, options, nil, nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if err := policy.Validate(); err != nil {
			t.Fatalf("policy.Validate failed: %v", err)
		}
		if credential == nil || credential.CredentialName != "gemini-api-key" {
			t.Fatalf("expected gemini credential, got %+v", credential)
		}
		gotToken := string(secrets[credential.CredentialName].GetValue())
		wantToken := modelcache.FormatRunToken("run-cache-1")
		if gotToken != wantToken {
			t.Errorf("bound secret %q = %q, want %q", credential.CredentialName, gotToken, wantToken)
		}
		for key, secret := range secrets {
			if strings.Contains(string(secret.GetValue()), realGeminiKey) || strings.Contains(string(secret.GetValue()), realOpenAIKey) {
				t.Errorf("bound secret %q leaked real API key", key)
			}
		}
		matched := policy.Match(portalsv1.ProtocolHTTPS, "generativelanguage.googleapis.com", 443)
		if matched == nil || matched.GetHttps().GetEffects().GetBackendUrl() != options.ModelCacheBackendURL {
			t.Fatalf("expected BackendUrl %q on matched rule, got %+v", options.ModelCacheBackendURL, matched)
		}
	})

	t.Run("ModelCacheBackendURL set works even when model-credentials Secret is absent", func(t *testing.T) {
		emptyClient := fake.NewClientBuilder().WithScheme(scheme).Build()
		emptyReconciler := &RunReconciler{
			Client:              emptyClient,
			APIReader:           emptyClient,
			ControllerNamespace: "eval-runner",
		}
		options := ServicePortalOptions{
			AllowedHosts:         DefaultServicePortalAllowedHosts,
			AllowedHTTPHosts:     DefaultServicePortalAllowedHTTPHosts,
			ModelCacheBackendURL: "http://eval-runner-model-cache.eval-runner.svc:8090",
		}
		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-replay-only", Namespace: "eval-runner"},
			Spec:       v1alpha1.RunSpec{Model: "openai/gpt-4o"},
		}
		_, secrets, credential, err := emptyReconciler.prepareServicePortalBinding(t.Context(), run, `task "docs/comprehension"`, options, nil, nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if credential == nil || string(secrets["openai-api-key"].GetValue()) != modelcache.FormatRunToken("run-replay-only") {
			t.Fatalf("expected per-run token for openai-api-key, got credential=%+v secrets=%v", credential, secrets)
		}
	})

	t.Run("ModelCacheBackendURL unset preserves real API key behavior", func(t *testing.T) {
		options := ServicePortalOptions{
			AllowedHosts:     DefaultServicePortalAllowedHosts,
			AllowedHTTPHosts: DefaultServicePortalAllowedHTTPHosts,
		}
		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-direct-1", Namespace: "eval-runner"},
			Spec:       v1alpha1.RunSpec{Model: "google/gemini-2.5-flash"},
		}
		_, secrets, credential, err := reconciler.prepareServicePortalBinding(t.Context(), run, `task "docs/comprehension"`, options, nil, nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if credential == nil || string(secrets[credential.CredentialName].GetValue()) != realGeminiKey {
			t.Fatalf("expected real API key %q, got %q", realGeminiKey, string(secrets[credential.CredentialName].GetValue()))
		}
	})
}

func TestBuildServicePortalEgressPolicy_ImageRegistryPush(t *testing.T) {
	const wantOCICacheBackend = "http://ocicache-service-portal.eval-runner-service-portals.svc:8080"
	baseOptions := ServicePortalOptions{
		AllowedHosts:                 DefaultServicePortalAllowedHosts,
		AllowedHTTPHosts:             DefaultServicePortalAllowedHTTPHosts,
		OCICacheServicePortalEnabled: true,
	}

	testCases := []struct {
		name               string
		imageRegistry      string
		wantDirectHosts    []string
		wantCachedHosts    []string
		wantCustomPortHost string
		wantCustomPort     int32
	}{
		{
			name:            "Artifact Registry pushes directly while keeping ocicache for other pkg.dev hosts",
			imageRegistry:   "us-central1-docker.pkg.dev/my-proj/eval-images",
			wantDirectHosts: []string{"us-central1-docker.pkg.dev"},
			wantCachedHosts: []string{"europe-west1-docker.pkg.dev", "ghcr.io"},
		},
		{
			name:            "gcr.io bypasses ocicache without policy tie",
			imageRegistry:   "gcr.io/my-proj/eval-images",
			wantDirectHosts: []string{"gcr.io"},
			wantCachedHosts: []string{"ghcr.io"},
		},
		{
			name:            "docker.io allows direct registry-1.docker.io and auth.docker.io bypassing ocicache",
			imageRegistry:   "docker.io/my-org",
			wantDirectHosts: []string{"docker.io", "registry-1.docker.io", "auth.docker.io"},
			wantCachedHosts: []string{"ghcr.io"},
		},
		{
			name:               "custom port registry creates explicit port HTTPS rule",
			imageRegistry:      "registry.internal.example:5000/eval-images",
			wantCustomPortHost: "registry.internal.example",
			wantCustomPort:     5000,
			wantCachedHosts:    []string{"ghcr.io"},
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			options := baseOptions
			options.imageRegistryPush = testCase.imageRegistry
			policy := buildServicePortalEgressPolicy(options, nil, nil, nil)
			if err := policy.Validate(); err != nil {
				t.Fatalf("policy.Validate() failed: %v", err)
			}
			for _, directHost := range testCase.wantDirectHosts {
				matched := policy.Match(portalsv1.ProtocolHTTPS, directHost, 443)
				if matched == nil || matched.GetHttps().GetEffects() != nil {
					t.Errorf("expected direct plain HTTPS rule for %s, got %v", directHost, matched)
				}
			}
			for _, cachedHost := range testCase.wantCachedHosts {
				matched := policy.Match(portalsv1.ProtocolHTTPS, cachedHost, 443)
				if matched == nil || matched.GetHttps().GetEffects().GetBackendUrl() != wantOCICacheBackend {
					t.Errorf("expected %s to use ocicache-service-portal, got %v", cachedHost, matched)
				}
			}
			if testCase.wantCustomPortHost != "" {
				if matched := policy.Match(portalsv1.ProtocolHTTPS, testCase.wantCustomPortHost, testCase.wantCustomPort); matched == nil {
					t.Errorf("expected %s:%d to match", testCase.wantCustomPortHost, testCase.wantCustomPort)
				}
				if matched := policy.Match(portalsv1.ProtocolHTTPS, testCase.wantCustomPortHost, 443); matched != nil {
					t.Errorf("expected %s:443 not to match custom-port rule, got %v", testCase.wantCustomPortHost, matched)
				}
			}
		})
	}
}
