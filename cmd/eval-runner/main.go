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

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/artifacts/sinkconfig"
	"github.com/gke-labs/eval-runner/pkg/configkeys"
	"github.com/gke-labs/eval-runner/pkg/controller"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/forge"
	consumer "github.com/gke-labs/eval-runner/pkg/forge/consumer"
	forgegithub "github.com/gke-labs/eval-runner/pkg/forge/github"
	"github.com/gke-labs/eval-runner/pkg/forge/gitremote"
	"github.com/gke-labs/eval-runner/pkg/forge/store"
	"github.com/gke-labs/eval-runner/pkg/forge/syncer"
	"github.com/gke-labs/eval-runner/pkg/github"
	"github.com/gke-labs/eval-runner/pkg/modelcache"
	"github.com/gke-labs/eval-runner/pkg/options"
	"github.com/gke-labs/eval-runner/pkg/pki"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
	"github.com/gke-labs/eval-runner/pkg/version"
	serviceportalclient "github.com/gke-labs/service-portals/pkg/client"
	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	discoveryk8s "k8s.io/client-go/discovery"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
)

const (
	defaultLeaderElectionID      = "eval-runner-leader-election"
	defaultStartupRetryTimeout   = 2 * time.Minute
	defaultStartupAttemptTimeout = 10 * time.Second
)

var (
	defaultStartupBackoff = wait.Backoff{
		Duration: 1 * time.Second,
		Factor:   2.0,
		Jitter:   0.1,
		Steps:    8,
	}
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(v1alpha1.AddToScheme(scheme))
	utilruntime.Must(sandboxv1beta1.AddToScheme(scheme))
}

func checkSandboxCRD(discoveryClient discoveryk8s.DiscoveryInterface) error {
	resources, err := discoveryClient.ServerResourcesForGroupVersion("agents.x-k8s.io/v1beta1")
	if err != nil {
		return fmt.Errorf("groupVersion agents.x-k8s.io/v1beta1 not found: %w", err)
	}
	for _, r := range resources.APIResources {
		if r.Kind == "Sandbox" {
			return nil
		}
	}
	return fmt.Errorf("resource kind Sandbox not found in agents.x-k8s.io/v1beta1")
}

type startupOptions struct {
	Namespace              string `desc:"Namespace in which the controller operates"`
	SandboxNamespace       string `desc:"Namespace in which sandboxes are spawned"`
	HealthProbeBindAddress string `desc:"The address the probe endpoint binds to."`
	MaxStdoutBytes         int64  `desc:"Maximum stdout bytes buffered from discovery execution"`
	MaxStderrBytes         int64  `desc:"Maximum stderr bytes buffered from discovery execution"`
	MaxDiscoveryAttempts   int    `desc:"Maximum number of git clone retry attempts on failure"`
	ControllerImage        string `desc:"Container image of the eval-runner controller (discovered from controller pod if unset)"`
	SampleRunnerImage      string `desc:"Container image used for sample execution and discovery sandboxes (derived from controller pod image if unset)"`
	LeaderElect            bool   `desc:"Enable leader election for controller manager. Enabling this will ensure only one instance of the controller is active."`
	ForgeDB                string `desc:"Filesystem path to local bbolt database for forge state"`
	ModelCacheBindAddress  string `desc:"Optional HTTP listen address for the model cache reverse proxy (empty = disabled)"`
}

var _ options.Defaulter = (*startupOptions)(nil)

func (runnerStartup *startupOptions) InitDefaults() {
	runnerStartup.Namespace = discovery.DefaultControllerNamespace
	runnerStartup.SandboxNamespace = discovery.DefaultSandboxNamespace
	runnerStartup.HealthProbeBindAddress = ":8081"
	runnerStartup.MaxStdoutBytes = discovery.MaxStdoutBytes
	runnerStartup.MaxStderrBytes = discovery.MaxStderrBytes
	runnerStartup.MaxDiscoveryAttempts = controller.DefaultMaxDiscoveryAttempts
	runnerStartup.LeaderElect = true
	runnerStartup.ForgeDB = "/tmp/forge.db"
}

func (runnerStartup *startupOptions) NormalizeAndValidate() error {
	if strings.TrimSpace(runnerStartup.Namespace) == "" {
		runnerStartup.Namespace = discovery.DefaultControllerNamespace
	} else {
		runnerStartup.Namespace = strings.TrimSpace(runnerStartup.Namespace)
	}
	if strings.TrimSpace(runnerStartup.SandboxNamespace) == "" {
		runnerStartup.SandboxNamespace = discovery.DefaultSandboxNamespace
	} else {
		runnerStartup.SandboxNamespace = strings.TrimSpace(runnerStartup.SandboxNamespace)
	}
	if strings.TrimSpace(runnerStartup.HealthProbeBindAddress) == "" {
		runnerStartup.HealthProbeBindAddress = ":8081"
	} else {
		runnerStartup.HealthProbeBindAddress = strings.TrimSpace(runnerStartup.HealthProbeBindAddress)
	}
	if strings.TrimSpace(runnerStartup.ForgeDB) == "" {
		runnerStartup.ForgeDB = "/tmp/forge.db"
	} else {
		runnerStartup.ForgeDB = strings.TrimSpace(runnerStartup.ForgeDB)
	}
	runnerStartup.ControllerImage = strings.TrimSpace(runnerStartup.ControllerImage)
	runnerStartup.SampleRunnerImage = strings.TrimSpace(runnerStartup.SampleRunnerImage)
	runnerStartup.ModelCacheBindAddress = strings.TrimSpace(runnerStartup.ModelCacheBindAddress)
	return nil
}

func bindRunnerFlags(flagSet *flag.FlagSet, startup *startupOptions, controllerOptions *controller.Options) error {
	if err := options.InitDefaults(startup); err != nil {
		return err
	}
	if err := options.BindFlags(flagSet, startup); err != nil {
		return err
	}
	return controller.BindFlags(flagSet, controllerOptions)
}

func resolveStartupOptions(resolveOptions ...options.ResolveOption) (startupOptions, error) {
	var resolved startupOptions
	if err := options.Resolve(&resolved, resolveOptions...); err != nil {
		return startupOptions{}, err
	}
	if err := resolved.NormalizeAndValidate(); err != nil {
		return startupOptions{}, err
	}
	return resolved, nil
}

func main() {
	var boundStartup startupOptions
	var boundControllerOptions controller.Options
	if err := bindRunnerFlags(flag.CommandLine, &boundStartup, &boundControllerOptions); err != nil {
		fmt.Fprintf(os.Stderr, "unable to bind flags: %v\n", err)
		os.Exit(1)
	}

	var probeTCP string
	flag.StringVar(&probeTCP, "probe-tcp", "", "Internal e2e diagnostic probe TCP connection to host:port and exit 0 on success, 1 on error")
	var showVersion bool
	flag.BoolVar(&showVersion, "version", false, "Print version information and exit")

	klog.InitFlags(flag.CommandLine)
	flag.Parse()

	if probeTCP != "" {
		conn, err := net.DialTimeout("tcp", probeTCP, 5*time.Second)
		if err != nil {
			fmt.Fprintf(os.Stderr, "probe failed: %v\n", err)
			os.Exit(1)
		}
		if closeErr := conn.Close(); closeErr != nil {
			fmt.Fprintf(os.Stderr, "close error: %v\n", closeErr)
		}
		fmt.Printf("probe connected to %s successfully\n", probeTCP)
		os.Exit(0)
	}

	if showVersion {
		fmt.Println(version.String())
		os.Exit(0)
	}

	defer klog.Flush()
	ctrl.SetLogger(klog.NewKlogr())
	setupLog.Info("starting eval-runner controller", "version", version.String())

	resolvedStartup, err := resolveStartupOptions(options.WithFlagSet(flag.CommandLine))
	if err != nil {
		setupLog.Error(err, "invalid startup options")
		os.Exit(1)
	}

	evalRunnerNamespace := resolvedStartup.Namespace
	sandboxNamespace := resolvedStartup.SandboxNamespace
	probeAddr := resolvedStartup.HealthProbeBindAddress
	maxStdoutBytes := resolvedStartup.MaxStdoutBytes
	maxStderrBytes := resolvedStartup.MaxStderrBytes
	maxDiscoveryAttempts := resolvedStartup.MaxDiscoveryAttempts
	controllerImage := resolvedStartup.ControllerImage
	sampleRunnerImage := resolvedStartup.SampleRunnerImage
	leaderElect := resolvedStartup.LeaderElect
	forgeDBPath := resolvedStartup.ForgeDB

	cfg := ctrl.GetConfigOrDie()

	kubeClient, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		setupLog.Error(err, "unable to create kubernetes client")
		os.Exit(1)
	}

	dynamicClient, err := dynamic.NewForConfig(cfg)
	if err != nil {
		setupLog.Error(err, "unable to create dynamic client")
		os.Exit(1)
	}

	imageContext, cancelImageLookup := context.WithTimeout(context.Background(), defaultStartupRetryTimeout)
	controllerImage, sampleRunnerImage, err = resolveControllerImages(
		imageContext, kubeClient, defaultStartupBackoff, setupLog,
		controllerImage, sampleRunnerImage, os.Getenv("POD_NAME"), os.Getenv("POD_NAMESPACE"),
	)
	cancelImageLookup()
	if err != nil {
		setupLog.Error(err, "unable to resolve controller and sample-runner images")
		os.Exit(1)
	}

	// Pre-requisite check: Fail fast if agent-sandbox CRD is missing
	discoveryClient, err := discoveryk8s.NewDiscoveryClientForConfig(cfg)
	if err != nil {
		setupLog.Error(err, "unable to create discovery client")
		os.Exit(1)
	}

	if err := checkSandboxCRD(discoveryClient); err != nil {
		setupLog.Error(err, "agent-sandbox CRD (agents.x-k8s.io/v1beta1) is missing; agent-sandbox must be installed as a prerequisite")
		os.Exit(1)
	}

	cacheOptions := newCacheOptions(evalRunnerNamespace, sandboxNamespace)

	mgr, err := ctrl.NewManager(cfg, newManagerOptions(scheme, cacheOptions, leaderElect, evalRunnerNamespace, probeAddr))
	if err != nil {
		setupLog.Error(err, "unable to start manager")
		os.Exit(1)
	}

	clusterDefaults := inClusterConfigDefaults(cfg, evalRunnerNamespace)

	var clusterConfig controller.ClusterConfig
	cfgCtx, cfgCancel := context.WithTimeout(context.Background(), defaultStartupRetryTimeout)
	err = retryStartup(cfgCtx, defaultStartupBackoff, setupLog, "load cluster configuration", func(attemptCtx context.Context) error {
		var loadErr error
		clusterConfig, loadErr = controller.LoadAndResolveWithDefaults(
			attemptCtx,
			mgr.GetAPIReader(),
			evalRunnerNamespace,
			controller.DefaultConfigMapName,
			clusterDefaults,
			setupLog,
			options.WithFlagSet(flag.CommandLine),
		)
		return loadErr
	})
	cfgCancel()
	if err != nil {
		setupLog.Error(err, "failed to load cluster configuration", "configmap", controller.DefaultConfigMapName, "namespace", evalRunnerNamespace)
		os.Exit(1)
	}

	servicePortalClient, closeServicePortalClient, err := newServicePortalClient(clusterConfig.ServicePortal, setupLog)
	if err != nil {
		setupLog.Error(err, "unable to create service portal client")
		os.Exit(1)
	}
	defer closeServicePortalClient()

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up ready check")
		os.Exit(1)
	}

	clientFactory := sandboxclient.DefaultFactory(
		sandboxclient.WithStdoutLimit(maxStdoutBytes),
		sandboxclient.WithStderrLimit(maxStderrBytes),
	)

	pkiManager := pki.NewManager(mgr.GetClient(), evalRunnerNamespace, sandboxNamespace)
	pkiCtx, pkiCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer pkiCancel()
	// Ensure CA certificate secret is created; intentionally not leader-gated as EnsureCA is idempotent across rolling pods.
	if _, err := pkiManager.EnsureCA(pkiCtx); err != nil {
		setupLog.Error(err, "unable to bootstrap sandbox CA")
		os.Exit(1)
	}

	sink, err := sinkconfig.NewStore(context.Background(), clusterConfig.ArtifactConfig())
	if err != nil {
		setupLog.Error(err, "unable to configure GCS artifact sink", "bucket", clusterConfig.ArtifactBucket)
		os.Exit(1)
	}
	if clusterConfig.ArtifactBucket != "" && sink != nil {
		probeCtx, probeCancel := context.WithTimeout(context.Background(), 10*time.Second)
		probeErr := sinkconfig.ProbeStore(probeCtx, sink)
		probeCancel()
		if probeErr != nil {
			setupLog.Error(probeErr, "artifactBucket is set but artifact storage is unavailable; ensure workload identity or pod credentials are configured, or set artifactBucket to disabled in eval-runner-config", "bucket", clusterConfig.ArtifactBucket, "disableValue", configkeys.ConfigSentinelDisabled)
			if closeErr := sink.Close(); closeErr != nil {
				setupLog.Error(closeErr, "closing artifact sink")
			}
			os.Exit(1)
		}
	}
	if sink == nil {
		tempArtifactDir, err := os.MkdirTemp("", "eval-runner-artifacts-*")
		if err != nil {
			setupLog.Error(err, "unable to create temporary artifact directory")
			os.Exit(1)
		}
		setupLog.Info("neither artifactBucket nor artifactDir configured; using temporary local artifact directory (non-durable across restarts: controller restarts reset Runs to Pending to re-discover)", "dir", tempArtifactDir)
		sink = &artifacts.LocalDirStore{BaseDir: tempArtifactDir, NonDurable: true}
		defer func() {
			if err := os.RemoveAll(tempArtifactDir); err != nil {
				setupLog.Error(err, "error removing temporary artifact directory on shutdown", "dir", tempArtifactDir)
			}
		}()
	}
	defer func() {
		if err := sink.Close(); err != nil {
			setupLog.Error(err, "error closing artifact sink on shutdown")
		}
	}()

	dedicatedSessionClient, err := newSessionClient(clusterConfig.SessionServerURL, mgr.GetScheme(), setupLog)
	if err != nil {
		setupLog.Error(err, "unable to create sessionserver client", "url", clusterConfig.SessionServerURL)
		os.Exit(1)
	}

	dedicatedRunClient, dedicatedRunAPIReader, dedicatedRunCache, err := newRunClient(
		clusterConfig.RunServerURL,
		evalRunnerNamespace,
		mgr.GetScheme(),
		setupLog,
	)
	if err != nil {
		setupLog.Error(err, "unable to create sessionserver Run client", "url", clusterConfig.RunServerURL)
		os.Exit(1)
	}
	if dedicatedRunCache != nil {
		if err := mgr.Add(dedicatedRunCache); err != nil {
			setupLog.Error(err, "unable to add sessionserver Run cache")
			os.Exit(1)
		}
	}

	runClient := mgr.GetClient()
	if dedicatedRunClient != nil {
		runClient = dedicatedRunClient
	}

	runEvents := controller.NewRequestSource()
	sessionEvents := controller.NewRequestSource()
	sessionMessageEvents := controller.NewRequestSource()
	assistantMessageEvents := controller.NewRequestSource()

	sandboxClientCache := controller.NewSandboxClientCache(controller.SandboxClientCacheOptions{
		Logger: setupLog.WithName("sandbox-client-cache"),
	})

	var gitMirror *controller.GitMirror
	if clusterConfig.GitMirrorEnabled {
		gitMirror = controller.NewGitMirror(controller.GitMirrorOptions{
			Client:              mgr.GetClient(),
			APIReader:           mgr.GetAPIReader(),
			PKIManager:          pkiManager,
			ClientFactory:       clientFactory,
			ClientCache:         sandboxClientCache,
			ControllerNamespace: evalRunnerNamespace,
			SandboxNamespace:    sandboxNamespace,
			StorageSize:         clusterConfig.GitMirrorStorageSize,
			SandboxOptions: discovery.SandboxOptions{
				ServerCertSecret: pki.ServerSecretName(discovery.DefaultGitMirrorSandboxName),
				CAConfigMap:      pki.DefaultCAConfigMapName,
				SandboxdImage:    clusterConfig.SandboxdImage,
				RuntimeClassName: clusterConfig.SandboxRuntimeClassName,
			},
		})
		defer gitMirror.Close()
		setupLog.Info("git-mirror enabled", "sandboxNamespace", sandboxNamespace, "storageSize", clusterConfig.GitMirrorStorageSize)
	}

	reconciler := &controller.RunReconciler{
		Client:               mgr.GetClient(),
		APIReader:            mgr.GetAPIReader(),
		RunClient:            dedicatedRunClient,
		RunAPIReader:         dedicatedRunAPIReader,
		RunCache:             dedicatedRunCache,
		SessionClient:        dedicatedSessionClient,
		Scheme:               mgr.GetScheme(),
		RunEvents:            runEvents,
		SessionEvents:        sessionEvents,
		ClientFactory:        clientFactory,
		GitMirror:            gitMirror,
		ControllerNamespace:  evalRunnerNamespace,
		SandboxNamespace:     sandboxNamespace,
		PKIManager:           pkiManager,
		Config:               clusterConfig,
		NewAgentModel:        controller.DefaultAgentModelConstructor(os.Getenv("GEMINI_API_KEY")),
		MaxMessageBytes:      discovery.MaxMessageBytes,
		MaxDiscoveryAttempts: maxDiscoveryAttempts,
		ControllerImage:      controllerImage,
		SampleRunnerImage:    sampleRunnerImage,
		ArtifactSink:         sink,
		ControllerVersion:    version.String(),
		ServicePortalClient:  servicePortalClient,
		InstanceID:           controller.NewProcessInstanceID(),
	}

	if err = reconciler.SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "Run")
		os.Exit(1)
	}

	sessionReconcilerClient := mgr.GetClient()
	sessionReconcilerAPIReader := mgr.GetAPIReader()
	if dedicatedSessionClient != nil {
		sessionReconcilerClient = dedicatedSessionClient
		sessionReconcilerAPIReader = dedicatedSessionClient
	}
	sessionReconciler := &controller.SessionReconciler{
		Client:                 sessionReconcilerClient,
		APIReader:              sessionReconcilerAPIReader,
		Scheme:                 mgr.GetScheme(),
		SessionEvents:          sessionEvents,
		SessionMessageEvents:   sessionMessageEvents,
		AssistantMessageEvents: assistantMessageEvents,
		RunEvents:              runEvents,
	}
	if err = sessionReconciler.SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "Session")
		os.Exit(1)
	}

	modelCacheStore := modelcache.NewArtifactStore(sink)

	sessionMessageReconciler := &controller.SessionMessageReconciler{
		Client:                 mgr.GetClient(),
		APIReader:              mgr.GetAPIReader(),
		SessionClient:          dedicatedSessionClient,
		Scheme:                 mgr.GetScheme(),
		SessionMessageEvents:   sessionMessageEvents,
		AssistantMessageEvents: assistantMessageEvents,
		SessionEvents:          sessionEvents,
		ClientFactory:          clientFactory,
		SandboxClientCache:     sandboxClientCache,
		ControllerNamespace:    evalRunnerNamespace,
		SandboxNamespace:       sandboxNamespace,
		PKIManager:             pkiManager,
		NewAgentModel:          controller.DefaultSessionModelConstructor(os.Getenv("GEMINI_API_KEY")),
		ModelCacheMode:         clusterConfig.ModelCacheMode,
		ModelCacheStore:        modelCacheStore,
		Logger:                 setupLog.WithName("session-message"),
		MaxMessageBytes:        discovery.MaxMessageBytes,
	}
	sessionReconciler.OnSessionFinalized = sessionMessageReconciler.CloseSandboxClient
	if err = sessionMessageReconciler.SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "SessionMessage")
		os.Exit(1)
	}

	var modelCacheHTTPHandler *modelcache.HTTPHandler
	if resolvedStartup.ModelCacheBindAddress != "" {
		modelCacheLogger := setupLog.WithName("model-cache")
		modelCacheHTTPHandler = modelcache.NewHTTPHandler(modelcache.HTTPOptions{
			Mode:   clusterConfig.ModelCacheMode,
			Store:  modelCacheStore,
			Logger: modelCacheLogger,
			InjectCredentials: controller.NewModelCacheCredentialInjector(controller.ModelCacheCredentialInjectorOptions{
				RunReader:           runClient,
				SecretReader:        mgr.GetAPIReader(),
				ControllerNamespace: evalRunnerNamespace,
				ModelBaseURL:        reconciler.ServicePortalModelBaseURL,
				Logger:              modelCacheLogger,
			}),
			ResolveMode: controller.NewModelCacheModeResolver(
				runClient,
				evalRunnerNamespace,
				func() modelcache.Mode {
					if modelCacheHTTPHandler == nil {
						return clusterConfig.ModelCacheMode
					}
					return modelCacheHTTPHandler.Mode()
				},
				modelCacheLogger,
			),
		})
		modelCacheServer := &http.Server{
			Addr:              resolvedStartup.ModelCacheBindAddress,
			Handler:           modelCacheHTTPHandler,
			ReadHeaderTimeout: 30 * time.Second,
		}
		if err := mgr.Add(manager.RunnableFunc(func(ctx context.Context) error {
			errCh := make(chan error, 1)
			go func() {
				setupLog.Info("starting model cache HTTP proxy", "addr", modelCacheServer.Addr, "mode", modelCacheHTTPHandler.Mode())
				if serveErr := modelCacheServer.ListenAndServe(); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
					errCh <- serveErr
					return
				}
				errCh <- nil
			}()
			select {
			case serveErr := <-errCh:
				return serveErr
			case <-ctx.Done():
				shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if shutdownErr := modelCacheServer.Shutdown(shutdownCtx); shutdownErr != nil {
					setupLog.Error(shutdownErr, "error shutting down model cache HTTP proxy")
				}
				return <-errCh
			}
		})); err != nil {
			setupLog.Error(err, "unable to add model cache HTTP server runnable")
			os.Exit(1)
		}
	}

	// Precedence: App installation token > plain token > unauthenticated;
	// polling uses them; never fail a poll for lack of a token.
	var ghClient *github.HTTPClient
	var hasCreds bool
	credCtx, credCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer credCancel()

	if clusterConfig.GitHub.GithubAppSecret != "" {
		sec, err := kubeClient.CoreV1().Secrets(evalRunnerNamespace).Get(credCtx, clusterConfig.GitHub.GithubAppSecret, metav1.GetOptions{})
		if err == nil && sec != nil {
			appIDStr := string(sec.Data["app-id"])
			instIDStr := string(sec.Data["installation-id"])
			privKey := sec.Data["private-key"]
			slug := string(sec.Data["app-slug"])
			if strings.TrimSpace(appIDStr) != "" && strings.TrimSpace(instIDStr) != "" && len(privKey) > 0 {
				appAuth, err := github.NewAppTokenProvider(github.AppConfig{
					AppID:          strings.TrimSpace(appIDStr),
					InstallationID: strings.TrimSpace(instIDStr),
					PrivateKeyPEM:  privKey,
					AppSlug:        strings.TrimSpace(slug),
				})
				if err == nil {
					ghClient = github.NewHTTPClient(github.HTTPClientConfig{
						AppAuth:               appAuth,
						RateLimitFloorPercent: clusterConfig.GitHub.RateLimitFloorPercent,
					})
					hasCreds = true
					setupLog.Info("resolved GitHub App installation token credentials at startup", "appID", appIDStr, "installationID", instIDStr)
				} else {
					setupLog.Info("failed to initialize GitHub App token provider at startup; checking fallback", "error", err)
				}
			}
		} else {
			setupLog.Info("GitHub App secret not found at startup; checking fallback", "secret", clusterConfig.GitHub.GithubAppSecret)
		}
	}

	if ghClient == nil && clusterConfig.GitHub.GithubTokenSecret != "" {
		sec, err := kubeClient.CoreV1().Secrets(evalRunnerNamespace).Get(credCtx, clusterConfig.GitHub.GithubTokenSecret, metav1.GetOptions{})
		if err == nil && sec != nil {
			tok := string(sec.Data["token"])
			if strings.TrimSpace(tok) != "" {
				ghClient = github.NewHTTPClient(github.HTTPClientConfig{
					Token:                 strings.TrimSpace(tok),
					RateLimitFloorPercent: clusterConfig.GitHub.RateLimitFloorPercent,
				})
				hasCreds = true
				setupLog.Info("resolved GitHub plain token credentials at startup", "secret", clusterConfig.GitHub.GithubTokenSecret)
			}
		} else {
			setupLog.Info("GitHub token secret not found at startup; checking fallback", "secret", clusterConfig.GitHub.GithubTokenSecret)
		}
	}

	if ghClient == nil {
		ghClient = github.NewHTTPClient(github.HTTPClientConfig{
			RateLimitFloorPercent: clusterConfig.GitHub.RateLimitFloorPercent,
		})
		setupLog.Info("no GitHub credentials configured; operating unauthenticated within 60/h rate limit")
	}

	if hasCreds {
		reconciler.GitHubClient = ghClient
	}

	forgeStore, err := store.Open(forgeDBPath)
	if err != nil {
		setupLog.Error(err, "unable to open forge database", "path", forgeDBPath)
		os.Exit(1)
	}
	defer func() {
		if err := forgeStore.Close(); err != nil {
			setupLog.Error(err, "error closing forge database on shutdown")
		}
	}()

	gitRemoteForge := gitremote.New()
	ghForge := forgegithub.New(
		forgegithub.WithClient(ghClient),
		forgegithub.WithStore(forgeStore),
	)
	forgeRegistry := forge.NewDefaultRegistry(ghForge, gitRemoteForge)

	comparisonReconciler := &controller.ComparisonReconciler{
		Client:              mgr.GetClient(),
		APIReader:           mgr.GetAPIReader(),
		RunClient:           dedicatedRunClient,
		RunCache:            dedicatedRunCache,
		Scheme:              mgr.GetScheme(),
		ArtifactSink:        sink,
		ControllerNamespace: evalRunnerNamespace,
		GitHub:              clusterConfig.GitHub,
		Model:               clusterConfig.Model,
		ComparisonTTL:       clusterConfig.ComparisonTTL,
		AffinityMode:        clusterConfig.AffinityMode,
		ForgeRegistry:       forgeRegistry,
		GitHubClient:        ghClient,
	}

	if err = comparisonReconciler.SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "Comparison")
		os.Exit(1)
	}

	var repoNames []string
	for _, r := range clusterConfig.Repositories {
		repoNames = append(repoNames, r.Name)
	}

	forgeConsumer := consumer.New(mgr.GetClient(), consumer.Config{
		Namespace:                evalRunnerNamespace,
		DefaultModel:             clusterConfig.Model.DefaultModel,
		DefaultCohort:            clusterConfig.DefaultCohort,
		DefaultBatchSize:         clusterConfig.DefaultBatchSize,
		DefaultMaxSamplesPerEval: clusterConfig.DefaultMaxSamplesPerEval,
		DefaultBudgetUSD:         clusterConfig.DefaultBudgetUSD,
		TrackedRepos:             clusterConfig.Repositories,
		IsMultiRepo:              consumer.IsMultiRepo(repoNames),
		Store:                    forgeStore,
		RunClient:                dedicatedRunClient,
	})

	forgeSyncer := syncer.New(syncer.SyncerOptions{
		Store:                 forgeStore,
		Registry:              forgeRegistry,
		GitRemoteForge:        gitRemoteForge,
		Consumer:              forgeConsumer,
		Repositories:          clusterConfig.Repositories,
		LsRemoteInterval:      clusterConfig.LsRemoteInterval,
		FullReconcileInterval: clusterConfig.FullReconcileInterval,
		RateLimitFloorPercent: clusterConfig.GitHub.RateLimitFloorPercent,
	})

	if err := mgr.Add(forgeSyncer); err != nil {
		setupLog.Error(err, "unable to add forge syncer runnable")
		os.Exit(1)
	}

	fqdnVersion, fqdnSupported, err := discovery.DetectFQDNNetworkPolicyAPIVersion(discoveryClient)
	if err != nil {
		setupLog.Info("unable to detect FQDNNetworkPolicy support; skipping FQDN egress narrowing", "error", err)
	}
	if fqdnSupported {
		setupLog.Info("FQDNNetworkPolicy supported; configuring sandbox HTTPS egress narrowing",
			"apiVersion", fqdnVersion,
			"namespace", sandboxNamespace,
			"hosts", clusterConfig.SandboxEgressHosts,
		)
	} else {
		setupLog.Info("FQDNNetworkPolicy CRD not found in cluster; sandbox FQDN egress narrowing disabled until restart (requires GKE Dataplane V2 with --enable-fqdn-network-policy)")
	}

	egressController := controller.NewSandboxEgressController(controller.SandboxEgressControllerOptions{
		Client:               mgr.GetClient(),
		KubeClient:           kubeClient,
		DynamicClient:        dynamicClient,
		SandboxNamespace:     sandboxNamespace,
		FQDNSupported:        fqdnSupported,
		FQDNVersion:          fqdnVersion,
		ServicePortalEnabled: servicePortalClient != nil,
		InitialHosts:         clusterConfig.SandboxEgressHosts,
		Logger:               setupLog,
	})

	egressCtx, egressCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer egressCancel()
	// Initial egress reconcile runs before mgr.Start; intentionally not leader-gated as reconcile is create-or-update.
	if err := egressController.Reconcile(egressCtx); err != nil {
		setupLog.Error(err, "failed initial reconcile of sandbox egress network policies; continuing")
	}

	topUpRunner := controller.NewHeadTopUpRunner(controller.HeadTopUpRunnerOptions{
		Client:       runClient,
		Namespace:    evalRunnerNamespace,
		Logger:       setupLog.WithName("head-topup"),
		Config:       clusterConfig,
		ArtifactSink: sink,
	})

	if err := mgr.Add(topUpRunner); err != nil {
		setupLog.Error(err, "unable to add head top-up runner")
		os.Exit(1)
	}

	reloader := controller.NewConfigReloader(controller.ConfigReloaderOptions{
		ResolveOptions:           []options.ResolveOption{options.WithFlagSet(flag.CommandLine)},
		Defaults:                 clusterDefaults,
		Logger:                   setupLog,
		RunReconciler:            reconciler,
		SessionMessageReconciler: sessionMessageReconciler,
		ModelCacheHTTPHandler:    modelCacheHTTPHandler,
		CompReconciler:           comparisonReconciler,
		Syncer:                   forgeSyncer,
		Consumer:                 forgeConsumer,
		TopUpRunner:              topUpRunner,
		InitialConfig:            &clusterConfig,
		FQDNSyncFunc:             egressController.SyncHosts,
		PooledResourceSyncFunc:   reconciler.SyncPooledResourcesFromConfig,
		GitHubClient:             ghClient,
	})

	if err := mgr.Add(manager.RunnableFunc(func(ctx context.Context) error {
		return reconciler.StartPooledResourceReclaimer(ctx, 0)
	})); err != nil {
		setupLog.Error(err, "unable to add pooled resource reclaimer runnable")
		os.Exit(1)
	}

	if err := mgr.Add(egressController); err != nil {
		setupLog.Error(err, "unable to add sandbox egress controller runnable")
		os.Exit(1)
	}

	if err := mgr.Add(manager.RunnableFunc(func(ctx context.Context) error {
		err := sinkconfig.WatchConfigMap(ctx, kubeClient, evalRunnerNamespace, controller.DefaultConfigMapName, func(cm *corev1.ConfigMap) {
			if reloadErr := reloader.Reload(ctx, cm); reloadErr != nil {
				setupLog.Error(reloadErr, "error reloading cluster configuration")
			}
		})
		if ctx.Err() != nil {
			return nil
		}
		return err
	})); err != nil {
		setupLog.Error(err, "unable to add configmap watch runnable")
		os.Exit(1)
	}

	setupLog.Info("starting manager")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "problem running manager")
		os.Exit(1)
	}
}

func newServicePortalClient(options controller.ServicePortalOptions, logger logr.Logger) (controller.ServicePortalClient, func(), error) {
	if options.ControllerAddress == "" {
		logger.Info("Service Portal disabled (no controller address configured)")
		return nil, func() {}, nil
	}
	logger.Info("Service Portal enabled", "controllerAddress", options.ControllerAddress, "caFile", options.ControllerCAFile, "tokenFile", options.TokenFile)
	servicePortalClient, err := serviceportalclient.New(options.ClientOptions())
	if err != nil {
		return nil, nil, err
	}
	closeClient := func() {
		if closeErr := servicePortalClient.Close(); closeErr != nil {
			logger.Error(closeErr, "error closing service portal client on shutdown")
		}
	}
	return servicePortalClient, closeClient, nil
}

// newCacheOptions configures least-privilege namespaced caching for active
// controller types. Session and SessionMessage are intentionally excluded so
// historical transcripts are never listed or cached in informer memory.
func newCacheOptions(evalRunnerNamespace, sandboxNamespace string) cache.Options {
	return cache.Options{
		DefaultTransform: cache.TransformStripManagedFields(),
		ByObject: map[client.Object]cache.ByObject{
			&v1alpha1.Run{}: {
				Namespaces: map[string]cache.Config{
					evalRunnerNamespace: {},
				},
			},
			&v1alpha1.Comparison{}: {
				Namespaces: map[string]cache.Config{
					evalRunnerNamespace: {},
				},
			},
			&v1alpha1.PooledResource{}: {
				Namespaces: map[string]cache.Config{
					evalRunnerNamespace: {},
				},
			},
			&sandboxv1beta1.Sandbox{}: {
				Namespaces: map[string]cache.Config{
					sandboxNamespace: {},
				},
			},
			&corev1.Pod{}: {
				Namespaces: map[string]cache.Config{
					sandboxNamespace: {},
				},
			},
		},
	}
}

const inClusterServiceAccountTokenFile = "/var/run/secrets/kubernetes.io/serviceaccount/token"

func inClusterConfigDefaults(restConfig *rest.Config, namespace string) map[string]string {
	if restConfig == nil || restConfig.BearerTokenFile != inClusterServiceAccountTokenFile {
		return nil
	}
	return map[string]string{
		"sessionServerURL": controller.DefaultInClusterSessionServerURL(namespace),
	}
}

func newSessionClient(sessionServerURL string, scheme *runtime.Scheme, logger logr.Logger) (client.Client, error) {
	if sessionServerURL == "" {
		logger.Info("using kube-apiserver for Session and SessionMessage storage")
		return nil, nil
	}
	sessionConfig := &rest.Config{
		Host:    sessionServerURL,
		QPS:     -1,
		Timeout: 30 * time.Second,
	}
	sessionClient, err := client.New(sessionConfig, client.Options{Scheme: scheme})
	if err != nil {
		return nil, fmt.Errorf("create sessionserver client for %q: %w", sessionServerURL, err)
	}
	logger.Info("using dedicated sessionserver for Session and SessionMessage storage", "url", sessionServerURL)
	return sessionClient, nil
}

func newRunClient(runServerURL, namespace string, scheme *runtime.Scheme, logger logr.Logger) (client.Client, client.Reader, cache.Cache, error) {
	if runServerURL == "" {
		logger.Info("using kube-apiserver for Run storage")
		return nil, nil, nil, nil
	}
	watchConfig := &rest.Config{
		Host: runServerURL,
		QPS:  -1,
	}
	runCache, err := cache.New(watchConfig, cache.Options{
		Scheme:           scheme,
		DefaultTransform: cache.TransformStripManagedFields(),
		DefaultNamespaces: map[string]cache.Config{
			namespace: {},
		},
	})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("create sessionserver Run cache for %q: %w", runServerURL, err)
	}
	requestConfig := &rest.Config{
		Host:    runServerURL,
		QPS:     -1,
		Timeout: 30 * time.Second,
	}
	runAPIReader, err := client.New(requestConfig, client.Options{Scheme: scheme})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("create sessionserver Run reader for %q: %w", runServerURL, err)
	}
	runClient, err := client.New(requestConfig, client.Options{
		Scheme: scheme,
		Cache: &client.CacheOptions{
			Reader: runCache,
		},
	})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("create sessionserver Run client for %q: %w", runServerURL, err)
	}
	logger.Info("using dedicated sessionserver for Run storage", "url", runServerURL)
	return runClient, runAPIReader, runCache, nil
}

func newManagerOptions(scheme *runtime.Scheme, cacheOptions cache.Options, leaderElect bool, evalRunnerNamespace string, probeAddr string) ctrl.Options {
	return ctrl.Options{
		Scheme: scheme,
		Cache:  cacheOptions,
		Client: client.Options{
			Cache: &client.CacheOptions{
				DisableFor: []client.Object{
					&corev1.Secret{},
					&corev1.ConfigMap{},
					&networkingv1.NetworkPolicy{},
					&corev1.PersistentVolumeClaim{},
					&corev1.Service{},
					&appsv1.Deployment{},
					&v1alpha1.Session{},
					&v1alpha1.SessionMessage{},
				},
			},
		},
		LeaderElection:                leaderElect,
		LeaderElectionID:              defaultLeaderElectionID,
		LeaderElectionNamespace:       evalRunnerNamespace,
		LeaderElectionReleaseOnCancel: true,
		// Single-replica controller: fast failover is unnecessary, looser timings tolerate transient API-server stalls.
		LeaseDuration:          ptr.To(60 * time.Second),
		RenewDeadline:          ptr.To(40 * time.Second),
		RetryPeriod:            ptr.To(8 * time.Second),
		HealthProbeBindAddress: probeAddr,
	}
}

// retryStartup repeatedly executes fn using exponential backoff until it succeeds,
// the context is cancelled, or backoff steps are exhausted.
// Each attempt is given a bounded timeout (defaultStartupAttemptTimeout) so hung calls cannot consume the whole budget.
// Failed attempts are logged at INFO level with the attempt number.
// If all retries fail, the last encountered error is returned.
func retryStartup(ctx context.Context, backoff wait.Backoff, logger logr.Logger, description string, fn func(ctx context.Context) error) error {
	if fn == nil {
		return fmt.Errorf("fn is required")
	}

	var lastErr error
	attempts := 0

	err := wait.ExponentialBackoffWithContext(ctx, backoff, func(ctx context.Context) (bool, error) {
		attempts++
		attemptCtx, cancel := context.WithTimeout(ctx, defaultStartupAttemptTimeout)
		getErr := fn(attemptCtx)
		cancel()

		if getErr == nil {
			return true, nil
		}
		lastErr = getErr
		logger.Info(fmt.Sprintf("unable to %s; retrying", description), "attempt", attempts, "error", getErr)
		return false, nil
	})

	if err != nil {
		if errors.Is(ctx.Err(), context.Canceled) {
			return ctx.Err()
		}
		if lastErr != nil {
			return lastErr
		}
		return err
	}
	return nil
}

func resolveControllerImages(
	ctx context.Context, kubeClient kubernetes.Interface, backoff wait.Backoff, logger logr.Logger,
	controllerImage, sampleRunnerImage, podName, podNamespace string,
) (string, string, error) {
	if controllerImage == "" && podName != "" && podNamespace != "" {
		var pod *corev1.Pod
		err := retryStartup(ctx, backoff, logger, "get controller pod", func(attemptCtx context.Context) error {
			var getErr error
			pod, getErr = kubeClient.CoreV1().Pods(podNamespace).Get(attemptCtx, podName, metav1.GetOptions{})
			return getErr
		})
		if err != nil {
			if sampleRunnerImage == "" {
				return "", "", fmt.Errorf("unable to get controller pod %s/%s to derive sample-runner image: %w", podNamespace, podName, err)
			}
			logger.Error(err, "unable to get controller pod to discover controller image; continuing without controller image", "pod", podName, "namespace", podNamespace)
		} else if discoveredImage, findError := controller.FindEvalRunnerImage(pod); findError != nil {
			if sampleRunnerImage == "" {
				return "", "", fmt.Errorf("unable to find eval-runner container in controller pod %s/%s: %w", podNamespace, podName, findError)
			}
			logger.Error(findError, "unable to find eval-runner container in controller pod; continuing without controller image", "pod", podName, "namespace", podNamespace)
		} else {
			controllerImage = discoveredImage
			logger.Info("discovered controller image from controller pod", "controllerImage", controllerImage)
		}
	} else if controllerImage != "" {
		logger.Info("using configured controller image override", "controllerImage", controllerImage)
	}

	if sampleRunnerImage == "" {
		if controllerImage == "" {
			return "", "", fmt.Errorf("POD_NAME and POD_NAMESPACE environment variables are required when --sample-runner-image is unset")
		}
		derivedImage, err := controller.DeriveSampleRunnerImage(controllerImage)
		if err != nil {
			return "", "", fmt.Errorf("failed to derive sample-runner image from controller image %q: %w", controllerImage, err)
		}
		sampleRunnerImage = derivedImage
		logger.Info("derived sample-runner image from controller image", "image", sampleRunnerImage, "controllerImage", controllerImage)
	} else {
		logger.Info("using configured sample-runner image override", "image", sampleRunnerImage)
	}
	return controllerImage, sampleRunnerImage, nil
}
