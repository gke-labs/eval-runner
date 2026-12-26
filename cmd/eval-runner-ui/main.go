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
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/artifacts/sinkconfig"
	"github.com/gke-labs/eval-runner/pkg/options"
	"github.com/gke-labs/eval-runner/pkg/ui"
	"github.com/gke-labs/eval-runner/pkg/version"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/config"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"
)

var scheme = runtime.NewScheme()

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(v1alpha1.AddToScheme(scheme))
}

type uiReaders struct {
	client           client.Reader
	cache            client.Reader
	cacheSyncChecker func() bool
	start            func(ctx context.Context) error
	waitForSync      func(ctx context.Context) bool
}

func newRunServerReaders(ctx context.Context, runServerURL, namespace string, objectScheme *runtime.Scheme) (client.Reader, cache.Cache, error) {
	directConfig := &rest.Config{
		Host:    runServerURL,
		QPS:     -1,
		Timeout: 30 * time.Second,
	}
	runClient, err := client.New(directConfig, client.Options{Scheme: objectScheme})
	if err != nil {
		return nil, nil, fmt.Errorf("create run server client for %q: %w", runServerURL, err)
	}

	// Leave Timeout unset so long-lived informer watch streams are not aborted by http.Client.Timeout.
	watchConfig := &rest.Config{
		Host: runServerURL,
		QPS:  -1,
	}
	runInformerCache, err := cache.New(watchConfig, cache.Options{
		Scheme:                      objectScheme,
		ReaderFailOnMissingInformer: true,
		ByObject: map[client.Object]cache.ByObject{
			&v1alpha1.Run{}: {
				Namespaces: map[string]cache.Config{
					namespace: {},
				},
			},
		},
	})
	if err != nil {
		return nil, nil, fmt.Errorf("create run server cache for %q: %w", runServerURL, err)
	}
	if _, err := runInformerCache.GetInformer(ctx, &v1alpha1.Run{}, cache.BlockUntilSynced(false)); err != nil {
		return nil, nil, fmt.Errorf("initialize run informer for %q: %w", runServerURL, err)
	}
	return runClient, runInformerCache, nil
}

func startInformerCaches(ctx context.Context, caches ...cache.Cache) error {
	activeCaches := make([]cache.Cache, 0, len(caches))
	for _, informerCache := range caches {
		if informerCache != nil {
			activeCaches = append(activeCaches, informerCache)
		}
	}
	if len(activeCaches) == 0 {
		return nil
	}
	if len(activeCaches) == 1 {
		return activeCaches[0].Start(ctx)
	}

	cacheCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	errorChannel := make(chan error, len(activeCaches))
	for _, informerCache := range activeCaches {
		go func(target cache.Cache) {
			startErr := target.Start(cacheCtx)
			cancel()
			errorChannel <- startErr
		}(informerCache)
	}

	var firstErr error
	var firstCanceledErr error
	for range activeCaches {
		startErr := <-errorChannel
		if startErr == nil {
			continue
		}
		if errors.Is(startErr, context.Canceled) {
			if firstCanceledErr == nil {
				firstCanceledErr = startErr
			}
			continue
		}
		if firstErr == nil {
			firstErr = startErr
		}
	}
	if firstErr != nil {
		return firstErr
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return firstCanceledErr
}

func newUIReaders(ctx context.Context, kubeRestConfig *rest.Config, kubeClient client.Reader, namespace, runServerURL string, objectScheme *runtime.Scheme) (*uiReaders, error) {
	// Namespaced informer cache in the default namespace.
	// Sandboxes and Pods are explicitly excluded to bound memory usage.
	byObject := map[client.Object]cache.ByObject{
		&v1alpha1.Comparison{}: {
			Namespaces: map[string]cache.Config{
				namespace: {},
			},
		},
	}
	if runServerURL == "" {
		byObject[&v1alpha1.Run{}] = cache.ByObject{
			Namespaces: map[string]cache.Config{
				namespace: {},
			},
		}
	}

	kubeCacheOptions := cache.Options{
		Scheme:                      objectScheme,
		ReaderFailOnMissingInformer: true,
		ByObject:                    byObject,
	}

	// cache.New performs REST-mapper discovery to verify object namespacing.
	// This requires watched CRDs to already be installed in the cluster;
	// on a fresh install, ensure CRDs are applied before the UI deployment rolls out.
	kubeInformerCache, err := cache.New(kubeRestConfig, kubeCacheOptions)
	if err != nil {
		return nil, fmt.Errorf("create kubernetes cache: %w", err)
	}

	if runServerURL == "" {
		if _, err := kubeInformerCache.GetInformer(ctx, &v1alpha1.Run{}, cache.BlockUntilSynced(false)); err != nil {
			return nil, fmt.Errorf("initialize kubernetes run informer: %w", err)
		}
	}
	if _, err := kubeInformerCache.GetInformer(ctx, &v1alpha1.Comparison{}, cache.BlockUntilSynced(false)); err != nil {
		return nil, fmt.Errorf("initialize kubernetes comparison informer: %w", err)
	}

	var runClient client.Reader
	var runInformerCache cache.Cache
	if runServerURL != "" {
		runClient, runInformerCache, err = newRunServerReaders(ctx, runServerURL, namespace, objectScheme)
		if err != nil {
			return nil, err
		}
	}

	var cacheSynced atomic.Bool
	waitForSync := func(syncCtx context.Context) bool {
		if !kubeInformerCache.WaitForCacheSync(syncCtx) {
			return false
		}
		if runInformerCache != nil && !runInformerCache.WaitForCacheSync(syncCtx) {
			return false
		}
		cacheSynced.Store(true)
		return true
	}

	return &uiReaders{
		client:           ui.NewRunRoutingReader(kubeClient, runClient),
		cache:            ui.NewRunRoutingReader(kubeInformerCache, runInformerCache),
		cacheSyncChecker: cacheSynced.Load,
		start: func(runCtx context.Context) error {
			return startInformerCaches(runCtx, kubeInformerCache, runInformerCache)
		},
		waitForSync: waitForSync,
	}, nil
}

func main() {
	defaultNs := os.Getenv("POD_NAMESPACE")
	if defaultNs == "" {
		defaultNs = "eval-runner"
	}

	var listenAddr string
	var namespace string
	var artifactConfig sinkconfig.Config
	var uiOptions ui.Options
	var showVersion bool

	flag.StringVar(&listenAddr, "listen-addr", ":8080", "The TCP address for the HTTP server to listen on")
	flag.StringVar(&namespace, "namespace", defaultNs, "Default Kubernetes namespace to query for Runs and Comparisons")
	if err := sinkconfig.BindFlags(flag.CommandLine, &artifactConfig); err != nil {
		log.Fatalf("unable to bind artifact storage flags: %v", err)
	}
	if err := ui.BindFlags(flag.CommandLine, &uiOptions); err != nil {
		log.Fatalf("unable to bind UI flags: %v", err)
	}
	flag.BoolVar(&showVersion, "version", false, "Print version information and exit")
	klog.InitFlags(flag.CommandLine)
	flag.Parse()

	if showVersion {
		fmt.Println(version.String())
		os.Exit(0)
	}

	defer klog.Flush()
	ctrllog.SetLogger(klog.NewKlogr())

	log.Printf("starting eval-runner-ui %s on %s (namespace %s)", version.String(), listenAddr, namespace)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	restCfg, err := config.GetConfig()
	if err != nil {
		log.Fatalf("unable to get kubeconfig: %v", err)
	}

	k8sClient, err := client.New(restCfg, client.Options{Scheme: scheme})
	if err != nil {
		log.Fatalf("unable to create kubernetes client: %v", err)
	}

	cm, err := sinkconfig.LoadConfigMap(ctx, k8sClient, namespace, sinkconfig.DefaultConfigMapName)
	if err != nil {
		log.Printf("warning: unable to read cluster configmap %s/%s: %v", namespace, sinkconfig.DefaultConfigMapName, err)
	}
	resolvedUIOptions, err := ui.ResolveOptions(cm, options.WithFlagSet(flag.CommandLine))
	if err != nil {
		log.Fatalf("unable to resolve UI configuration: %v", err)
	}
	if resolvedUIOptions.RunServerURL != "" {
		log.Printf("using dedicated run server for Run reads and watches: %s", resolvedUIOptions.RunServerURL)
	} else {
		log.Printf("using kube-apiserver for Run and Comparison reads and watches")
	}

	readers, err := newUIReaders(ctx, restCfg, k8sClient, namespace, resolvedUIOptions.RunServerURL, scheme)
	if err != nil {
		log.Fatalf("unable to initialize UI readers: %v", err)
	}

	go func() {
		if err := readers.start(ctx); err != nil && !errors.Is(err, context.Canceled) {
			log.Fatalf("informer cache failed: %v", err)
		}
	}()

	go func() {
		if readers.waitForSync(ctx) {
			log.Printf("informer cache synced for namespace %s", namespace)
		}
	}()

	resolvedArtifactConfig, err := sinkconfig.Resolve(cm, options.WithFlagSet(flag.CommandLine))
	if err != nil {
		log.Printf("warning: unable to resolve artifact configuration from configmap %s/%s: %v", namespace, sinkconfig.DefaultConfigMapName, err)
		resolvedArtifactConfig, err = sinkconfig.Resolve(nil, options.WithFlagSet(flag.CommandLine))
		if err != nil {
			log.Fatalf("unable to resolve artifact configuration: %v", err)
		}
	}

	var sink artifacts.Store
	if resolvedArtifactConfig.ArtifactBucket != "" || resolvedArtifactConfig.ArtifactDir != "" {
		s, err := sinkconfig.NewStore(ctx, resolvedArtifactConfig)
		if err != nil {
			log.Printf("warning: unable to configure artifact sink (bucket=%q, dir=%q): %v", resolvedArtifactConfig.ArtifactBucket, resolvedArtifactConfig.ArtifactDir, err)
		} else {
			sink = s
			if sink != nil {
				log.Printf("configured artifact sink for UI (bucket=%q, dir=%q)", resolvedArtifactConfig.ArtifactBucket, resolvedArtifactConfig.ArtifactDir)
			}
		}
	} else {
		log.Printf("no artifact storage configured; sample trajectories will show configuration guidance")
	}

	server := ui.NewServer(ui.Config{
		Client:           readers.client,
		Cache:            readers.cache,
		CacheSyncChecker: readers.cacheSyncChecker,
		DefaultNamespace: namespace,
		RunServerURL:     resolvedUIOptions.RunServerURL,
		ArtifactSink:     sink,
		Version:          version.String(),
	})
	if sink != nil {
		defer func() {
			if err := sink.Close(); err != nil {
				log.Printf("error closing artifact sink on shutdown: %v", err)
			}
		}()
	}

	kubeClient, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		log.Printf("warning: unable to create kubernetes client for configmap watch: %v", err)
	} else {
		lastArtifactConfig := resolvedArtifactConfig
		go func() {
			if watchErr := sinkconfig.WatchConfigMap(ctx, kubeClient, namespace, sinkconfig.DefaultConfigMapName, func(updatedConfigMap *corev1.ConfigMap) {
				if updatedArtifactConfig, resolveErr := sinkconfig.Resolve(updatedConfigMap, options.WithFlagSet(flag.CommandLine)); resolveErr != nil {
					log.Printf("warning: invalid artifact configuration in configmap: %v", resolveErr)
				} else {
					logArtifactConfigChanges(lastArtifactConfig, updatedArtifactConfig)
					lastArtifactConfig = updatedArtifactConfig
				}
				if updatedUIOptions, resolveErr := ui.ResolveOptions(updatedConfigMap, options.WithFlagSet(flag.CommandLine)); resolveErr != nil {
					log.Printf("warning: invalid UI configuration in configmap: %v", resolveErr)
				} else if updatedUIOptions.RunServerURL != resolvedUIOptions.RunServerURL {
					log.Printf("warning: runServerURL changed in configmap (previous=%q, configured=%q); restart eval-runner-ui to take effect",
						resolvedUIOptions.RunServerURL, updatedUIOptions.RunServerURL)
				}
			}); watchErr != nil && !errors.Is(watchErr, context.Canceled) {
				log.Printf("warning: configmap watcher exited: %v", watchErr)
			}
		}()
	}

	httpServer := &http.Server{
		Addr:              listenAddr,
		Handler:           server,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	go func() {
		log.Printf("eval-runner-ui listening on %s (default namespace: %s)", listenAddr, namespace)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("HTTP server failed: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("shutting down eval-runner-ui gracefully...")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		log.Printf("HTTP server shutdown error: %v", err)
	}
	fmt.Println("eval-runner-ui stopped")
}

func logArtifactConfigChanges(previous, updated sinkconfig.Config) {
	if previous.ArtifactBucket != updated.ArtifactBucket {
		log.Printf("warning: artifactBucket changed in configmap (previous=%q, configured=%q); restart eval-runner-ui to apply artifact storage changes",
			previous.ArtifactBucket, updated.ArtifactBucket)
	}
	if previous.ArtifactDir != updated.ArtifactDir {
		log.Printf("warning: artifactDir changed in configmap (previous=%q, configured=%q); restart eval-runner-ui to apply artifact storage changes",
			previous.ArtifactDir, updated.ArtifactDir)
	}
	if previous.ArtifactBucket == updated.ArtifactBucket &&
		previous.ArtifactDir == updated.ArtifactDir &&
		previous != updated {
		log.Printf("warning: artifact storage configuration changed in configmap; restart eval-runner-ui to apply artifact storage changes")
	}
}
