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
	"syscall"
	"time"

	"github.com/gke-labs/eval-runner/pkg/sessionserver"
	"github.com/gke-labs/eval-runner/pkg/version"
)

func main() {
	var listenAddress string
	var databasePath string
	var maxWatchEvents int64
	var showVersion bool

	flag.StringVar(&listenAddress, "listen-addr", ":8080", "TCP address for the HTTP server to listen on")
	flag.StringVar(&databasePath, "db-path", "/data/sessions.db", "Path to the SQLite database file")
	flag.Int64Var(&maxWatchEvents, "max-watch-events", sessionserver.DefaultMaxWatchEvents, "Maximum number of historical watch events retained in SQLite (negative disables compaction)")
	flag.BoolVar(&showVersion, "version", false, "Print version information and exit")
	flag.Parse()

	if showVersion {
		fmt.Println(version.String())
		os.Exit(0)
	}

	store, err := sessionserver.OpenStore(sessionserver.StoreOptions{
		Path:           databasePath,
		MaxWatchEvents: maxWatchEvents,
	})
	if err != nil {
		log.Fatalf("unable to open session store at %q: %v", databasePath, err)
	}
	defer func() {
		if closeErr := store.Close(); closeErr != nil {
			log.Printf("error closing session store: %v", closeErr)
		}
	}()

	handler := sessionserver.NewServer(store)

	// WriteTimeout is intentionally left unset (0) so long-lived Kubernetes WATCH streams
	// are not terminated prematurely; per-watch timeoutSeconds controls stream lifetime.
	httpServer := &http.Server{
		Addr:              listenAddress,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		log.Printf("sessionserver %s listening on %s (db=%s)", version.String(), listenAddress, databasePath)
		if serveErr := httpServer.ListenAndServe(); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			log.Fatalf("HTTP server failed: %v", serveErr)
		}
	}()

	<-ctx.Done()
	log.Println("shutting down sessionserver gracefully...")

	// Unblock active WATCH streams first while keeping SQLite open so in-flight CRUD/status
	// requests finish cleanly during HTTP server drain, then close the database via defer.
	store.CloseWatches()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if shutdownErr := httpServer.Shutdown(shutdownCtx); shutdownErr != nil {
		log.Printf("HTTP server shutdown error: %v", shutdownErr)
	}
}
