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

package sessionserver

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"

	apiv1alpha1 "github.com/gke-labs/eval-runner/api/v1alpha1"
)

func TestWatchClientDisconnectCleansUpSubscriber(t *testing.T) {
	store, err := OpenStore(StoreOptions{Path: filepath.Join(t.TempDir(), "sessions.db")})
	if err != nil {
		t.Fatalf("OpenStore failed: %v", err)
	}
	t.Cleanup(func() {
		_ = store.Close()
	})

	httpServer := httptest.NewServer(NewServer(store))
	t.Cleanup(httpServer.Close)

	watchCtx, cancelWatch := context.WithCancel(t.Context())
	defer cancelWatch()

	request, err := http.NewRequestWithContext(watchCtx, http.MethodGet,
		httpServer.URL+"/apis/evalrunner.gke-labs.dev/v1alpha1/namespaces/eval-runner/sessions?watch=true&resourceVersion=1",
		nil,
	)
	if err != nil {
		t.Fatalf("creating watch request failed: %v", err)
	}
	response, err := httpServer.Client().Do(request)
	if err != nil {
		t.Fatalf("starting watch failed: %v", err)
	}
	if response.StatusCode != http.StatusOK {
		_ = response.Body.Close()
		t.Fatalf("watch status = %d, want 200", response.StatusCode)
	}

	waitForSubscriberCount(t, store, 1)

	cancelWatch()
	_ = response.Body.Close()

	waitForSubscriberCount(t, store, 0)
}

func TestCloseWatchesUnblocksWatchWhileDatabaseStaysOpen(t *testing.T) {
	store, err := OpenStore(StoreOptions{Path: filepath.Join(t.TempDir(), "sessions.db")})
	if err != nil {
		t.Fatalf("OpenStore failed: %v", err)
	}
	t.Cleanup(func() {
		_ = store.Close()
	})

	httpServer := httptest.NewServer(NewServer(store))
	t.Cleanup(httpServer.Close)

	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet,
		httpServer.URL+"/apis/evalrunner.gke-labs.dev/v1alpha1/namespaces/eval-runner/sessions?watch=true&resourceVersion=1",
		nil,
	)
	if err != nil {
		t.Fatalf("creating watch request failed: %v", err)
	}
	response, err := httpServer.Client().Do(request)
	if err != nil {
		t.Fatalf("starting watch failed: %v", err)
	}
	defer func() { _ = response.Body.Close() }()

	waitForSubscriberCount(t, store, 1)

	// Unblock watches without closing SQLite so in-flight HTTP writes still succeed during shutdown drain.
	store.CloseWatches()

	done := make(chan error, 1)
	go func() {
		_, readErr := io.ReadAll(response.Body)
		done <- readErr
	}()
	select {
	case readErr := <-done:
		if readErr != nil {
			t.Fatalf("reading closed watch stream failed: %v", readErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for watch stream to close after CloseWatches")
	}

	session := &apiv1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{Name: "during-drain", Namespace: "eval-runner"},
		Spec:       apiv1alpha1.SessionSpec{RunName: "run-drain"},
	}
	if _, err := store.Create(t.Context(), KindSession, "eval-runner", session); err != nil {
		t.Fatalf("Create after CloseWatches failed (database should remain open until Close): %v", err)
	}
}

type blockingWatchResponseWriter struct {
	header          http.Header
	statusCode      int
	body            bytes.Buffer
	firstWriteSeen  chan struct{}
	unblockWrites   chan struct{}
	firstWriteOnce  sync.Once
	blockFirstWrite bool
}

func newBlockingWatchResponseWriter() *blockingWatchResponseWriter {
	return &blockingWatchResponseWriter{
		header:          make(http.Header),
		firstWriteSeen:  make(chan struct{}),
		unblockWrites:   make(chan struct{}),
		blockFirstWrite: true,
	}
}

func (w *blockingWatchResponseWriter) Header() http.Header {
	return w.header
}

func (w *blockingWatchResponseWriter) WriteHeader(statusCode int) {
	w.statusCode = statusCode
}

func (w *blockingWatchResponseWriter) Flush() {}

func (w *blockingWatchResponseWriter) Write(data []byte) (int, error) {
	if w.blockFirstWrite {
		w.firstWriteOnce.Do(func() {
			close(w.firstWriteSeen)
			<-w.unblockWrites
		})
	}
	return w.body.Write(data)
}

func TestSlowWatchConsumerDoesNotBlockWrites(t *testing.T) {
	store, err := OpenStore(StoreOptions{Path: filepath.Join(t.TempDir(), "sessions.db")})
	if err != nil {
		t.Fatalf("OpenStore failed: %v", err)
	}
	t.Cleanup(func() {
		_ = store.Close()
	})

	server := NewServer(store)
	responseWriter := newBlockingWatchResponseWriter()

	watchCtx, cancelWatch := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancelWatch()

	request := httptest.NewRequest(http.MethodGet,
		"/apis/evalrunner.gke-labs.dev/v1alpha1/namespaces/eval-runner/sessions?watch=true&resourceVersion=1",
		nil,
	).WithContext(watchCtx)

	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		server.ServeHTTP(responseWriter, request)
	}()

	waitForSubscriberCount(t, store, 1)

	// First write triggers the stalled watch writer, blocking the watch handler mid-stream.
	created, err := store.Create(t.Context(), KindSession, "eval-runner", &apiv1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{Name: "sess-slow-consumer", Namespace: "eval-runner"},
		Spec:       apiv1alpha1.SessionSpec{RunName: "run-slow"},
	})
	if err != nil {
		t.Fatalf("Create failed: %v", err)
	}
	select {
	case <-responseWriter.firstWriteSeen:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for slow watcher to stall on first write")
	}

	// Perform more writes than watchSubscriberQueueSize (256) while the watcher is stalled;
	// none of the writes may block.
	session := created.(*apiv1alpha1.Session)
	for turn := 1; turn <= watchSubscriberQueueSize+10; turn++ {
		session.Status.Turns = turn
		updated, updateErr := store.UpdateStatus(t.Context(), KindSession, "eval-runner", session.Name, session)
		if updateErr != nil {
			t.Fatalf("UpdateStatus %d failed: %v", turn, updateErr)
		}
		session = updated.(*apiv1alpha1.Session)
	}

	// Unblock the slow watcher; it must emit an Expired ERROR watch event and exit promptly.
	close(responseWriter.unblockWrites)
	select {
	case <-watchDone:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for overflowed watch handler to exit")
	}
	waitForSubscriberCount(t, store, 0)

	scanner := bufio.NewScanner(&responseWriter.body)
	sawExpiredError := false
	for scanner.Scan() {
		var wireEvent metav1.WatchEvent
		if err := json.Unmarshal(scanner.Bytes(), &wireEvent); err != nil {
			t.Fatalf("unmarshaling watch event failed: %v", err)
		}
		if wireEvent.Type == string(watch.Error) {
			var status metav1.Status
			if err := json.Unmarshal(wireEvent.Object.Raw, &status); err != nil {
				t.Fatalf("unmarshaling error status failed: %v", err)
			}
			if status.Reason == metav1.StatusReasonExpired {
				sawExpiredError = true
			}
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("scanning watch output failed: %v", err)
	}
	if !sawExpiredError {
		t.Fatalf("expected slow watch stream to terminate with StatusReasonExpired ERROR event")
	}
}

func waitForSubscriberCount(t *testing.T, store *Store, want int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		store.subscribersMutex.RLock()
		count := len(store.subscribers)
		store.subscribersMutex.RUnlock()
		if count == want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	store.subscribersMutex.RLock()
	count := len(store.subscribers)
	store.subscribersMutex.RUnlock()
	t.Fatalf("subscriberCount = %d, want %d", count, want)
}
