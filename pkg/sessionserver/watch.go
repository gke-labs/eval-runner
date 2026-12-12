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
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"

	apiv1alpha1 "github.com/gke-labs/eval-runner/api/v1alpha1"
)

// WatchOptions configures a Store.StartWatch subscription.
type WatchOptions struct {
	Kind                string
	Namespace           string
	ResourceVersion     string
	LabelSelector       labels.Selector
	FieldSelector       fields.Selector
	SendInitialEvents   bool
	AllowWatchBookmarks bool
}

// WatchEvent represents a single change notification emitted by Store.
type WatchEvent struct {
	ResourceVersion int64
	Type            watch.EventType
	Kind            string
	Namespace       string
	Name            string
	Object          client.Object
	PreviousObject  client.Object
}

type watchSubscriber struct {
	events   chan WatchEvent
	overflow atomic.Bool
	done     chan struct{}
	once     sync.Once
}

func (s *watchSubscriber) close() {
	s.once.Do(func() {
		close(s.done)
	})
}

// WatchStream streams initial and live watch events from Store.
// Callers must call Close when finished.
type WatchStream struct {
	store                   *Store
	subscriber              *watchSubscriber
	options                 WatchOptions
	initialEvents           []WatchEvent
	lastSentResourceVersion int64
}

// InitialEvents returns the snapshot or replayed events computed when the watch started.
func (w *WatchStream) InitialEvents() []WatchEvent {
	return w.initialEvents
}

// Next blocks until the next matching live event arrives, ctx is canceled, or the stream terminates.
// When the stream ends cleanly (ctx canceled or watches closed), Next returns (WatchEvent{}, false, nil).
func (w *WatchStream) Next(ctx context.Context) (WatchEvent, bool, error) {
	for {
		if w.subscriber.overflow.Load() {
			return WatchEvent{}, false, apierrors.NewResourceExpired("watch event buffer overflowed; re-list required")
		}
		select {
		case <-ctx.Done():
			return WatchEvent{}, false, nil
		case <-w.subscriber.done:
			if w.subscriber.overflow.Load() {
				return WatchEvent{}, false, apierrors.NewResourceExpired("watch event buffer overflowed; re-list required")
			}
			return WatchEvent{}, false, nil
		case rawEvent := <-w.subscriber.events:
			if rawEvent.ResourceVersion <= w.lastSentResourceVersion {
				continue
			}
			filteredEvent, ok := filterWatchEvent(rawEvent, w.options)
			w.lastSentResourceVersion = rawEvent.ResourceVersion
			if !ok {
				continue
			}
			return filteredEvent, true, nil
		}
	}
}

// Close unsubscribes the watch stream from the store.
func (w *WatchStream) Close() {
	if w.store != nil && w.subscriber != nil {
		w.store.unsubscribe(w.subscriber)
	}
}

// CloseWatches terminates all active watch streams and prevents new streams from blocking,
// while leaving the underlying SQLite database open so in-flight HTTP requests can drain cleanly.
func (s *Store) CloseWatches() {
	s.subscribersMutex.Lock()
	s.watchesClosed = true
	for subscriber := range s.subscribers {
		subscriber.close()
		delete(s.subscribers, subscriber)
	}
	s.subscribersMutex.Unlock()
}

func (s *Store) subscribe() *watchSubscriber {
	subscriber := &watchSubscriber{
		events: make(chan WatchEvent, watchSubscriberQueueSize),
		done:   make(chan struct{}),
	}
	s.subscribersMutex.Lock()
	if s.watchesClosed || s.closed {
		subscriber.close()
	} else {
		s.subscribers[subscriber] = struct{}{}
	}
	s.subscribersMutex.Unlock()
	return subscriber
}

func (s *Store) unsubscribe(subscriber *watchSubscriber) {
	s.subscribersMutex.Lock()
	delete(s.subscribers, subscriber)
	s.subscribersMutex.Unlock()
	subscriber.close()
}

func (s *Store) broadcast(events []WatchEvent) {
	if len(events) == 0 {
		return
	}
	s.subscribersMutex.RLock()
	defer s.subscribersMutex.RUnlock()
	for _, watchEvent := range events {
		for subscriber := range s.subscribers {
			select {
			case <-subscriber.done:
				continue
			default:
			}
			select {
			case subscriber.events <- watchEvent:
			default:
				subscriber.overflow.Store(true)
				subscriber.close()
			}
		}
	}
}

// StartWatch validates options, registers a live subscriber before reading SQLite,
// and loads any initial snapshot or replayed events.
func (s *Store) StartWatch(ctx context.Context, options WatchOptions) (*WatchStream, error) {
	if err := validateKind(options.Kind); err != nil {
		return nil, err
	}

	// Subscribe BEFORE reading SQLite so no committed event after our snapshot/replay can be missed.
	subscriber := s.subscribe()

	initialEvents, lastSentResourceVersion, err := s.loadInitialWatchEvents(ctx, options)
	if err != nil {
		s.unsubscribe(subscriber)
		return nil, err
	}

	return &WatchStream{
		store:                   s,
		subscriber:              subscriber,
		options:                 options,
		initialEvents:           initialEvents,
		lastSentResourceVersion: lastSentResourceVersion,
	}, nil
}

func (s *Store) loadInitialWatchEvents(ctx context.Context, options WatchOptions) ([]WatchEvent, int64, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, 0, fmt.Errorf("beginning watch initialization transaction: %w", err)
	}
	defer rollbackTx(tx)

	currentResourceVersion, err := readMetaInt64(ctx, tx, metaKeyResourceVersion)
	if err != nil {
		return nil, 0, err
	}
	compactedResourceVersion, err := readMetaInt64(ctx, tx, metaKeyCompactedVersion)
	if err != nil {
		return nil, 0, err
	}

	// WatchList protocol (sendInitialEvents=true) or resourceVersion="0":
	// emit synthetic ADDED events for all matching objects at currentResourceVersion,
	// plus a BOOKMARK when requested.
	if options.SendInitialEvents || options.ResourceVersion == "0" {
		return loadSnapshotWatchEvents(ctx, tx, options, currentResourceVersion)
	}

	// Empty resourceVersion without sendInitialEvents starts watching live events from now.
	if options.ResourceVersion == "" {
		return nil, currentResourceVersion, nil
	}

	sinceResourceVersion, err := strconv.ParseInt(options.ResourceVersion, 10, 64)
	if err != nil || sinceResourceVersion < 0 {
		return nil, 0, apierrors.NewBadRequest(fmt.Sprintf("invalid resourceVersion %q", options.ResourceVersion))
	}
	if compactedResourceVersion > 0 && sinceResourceVersion < compactedResourceVersion {
		return nil, 0, apierrors.NewResourceExpired(fmt.Sprintf("too old resource version: %d (%d)", sinceResourceVersion, compactedResourceVersion))
	}
	if sinceResourceVersion > currentResourceVersion {
		return nil, 0, apierrors.NewResourceExpired(fmt.Sprintf("resource version %d is newer than current version %d", sinceResourceVersion, currentResourceVersion))
	}

	return loadReplayedWatchEvents(ctx, tx, options, sinceResourceVersion, currentResourceVersion)
}

func loadSnapshotWatchEvents(
	ctx context.Context,
	tx *sql.Tx,
	options WatchOptions,
	currentResourceVersion int64,
) ([]WatchEvent, int64, error) {
	items, _, err := queryMatchingObjects(ctx, tx, options.Kind, ListOptions{
		Namespace:     options.Namespace,
		LabelSelector: options.LabelSelector,
		FieldSelector: options.FieldSelector,
	}, nil)
	if err != nil {
		return nil, 0, err
	}

	events := make([]WatchEvent, 0, len(items)+1)
	for _, item := range items {
		events = append(events, WatchEvent{
			ResourceVersion: currentResourceVersion,
			Type:            watch.Added,
			Kind:            options.Kind,
			Namespace:       item.GetNamespace(),
			Name:            item.GetName(),
			Object:          item,
		})
	}
	if options.SendInitialEvents {
		bookmark := newBookmarkObject(options.Kind, strconv.FormatInt(currentResourceVersion, 10), true)
		events = append(events, WatchEvent{
			ResourceVersion: currentResourceVersion,
			Type:            watch.Bookmark,
			Kind:            options.Kind,
			Object:          bookmark,
		})
	}
	return events, currentResourceVersion, nil
}

func loadReplayedWatchEvents(
	ctx context.Context,
	tx *sql.Tx,
	options WatchOptions,
	sinceResourceVersion int64,
	currentResourceVersion int64,
) ([]WatchEvent, int64, error) {
	query := `SELECT rv, event_type, namespace, name, data, prev_data FROM watch_events WHERE kind = ? AND rv > ?`
	args := []any{options.Kind, sinceResourceVersion}
	if options.Namespace != "" {
		query += ` AND namespace = ?`
		args = append(args, options.Namespace)
	}
	query += ` ORDER BY rv ASC`

	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, 0, fmt.Errorf("querying watch events since %d: %w", sinceResourceVersion, err)
	}
	defer closeRows(rows)

	lastResourceVersion := sinceResourceVersion
	var events []WatchEvent
	for rows.Next() {
		rawEvent, scanErr := scanWatchEventRow(rows, options.Kind)
		if scanErr != nil {
			return nil, 0, scanErr
		}
		lastResourceVersion = rawEvent.ResourceVersion
		if filtered, ok := filterWatchEvent(rawEvent, options); ok {
			events = append(events, filtered)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("iterating watch event rows: %w", err)
	}
	if currentResourceVersion > lastResourceVersion {
		lastResourceVersion = currentResourceVersion
	}
	return events, lastResourceVersion, nil
}

func scanWatchEventRow(rows *sql.Rows, kind string) (WatchEvent, error) {
	var (
		eventResourceVersion int64
		eventTypeRaw         string
		namespace            string
		name                 string
		data                 []byte
		previousData         []byte
	)
	if err := rows.Scan(&eventResourceVersion, &eventTypeRaw, &namespace, &name, &data, &previousData); err != nil {
		return WatchEvent{}, fmt.Errorf("scanning watch event row: %w", err)
	}
	object, err := unmarshalObjectProto(kind, data)
	if err != nil {
		return WatchEvent{}, err
	}
	var previousObject client.Object
	if len(previousData) > 0 {
		previousObject, err = unmarshalObjectProto(kind, previousData)
		if err != nil {
			return WatchEvent{}, err
		}
	}
	return WatchEvent{
		ResourceVersion: eventResourceVersion,
		Type:            watch.EventType(eventTypeRaw),
		Kind:            kind,
		Namespace:       namespace,
		Name:            name,
		Object:          object,
		PreviousObject:  previousObject,
	}, nil
}

func filterWatchEvent(event WatchEvent, options WatchOptions) (WatchEvent, bool) {
	if event.Kind != options.Kind {
		return WatchEvent{}, false
	}
	if options.Namespace != "" && event.Namespace != options.Namespace {
		return WatchEvent{}, false
	}
	if event.Type == watch.Bookmark {
		return event, options.AllowWatchBookmarks
	}

	currentMatches := matchesSelectors(event.Object, options.LabelSelector, options.FieldSelector)
	if event.Type == watch.Modified && event.PreviousObject != nil {
		previousMatches := matchesSelectors(event.PreviousObject, options.LabelSelector, options.FieldSelector)
		switch {
		case previousMatches && currentMatches:
			return event, true
		case !previousMatches && currentMatches:
			event.Type = watch.Added
			event.PreviousObject = nil
			return event, true
		case previousMatches && !currentMatches:
			deletedObject := cloneObject(event.PreviousObject)
			deletedObject.SetResourceVersion(strconv.FormatInt(event.ResourceVersion, 10))
			event.Type = watch.Deleted
			event.Object = deletedObject
			event.PreviousObject = nil
			return event, true
		default:
			return WatchEvent{}, false
		}
	}

	if !currentMatches {
		return WatchEvent{}, false
	}
	return event, true
}

func newBookmarkObject(kind, resourceVersion string, initialEventsEnd bool) client.Object {
	meta := metav1.ObjectMeta{
		ResourceVersion: resourceVersion,
	}
	if initialEventsEnd {
		meta.Annotations = map[string]string{
			metav1.InitialEventsAnnotationKey: "true",
		}
	}
	switch kind {
	case KindSession:
		return &apiv1alpha1.Session{
			TypeMeta:   metav1.TypeMeta{APIVersion: APIVersion, Kind: KindSession},
			ObjectMeta: meta,
		}
	default:
		return &apiv1alpha1.SessionMessage{
			TypeMeta:   metav1.TypeMeta{APIVersion: APIVersion, Kind: KindSessionMessage},
			ObjectMeta: meta,
		}
	}
}

func (s *Store) maybeCompactWatchEvents(ctx context.Context, tx *sql.Tx, currentResourceVersion int64) error {
	if s.maxWatchEvents <= 0 {
		return nil
	}
	s.writeCount++
	if s.writeCount%s.compactionInterval != 0 {
		return nil
	}
	return compactWatchEventsInTx(ctx, tx, currentResourceVersion, s.maxWatchEvents)
}

func compactWatchEventsInTx(ctx context.Context, tx *sql.Tx, currentResourceVersion, maxWatchEvents int64) error {
	cutoffResourceVersion := currentResourceVersion - maxWatchEvents
	if cutoffResourceVersion <= 0 {
		return nil
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM watch_events WHERE rv <= ?`, cutoffResourceVersion); err != nil {
		return fmt.Errorf("compacting watch events up to %d: %w", cutoffResourceVersion, err)
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE meta SET value = ? WHERE key = ? AND value < ?`,
		cutoffResourceVersion, metaKeyCompactedVersion, cutoffResourceVersion,
	); err != nil {
		return fmt.Errorf("updating compacted resource version: %w", err)
	}
	return nil
}

func insertWatchEventRow(
	ctx context.Context,
	tx *sql.Tx,
	resourceVersion int64,
	eventType watch.EventType,
	kind, namespace, name string,
	data, previousData []byte,
) error {
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO watch_events (rv, event_type, kind, namespace, name, data, prev_data) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		resourceVersion, string(eventType), kind, namespace, name, data, previousData,
	); err != nil {
		return fmt.Errorf("inserting watch event %d for %s %s/%s: %w", resourceVersion, kind, namespace, name, err)
	}
	return nil
}
