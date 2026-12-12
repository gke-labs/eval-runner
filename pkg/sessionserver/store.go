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
	"crypto/rand"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"

	jsonpatch "github.com/evanphx/json-patch/v5"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"

	_ "modernc.org/sqlite"

	apiv1alpha1 "github.com/gke-labs/eval-runner/api/v1alpha1"
	protov1alpha1 "github.com/gke-labs/eval-runner/proto/v1alpha1"
)

const (
	// DefaultMaxWatchEvents is the default number of recent watch events retained in SQLite
	// for resume-from-resourceVersion queries before older events are compacted.
	DefaultMaxWatchEvents int64 = 10000

	metaKeyResourceVersion   = "resource_version"
	metaKeyCompactedVersion  = "compacted_resource_version"
	watchCompactionInterval  = 256
	watchSubscriberQueueSize = 256
)

// StoreOptions configures a SQLite-backed Store.
type StoreOptions struct {
	// Path is the filesystem path to the SQLite database file, or ":memory:" for an in-memory database.
	Path string
	// MaxWatchEvents bounds the number of historical watch events retained in SQLite.
	// Zero uses DefaultMaxWatchEvents; negative values disable compaction.
	MaxWatchEvents int64
	// Now overrides the clock used for creationTimestamp and deletionTimestamp (defaults to time.Now).
	Now func() time.Time
}

// ListOptions configures a Store.List query.
type ListOptions struct {
	Namespace     string
	LabelSelector labels.Selector
	FieldSelector fields.Selector
	Limit         int64
	Continue      string
}

// ListResult holds the objects and list metadata returned by Store.List.
type ListResult struct {
	Items           []client.Object
	ResourceVersion string
	Continue        string
}

// DeleteOptions configures a Store.Delete operation.
type DeleteOptions struct {
	PropagationPolicy *metav1.DeletionPropagation
	Preconditions     *metav1.Preconditions
}

type listCursor struct {
	AfterNamespace string `json:"ns"`
	AfterName      string `json:"name"`
}

// Store persists Session and SessionMessage objects in SQLite using proto/v1alpha1
// binary encodings and coordinates ordered watch event delivery for a single writer.
type Store struct {
	db                 *sql.DB
	maxWatchEvents     int64
	compactionInterval int64
	nowFunc            func() time.Time

	writeMutex sync.Mutex
	writeCount int64

	subscribersMutex sync.RWMutex
	subscribers      map[*watchSubscriber]struct{}
	watchesClosed    bool
	closed           bool
}

// OpenStore opens or creates a SQLite-backed Store at options.Path.
func OpenStore(options StoreOptions) (*Store, error) {
	if strings.TrimSpace(options.Path) == "" {
		return nil, fmt.Errorf("sqlite database path is required")
	}
	if options.Path != ":memory:" && !strings.HasPrefix(options.Path, "file:") {
		dir := filepath.Dir(options.Path)
		if dir != "" && dir != "." {
			if err := os.MkdirAll(dir, 0o755); err != nil {
				return nil, fmt.Errorf("creating database directory %q: %w", dir, err)
			}
		}
	}

	db, err := sql.Open("sqlite", options.Path)
	if err != nil {
		return nil, fmt.Errorf("opening sqlite database %q: %w", options.Path, err)
	}
	// Single-writer design: keep a single pooled SQLite connection so transactions
	// serialize cleanly without SQLITE_BUSY contention and in-memory databases stay alive.
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(0)

	if err := initializeDatabase(db, options.Path == ":memory:"); err != nil {
		return nil, errors.Join(err, db.Close())
	}

	maxWatchEvents := options.MaxWatchEvents
	if maxWatchEvents == 0 {
		maxWatchEvents = DefaultMaxWatchEvents
	}
	compactionInterval := min(maxWatchEvents, watchCompactionInterval)
	if compactionInterval < 1 {
		compactionInterval = 1
	}

	return &Store{
		db:                 db,
		maxWatchEvents:     maxWatchEvents,
		compactionInterval: compactionInterval,
		nowFunc:            options.Now,
		subscribers:        make(map[*watchSubscriber]struct{}),
	}, nil
}

func initializeDatabase(db *sql.DB, inMemory bool) error {
	pragmas := []string{
		"PRAGMA busy_timeout = 5000;",
		"PRAGMA foreign_keys = ON;",
	}
	if !inMemory {
		pragmas = append([]string{
			"PRAGMA journal_mode = WAL;",
			"PRAGMA synchronous = NORMAL;",
		}, pragmas...)
	}
	for _, statement := range pragmas {
		if _, err := db.Exec(statement); err != nil {
			return fmt.Errorf("executing %q: %w", statement, err)
		}
	}

	const schemaSQL = `
CREATE TABLE IF NOT EXISTS meta (
	key   TEXT PRIMARY KEY,
	value INTEGER NOT NULL
);

INSERT OR IGNORE INTO meta (key, value) VALUES ('resource_version', 1);
INSERT OR IGNORE INTO meta (key, value) VALUES ('compacted_resource_version', 0);

CREATE TABLE IF NOT EXISTS objects (
	kind             TEXT NOT NULL,
	namespace        TEXT NOT NULL,
	name             TEXT NOT NULL,
	uid              TEXT NOT NULL,
	resource_version INTEGER NOT NULL,
	generation       INTEGER NOT NULL,
	data             BLOB NOT NULL,
	PRIMARY KEY (kind, namespace, name)
);

CREATE INDEX IF NOT EXISTS idx_objects_kind_namespace ON objects (kind, namespace, name);

CREATE TABLE IF NOT EXISTS object_labels (
	kind        TEXT NOT NULL,
	namespace   TEXT NOT NULL,
	name        TEXT NOT NULL,
	label_key   TEXT NOT NULL,
	label_value TEXT NOT NULL,
	PRIMARY KEY (kind, namespace, name, label_key),
	FOREIGN KEY (kind, namespace, name) REFERENCES objects (kind, namespace, name) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_object_labels_lookup ON object_labels (kind, namespace, label_key, label_value);

CREATE TABLE IF NOT EXISTS object_owners (
	kind       TEXT NOT NULL,
	namespace  TEXT NOT NULL,
	name       TEXT NOT NULL,
	owner_kind TEXT NOT NULL,
	owner_name TEXT NOT NULL,
	owner_uid  TEXT NOT NULL,
	PRIMARY KEY (kind, namespace, name, owner_uid),
	FOREIGN KEY (kind, namespace, name) REFERENCES objects (kind, namespace, name) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_object_owners_lookup ON object_owners (namespace, owner_kind, owner_uid);

CREATE TABLE IF NOT EXISTS watch_events (
	rv         INTEGER PRIMARY KEY,
	event_type TEXT NOT NULL,
	kind       TEXT NOT NULL,
	namespace  TEXT NOT NULL,
	name       TEXT NOT NULL,
	data       BLOB NOT NULL,
	prev_data  BLOB
);

CREATE INDEX IF NOT EXISTS idx_watch_events_kind_rv ON watch_events (kind, rv);
`
	if _, err := db.Exec(schemaSQL); err != nil {
		return fmt.Errorf("initializing sqlite schema: %w", err)
	}
	return nil
}

// Close closes all active watch subscribers and the underlying SQLite database.
func (s *Store) Close() error {
	s.CloseWatches()

	s.subscribersMutex.Lock()
	if s.closed {
		s.subscribersMutex.Unlock()
		return nil
	}
	s.closed = true
	s.subscribersMutex.Unlock()

	if s.db != nil {
		return s.db.Close()
	}
	return nil
}

func (s *Store) now() time.Time {
	if s.nowFunc != nil {
		return s.nowFunc().UTC()
	}
	return time.Now().UTC()
}

// Create persists a new Session or SessionMessage object in SQLite.
func (s *Store) Create(ctx context.Context, kind, namespace string, input client.Object) (client.Object, error) {
	object, err := s.prepareNewObject(kind, namespace, input)
	if err != nil {
		return nil, err
	}
	name := object.GetName()

	s.writeMutex.Lock()
	defer s.writeMutex.Unlock()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("beginning create transaction: %w", err)
	}
	defer rollbackTx(tx)

	var existing int
	err = tx.QueryRowContext(ctx, `SELECT 1 FROM objects WHERE kind = ? AND namespace = ? AND name = ?`, kind, namespace, name).Scan(&existing)
	if err == nil {
		return nil, apierrors.NewAlreadyExists(groupResourceForKind(kind), name)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("checking existing %s %s/%s: %w", kind, namespace, name, err)
	}

	resourceVersion, err := allocateResourceVersion(ctx, tx)
	if err != nil {
		return nil, err
	}
	object.SetResourceVersion(strconv.FormatInt(resourceVersion, 10))

	data, err := marshalObjectProto(kind, object)
	if err != nil {
		return nil, err
	}
	if err := insertObjectRow(ctx, tx, kind, object, resourceVersion, data); err != nil {
		return nil, err
	}
	if err := insertWatchEventRow(ctx, tx, resourceVersion, watch.Added, kind, namespace, name, data, nil); err != nil {
		return nil, err
	}
	if err := s.maybeCompactWatchEvents(ctx, tx, resourceVersion); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("committing create %s %s/%s: %w", kind, namespace, name, err)
	}

	created := cloneObject(object)
	s.broadcast([]WatchEvent{{
		ResourceVersion: resourceVersion,
		Type:            watch.Added,
		Kind:            kind,
		Namespace:       namespace,
		Name:            name,
		Object:          cloneObject(created),
	}})
	return created, nil
}

func (s *Store) prepareNewObject(kind, namespace string, input client.Object) (client.Object, error) {
	if namespace == "" {
		return nil, apierrors.NewBadRequest("namespace is required")
	}
	if err := validateKind(kind); err != nil {
		return nil, err
	}

	object := cloneObject(input)
	if object.GetNamespace() != "" && object.GetNamespace() != namespace {
		return nil, apierrors.NewBadRequest(fmt.Sprintf("object namespace %q does not match request namespace %q", object.GetNamespace(), namespace))
	}
	object.SetNamespace(namespace)

	if object.GetName() == "" {
		if generateName := object.GetGenerateName(); generateName != "" {
			suffix, err := randomNameSuffix()
			if err != nil {
				return nil, fmt.Errorf("generating object name: %w", err)
			}
			object.SetName(generateName + suffix)
		} else {
			return nil, apierrors.NewBadRequest("metadata.name or metadata.generateName is required")
		}
	}

	// Status is a subresource: ignore any status supplied on create.
	clearStatus(object)
	setTypeMeta(kind, object)
	object.SetUID(types.UID(uuid.NewString()))
	object.SetGeneration(1)
	object.SetCreationTimestamp(metav1.NewTime(s.now().Truncate(time.Second)))
	object.SetDeletionTimestamp(nil)
	return object, nil
}

// Get retrieves a single Session or SessionMessage by kind, namespace, and name.
func (s *Store) Get(ctx context.Context, kind, namespace, name string) (client.Object, error) {
	if err := validateKind(kind); err != nil {
		return nil, err
	}
	var data []byte
	err := s.db.QueryRowContext(ctx,
		`SELECT data FROM objects WHERE kind = ? AND namespace = ? AND name = ?`,
		kind, namespace, name,
	).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, apierrors.NewNotFound(groupResourceForKind(kind), name)
	}
	if err != nil {
		return nil, fmt.Errorf("getting %s %s/%s: %w", kind, namespace, name, err)
	}
	return unmarshalObjectProto(kind, data)
}

// List returns objects matching the provided kind, namespace, label selector, field selector, and pagination options.
func (s *Store) List(ctx context.Context, kind string, options ListOptions) (*ListResult, error) {
	if err := validateKind(kind); err != nil {
		return nil, err
	}

	var cursor *listCursor
	if options.Continue != "" {
		decoded, err := decodeListCursor(options.Continue)
		if err != nil {
			return nil, apierrors.NewBadRequest(fmt.Sprintf("invalid continue token: %v", err))
		}
		cursor = decoded
	}

	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, fmt.Errorf("beginning list transaction: %w", err)
	}
	defer rollbackTx(tx)

	currentResourceVersion, err := readMetaInt64(ctx, tx, metaKeyResourceVersion)
	if err != nil {
		return nil, err
	}

	items, nextContinue, err := queryMatchingObjects(ctx, tx, kind, options, cursor)
	if err != nil {
		return nil, err
	}

	return &ListResult{
		Items:           items,
		ResourceVersion: strconv.FormatInt(currentResourceVersion, 10),
		Continue:        nextContinue,
	}, nil
}

// Update replaces metadata and spec of an existing object while preserving its status subresource.
func (s *Store) Update(ctx context.Context, kind, namespace, name string, input client.Object) (client.Object, error) {
	return s.updateObject(ctx, kind, namespace, name, false, func(existing client.Object) (client.Object, error) {
		updated := cloneObject(input)
		if updated.GetName() != "" && updated.GetName() != name {
			return nil, apierrors.NewBadRequest(fmt.Sprintf("object name %q does not match URL name %q", updated.GetName(), name))
		}
		if updated.GetNamespace() != "" && updated.GetNamespace() != namespace {
			return nil, apierrors.NewBadRequest(fmt.Sprintf("object namespace %q does not match URL namespace %q", updated.GetNamespace(), namespace))
		}
		if err := checkResourceVersionConflict(kind, name, existing.GetResourceVersion(), updated.GetResourceVersion()); err != nil {
			return nil, err
		}
		updated.SetName(name)
		updated.SetNamespace(namespace)
		return updated, nil
	})
}

// UpdateStatus replaces only the status subresource of an existing object.
func (s *Store) UpdateStatus(ctx context.Context, kind, namespace, name string, input client.Object) (client.Object, error) {
	return s.updateObject(ctx, kind, namespace, name, true, func(existing client.Object) (client.Object, error) {
		if input.GetName() != "" && input.GetName() != name {
			return nil, apierrors.NewBadRequest(fmt.Sprintf("object name %q does not match URL name %q", input.GetName(), name))
		}
		if input.GetNamespace() != "" && input.GetNamespace() != namespace {
			return nil, apierrors.NewBadRequest(fmt.Sprintf("object namespace %q does not match URL namespace %q", input.GetNamespace(), namespace))
		}
		if err := checkResourceVersionConflict(kind, name, existing.GetResourceVersion(), input.GetResourceVersion()); err != nil {
			return nil, err
		}
		updated := cloneObject(existing)
		copyStatus(updated, input)
		return updated, nil
	})
}

// Patch applies a MergePatch or JSONPatch to metadata and spec while preserving status.
func (s *Store) Patch(ctx context.Context, kind, namespace, name string, patchType types.PatchType, patchData []byte) (client.Object, error) {
	return s.updateObject(ctx, kind, namespace, name, false, func(existing client.Object) (client.Object, error) {
		return applyObjectPatch(kind, namespace, name, existing, patchType, patchData, false)
	})
}

// PatchStatus applies a MergePatch or JSONPatch to the status subresource only.
func (s *Store) PatchStatus(ctx context.Context, kind, namespace, name string, patchType types.PatchType, patchData []byte) (client.Object, error) {
	return s.updateObject(ctx, kind, namespace, name, true, func(existing client.Object) (client.Object, error) {
		return applyObjectPatch(kind, namespace, name, existing, patchType, patchData, true)
	})
}

func (s *Store) updateObject(
	ctx context.Context,
	kind, namespace, name string,
	statusOnly bool,
	mutate func(existing client.Object) (client.Object, error),
) (client.Object, error) {
	if err := validateKind(kind); err != nil {
		return nil, err
	}

	s.writeMutex.Lock()
	defer s.writeMutex.Unlock()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("beginning update transaction: %w", err)
	}
	defer rollbackTx(tx)

	existing, existingData, err := loadObjectInTx(ctx, tx, kind, namespace, name)
	if err != nil {
		return nil, err
	}

	updated, err := mutate(existing)
	if err != nil {
		return nil, err
	}
	preserveImmutableFields(kind, existing, updated, statusOnly)

	var emitted []WatchEvent
	if !statusOnly && !updated.GetDeletionTimestamp().IsZero() && len(updated.GetFinalizers()) == 0 {
		events, deleteErr := s.deleteObjectImmediateInTx(ctx, tx, kind, updated, metav1.DeletePropagationBackground)
		if deleteErr != nil {
			return nil, deleteErr
		}
		if len(events) > 0 {
			updated.SetResourceVersion(strconv.FormatInt(events[0].ResourceVersion, 10))
		}
		emitted = append(emitted, events...)
	} else {
		event, persistErr := s.persistUpdatedObjectInTx(ctx, tx, kind, existing, existingData, updated)
		if persistErr != nil {
			return nil, persistErr
		}
		emitted = append(emitted, event)
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("committing update %s %s/%s: %w", kind, namespace, name, err)
	}

	s.broadcast(emitted)
	return cloneObject(updated), nil
}

func preserveImmutableFields(kind string, existing, updated client.Object, statusOnly bool) {
	setTypeMeta(kind, updated)
	updated.SetName(existing.GetName())
	updated.SetNamespace(existing.GetNamespace())
	updated.SetUID(existing.GetUID())
	updated.SetCreationTimestamp(existing.GetCreationTimestamp())
	updated.SetDeletionTimestamp(existing.GetDeletionTimestamp())
	if statusOnly {
		updated.SetLabels(existing.GetLabels())
		updated.SetAnnotations(existing.GetAnnotations())
		updated.SetOwnerReferences(existing.GetOwnerReferences())
		updated.SetFinalizers(existing.GetFinalizers())
		updated.SetGeneration(existing.GetGeneration())
		copySpec(updated, existing)
		return
	}
	copyStatus(updated, existing)
	generation := existing.GetGeneration()
	if specChanged(existing, updated) {
		generation++
	}
	updated.SetGeneration(generation)
}

func (s *Store) persistUpdatedObjectInTx(
	ctx context.Context,
	tx *sql.Tx,
	kind string,
	existing client.Object,
	existingData []byte,
	updated client.Object,
) (WatchEvent, error) {
	resourceVersion, err := allocateResourceVersion(ctx, tx)
	if err != nil {
		return WatchEvent{}, err
	}
	updated.SetResourceVersion(strconv.FormatInt(resourceVersion, 10))

	updatedData, err := marshalObjectProto(kind, updated)
	if err != nil {
		return WatchEvent{}, err
	}
	if err := upsertObjectRow(ctx, tx, kind, updated, resourceVersion, updatedData); err != nil {
		return WatchEvent{}, err
	}
	if err := insertWatchEventRow(ctx, tx, resourceVersion, watch.Modified, kind, updated.GetNamespace(), updated.GetName(), updatedData, existingData); err != nil {
		return WatchEvent{}, err
	}
	if err := s.maybeCompactWatchEvents(ctx, tx, resourceVersion); err != nil {
		return WatchEvent{}, err
	}
	return WatchEvent{
		ResourceVersion: resourceVersion,
		Type:            watch.Modified,
		Kind:            kind,
		Namespace:       updated.GetNamespace(),
		Name:            updated.GetName(),
		Object:          cloneObject(updated),
		PreviousObject:  cloneObject(existing),
	}, nil
}

// Delete removes an object (or marks it with deletionTimestamp if finalizers are present)
// and applies ownerReferences cascade deletion according to propagationPolicy.
func (s *Store) Delete(ctx context.Context, kind, namespace, name string, options DeleteOptions) (client.Object, error) {
	if err := validateKind(kind); err != nil {
		return nil, err
	}

	propagation := metav1.DeletePropagationBackground
	if options.PropagationPolicy != nil && *options.PropagationPolicy != "" {
		propagation = *options.PropagationPolicy
	}

	s.writeMutex.Lock()
	defer s.writeMutex.Unlock()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("beginning delete transaction: %w", err)
	}
	defer rollbackTx(tx)

	existing, existingData, err := loadObjectInTx(ctx, tx, kind, namespace, name)
	if err != nil {
		return nil, err
	}

	if options.Preconditions != nil {
		if options.Preconditions.UID != nil && *options.Preconditions.UID != existing.GetUID() {
			return nil, apierrors.NewConflict(groupResourceForKind(kind), name, fmt.Errorf("precondition failed: UID mismatch"))
		}
		if options.Preconditions.ResourceVersion != nil && *options.Preconditions.ResourceVersion != existing.GetResourceVersion() {
			return nil, apierrors.NewConflict(groupResourceForKind(kind), name, fmt.Errorf("precondition failed: resourceVersion mismatch"))
		}
	}

	result, emitted, err := s.deleteLoadedObjectInTx(ctx, tx, kind, existing, existingData, propagation)
	if err != nil {
		return nil, err
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("committing delete %s %s/%s: %w", kind, namespace, name, err)
	}

	s.broadcast(emitted)
	return cloneObject(result), nil
}

// DeleteCollection deletes all objects of kind in namespace matching options.LabelSelector and options.FieldSelector.
func (s *Store) DeleteCollection(ctx context.Context, kind, namespace string, listOptions ListOptions, deleteOptions DeleteOptions) (*ListResult, error) {
	if err := validateKind(kind); err != nil {
		return nil, err
	}
	listOptions.Namespace = namespace

	propagation := metav1.DeletePropagationBackground
	if deleteOptions.PropagationPolicy != nil && *deleteOptions.PropagationPolicy != "" {
		propagation = *deleteOptions.PropagationPolicy
	}

	s.writeMutex.Lock()
	defer s.writeMutex.Unlock()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("beginning delete collection transaction: %w", err)
	}
	defer rollbackTx(tx)

	items, _, err := queryMatchingObjects(ctx, tx, kind, listOptions, nil)
	if err != nil {
		return nil, err
	}

	deletedItems := make([]client.Object, 0, len(items))
	var emitted []WatchEvent
	for _, item := range items {
		current, currentData, loadErr := loadObjectInTx(ctx, tx, kind, item.GetNamespace(), item.GetName())
		if apierrors.IsNotFound(loadErr) {
			continue
		}
		if loadErr != nil {
			return nil, loadErr
		}
		result, events, deleteErr := s.deleteLoadedObjectInTx(ctx, tx, kind, current, currentData, propagation)
		if deleteErr != nil {
			return nil, deleteErr
		}
		deletedItems = append(deletedItems, result)
		emitted = append(emitted, events...)
	}

	currentResourceVersion, err := readMetaInt64(ctx, tx, metaKeyResourceVersion)
	if err != nil {
		return nil, err
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("committing delete collection %s/%s: %w", namespace, kind, err)
	}

	s.broadcast(emitted)
	return &ListResult{
		Items:           deletedItems,
		ResourceVersion: strconv.FormatInt(currentResourceVersion, 10),
	}, nil
}

func (s *Store) deleteLoadedObjectInTx(
	ctx context.Context,
	tx *sql.Tx,
	kind string,
	existing client.Object,
	existingData []byte,
	propagation metav1.DeletionPropagation,
) (client.Object, []WatchEvent, error) {
	if len(existing.GetFinalizers()) > 0 {
		if !existing.GetDeletionTimestamp().IsZero() {
			return existing, nil, nil
		}
		updated := cloneObject(existing)
		deletionTime := metav1.NewTime(s.now().Truncate(time.Second))
		updated.SetDeletionTimestamp(&deletionTime)
		updated.SetGeneration(existing.GetGeneration() + 1)

		event, err := s.persistUpdatedObjectInTx(ctx, tx, kind, existing, existingData, updated)
		if err != nil {
			return nil, nil, err
		}
		return updated, []WatchEvent{event}, nil
	}

	events, err := s.deleteObjectImmediateInTx(ctx, tx, kind, existing, propagation)
	if err != nil {
		return nil, nil, err
	}
	deletedResult := cloneObject(existing)
	if len(events) > 0 {
		deletedResult.SetResourceVersion(strconv.FormatInt(events[0].ResourceVersion, 10))
	}
	return deletedResult, events, nil
}

func (s *Store) deleteObjectImmediateInTx(
	ctx context.Context,
	tx *sql.Tx,
	kind string,
	target client.Object,
	propagation metav1.DeletionPropagation,
) ([]WatchEvent, error) {
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM objects WHERE kind = ? AND namespace = ? AND name = ?`,
		kind, target.GetNamespace(), target.GetName(),
	); err != nil {
		return nil, fmt.Errorf("deleting %s %s/%s: %w", kind, target.GetNamespace(), target.GetName(), err)
	}

	resourceVersion, err := allocateResourceVersion(ctx, tx)
	if err != nil {
		return nil, err
	}
	deletedObject := cloneObject(target)
	deletedObject.SetResourceVersion(strconv.FormatInt(resourceVersion, 10))

	deletedData, err := marshalObjectProto(kind, deletedObject)
	if err != nil {
		return nil, err
	}
	if err := insertWatchEventRow(ctx, tx, resourceVersion, watch.Deleted, kind, target.GetNamespace(), target.GetName(), deletedData, nil); err != nil {
		return nil, err
	}
	if err := s.maybeCompactWatchEvents(ctx, tx, resourceVersion); err != nil {
		return nil, err
	}

	emitted := []WatchEvent{{
		ResourceVersion: resourceVersion,
		Type:            watch.Deleted,
		Kind:            kind,
		Namespace:       target.GetNamespace(),
		Name:            target.GetName(),
		Object:          cloneObject(deletedObject),
	}}

	dependentEvents, err := s.handleDependentsOnDeleteInTx(ctx, tx, kind, target, propagation)
	if err != nil {
		return nil, err
	}
	return append(emitted, dependentEvents...), nil
}

func (s *Store) handleDependentsOnDeleteInTx(
	ctx context.Context,
	tx *sql.Tx,
	ownerKind string,
	owner client.Object,
	propagation metav1.DeletionPropagation,
) ([]WatchEvent, error) {
	dependents, err := findDependentsInTx(ctx, tx, owner.GetNamespace(), ownerKind, string(owner.GetUID()))
	if err != nil {
		return nil, err
	}

	var emitted []WatchEvent
	for _, dependent := range dependents {
		dependentObject, dependentData, loadErr := loadObjectInTx(ctx, tx, dependent.kind, dependent.namespace, dependent.name)
		if apierrors.IsNotFound(loadErr) {
			continue
		}
		if loadErr != nil {
			return nil, loadErr
		}

		if propagation == metav1.DeletePropagationOrphan {
			event, orphanErr := s.orphanDependentInTx(ctx, tx, dependent.kind, dependentObject, dependentData, ownerKind, owner.GetUID())
			if orphanErr != nil {
				return nil, orphanErr
			}
			emitted = append(emitted, event)
			continue
		}

		_, cascadeEvents, cascadeErr := s.deleteLoadedObjectInTx(ctx, tx, dependent.kind, dependentObject, dependentData, propagation)
		if cascadeErr != nil {
			return nil, cascadeErr
		}
		emitted = append(emitted, cascadeEvents...)
	}
	return emitted, nil
}

func (s *Store) orphanDependentInTx(
	ctx context.Context,
	tx *sql.Tx,
	dependentKind string,
	dependentObject client.Object,
	dependentData []byte,
	ownerKind string,
	ownerUID types.UID,
) (WatchEvent, error) {
	updatedDependent := cloneObject(dependentObject)
	filteredOwners := make([]metav1.OwnerReference, 0, len(updatedDependent.GetOwnerReferences()))
	for _, reference := range updatedDependent.GetOwnerReferences() {
		if reference.Kind == ownerKind && reference.UID == ownerUID {
			continue
		}
		filteredOwners = append(filteredOwners, reference)
	}
	updatedDependent.SetOwnerReferences(filteredOwners)
	return s.persistUpdatedObjectInTx(ctx, tx, dependentKind, dependentObject, dependentData, updatedDependent)
}

type dependentKey struct {
	kind      string
	namespace string
	name      string
}

func findDependentsInTx(ctx context.Context, tx *sql.Tx, namespace, ownerKind, ownerUID string) ([]dependentKey, error) {
	if ownerUID == "" {
		return nil, nil
	}
	rows, err := tx.QueryContext(ctx,
		`SELECT kind, namespace, name FROM object_owners WHERE namespace = ? AND owner_kind = ? AND owner_uid = ? ORDER BY kind, namespace, name`,
		namespace, ownerKind, ownerUID,
	)
	if err != nil {
		return nil, fmt.Errorf("querying dependents for %s/%s: %w", ownerKind, ownerUID, err)
	}
	defer closeRows(rows)

	var dependents []dependentKey
	for rows.Next() {
		var key dependentKey
		if err := rows.Scan(&key.kind, &key.namespace, &key.name); err != nil {
			return nil, fmt.Errorf("scanning dependent row: %w", err)
		}
		dependents = append(dependents, key)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterating dependent rows: %w", err)
	}
	return dependents, nil
}

func queryMatchingObjects(
	ctx context.Context,
	tx *sql.Tx,
	kind string,
	options ListOptions,
	cursor *listCursor,
) ([]client.Object, string, error) {
	query, args, empty := buildListQuery(kind, options, cursor)
	if empty {
		return make([]client.Object, 0), "", nil
	}
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, "", fmt.Errorf("listing %s: %w", kind, err)
	}
	defer closeRows(rows)
	return scanMatchingObjects(rows, kind, options)
}

func buildListQuery(kind string, options ListOptions, cursor *listCursor) (string, []any, bool) {
	labelKey, labelValue, hasIndexLabel := firstEqualityLabelRequirement(options.LabelSelector)
	exactName, hasExactName := exactFieldRequirement(options.FieldSelector, "metadata.name")
	exactNamespace, hasExactNamespace := exactFieldRequirement(options.FieldSelector, "metadata.namespace")

	namespaceFilter := options.Namespace
	if hasExactNamespace {
		if namespaceFilter != "" && namespaceFilter != exactNamespace {
			return "", nil, true
		}
		namespaceFilter = exactNamespace
	}

	var queryBuilder strings.Builder
	var args []any
	if hasIndexLabel {
		queryBuilder.WriteString(`SELECT o.data FROM objects o INNER JOIN object_labels l ON l.kind = o.kind AND l.namespace = o.namespace AND l.name = o.name WHERE o.kind = ? AND l.label_key = ? AND l.label_value = ?`)
		args = append(args, kind, labelKey, labelValue)
	} else {
		queryBuilder.WriteString(`SELECT o.data FROM objects o WHERE o.kind = ?`)
		args = append(args, kind)
	}

	if namespaceFilter != "" {
		queryBuilder.WriteString(` AND o.namespace = ?`)
		args = append(args, namespaceFilter)
	}
	if hasExactName {
		queryBuilder.WriteString(` AND o.name = ?`)
		args = append(args, exactName)
	}
	if cursor != nil {
		queryBuilder.WriteString(` AND (o.namespace > ? OR (o.namespace = ? AND o.name > ?))`)
		args = append(args, cursor.AfterNamespace, cursor.AfterNamespace, cursor.AfterName)
	}
	queryBuilder.WriteString(` ORDER BY o.namespace ASC, o.name ASC`)
	return queryBuilder.String(), args, false
}

func scanMatchingObjects(rows *sql.Rows, kind string, options ListOptions) ([]client.Object, string, error) {
	items := make([]client.Object, 0)
	var nextContinue string
	for rows.Next() {
		var data []byte
		if err := rows.Scan(&data); err != nil {
			return nil, "", fmt.Errorf("scanning %s row: %w", kind, err)
		}
		object, err := unmarshalObjectProto(kind, data)
		if err != nil {
			return nil, "", err
		}
		if !matchesSelectors(object, options.LabelSelector, options.FieldSelector) {
			continue
		}
		if options.Limit > 0 && int64(len(items)) >= options.Limit {
			last := items[len(items)-1]
			nextContinue, err = encodeListCursor(listCursor{
				AfterNamespace: last.GetNamespace(),
				AfterName:      last.GetName(),
			})
			if err != nil {
				return nil, "", err
			}
			break
		}
		items = append(items, object)
	}
	if err := rows.Err(); err != nil {
		return nil, "", fmt.Errorf("iterating %s rows: %w", kind, err)
	}
	return items, nextContinue, nil
}

func firstEqualityLabelRequirement(selector labels.Selector) (string, string, bool) {
	if selector == nil || selector.Empty() {
		return "", "", false
	}
	requirements, selectable := selector.Requirements()
	if !selectable {
		return "", "", false
	}
	for _, requirement := range requirements {
		if requirement.Operator() == selection.Equals || requirement.Operator() == selection.DoubleEquals {
			values := requirement.Values()
			if values.Len() == 1 {
				for value := range values {
					return requirement.Key(), value, true
				}
			}
		}
	}
	return "", "", false
}

func exactFieldRequirement(selector fields.Selector, fieldName string) (string, bool) {
	if selector == nil || selector.Empty() {
		return "", false
	}
	for _, requirement := range selector.Requirements() {
		if requirement.Field == fieldName && (requirement.Operator == selection.Equals || requirement.Operator == selection.DoubleEquals) {
			return requirement.Value, true
		}
	}
	return "", false
}

func matchesSelectors(object client.Object, labelSelector labels.Selector, fieldSelector fields.Selector) bool {
	if object == nil {
		return false
	}
	if labelSelector != nil && !labelSelector.Empty() {
		if !labelSelector.Matches(labels.Set(object.GetLabels())) {
			return false
		}
	}
	if fieldSelector != nil && !fieldSelector.Empty() {
		objectFields := fields.Set{
			"metadata.name":      object.GetName(),
			"metadata.namespace": object.GetNamespace(),
		}
		if !fieldSelector.Matches(objectFields) {
			return false
		}
	}
	return true
}

func loadObjectInTx(ctx context.Context, tx *sql.Tx, kind, namespace, name string) (client.Object, []byte, error) {
	var data []byte
	err := tx.QueryRowContext(ctx,
		`SELECT data FROM objects WHERE kind = ? AND namespace = ? AND name = ?`,
		kind, namespace, name,
	).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil, apierrors.NewNotFound(groupResourceForKind(kind), name)
	}
	if err != nil {
		return nil, nil, fmt.Errorf("loading %s %s/%s: %w", kind, namespace, name, err)
	}
	object, err := unmarshalObjectProto(kind, data)
	if err != nil {
		return nil, nil, err
	}
	return object, data, nil
}

func allocateResourceVersion(ctx context.Context, tx *sql.Tx) (int64, error) {
	if _, err := tx.ExecContext(ctx, `UPDATE meta SET value = value + 1 WHERE key = ?`, metaKeyResourceVersion); err != nil {
		return 0, fmt.Errorf("incrementing resource version: %w", err)
	}
	return readMetaInt64(ctx, tx, metaKeyResourceVersion)
}

func readMetaInt64(ctx context.Context, tx *sql.Tx, key string) (int64, error) {
	var value int64
	if err := tx.QueryRowContext(ctx, `SELECT value FROM meta WHERE key = ?`, key).Scan(&value); err != nil {
		return 0, fmt.Errorf("reading meta key %q: %w", key, err)
	}
	return value, nil
}

func insertObjectRow(ctx context.Context, tx *sql.Tx, kind string, object client.Object, resourceVersion int64, data []byte) error {
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO objects (kind, namespace, name, uid, resource_version, generation, data) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		kind, object.GetNamespace(), object.GetName(), string(object.GetUID()), resourceVersion, object.GetGeneration(), data,
	); err != nil {
		return fmt.Errorf("inserting %s %s/%s: %w", kind, object.GetNamespace(), object.GetName(), err)
	}
	return replaceObjectIndexes(ctx, tx, kind, object)
}

func upsertObjectRow(ctx context.Context, tx *sql.Tx, kind string, object client.Object, resourceVersion int64, data []byte) error {
	if _, err := tx.ExecContext(ctx,
		`UPDATE objects SET resource_version = ?, generation = ?, data = ? WHERE kind = ? AND namespace = ? AND name = ?`,
		resourceVersion, object.GetGeneration(), data, kind, object.GetNamespace(), object.GetName(),
	); err != nil {
		return fmt.Errorf("updating %s %s/%s: %w", kind, object.GetNamespace(), object.GetName(), err)
	}
	return replaceObjectIndexes(ctx, tx, kind, object)
}

func replaceObjectIndexes(ctx context.Context, tx *sql.Tx, kind string, object client.Object) error {
	namespace := object.GetNamespace()
	name := object.GetName()

	if _, err := tx.ExecContext(ctx, `DELETE FROM object_labels WHERE kind = ? AND namespace = ? AND name = ?`, kind, namespace, name); err != nil {
		return fmt.Errorf("clearing labels for %s %s/%s: %w", kind, namespace, name, err)
	}
	for labelKey, labelValue := range object.GetLabels() {
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO object_labels (kind, namespace, name, label_key, label_value) VALUES (?, ?, ?, ?, ?)`,
			kind, namespace, name, labelKey, labelValue,
		); err != nil {
			return fmt.Errorf("inserting label %q for %s %s/%s: %w", labelKey, kind, namespace, name, err)
		}
	}

	if _, err := tx.ExecContext(ctx, `DELETE FROM object_owners WHERE kind = ? AND namespace = ? AND name = ?`, kind, namespace, name); err != nil {
		return fmt.Errorf("clearing owners for %s %s/%s: %w", kind, namespace, name, err)
	}
	for _, owner := range object.GetOwnerReferences() {
		if owner.UID == "" {
			continue
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT OR REPLACE INTO object_owners (kind, namespace, name, owner_kind, owner_name, owner_uid) VALUES (?, ?, ?, ?, ?, ?)`,
			kind, namespace, name, owner.Kind, owner.Name, string(owner.UID),
		); err != nil {
			return fmt.Errorf("inserting owner %s/%s for %s %s/%s: %w", owner.Kind, owner.Name, kind, namespace, name, err)
		}
	}
	return nil
}

func applyObjectPatch(
	kind, namespace, name string,
	existing client.Object,
	patchType types.PatchType,
	patchData []byte,
	statusOnly bool,
) (client.Object, error) {
	originalJSON, err := json.Marshal(existing)
	if err != nil {
		return nil, fmt.Errorf("marshaling existing %s for patch: %w", kind, err)
	}

	var patchedJSON []byte
	switch patchType {
	case types.MergePatchType, types.StrategicMergePatchType:
		patchedJSON, err = jsonpatch.MergePatch(originalJSON, patchData)
		if err != nil {
			return nil, apierrors.NewBadRequest(fmt.Sprintf("invalid merge patch: %v", err))
		}
	case types.JSONPatchType:
		patch, decodeErr := jsonpatch.DecodePatch(patchData)
		if decodeErr != nil {
			return nil, apierrors.NewBadRequest(fmt.Sprintf("invalid json patch: %v", decodeErr))
		}
		patchedJSON, err = patch.Apply(originalJSON)
		if err != nil {
			return nil, apierrors.NewBadRequest(fmt.Sprintf("applying json patch: %v", err))
		}
	default:
		return nil, apierrors.NewGenericServerResponse(415, "patch", groupResourceForKind(kind), name, fmt.Sprintf("unsupported patch media type %q", patchType), 0, false)
	}

	patchedObject := newEmptyObject(kind)
	if err := json.Unmarshal(patchedJSON, patchedObject); err != nil {
		return nil, apierrors.NewBadRequest(fmt.Sprintf("unmarshaling patched %s: %v", kind, err))
	}

	if patchedObject.GetName() != "" && patchedObject.GetName() != name {
		return nil, apierrors.NewBadRequest(fmt.Sprintf("cannot change object name from %q to %q", name, patchedObject.GetName()))
	}
	if patchedObject.GetNamespace() != "" && patchedObject.GetNamespace() != namespace {
		return nil, apierrors.NewBadRequest(fmt.Sprintf("cannot change object namespace from %q to %q", namespace, patchedObject.GetNamespace()))
	}
	if err := checkResourceVersionConflict(kind, name, existing.GetResourceVersion(), patchedObject.GetResourceVersion()); err != nil {
		return nil, err
	}

	if statusOnly {
		result := cloneObject(existing)
		copyStatus(result, patchedObject)
		return result, nil
	}
	return patchedObject, nil
}

func checkResourceVersionConflict(kind, name, existingResourceVersion, incomingResourceVersion string) error {
	if incomingResourceVersion != "" && incomingResourceVersion != existingResourceVersion {
		return apierrors.NewConflict(
			groupResourceForKind(kind),
			name,
			fmt.Errorf("the object has been modified; please apply your changes to the latest version and try again (got resourceVersion %q, current %q)", incomingResourceVersion, existingResourceVersion),
		)
	}
	return nil
}

func validateKind(kind string) error {
	switch kind {
	case KindSession, KindSessionMessage:
		return nil
	default:
		return apierrors.NewBadRequest(fmt.Sprintf("unsupported kind %q", kind))
	}
}

func groupResourceForKind(kind string) schema.GroupResource {
	switch kind {
	case KindSession:
		return schema.GroupResource{Group: GroupName, Resource: ResourceSessions}
	case KindSessionMessage:
		return schema.GroupResource{Group: GroupName, Resource: ResourceSessionMessages}
	default:
		return schema.GroupResource{Group: GroupName, Resource: strings.ToLower(kind) + "s"}
	}
}

func newEmptyObject(kind string) client.Object {
	switch kind {
	case KindSession:
		return &apiv1alpha1.Session{}
	case KindSessionMessage:
		return &apiv1alpha1.SessionMessage{}
	default:
		return nil
	}
}

func setTypeMeta(kind string, object client.Object) {
	switch typed := object.(type) {
	case *apiv1alpha1.Session:
		typed.APIVersion = APIVersion
		typed.Kind = KindSession
	case *apiv1alpha1.SessionMessage:
		typed.APIVersion = APIVersion
		typed.Kind = KindSessionMessage
	}
}

func cloneObject(object client.Object) client.Object {
	return object.DeepCopyObject().(client.Object)
}

func clearStatus(object client.Object) {
	switch typed := object.(type) {
	case *apiv1alpha1.Session:
		typed.Status = apiv1alpha1.SessionStatus{}
	case *apiv1alpha1.SessionMessage:
		typed.Status = apiv1alpha1.SessionMessageStatus{}
	}
}

func copyStatus(destination, source client.Object) {
	switch destinationTyped := destination.(type) {
	case *apiv1alpha1.Session:
		if sourceTyped, ok := source.(*apiv1alpha1.Session); ok {
			destinationTyped.Status = *sourceTyped.Status.DeepCopy()
		}
	case *apiv1alpha1.SessionMessage:
		if sourceTyped, ok := source.(*apiv1alpha1.SessionMessage); ok {
			destinationTyped.Status = *sourceTyped.Status.DeepCopy()
		}
	}
}

func copySpec(destination, source client.Object) {
	switch destinationTyped := destination.(type) {
	case *apiv1alpha1.Session:
		if sourceTyped, ok := source.(*apiv1alpha1.Session); ok {
			destinationTyped.Spec = *sourceTyped.Spec.DeepCopy()
		}
	case *apiv1alpha1.SessionMessage:
		if sourceTyped, ok := source.(*apiv1alpha1.SessionMessage); ok {
			destinationTyped.Spec = *sourceTyped.Spec.DeepCopy()
		}
	}
}

func specChanged(existing, updated client.Object) bool {
	switch existingTyped := existing.(type) {
	case *apiv1alpha1.Session:
		if updatedTyped, ok := updated.(*apiv1alpha1.Session); ok {
			return !reflect.DeepEqual(existingTyped.Spec, updatedTyped.Spec)
		}
	case *apiv1alpha1.SessionMessage:
		if updatedTyped, ok := updated.(*apiv1alpha1.SessionMessage); ok {
			return !reflect.DeepEqual(existingTyped.Spec, updatedTyped.Spec)
		}
	}
	return false
}

func marshalObjectProto(kind string, object client.Object) ([]byte, error) {
	switch kind {
	case KindSession:
		session, ok := object.(*apiv1alpha1.Session)
		if !ok {
			return nil, fmt.Errorf("expected *v1alpha1.Session, got %T", object)
		}
		data, err := proto.Marshal(SessionToProto(session))
		if err != nil {
			return nil, fmt.Errorf("marshaling Session protobuf: %w", err)
		}
		return data, nil
	case KindSessionMessage:
		message, ok := object.(*apiv1alpha1.SessionMessage)
		if !ok {
			return nil, fmt.Errorf("expected *v1alpha1.SessionMessage, got %T", object)
		}
		data, err := proto.Marshal(SessionMessageToProto(message))
		if err != nil {
			return nil, fmt.Errorf("marshaling SessionMessage protobuf: %w", err)
		}
		return data, nil
	default:
		return nil, fmt.Errorf("unsupported kind %q", kind)
	}
}

func unmarshalObjectProto(kind string, data []byte) (client.Object, error) {
	switch kind {
	case KindSession:
		var sessionProto protov1alpha1.Session
		if err := proto.Unmarshal(data, &sessionProto); err != nil {
			return nil, fmt.Errorf("unmarshaling Session protobuf: %w", err)
		}
		return SessionFromProto(&sessionProto), nil
	case KindSessionMessage:
		var messageProto protov1alpha1.SessionMessage
		if err := proto.Unmarshal(data, &messageProto); err != nil {
			return nil, fmt.Errorf("unmarshaling SessionMessage protobuf: %w", err)
		}
		return SessionMessageFromProto(&messageProto), nil
	default:
		return nil, fmt.Errorf("unsupported kind %q", kind)
	}
}

func encodeListCursor(cursor listCursor) (string, error) {
	raw, err := json.Marshal(cursor)
	if err != nil {
		return "", fmt.Errorf("encoding list cursor: %w", err)
	}
	return base64.RawURLEncoding.EncodeToString(raw), nil
}

func decodeListCursor(token string) (*listCursor, error) {
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return nil, err
	}
	var cursor listCursor
	if err := json.Unmarshal(raw, &cursor); err != nil {
		return nil, err
	}
	return &cursor, nil
}

func randomNameSuffix() (string, error) {
	var raw [4]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(raw[:]), nil
}

func rollbackTx(tx *sql.Tx) {
	if err := tx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
		log.Printf("sessionserver: error rolling back sqlite transaction: %v", err)
	}
}

func closeRows(rows *sql.Rows) {
	if err := rows.Close(); err != nil {
		log.Printf("sessionserver: error closing sqlite rows: %v", err)
	}
}
