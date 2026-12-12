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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"

	apiv1alpha1 "github.com/gke-labs/eval-runner/api/v1alpha1"
)

const (
	apiGroupPathPrefix = "/apis/" + GroupName + "/" + VersionName
	maxRequestBytes    = 16 << 20 // 16 MiB
)

// Server exposes the minimal Kubernetes-style REST, discovery, and watch HTTP API
// backed by a SQLite Store for Session and SessionMessage objects.
type Server struct {
	store *Store
}

// NewServer constructs an HTTP handler serving Session and SessionMessage endpoints from store.
func NewServer(store *Store) *Server {
	return &Server{store: store}
}

// ServeHTTP routes discovery, health, and resource REST/watch requests.
func (s *Server) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	path := req.URL.Path

	switch path {
	case "/healthz", "/readyz":
		if req.Method != http.MethodGet && req.Method != http.MethodHead {
			writeStatusError(w, apierrors.NewMethodNotSupported(groupResourceForKind(KindSession), req.Method))
			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		if req.Method == http.MethodGet {
			if _, err := w.Write([]byte("ok\n")); err != nil {
				log.Printf("sessionserver: error writing %s response: %v", path, err)
			}
		}
		return

	case "/api", "/api/":
		s.handleCoreDiscovery(w, req)
		return

	case "/apis", "/apis/":
		s.handleAPIGroupsDiscovery(w, req)
		return

	case "/apis/" + GroupName, "/apis/" + GroupName + "/":
		s.handleGroupDiscovery(w, req)
		return

	case apiGroupPathPrefix, apiGroupPathPrefix + "/":
		s.handleGroupVersionDiscovery(w, req)
		return
	}

	if !strings.HasPrefix(path, apiGroupPathPrefix+"/") {
		writeStatusError(w, apierrors.NewNotFound(groupResourceForKind(KindSession), path))
		return
	}

	remainder := strings.Trim(strings.TrimPrefix(path, apiGroupPathPrefix+"/"), "/")
	segments := strings.Split(remainder, "/")
	s.routeResource(w, req, segments)
}

func (s *Server) handleCoreDiscovery(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodGet {
		writeStatusError(w, apierrors.NewMethodNotSupported(groupResourceForKind(KindSession), req.Method))
		return
	}
	writeJSON(w, http.StatusOK, &metav1.APIVersions{
		TypeMeta: metav1.TypeMeta{
			Kind: "APIVersions",
		},
		Versions: []string{},
	})
}

func (s *Server) handleAPIGroupsDiscovery(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodGet {
		writeStatusError(w, apierrors.NewMethodNotSupported(groupResourceForKind(KindSession), req.Method))
		return
	}
	writeJSON(w, http.StatusOK, &metav1.APIGroupList{
		TypeMeta: metav1.TypeMeta{
			Kind:       "APIGroupList",
			APIVersion: "v1",
		},
		Groups: []metav1.APIGroup{apiGroupDescriptor()},
	})
}

func (s *Server) handleGroupDiscovery(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodGet {
		writeStatusError(w, apierrors.NewMethodNotSupported(groupResourceForKind(KindSession), req.Method))
		return
	}
	group := apiGroupDescriptor()
	group.TypeMeta = metav1.TypeMeta{
		Kind:       "APIGroup",
		APIVersion: "v1",
	}
	writeJSON(w, http.StatusOK, &group)
}

func (s *Server) handleGroupVersionDiscovery(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodGet {
		writeStatusError(w, apierrors.NewMethodNotSupported(groupResourceForKind(KindSession), req.Method))
		return
	}
	writeJSON(w, http.StatusOK, &metav1.APIResourceList{
		TypeMeta: metav1.TypeMeta{
			Kind:       "APIResourceList",
			APIVersion: "v1",
		},
		GroupVersion: APIVersion,
		APIResources: []metav1.APIResource{
			{
				Name:         ResourceSessions,
				SingularName: "session",
				Namespaced:   true,
				Kind:         KindSession,
				Verbs:        metav1.Verbs{"create", "delete", "deletecollection", "get", "list", "patch", "update", "watch"},
				ShortNames:   []string{"sess"},
			},
			{
				Name:         ResourceSessions + "/status",
				SingularName: "",
				Namespaced:   true,
				Kind:         KindSession,
				Verbs:        metav1.Verbs{"get", "patch", "update"},
			},
			{
				Name:         ResourceSessionMessages,
				SingularName: "sessionmessage",
				Namespaced:   true,
				Kind:         KindSessionMessage,
				Verbs:        metav1.Verbs{"create", "delete", "deletecollection", "get", "list", "patch", "update", "watch"},
				ShortNames:   []string{"smsg"},
			},
			{
				Name:         ResourceSessionMessages + "/status",
				SingularName: "",
				Namespaced:   true,
				Kind:         KindSessionMessage,
				Verbs:        metav1.Verbs{"get", "patch", "update"},
			},
		},
	})
}

func apiGroupDescriptor() metav1.APIGroup {
	version := metav1.GroupVersionForDiscovery{
		GroupVersion: APIVersion,
		Version:      VersionName,
	}
	return metav1.APIGroup{
		Name:             GroupName,
		Versions:         []metav1.GroupVersionForDiscovery{version},
		PreferredVersion: version,
	}
}

func (s *Server) routeResource(w http.ResponseWriter, req *http.Request, segments []string) {
	switch len(segments) {
	case 1:
		s.routeClusterResource(w, req, segments[0])
	case 3:
		s.routeNamespacedCollection(w, req, segments)
	case 4:
		s.routeSingleObject(w, req, segments)
	case 5:
		s.routeStatusSubresource(w, req, segments)
	default:
		writeStatusError(w, apierrors.NewNotFound(groupResourceForKind(KindSession), req.URL.Path))
	}
}

func (s *Server) routeClusterResource(w http.ResponseWriter, req *http.Request, resource string) {
	kind, ok := kindForResource(resource)
	if !ok {
		writeStatusError(w, apierrors.NewNotFound(groupResourceForKind(resource), resource))
		return
	}
	if req.Method != http.MethodGet {
		writeStatusError(w, apierrors.NewMethodNotSupported(groupResourceForKind(kind), req.Method))
		return
	}
	s.handleListOrWatch(w, req, kind, "")
}

func (s *Server) routeNamespacedCollection(w http.ResponseWriter, req *http.Request, segments []string) {
	if segments[0] != "namespaces" || segments[1] == "" {
		writeStatusError(w, apierrors.NewNotFound(groupResourceForKind(KindSession), req.URL.Path))
		return
	}
	namespace := segments[1]
	kind, ok := kindForResource(segments[2])
	if !ok {
		writeStatusError(w, apierrors.NewNotFound(groupResourceForKind(segments[2]), segments[2]))
		return
	}
	switch req.Method {
	case http.MethodGet:
		s.handleListOrWatch(w, req, kind, namespace)
	case http.MethodPost:
		s.handleCreate(w, req, kind, namespace)
	case http.MethodDelete:
		s.handleDeleteCollection(w, req, kind, namespace)
	default:
		writeStatusError(w, apierrors.NewMethodNotSupported(groupResourceForKind(kind), req.Method))
	}
}

func (s *Server) routeSingleObject(w http.ResponseWriter, req *http.Request, segments []string) {
	if segments[0] != "namespaces" || segments[1] == "" || segments[3] == "" {
		writeStatusError(w, apierrors.NewNotFound(groupResourceForKind(KindSession), req.URL.Path))
		return
	}
	namespace := segments[1]
	kind, ok := kindForResource(segments[2])
	if !ok {
		writeStatusError(w, apierrors.NewNotFound(groupResourceForKind(segments[2]), segments[2]))
		return
	}
	name := segments[3]
	switch req.Method {
	case http.MethodGet:
		s.handleGet(w, req, kind, namespace, name)
	case http.MethodPut:
		s.handleUpdate(w, req, kind, namespace, name, false)
	case http.MethodPatch:
		s.handlePatch(w, req, kind, namespace, name, false)
	case http.MethodDelete:
		s.handleDelete(w, req, kind, namespace, name)
	default:
		writeStatusError(w, apierrors.NewMethodNotSupported(groupResourceForKind(kind), req.Method))
	}
}

func (s *Server) routeStatusSubresource(w http.ResponseWriter, req *http.Request, segments []string) {
	if segments[0] != "namespaces" || segments[1] == "" || segments[3] == "" || segments[4] != "status" {
		writeStatusError(w, apierrors.NewNotFound(groupResourceForKind(KindSession), req.URL.Path))
		return
	}
	namespace := segments[1]
	kind, ok := kindForResource(segments[2])
	if !ok {
		writeStatusError(w, apierrors.NewNotFound(groupResourceForKind(segments[2]), segments[2]))
		return
	}
	name := segments[3]
	switch req.Method {
	case http.MethodGet:
		s.handleGet(w, req, kind, namespace, name)
	case http.MethodPut:
		s.handleUpdate(w, req, kind, namespace, name, true)
	case http.MethodPatch:
		s.handlePatch(w, req, kind, namespace, name, true)
	default:
		writeStatusError(w, apierrors.NewMethodNotSupported(groupResourceForKind(kind), req.Method))
	}
}

func (s *Server) handleCreate(w http.ResponseWriter, req *http.Request, kind, namespace string) {
	body, err := readBody(req)
	if err != nil {
		writeStatusError(w, err)
		return
	}
	object := newEmptyObject(kind)
	if err := json.Unmarshal(body, object); err != nil {
		writeStatusError(w, apierrors.NewBadRequest(fmt.Sprintf("invalid %s JSON: %v", kind, err)))
		return
	}

	created, err := s.store.Create(req.Context(), kind, namespace, object)
	if err != nil {
		writeStatusError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, created)
}

func (s *Server) handleGet(w http.ResponseWriter, req *http.Request, kind, namespace, name string) {
	object, err := s.store.Get(req.Context(), kind, namespace, name)
	if err != nil {
		writeStatusError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, object)
}

func (s *Server) handleListOrWatch(w http.ResponseWriter, req *http.Request, kind, namespace string) {
	query := req.URL.Query()
	if isTruthyQuery(query.Get("watch")) {
		s.handleWatch(w, req, kind, namespace, query)
		return
	}
	s.handleList(w, req, kind, namespace, query)
}

func (s *Server) handleList(w http.ResponseWriter, req *http.Request, kind, namespace string, query url.Values) {
	listOptions, err := parseListOptions(namespace, query)
	if err != nil {
		writeStatusError(w, err)
		return
	}

	result, err := s.store.List(req.Context(), kind, listOptions)
	if err != nil {
		writeStatusError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, buildListResponse(kind, result))
}

func (s *Server) handleWatch(w http.ResponseWriter, req *http.Request, kind, namespace string, query url.Values) {
	watchOptions, timeout, err := parseWatchRequest(kind, namespace, query)
	if err != nil {
		writeStatusError(w, err)
		return
	}

	watchCtx := req.Context()
	if timeout > 0 {
		var cancel context.CancelFunc
		watchCtx, cancel = context.WithTimeout(watchCtx, timeout)
		defer cancel()
	}

	stream, err := s.store.StartWatch(watchCtx, watchOptions)
	if err != nil {
		writeStatusError(w, err)
		return
	}
	defer stream.Close()

	streamWatchEvents(watchCtx, w, stream)
}

func parseWatchRequest(kind, namespace string, query url.Values) (WatchOptions, time.Duration, error) {
	labelSelector, fieldSelector, err := parseSelectors(query)
	if err != nil {
		return WatchOptions{}, 0, err
	}

	var timeout time.Duration
	if rawTimeout := query.Get("timeoutSeconds"); rawTimeout != "" {
		seconds, parseErr := strconv.ParseInt(rawTimeout, 10, 64)
		if parseErr != nil || seconds < 0 {
			return WatchOptions{}, 0, apierrors.NewBadRequest(fmt.Sprintf("invalid timeoutSeconds %q", rawTimeout))
		}
		timeout = time.Duration(seconds) * time.Second
	}

	return WatchOptions{
		Kind:                kind,
		Namespace:           namespace,
		ResourceVersion:     query.Get("resourceVersion"),
		LabelSelector:       labelSelector,
		FieldSelector:       fieldSelector,
		SendInitialEvents:   isTruthyQuery(query.Get("sendInitialEvents")),
		AllowWatchBookmarks: isTruthyQuery(query.Get("allowWatchBookmarks")),
	}, timeout, nil
}

func streamWatchEvents(ctx context.Context, w http.ResponseWriter, stream *WatchStream) {
	flusher, _ := w.(http.Flusher)
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-cache, private")
	w.WriteHeader(http.StatusOK)
	if flusher != nil {
		flusher.Flush()
	}

	encoder := json.NewEncoder(w)
	for _, initialEvent := range stream.InitialEvents() {
		if err := encodeWatchEvent(encoder, flusher, initialEvent.Type, initialEvent.Object); err != nil {
			return
		}
	}

	for {
		event, ok, nextErr := stream.Next(ctx)
		if nextErr != nil {
			status := statusFromError(nextErr)
			if err := encodeWatchEvent(encoder, flusher, watch.Error, &status); err != nil {
				log.Printf("sessionserver: error writing watch error event: %v", err)
			}
			return
		}
		if !ok {
			return
		}
		if err := encodeWatchEvent(encoder, flusher, event.Type, event.Object); err != nil {
			return
		}
	}
}

func encodeWatchEvent(encoder *json.Encoder, flusher http.Flusher, eventType watch.EventType, object any) error {
	rawObject, err := json.Marshal(object)
	if err != nil {
		return err
	}
	wireEvent := metav1.WatchEvent{
		Type:   string(eventType),
		Object: runtime.RawExtension{Raw: rawObject},
	}
	if err := encoder.Encode(&wireEvent); err != nil {
		return err
	}
	if flusher != nil {
		flusher.Flush()
	}
	return nil
}

func (s *Server) handleUpdate(w http.ResponseWriter, req *http.Request, kind, namespace, name string, statusOnly bool) {
	body, err := readBody(req)
	if err != nil {
		writeStatusError(w, err)
		return
	}
	object := newEmptyObject(kind)
	if err := json.Unmarshal(body, object); err != nil {
		writeStatusError(w, apierrors.NewBadRequest(fmt.Sprintf("invalid %s JSON: %v", kind, err)))
		return
	}

	var updated client.Object
	if statusOnly {
		updated, err = s.store.UpdateStatus(req.Context(), kind, namespace, name, object)
	} else {
		updated, err = s.store.Update(req.Context(), kind, namespace, name, object)
	}
	if err != nil {
		writeStatusError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, updated)
}

func (s *Server) handlePatch(w http.ResponseWriter, req *http.Request, kind, namespace, name string, statusOnly bool) {
	body, err := readBody(req)
	if err != nil {
		writeStatusError(w, err)
		return
	}

	patchType := parsePatchType(req.Header.Get("Content-Type"))
	var updated client.Object
	if statusOnly {
		updated, err = s.store.PatchStatus(req.Context(), kind, namespace, name, patchType, body)
	} else {
		updated, err = s.store.Patch(req.Context(), kind, namespace, name, patchType, body)
	}
	if err != nil {
		writeStatusError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, updated)
}

func (s *Server) handleDelete(w http.ResponseWriter, req *http.Request, kind, namespace, name string) {
	deleteOptions, err := parseDeleteOptions(req)
	if err != nil {
		writeStatusError(w, err)
		return
	}

	deleted, err := s.store.Delete(req.Context(), kind, namespace, name, deleteOptions)
	if err != nil {
		writeStatusError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, deleted)
}

func (s *Server) handleDeleteCollection(w http.ResponseWriter, req *http.Request, kind, namespace string) {
	listOptions, err := parseListOptions(namespace, req.URL.Query())
	if err != nil {
		writeStatusError(w, err)
		return
	}
	deleteOptions, err := parseDeleteOptions(req)
	if err != nil {
		writeStatusError(w, err)
		return
	}

	result, err := s.store.DeleteCollection(req.Context(), kind, namespace, listOptions, deleteOptions)
	if err != nil {
		writeStatusError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, buildListResponse(kind, result))
}

func parseListOptions(namespace string, query url.Values) (ListOptions, error) {
	labelSelector, fieldSelector, err := parseSelectors(query)
	if err != nil {
		return ListOptions{}, err
	}
	var limit int64
	if rawLimit := query.Get("limit"); rawLimit != "" {
		parsedLimit, parseErr := strconv.ParseInt(rawLimit, 10, 64)
		if parseErr != nil || parsedLimit < 0 {
			return ListOptions{}, apierrors.NewBadRequest(fmt.Sprintf("invalid limit %q", rawLimit))
		}
		limit = parsedLimit
	}
	return ListOptions{
		Namespace:     namespace,
		LabelSelector: labelSelector,
		FieldSelector: fieldSelector,
		Limit:         limit,
		Continue:      query.Get("continue"),
	}, nil
}

func parseSelectors(query url.Values) (labels.Selector, fields.Selector, error) {
	var labelSelector labels.Selector
	if rawLabels := query.Get("labelSelector"); rawLabels != "" {
		parsed, err := labels.Parse(rawLabels)
		if err != nil {
			return nil, nil, apierrors.NewBadRequest(fmt.Sprintf("invalid labelSelector %q: %v", rawLabels, err))
		}
		labelSelector = parsed
	}
	var fieldSelector fields.Selector
	if rawFields := query.Get("fieldSelector"); rawFields != "" {
		parsed, err := fields.ParseSelector(rawFields)
		if err != nil {
			return nil, nil, apierrors.NewBadRequest(fmt.Sprintf("invalid fieldSelector %q: %v", rawFields, err))
		}
		fieldSelector = parsed
	}
	return labelSelector, fieldSelector, nil
}

func parseDeleteOptions(req *http.Request) (DeleteOptions, error) {
	var options DeleteOptions
	if rawPolicy := req.URL.Query().Get("propagationPolicy"); rawPolicy != "" {
		policy := metav1.DeletionPropagation(rawPolicy)
		options.PropagationPolicy = &policy
	}
	if req.Body != nil && req.ContentLength != 0 {
		body, err := readBody(req)
		if err != nil {
			return DeleteOptions{}, err
		}
		if len(strings.TrimSpace(string(body))) > 0 {
			var k8sDeleteOptions metav1.DeleteOptions
			if err := json.Unmarshal(body, &k8sDeleteOptions); err != nil {
				return DeleteOptions{}, apierrors.NewBadRequest(fmt.Sprintf("invalid DeleteOptions JSON: %v", err))
			}
			if k8sDeleteOptions.PropagationPolicy != nil {
				options.PropagationPolicy = k8sDeleteOptions.PropagationPolicy
			}
			if k8sDeleteOptions.Preconditions != nil {
				options.Preconditions = k8sDeleteOptions.Preconditions
			}
		}
	}
	return options, nil
}

func parsePatchType(contentType string) types.PatchType {
	if contentType == "" {
		return types.MergePatchType
	}
	mediaType, _, err := mime.ParseMediaType(contentType)
	if err != nil {
		return types.PatchType(strings.TrimSpace(contentType))
	}
	return types.PatchType(mediaType)
}

func buildListResponse(kind string, result *ListResult) any {
	listMeta := metav1.ListMeta{
		ResourceVersion: result.ResourceVersion,
		Continue:        result.Continue,
	}
	switch kind {
	case KindSession:
		items := make([]apiv1alpha1.Session, 0, len(result.Items))
		for _, item := range result.Items {
			if session, ok := item.(*apiv1alpha1.Session); ok {
				items = append(items, *session)
			}
		}
		return &apiv1alpha1.SessionList{
			TypeMeta: metav1.TypeMeta{
				APIVersion: APIVersion,
				Kind:       KindSessionList,
			},
			ListMeta: listMeta,
			Items:    items,
		}
	default:
		items := make([]apiv1alpha1.SessionMessage, 0, len(result.Items))
		for _, item := range result.Items {
			if message, ok := item.(*apiv1alpha1.SessionMessage); ok {
				items = append(items, *message)
			}
		}
		return &apiv1alpha1.SessionMessageList{
			TypeMeta: metav1.TypeMeta{
				APIVersion: APIVersion,
				Kind:       KindSessionMessageList,
			},
			ListMeta: listMeta,
			Items:    items,
		}
	}
}

func kindForResource(resource string) (string, bool) {
	switch resource {
	case ResourceSessions:
		return KindSession, true
	case ResourceSessionMessages:
		return KindSessionMessage, true
	default:
		return "", false
	}
}

func isTruthyQuery(value string) bool {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "true", "1", "yes":
		return true
	default:
		return false
	}
}

func readBody(req *http.Request) ([]byte, error) {
	if req.Body == nil {
		return nil, nil
	}
	data, err := io.ReadAll(io.LimitReader(req.Body, maxRequestBytes+1))
	if err != nil {
		return nil, apierrors.NewBadRequest(fmt.Sprintf("reading request body: %v", err))
	}
	if len(data) > maxRequestBytes {
		return nil, apierrors.NewRequestEntityTooLargeError(fmt.Sprintf("request body exceeds %d bytes", maxRequestBytes))
	}
	return data, nil
}

func writeJSON(w http.ResponseWriter, statusCode int, value any) {
	encoded, err := json.Marshal(value)
	if err != nil {
		writeStatusError(w, apierrors.NewInternalError(fmt.Errorf("marshaling response JSON: %w", err)))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	if _, err := w.Write(encoded); err != nil {
		log.Printf("sessionserver: error writing JSON response: %v", err)
	}
}

func writeStatusError(w http.ResponseWriter, err error) {
	status := statusFromError(err)
	httpCode := int(status.Code)
	if httpCode == 0 {
		httpCode = http.StatusInternalServerError
	}
	writeJSON(w, httpCode, &status)
}

func statusFromError(err error) metav1.Status {
	var statusError *apierrors.StatusError
	if errors.As(err, &statusError) {
		status := statusError.Status()
		status.APIVersion = "v1"
		status.Kind = "Status"
		return status
	}
	internal := apierrors.NewInternalError(err).Status()
	internal.APIVersion = "v1"
	internal.Kind = "Status"
	return internal
}
