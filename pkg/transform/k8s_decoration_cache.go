// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package transform // import "go.opentelemetry.io/obi/pkg/transform"

import (
	"reflect"

	"go.opentelemetry.io/obi/pkg/appolly/app/svc"
	attr "go.opentelemetry.io/obi/pkg/export/attributes/names"
	ikube "go.opentelemetry.io/obi/pkg/internal/kube"
)

const decorationCacheSize = 4096

// The store replaces the CachedObjMeta of an object on each update, so its address is a version.
type decorationKey struct {
	meta      *ikube.CachedObjMeta
	container string
	source    uintptr
}

type decoration struct {
	source    map[attr.Name]string // keeps the address in the key from reuse
	metadata  map[attr.Name]string // shared by spans, which only read it
	name      string
	namespace string
	instance  string
	hostName  string
}

// decorate is applyKubeMetadata that builds the attributes once per process, not once per span.
func (md *metadataDecorator) decorate(s *svc.Attrs, meta *ikube.CachedObjMeta, containerName string) {
	key := decorationKey{meta: meta, container: containerName}
	if s.Metadata != nil {
		key.source = uintptr(reflect.ValueOf(s.Metadata).UnsafePointer())
	}
	d, ok := md.decorations[key]
	if !ok {
		source := s.Metadata
		if !applyKubeMetadata(md.store, s, meta, md.clusterName, containerName) {
			return
		}
		name, namespace := md.store.ServiceNameNamespaceForMetadata(meta.Meta, containerName)
		if md.decorations == nil || len(md.decorations) >= decorationCacheSize {
			md.decorations = map[decorationKey]decoration{}
		}
		md.decorations[key] = decoration{
			source: source, metadata: s.Metadata, name: name, namespace: namespace,
			instance: s.UID.Instance, hostName: s.HostName,
		}
		return
	}
	if s.AutoName() {
		s.UID.Name = d.name
	}
	if s.UID.Namespace == "" || s.AutoNamespace() {
		s.UID.Namespace = d.namespace
	}
	s.UID.Instance = d.instance
	s.Metadata = d.metadata
	s.HostName = d.hostName
}
