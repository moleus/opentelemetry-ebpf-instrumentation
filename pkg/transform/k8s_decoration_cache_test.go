// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package transform

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"go.opentelemetry.io/obi/pkg/appolly/app/svc"
	attr "go.opentelemetry.io/obi/pkg/export/attributes/names"
	"go.opentelemetry.io/obi/pkg/export/imetrics"
	ikube "go.opentelemetry.io/obi/pkg/internal/kube"
	"go.opentelemetry.io/obi/pkg/kube"
	"go.opentelemetry.io/obi/pkg/kube/kubecache/informer"
)

func TestDecorateMatchesApplyKubeMetadata(t *testing.T) {
	store := kube.NewStore(&fakeInformer{}, kube.ResourceLabels{}, nil, imetrics.NoopReporter{})
	md := &metadataDecorator{store: store, clusterName: "cluster"}
	meta := &ikube.CachedObjMeta{Meta: &informer.ObjectMeta{Name: "pod-1", Namespace: "ns", Pod: &informer.PodInfo{NodeName: "node"}}}
	source := map[attr.Name]string{"a": "b"}

	var want svc.Attrs
	want.Metadata = source
	want.SetAutoName()
	applyKubeMetadata(store, &want, meta, "cluster", "c")

	for range 2 {
		var got svc.Attrs
		got.Metadata = source
		got.SetAutoName()
		md.decorate(&got, meta, "c")
		assert.Equal(t, want, got)
	}
	assert.Len(t, md.decorations, 1)
}
