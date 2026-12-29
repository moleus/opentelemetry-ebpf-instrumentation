// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package discover

import (
	"log/slog"
	"os"
	"testing"

	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"go.opentelemetry.io/obi/pkg/appolly/app"
	"go.opentelemetry.io/obi/pkg/appolly/discover/exec"
	"go.opentelemetry.io/obi/pkg/appolly/services"
	"go.opentelemetry.io/obi/pkg/obi"
)

const javaSelectorDiscovery = `discovery:
  instrument:
  - exe_path: "*"
`

func javaSelectorMatcher(t *testing.T, javaagent string) *Matcher {
	t.Helper()
	cfg := obi.Config{Java: obi.JavaConfig{Enabled: true}}
	require.NoError(t, yaml.Unmarshal([]byte(javaSelectorDiscovery+javaagent), &cfg))

	previous := processInfo
	t.Cleanup(func() { processInfo = previous })
	processInfo = func(pp ProcessAttrs) (*services.ProcessInfo, error) {
		proc := &services.ProcessInfo{Pid: pp.pid, ExePath: "/usr/bin/java", OpenPorts: pp.openPorts}
		if pp.pid == 3 {
			proc.PPid = 1
		}
		return proc, nil
	}

	return &Matcher{
		Log:               slog.Default(),
		Criteria:          FindingCriteria(&cfg),
		ExcludeCriteria:   ExcludingCriteria(&cfg),
		JavaAgentCriteria: JavaAgentFindingCriteria(&cfg),
		ProcessHistory:    map[app.PID]ProcessMatch{},
	}
}

func inNamespace(pid app.PID, namespace string) Event[ProcessAttrs] {
	return Event[ProcessAttrs]{Type: EventCreated, Obj: ProcessAttrs{
		pid:      pid,
		metadata: map[string]string{services.AttrNamespace: namespace},
	}}
}

func TestJavaAgentSelectorEmptySelectsEveryJVM(t *testing.T) {
	for name, javaagent := range map[string]string{
		"absent": "",
		"empty":  "javaagent:\n  instrument: []\n",
	} {
		t.Run(name, func(t *testing.T) {
			m := javaSelectorMatcher(t, javaagent)

			matches := m.filter([]Event[ProcessAttrs]{inNamespace(1, "search"), inNamespace(2, "other")})

			require.Len(t, matches, 2)
			assert.False(t, matches[0].Obj.SkipJavaAgent)
			assert.False(t, matches[1].Obj.SkipJavaAgent)
		})
	}
}

func TestJavaAgentSelectorByNamespace(t *testing.T) {
	m := javaSelectorMatcher(t, "javaagent:\n  instrument:\n  - k8s_namespace: search\n")

	matches := m.filter([]Event[ProcessAttrs]{
		inNamespace(1, "search"),
		inNamespace(2, "other"),
		inNamespace(3, "other"), // child of the selected process
	})

	require.Len(t, matches, 3, "the selector must not change what is instrumented")
	assert.False(t, matches[0].Obj.SkipJavaAgent)
	assert.True(t, matches[1].Obj.SkipJavaAgent)
	assert.True(t, matches[2].Obj.SkipJavaAgent)
}

func TestJavaAgentSelectorLateMetadata(t *testing.T) {
	for name, observed := range map[string]map[app.PID]observedProcess{
		"static criteria":    nil,
		"updatable criteria": {},
	} {
		t.Run(name, func(t *testing.T) {
			m := javaSelectorMatcher(t, "javaagent:\n  instrument:\n  - k8s_pod_labels:\n      app: search\n")
			m.observed = observed
			unlabeled := inNamespace(1, "search")
			labeled := inNamespace(1, "search")
			labeled.Obj.podLabels = map[string]string{"app": "search"}

			first := m.filter([]Event[ProcessAttrs]{unlabeled})
			require.Len(t, first, 1)
			assert.True(t, first[0].Obj.SkipJavaAgent)
			assert.Empty(t, m.filter([]Event[ProcessAttrs]{unlabeled}))

			late := m.filter([]Event[ProcessAttrs]{labeled})
			require.Len(t, late, 1)
			assert.Equal(t, EventJavaAgentSelected, late[0].Type)
			assert.Equal(t, app.PID(1), late[0].Obj.Process.Pid)
			assert.False(t, late[0].Obj.SkipJavaAgent)

			assert.Empty(t, m.filter([]Event[ProcessAttrs]{labeled}), "the agent is attached once")
		})
	}
}

// The attacher reads what the creation of a process set, so the selection must follow it.
func TestJavaAgentSelectorFollowsCreationInTheSameBatch(t *testing.T) {
	offsets, err := lru.New[cacheKey, goInspectionResult](1)
	require.NoError(t, err)
	cfg := &obi.Config{}
	cfg.Discovery.SkipGoSpecificTracers = true
	ty := typer{cfg: cfg, log: slog.Default(), currentPids: map[app.PID]*exec.FileInfo{}, goOffsetsCache: offsets}
	match := ProcessMatch{Process: &services.ProcessInfo{Pid: app.PID(os.Getpid())}, SkipJavaAgent: true}

	out := ty.FilterClassify([]Event[ProcessMatch]{
		{Type: EventCreated, Obj: match},
		{Type: EventJavaAgentSelected, Obj: match},
	})

	require.Len(t, out, 2)
	assert.Equal(t, EventCreated, out[0].Type)
	assert.True(t, out[0].Obj.FileInfo.ServiceAttrs().SkipJavaAgent)
	assert.Equal(t, EventJavaAgentSelected, out[1].Type)
	assert.Same(t, out[0].Obj.FileInfo, out[1].Obj.FileInfo)
}
