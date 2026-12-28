// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package javaagent

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTouchHeartbeatFile(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(root, "tmp"), 0o755))
	path := filepath.Join("/tmp", HeartbeatFileName)
	onDisk := filepath.Join(root, "tmp", HeartbeatFileName)

	first := time.Unix(1_700_000_000, 0)
	require.NoError(t, touchHeartbeatFile(root, path, first))
	info, err := os.Stat(onDisk)
	require.NoError(t, err)
	assert.Equal(t, first.Unix(), info.ModTime().Unix())
	assert.Zero(t, info.Size())

	second := first.Add(5 * time.Second)
	require.NoError(t, touchHeartbeatFile(root, path, second))
	info, err = os.Stat(onDisk)
	require.NoError(t, err)
	assert.Equal(t, second.Unix(), info.ModTime().Unix())
}

func TestTouchHeartbeatFileDoesNotFollowSymlink(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(root, "tmp"), 0o755))
	victim := filepath.Join(t.TempDir(), "victim")
	require.NoError(t, os.WriteFile(victim, []byte("data"), 0o600))
	old := time.Unix(1_600_000_000, 0)
	require.NoError(t, os.Chtimes(victim, old, old))
	require.NoError(t, os.Symlink(victim, filepath.Join(root, "tmp", HeartbeatFileName)))

	err := touchHeartbeatFile(root, filepath.Join("/tmp", HeartbeatFileName), time.Unix(1_700_000_000, 0))

	require.Error(t, err)
	info, statErr := os.Stat(victim)
	require.NoError(t, statErr)
	assert.Equal(t, old.Unix(), info.ModTime().Unix())
}

func TestTouchHeartbeatFileRejectsRelativePath(t *testing.T) {
	require.Error(t, touchHeartbeatFile(t.TempDir(), filepath.Join("tmp", HeartbeatFileName), time.Now()))
}

func TestWithHeartbeatOpt(t *testing.T) {
	assert.Equal(t, "=heartbeat=/tmp/obi-java-agent.alive", withHeartbeatOpt("", "/tmp/obi-java-agent.alive"))
	assert.Equal(t, "=debug=true,heartbeat=/tmp/obi-java-agent.alive", withHeartbeatOpt("=debug=true", "/tmp/obi-java-agent.alive"))
	assert.Equal(t, "=debug=true", withHeartbeatOpt("=debug=true", "/tmp/a,b/obi-java-agent.alive"))
	assert.Empty(t, withHeartbeatOpt("", "/tmp/a=b/obi-java-agent.alive"))
}
