// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package javaagent // import "go.opentelemetry.io/obi/pkg/internal/java"

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"

	"go.opentelemetry.io/obi/pkg/appolly/app"
	"go.opentelemetry.io/obi/pkg/internal/procs"
)

const (
	// HeartbeatFileName sits next to the agent JAR. A loaded agent captures
	// only while OBI keeps the modification time of this file fresh.
	HeartbeatFileName = "obi-java-agent.alive"

	// The agent treats the file as stale after 30 s: several beats may fail
	// while an attach holds OBI under the credentials of its target.
	heartbeatInterval = 5 * time.Second
)

type heartbeat struct {
	process *procs.ProcessHandle
	// path inside the root filesystem of the process
	path string
}

func (h heartbeat) touch(now time.Time) error {
	root, err := h.process.Open("root", unix.O_PATH|unix.O_DIRECTORY)
	if err != nil {
		return err
	}
	defer root.Close()

	return touchHeartbeatFile(fmt.Sprintf("/proc/self/fd/%d", root.Fd()), h.path, now)
}

// touchHeartbeatFile must not follow a symlink the process put in its place.
func touchHeartbeatFile(root, path string, now time.Time) error {
	dir, ok := tempDirPath(root, filepath.Dir(path))
	if !ok {
		return fmt.Errorf("invalid heartbeat path %q", path)
	}

	fd, err := unix.Open(filepath.Join(dir, filepath.Base(path)),
		unix.O_WRONLY|unix.O_CREAT|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0o644)
	if err != nil {
		return err
	}
	defer unix.Close(fd)

	tv := unix.NsecToTimeval(now.UnixNano())
	return unix.Futimes(fd, []unix.Timeval{tv, tv})
}

type heartbeats struct {
	mu      sync.Mutex
	entries map[app.PID]heartbeat
}

func (h *heartbeats) watch(log *slog.Logger, target InjectionTarget, path string) {
	// The injection queue closes target.Process when the injection returns.
	process, err := openProcessHandle(target.Pid, target.StartTime)
	if err != nil {
		log.Warn("cannot keep the Java agent heartbeat, the agent will stay idle", "pid", target.Pid, "error", err)
		return
	}

	entry := heartbeat{process: process, path: path}
	if err := entry.touch(time.Now()); err != nil {
		log.Warn("cannot write the Java agent heartbeat, the agent will stay idle", "pid", target.Pid, "path", path, "error", err)
	}

	h.mu.Lock()
	if h.entries == nil {
		h.entries = map[app.PID]heartbeat{}
	}
	previous, replaced := h.entries[target.Pid]
	h.entries[target.Pid] = entry
	h.mu.Unlock()

	if replaced {
		_ = previous.process.Close()
	}
}

func (h *heartbeats) beat(log *slog.Logger, now time.Time) {
	h.mu.Lock()
	entries := make(map[app.PID]heartbeat, len(h.entries))
	for pid, entry := range h.entries {
		entries[pid] = entry
	}
	h.mu.Unlock()

	for pid, entry := range entries {
		if err := entry.process.Alive(); errors.Is(err, unix.ESRCH) || errors.Is(err, unix.ENOENT) {
			h.mu.Lock()
			if h.entries[pid] == entry {
				delete(h.entries, pid)
			}
			h.mu.Unlock()
			_ = entry.process.Close()
			continue
		}
		if err := entry.touch(now); err != nil {
			log.Debug("cannot write the Java agent heartbeat", "pid", pid, "path", entry.path, "error", err)
		}
	}
}

func (h *heartbeats) close() {
	h.mu.Lock()
	entries := h.entries
	h.entries = nil
	h.mu.Unlock()

	for _, entry := range entries {
		_ = entry.process.Close()
	}
}

// RunHeartbeats refreshes the heartbeat files until ctx ends; the agents then go idle.
func (i *JavaInjector) RunHeartbeats(ctx context.Context) {
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()
	defer i.heartbeats.close()

	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			i.heartbeats.beat(i.log, now)
		}
	}
}

// heartbeatPath must name the directory copyAgent picks for the same target.
func (i *JavaInjector) heartbeatPath(target InjectionTarget) (string, error) {
	root, err := target.Process.Open("root", unix.O_PATH|unix.O_DIRECTORY)
	if err != nil {
		return "", err
	}
	defer root.Close()

	tempDir, err := i.findTempDir(fmt.Sprintf("/proc/self/fd/%d", root.Fd()), target.TempDirEnv)
	if err != nil {
		return "", err
	}

	return filepath.Join(tempDir, HeartbeatFileName), nil
}

// The agent splits its options on ',' and '=': such a path is left out and that agent stays active.
func withHeartbeatOpt(agentOpts, path string) string {
	if strings.ContainsAny(path, ",=") {
		return agentOpts
	}
	if agentOpts == "" {
		return "=heartbeat=" + path
	}

	return agentOpts + ",heartbeat=" + path
}
