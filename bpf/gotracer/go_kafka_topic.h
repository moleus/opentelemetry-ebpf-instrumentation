// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <bpfcore/vmlinux.h>
#include <bpfcore/bpf_helpers.h>

#include <common/algorithm.h>

// Copies a topic name from a Go string of len bytes at ptr into dst, a zeroed buffer of max
// bytes, leaving room for the terminating NUL. A Go string has no NUL of its own: reading
// more than len bytes puts the adjacent process memory into the topic name.
static __always_inline void
read_kafka_topic(unsigned char *dst, u32 max, const void *ptr, u64 len) {
    bpf_clamp_umax(len, max - 1);
    if (ptr && len) {
        bpf_probe_read_user(dst, len, ptr);
    }
}
