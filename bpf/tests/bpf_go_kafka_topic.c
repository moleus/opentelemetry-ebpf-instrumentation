// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

#include <stdio.h>
#include <string.h>

#include <bpfcore/vmlinux.h>
#include <bpfcore/bpf_helpers.h>

static long test_probe_read(void *dst, unsigned int size, const void *src) {
    memcpy(dst, src, size);
    return 0;
}

#define bpf_probe_read_user test_probe_read
#include <gotracer/go_kafka_topic.h>
#undef bpf_probe_read_user

static int failures;

static void check(const char *name, const char *memory, u64 len, const char *want) {
    unsigned char topic[16] = {0};
    read_kafka_topic(topic, sizeof(topic), memory, len);
    if (strcmp((const char *)topic, want) != 0) {
        fprintf(stderr, "FAIL: %s: got %s, want %s\n", name, topic, want);
        failures++;
    }
}

int main(void) {
    // A Go string is a slice of memory that other bytes may follow.
    check("name followed by other bytes", "orders,adjacent-bytes", 6, "orders");
    check("name longer than the buffer", "orders.created.by.region", 24, "orders.created.");
    check("empty name", "adjacent-bytes", 0, "");

    return failures ? 1 : 0;
}
