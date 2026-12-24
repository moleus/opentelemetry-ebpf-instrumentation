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
#include <gotracer/go_tls_conn.h>
#undef bpf_probe_read_user

static int failures;

static void check(const char *name, bool got, bool want) {
    if (got != want) {
        fprintf(stderr, "FAIL: %s: got %d, want %d\n", name, got, want);
        failures++;
    }
}

int main(void) {
    const u64 tls_type = 0x1000, tcp_type = 0x2000;
    // A Go interface value is a type word followed by a data word.
    const u64 tls_conn[2] = {tls_type, 0};
    const u64 tcp_conn[2] = {tcp_type, 0};

    check("TLS connection", go_conn_is_tls(tls_conn, tls_type), true);
    check("TCP connection", go_conn_is_tls(tcp_conn, tls_type), false);
    check("unknown TLS type", go_conn_is_tls(tls_conn, 0), false);
    check("no interface", go_conn_is_tls(NULL, tls_type), false);

    return failures ? 1 : 0;
}
