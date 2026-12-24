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
#include <gotracer/go_wire_conn.h>
#undef bpf_probe_read_user

static int failures;

static void check(const char *name, bool got, bool want) {
    if (got != want) {
        fprintf(stderr, "FAIL: %s: got %d, want %d\n", name, got, want);
        failures++;
    }
}

int main(void) {
    const u64 tls_type = 0x1000, tcp_type = 0x2000, wrapper_type = 0x3000;
    // A Go interface value is a type word followed by a data word.
    const u64 tls_conn[2] = {tls_type, 0};
    const u64 tcp_conn[2] = {tcp_type, 0};
    const u64 wrapped_conn[2] = {wrapper_type, 0};

    check("TCP connection", go_conn_left_to_wire(tcp_conn, tcp_type, tls_type), false);
    check("TLS connection", go_conn_left_to_wire(tls_conn, tcp_type, tls_type), true);
    check("wrapped connection", go_conn_left_to_wire(wrapped_conn, tcp_type, tls_type), true);
    check("TLS, stripped binary", go_conn_left_to_wire(tls_conn, tcp_type, 0), true);
    check("TCP, stripped binary", go_conn_left_to_wire(tcp_conn, tcp_type, 0), false);
    check("no types", go_conn_left_to_wire(tls_conn, 0, 0), false);
    check("no interface", go_conn_left_to_wire(NULL, tcp_type, tls_type), false);

    return failures ? 1 : 0;
}
