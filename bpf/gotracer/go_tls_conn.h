// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <bpfcore/vmlinux.h>
#include <bpfcore/bpf_helpers.h>

// Reports whether the net.Conn interface value at conn_iface holds a *crypto/tls.Conn.
// A Kafka client library probe must not report such a connection: the crypto/tls probes
// already report its requests, and every Fetch or Produce would be counted twice.
static __always_inline bool go_conn_is_tls(const void *conn_iface, u64 tls_conn_type_addr) {
    u64 conn_type = 0;
    if (!tls_conn_type_addr || !conn_iface ||
        bpf_probe_read_user(&conn_type, sizeof(conn_type), conn_iface) != 0) {
        return false;
    }
    return conn_type == tls_conn_type_addr;
}
