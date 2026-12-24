// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <bpfcore/vmlinux.h>
#include <bpfcore/bpf_helpers.h>

// Reports whether a Kafka client library probe must leave the connection, held in the net.Conn
// interface value at conn_iface, to the wire probes (netFD and crypto/tls). The library probe
// reports only a plain *net.TCPConn: a TLS or wrapped connection is also seen on the wire, and
// every Fetch or Produce would be counted twice. A stripped binary older than Go 1.27 yields the
// type of *net.TCPConn but not that of *tls.Conn, so the TCP type decides there.
// Call it before get_conn_info, which hides the connection from the wire probes.
static __always_inline bool
go_conn_left_to_wire(const void *conn_iface, u64 tcp_conn_type_addr, u64 tls_conn_type_addr) {
    u64 conn_type = 0;
    if (!conn_iface || bpf_probe_read_user(&conn_type, sizeof(conn_type), conn_iface) != 0) {
        return false;
    }
    if (tls_conn_type_addr && conn_type == tls_conn_type_addr) {
        return true;
    }
    return tcp_conn_type_addr && conn_type != tcp_conn_type_addr;
}
