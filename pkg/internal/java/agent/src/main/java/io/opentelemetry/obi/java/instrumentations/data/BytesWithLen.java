/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.obi.java.instrumentations.data;

public class BytesWithLen {
  public final byte[] buf;
  public final int len;
  public final SessionState session;
  public final long threadId;

  public BytesWithLen(byte[] buf, int len) {
    this(buf, len, null);
  }

  public BytesWithLen(byte[] buf, int len, SessionState session) {
    this.buf = buf;
    this.len = len;
    this.session = session;
    this.threadId = Thread.currentThread().getId();
  }
}
