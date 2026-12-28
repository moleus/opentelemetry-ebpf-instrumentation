/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.obi.java.instrumentations.data;

import javax.net.ssl.SSLEngine;

public class SessionState {
  public final SSLEngine engine;
  public volatile Connection connection;
  // Records kept for a socket write that never claimed them.
  public int unclaimed;
  // Records whose ciphertext no tracked socket had read.
  public int unmatched;

  public SessionState(SSLEngine engine) {
    this.engine = engine;
  }
}
