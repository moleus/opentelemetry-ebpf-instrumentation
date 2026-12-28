/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.obi.java.ebpf;

import io.opentelemetry.obi.java.instrumentations.data.SSLStorage;
import java.io.File;

// The agent's ioctl returns the same error with and without OBI, so OBI keeps the modification
// time of a file fresh instead. Without a file to watch the agent is always active.
public class Heartbeat implements Runnable {
  static final long CHECK_INTERVAL_MILLIS = 5_000;
  static final long STALE_AFTER_MILLIS = 30_000;

  private static volatile boolean alive = true;
  // Advice reaches the classes one at a time. A busy connection seen by only half of it would be
  // given up on before the other half is in place.
  private static volatile boolean installed = true;
  private static volatile File file;
  private static boolean watching;

  public static boolean alive() {
    return alive && installed;
  }

  public static void installing() {
    installed = false;
  }

  public static void installed() {
    SSLStorage.reset();
    installed = true;
  }

  static void setFile(String path) {
    file = new File(path);
    refresh(System.currentTimeMillis());
  }

  public static synchronized void watch(String path) {
    setFile(path);
    if (watching) {
      return;
    }
    watching = true;
    Thread thread = new Thread(new Heartbeat(), "obi-java-agent-heartbeat");
    thread.setDaemon(true);
    thread.setContextClassLoader(null);
    thread.start();
  }

  static void unwatch() {
    file = null;
    alive = true;
  }

  static void refresh(long nowMillis) {
    File watched = file;
    if (watched == null) {
      return;
    }
    long modified = 0;
    try {
      modified = watched.lastModified();
    } catch (Throwable ignored) {
    }
    boolean fresh = modified > 0 && nowMillis - modified < STALE_AFTER_MILLIS;
    boolean stopped = alive && !fresh;
    alive = fresh;
    if (stopped) {
      SSLStorage.reset();
    }
  }

  @Override
  public void run() {
    while (true) {
      try {
        Thread.sleep(CHECK_INTERVAL_MILLIS);
        refresh(System.currentTimeMillis());
      } catch (InterruptedException e) {
        return;
      } catch (Throwable ignored) {
      }
    }
  }
}
