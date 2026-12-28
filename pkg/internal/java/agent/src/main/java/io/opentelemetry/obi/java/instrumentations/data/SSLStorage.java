/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.obi.java.instrumentations.data;

import io.opentelemetry.obi.java.ebpf.Heartbeat;
import io.opentelemetry.obi.java.instrumentations.util.CappedConcurrentHashMap;
import java.lang.reflect.Field;
import java.util.Iterator;
import java.util.concurrent.ConcurrentHashMap;
import javax.net.ssl.SSLEngine;

public class SSLStorage {
  public static Field bootNettyContextField = null;

  public static boolean debugOn = false;

  public static Field bootDebugOn = null;

  private static final int MAX_CONCURRENT = 10_000;
  private static final int MAX_PENDING_PLAINTEXT = 256;
  private static final int MAX_PENDING_READS = 1024;

  private static final ConcurrentHashMap<SSLEngine, SessionState> sessions =
      new ConcurrentHashMap<>();
  private static final ConcurrentHashMap<Object, Connection> channels = new ConcurrentHashMap<>();
  private static final CappedConcurrentHashMap<String, BytesWithLen> bufToBuf =
      new CappedConcurrentHashMap<>(MAX_PENDING_PLAINTEXT);
  private static final CappedConcurrentHashMap<String, Connection> bufConn =
      new CappedConcurrentHashMap<>(MAX_PENDING_READS);

  private static final CappedConcurrentHashMap<Integer, Long> tasks =
      new CappedConcurrentHashMap<>(MAX_CONCURRENT);
  private static final CappedConcurrentHashMap<Integer, Long> jdkHttpClientTasks =
      new CappedConcurrentHashMap<>(MAX_CONCURRENT);
  private static final CappedConcurrentHashMap<Integer, Long> jdkHttpClientEvents =
      new CappedConcurrentHashMap<>(MAX_CONCURRENT);

  private static final String JDK_HTTP_CLIENT_SCHEDULABLE_TASK =
      "jdk.internal.net.http.common.SequentialScheduler$SchedulableTask";
  private static final String JDK_HTTP_CLIENT_SELECTOR_PREFIX = "HttpClient-";
  private static final String JDK_HTTP_CLIENT_SELECTOR_SUFFIX = "-SelectorManager";

  public static final long NO_JDK_HTTP_CLIENT_CONTEXT = Long.MIN_VALUE;

  // The ChannelHandlerContext of the Netty SslHandler call running on this thread.
  public static final ThreadLocal<Object> nettyContext = new ThreadLocal<>();

  private static final ThreadLocal<Long> jdkHttpClientContext = new ThreadLocal<>();

  // Delegating SSLSockets can expose nested instrumented streams. Only the outermost one reports.
  private static final ThreadLocal<Boolean> sslSocketRead = new ThreadLocal<>();
  private static final ThreadLocal<Boolean> sslSocketWrite = new ThreadLocal<>();

  public static boolean enterSSLSocketRead() {
    if (isSSLSocketReadActive()) {
      return false;
    }
    sslSocketRead.set(Boolean.TRUE);
    return true;
  }

  public static boolean isSSLSocketReadActive() {
    return sslSocketRead.get() != null;
  }

  public static void exitSSLSocketRead() {
    sslSocketRead.remove();
  }

  public static boolean enterSSLSocketWrite() {
    if (isSSLSocketWriteActive()) {
      return false;
    }
    sslSocketWrite.set(Boolean.TRUE);
    return true;
  }

  public static boolean isSSLSocketWriteActive() {
    return sslSocketWrite.get() != null;
  }

  public static void exitSSLSocketWrite() {
    sslSocketWrite.remove();
  }

  // Entries leave on close; the limit covers a close the agent did not see.
  private static <K, V> void putBounded(ConcurrentHashMap<K, V> map, K key, V value) {
    if (map.size() >= MAX_CONCURRENT) {
      Iterator<K> keys = map.keySet().iterator();
      if (keys.hasNext()) {
        keys.next();
        keys.remove();
      }
    }
    map.put(key, value);
  }

  public static SessionState getSession(SSLEngine engine) {
    return sessions.get(engine);
  }

  public static SessionState newSession(SSLEngine engine) {
    SessionState session = new SessionState(engine);
    putBounded(sessions, engine, session);
    return session;
  }

  public static void forgetSession(SSLEngine engine) {
    SessionState session = sessions.remove(engine);
    if (session == null) {
      return;
    }
    // The socket may carry another engine later: let it be matched again.
    Connection c = session.connection;
    if (c != null && c.session == session) {
      c.session = null;
      c.bound = false;
      c.inlineSend = false;
      c.unboundReads = 0;
    }
  }

  public static void bind(SessionState session, Connection c) {
    session.connection = c;
    c.session = session;
    c.bound = true;
    String key = c.getBufferKey();
    if (key != null) {
      bufConn.remove(key);
    }
  }

  public static Connection getChannel(Object channel) {
    return channels.get(channel);
  }

  public static void trackChannel(Object channel, Connection c) {
    putBounded(channels, channel, c);
  }

  public static void forgetChannel(Object channel) {
    Connection c = channels.remove(channel);
    if (c == null) {
      return;
    }
    cleanupConnectionBufMapping(c);
    SessionState session = c.session;
    if (session != null) {
      sessions.remove(session.engine);
    }
  }

  public static Connection getConnectionForBuf(String buf) {
    return bufConn.get(buf);
  }

  public static void setConnectionForBuf(String buf, Connection c) {
    c.setBufferKey(buf);
    bufConn.put(buf, c);
  }

  public static void cleanupConnectionBufMapping(Connection c) {
    String key = c.getBufferKey();
    if (key != null) {
      bufConn.remove(key);
    }
  }

  public static boolean hasUnencryptedBuffers() {
    return !bufToBuf.isEmpty();
  }

  public static void reset() {
    sessions.clear();
    channels.clear();
    bufToBuf.clear();
    bufConn.clear();
  }

  static int unencryptedBufferCount() {
    return bufToBuf.size();
  }

  static int sessionCount() {
    return sessions.size();
  }

  static int channelCount() {
    return channels.size();
  }

  public static void setBufferMapping(String encrypted, BytesWithLen plain) {
    bufToBuf.put(encrypted, plain);
  }

  public static BytesWithLen getUnencryptedBuffer(String encrypted) {
    return bufToBuf.get(encrypted);
  }

  // Claim once before the socket write; retries or concurrent writers must not
  // create another HTTP request from the same captured TLS record.
  public static BytesWithLen takeUnencryptedBuffer(String encrypted) {
    return bufToBuf.remove(encrypted);
  }

  public static void removeBufferMapping(String encrypted) {
    bufToBuf.remove(encrypted);
  }

  // These boot finder methods are here to help us find the version of the methods/classes that are
  // loaded
  // on the boot class loader. Since we use multiple class loaders, we need to be able to find a
  // specific version
  // of the class.
  public static Field getBootNettyContextField() {
    if (bootNettyContextField == null) {
      try {
        Class<?> sslStorageClass =
            Class.forName("io.opentelemetry.obi.java.instrumentations.data.SSLStorage", true, null);
        bootNettyContextField = sslStorageClass.getDeclaredField("nettyContext");
      } catch (Exception x) {
        System.err.println("[SSLStorage] Failed to get boot netty context field " + x);
      }
    }

    return bootNettyContextField;
  }

  public static Field getBootDebugOn() {
    if (bootDebugOn == null) {
      try {
        Class<?> sslStorageClass =
            Class.forName("io.opentelemetry.obi.java.instrumentations.data.SSLStorage", true, null);
        bootDebugOn = sslStorageClass.getDeclaredField("debugOn");
      } catch (Exception x) {
        System.err.println("[SSLStorage] Failed to get boot debug on " + x);
      }
    }

    return bootDebugOn;
  }

  public static Object bootDebugOn() {
    try {
      Field debugOn = getBootDebugOn();
      if (debugOn == null) {
        return false;
      }
      return debugOn.get(null);
    } catch (Exception x) {
      System.err.println("[SSLStorage] Failed to get boot debug on " + x);
    }

    return false;
  }

  public static void trackTask(long threadId, Object task) {
    if (task == null || !Heartbeat.alive()) {
      return;
    }
    int taskId = System.identityHashCode(task);
    Long requestThreadId = jdkHttpClientContext.get();
    if (requestThreadId != null) {
      tasks.put(taskId, requestThreadId);
      jdkHttpClientTasks.put(taskId, requestThreadId);
      return;
    }

    Long retainedRequestThreadId = jdkHttpClientTasks.get(taskId);
    tasks.put(taskId, retainedRequestThreadId == null ? threadId : retainedRequestThreadId);
  }

  public static void untrackTask(Object task) {
    if (task == null) {
      return;
    }
    int taskId = System.identityHashCode(task);
    tasks.remove(taskId);
    jdkHttpClientTasks.remove(taskId);
  }

  public static void finishTask(Object task) {
    if (task == null) {
      return;
    }
    int taskId = System.identityHashCode(task);
    tasks.remove(taskId);
    if (!JDK_HTTP_CLIENT_SCHEDULABLE_TASK.equals(task.getClass().getName())) {
      jdkHttpClientTasks.remove(taskId);
    }
  }

  public static long enterJdkHttpClientContext(long requestThreadId) {
    Long previous = jdkHttpClientContext.get();
    jdkHttpClientContext.set(requestThreadId);
    return previous == null ? 0 : previous;
  }

  public static long enterJdkHttpClientTask(Object task) {
    if (task == null) {
      return NO_JDK_HTTP_CLIENT_CONTEXT;
    }
    Long requestThreadId = jdkHttpClientTasks.get(System.identityHashCode(task));
    if (requestThreadId == null) {
      return NO_JDK_HTTP_CLIENT_CONTEXT;
    }
    return enterJdkHttpClientContext(requestThreadId);
  }

  public static void trackJdkHttpClientEvent(Object event) {
    if (event == null) {
      return;
    }
    Long requestThreadId = jdkHttpClientContext.get();
    if (requestThreadId == null) {
      return;
    }
    jdkHttpClientEvents.put(System.identityHashCode(event), requestThreadId);
  }

  public static Runnable wrapJdkHttpClientTask(Runnable task) {
    if (task == null || task instanceof JdkHttpClientTask) {
      return task;
    }
    Long requestThreadId = jdkHttpClientContext.get();
    if (requestThreadId == null) {
      requestThreadId = jdkHttpClientTasks.get(System.identityHashCode(task));
    }
    return requestThreadId == null ? task : new JdkHttpClientTask(task, requestThreadId);
  }

  public static boolean isJdkHttpClientTask(Runnable task) {
    return task instanceof JdkHttpClientTask;
  }

  public static long enterJdkHttpClientEvent(Object event) {
    if (event == null) {
      return NO_JDK_HTTP_CLIENT_CONTEXT;
    }
    Long requestThreadId = jdkHttpClientEvents.get(System.identityHashCode(event));
    if (requestThreadId == null) {
      return NO_JDK_HTTP_CLIENT_CONTEXT;
    }
    return enterJdkHttpClientContext(requestThreadId);
  }

  public static void restoreJdkHttpClientContext(long previous) {
    if (previous == NO_JDK_HTTP_CLIENT_CONTEXT) {
      return;
    }
    if (previous == 0) {
      jdkHttpClientContext.remove();
    } else {
      jdkHttpClientContext.set(previous);
    }
  }

  public static boolean isUnscopedJdkHttpClientSelectorThread() {
    String threadName = Thread.currentThread().getName();
    return jdkHttpClientContext.get() == null
        && threadName.startsWith(JDK_HTTP_CLIENT_SELECTOR_PREFIX)
        && threadName.endsWith(JDK_HTTP_CLIENT_SELECTOR_SUFFIX);
  }

  public static Long parentThreadId(Object task) {
    if (task == null) {
      return null;
    }

    int taskId = System.identityHashCode(task);
    Long parentThreadId = tasks.get(taskId);
    return parentThreadId == null ? jdkHttpClientTasks.get(taskId) : parentThreadId;
  }
}
