/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.obi.java.instrumentations.data;

import static io.opentelemetry.obi.java.instrumentations.util.ByteBufferExtractor.b;

import io.opentelemetry.obi.java.ebpf.Heartbeat;
import io.opentelemetry.obi.java.ebpf.OperationType;
import io.opentelemetry.obi.java.ebpf.PacketPool;
import io.opentelemetry.obi.java.instrumentations.util.ByteBufferExtractor;
import io.opentelemetry.obi.java.instrumentations.util.NettyChannelExtractor;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;

// The SSLEngine and SocketChannel advice. Buffer keys and kept plaintext are only for matching an
// engine with its socket once; a matched connection must not allocate per record.
public class SSLCapture {
  // Attempts to match a socket or an engine before it is given up on.
  static final int MAX_UNBOUND_READS = 64;
  static final int MAX_UNCLAIMED = 32;

  private static SessionState session(SSLEngine engine) {
    SessionState session = SSLStorage.getSession(engine);
    if (session != null) {
      return session;
    }
    // No session id until the handshake is over.
    if (engine.getSession().getId().length == 0) {
      return null;
    }
    return SSLStorage.newSession(engine);
  }

  private static Connection nettyConnection(SessionState session) {
    Object ctx = SSLStorage.nettyContext.get();
    if (ctx == null) {
      return null;
    }
    Connection c = NettyChannelExtractor.extractConnectionFromChannelHandlerContext(ctx);
    if (c != null) {
      c.inlineSend = true;
      session.connection = c;
    }
    return c;
  }

  // Null: the record waits for the socket write that tells its connection.
  private static Connection sendConnection(SessionState session) {
    Connection c = session.connection;
    if (c == null) {
      return nettyConnection(session);
    }
    return c.inlineSend ? c : null;
  }

  private static boolean mayKeepPlaintext(SessionState session) {
    if (session.unclaimed >= MAX_UNCLAIMED) {
      return false;
    }
    session.unclaimed++;
    return true;
  }

  public static void afterWrap(
      SSLEngine engine, ByteBuffer src, ByteBuffer dst, SSLEngineResult result) {
    if (!Heartbeat.alive() || src == null || dst == null || result == null) {
      return;
    }
    int consumed = Math.min(result.bytesConsumed(), ByteBufferExtractor.MAX_SIZE);
    int start = b(src).position() - result.bytesConsumed();
    if (consumed <= 0 || start < 0) {
      return;
    }
    SessionState session = session(engine);
    if (session == null) {
      return;
    }
    Connection c = sendConnection(session);
    if (c != null) {
      PacketPool.send(OperationType.SEND, c, src, start, consumed);
      return;
    }
    if (mayKeepPlaintext(session)) {
      SSLStorage.setBufferMapping(
          ByteBufferExtractor.keyFromUsedBuffer(dst),
          new BytesWithLen(ByteBufferExtractor.copy(src, start, consumed), consumed, session));
    }
  }

  // A single buffer needs no saved start: it is its position minus what the call moved.
  public static int[] positions(ByteBuffer[] bufs) {
    if (!Heartbeat.alive() || bufs == null || bufs.length < 2) {
      return null;
    }
    int[] positions = new int[bufs.length];
    for (int i = 0; i < bufs.length; i++) {
      positions[i] = bufs[i] == null ? -1 : b(bufs[i]).position();
    }
    return positions;
  }

  public static void afterWrap(
      SSLEngine engine, ByteBuffer[] srcs, int[] saved, ByteBuffer dst, SSLEngineResult result) {
    if (srcs == null || srcs.length == 0) {
      return;
    }
    if (srcs.length == 1 && saved == null) {
      afterWrap(engine, srcs[0], dst, result);
      return;
    }
    if (!Heartbeat.alive() || dst == null || result == null || result.bytesConsumed() <= 0) {
      return;
    }
    if (saved == null || saved.length != srcs.length) {
      return;
    }
    SessionState session = session(engine);
    if (session == null) {
      return;
    }
    Connection c = sendConnection(session);
    if (c != null) {
      PacketPool.send(OperationType.SEND, c, srcs, saved);
      return;
    }
    if (mayKeepPlaintext(session)) {
      int len = Math.min(result.bytesConsumed(), ByteBufferExtractor.MAX_SIZE);
      SSLStorage.setBufferMapping(
          ByteBufferExtractor.keyFromUsedBuffer(dst),
          new BytesWithLen(ByteBufferExtractor.copy(srcs, saved, len), len, session));
    }
  }

  // Taken before unwrap(): TLS 1.3 decrypts in place and the bytes no longer match the socket read.
  public static String beforeUnwrap(SSLEngine engine, ByteBuffer src) {
    if (!Heartbeat.alive() || src == null || !b(src).hasRemaining()) {
      return null;
    }
    SessionState session = SSLStorage.getSession(engine);
    if (session != null && (session.connection != null || session.unmatched >= MAX_UNCLAIMED)) {
      return null;
    }
    if (SSLStorage.nettyContext.get() != null) {
      return null;
    }
    if (session == null && engine.getSession().getId().length == 0) {
      return null;
    }
    return ByteBufferExtractor.keyFromFreshBuffer(src);
  }

  private static Connection receiveConnection(SessionState session, String key) {
    Connection c = session.connection;
    if (c != null) {
      return c;
    }
    if (key != null) {
      c = SSLStorage.getConnectionForBuf(key);
      if (c != null) {
        SSLStorage.bind(session, c);
        return c;
      }
    }
    c = nettyConnection(session);
    if (c == null && key != null) {
      session.unmatched++;
    }
    return c;
  }

  public static void afterUnwrap(
      SSLEngine engine, String key, ByteBuffer dst, SSLEngineResult result) {
    if (!Heartbeat.alive() || dst == null || result == null) {
      return;
    }
    int produced = result.bytesProduced();
    int start = b(dst).position() - produced;
    if (produced <= 0 || start < 0) {
      return;
    }
    SessionState session = session(engine);
    if (session == null) {
      return;
    }
    // Without a connection the eBPF side uses the one this thread last read from.
    PacketPool.send(OperationType.RECEIVE, receiveConnection(session, key), dst, start, produced);
  }

  public static void afterUnwrap(
      SSLEngine engine, String key, ByteBuffer[] dsts, int[] saved, SSLEngineResult result) {
    if (dsts == null || dsts.length == 0) {
      return;
    }
    if (dsts.length == 1 && saved == null) {
      afterUnwrap(engine, key, dsts[0], result);
      return;
    }
    if (!Heartbeat.alive() || result == null || result.bytesProduced() <= 0) {
      return;
    }
    if (saved == null || saved.length != dsts.length) {
      return;
    }
    SessionState session = session(engine);
    if (session == null) {
      return;
    }
    PacketPool.send(OperationType.RECEIVE, receiveConnection(session, key), dsts, saved);
  }

  private static Connection connection(Object channel, SocketAddress local, SocketAddress remote) {
    Connection c = SSLStorage.getChannel(channel);
    if (c != null) {
      return c;
    }
    if (!(local instanceof InetSocketAddress) || !(remote instanceof InetSocketAddress)) {
      return null;
    }
    InetSocketAddress l = (InetSocketAddress) local;
    InetSocketAddress r = (InetSocketAddress) remote;
    c = new Connection(l.getAddress(), l.getPort(), r.getAddress(), r.getPort());
    SSLStorage.trackChannel(channel, c);
    return c;
  }

  private static Connection readerAwaitingEngine(
      Object channel, SocketAddress local, SocketAddress remote, long bytesRead) {
    if (!Heartbeat.alive() || bytesRead <= 0) {
      return null;
    }
    Connection c = connection(channel, local, remote);
    if (c == null || c.bound || c.plain) {
      return null;
    }
    if (c.unboundReads++ >= MAX_UNBOUND_READS) {
      c.plain = true;
      SSLStorage.cleanupConnectionBufMapping(c);
      return null;
    }
    return c;
  }

  public static void afterRead(
      Object channel, SocketAddress local, SocketAddress remote, ByteBuffer dst, long bytesRead) {
    if (dst == null) {
      return;
    }
    Connection c = readerAwaitingEngine(channel, local, remote, bytesRead);
    if (c != null) {
      SSLStorage.setConnectionForBuf(ByteBufferExtractor.keyFromUsedBuffer(dst), c);
    }
  }

  public static void afterRead(
      Object channel,
      SocketAddress local,
      SocketAddress remote,
      ByteBuffer[] dsts,
      long bytesRead) {
    if (dsts == null) {
      return;
    }
    Connection c = readerAwaitingEngine(channel, local, remote, bytesRead);
    if (c != null) {
      ByteBuffer head =
          ByteBufferExtractor.flattenUsedByteBufferArray(dsts, ByteBufferExtractor.MAX_KEY_SIZE);
      SSLStorage.setConnectionForBuf(java.util.Arrays.toString(head.array()), c);
    }
  }

  private static boolean writerMayClaim(Object channel) {
    if (!Heartbeat.alive() || !SSLStorage.hasUnencryptedBuffers()) {
      return false;
    }
    Connection c = SSLStorage.getChannel(channel);
    return c == null || !(c.inlineSend || c.plain);
  }

  private static void claim(Object channel, SocketAddress local, SocketAddress remote, String key) {
    BytesWithLen plaintext = SSLStorage.takeUnencryptedBuffer(key);
    if (plaintext == null) {
      return;
    }
    Connection c = connection(channel, local, remote);
    if (c == null) {
      return;
    }
    SessionState session = plaintext.session;
    if (session != null) {
      session.unclaimed = 0;
      SSLStorage.bind(session, c);
      // Only then does a send at wrap() run on the thread the eBPF side expects.
      if (plaintext.threadId == Thread.currentThread().getId()) {
        c.inlineSend = true;
      }
    }
    PacketPool.send(OperationType.SEND, c, plaintext.buf, 0, plaintext.len);
  }

  public static void beforeWrite(
      Object channel, SocketAddress local, SocketAddress remote, ByteBuffer src) {
    if (src == null || !writerMayClaim(channel)) {
      return;
    }
    claim(channel, local, remote, ByteBufferExtractor.keyFromFreshBuffer(src));
  }

  public static void beforeWrite(
      Object channel, SocketAddress local, SocketAddress remote, ByteBuffer[] srcs) {
    if (srcs == null || !writerMayClaim(channel)) {
      return;
    }
    claim(channel, local, remote, ByteBufferExtractor.keyFromFreshBuffers(srcs));
  }
}
