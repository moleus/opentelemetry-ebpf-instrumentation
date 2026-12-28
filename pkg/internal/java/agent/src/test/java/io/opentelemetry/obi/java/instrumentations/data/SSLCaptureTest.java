/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.obi.java.instrumentations.data;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.opentelemetry.obi.java.ebpf.Heartbeat;
import io.opentelemetry.obi.java.ebpf.OperationType;
import io.opentelemetry.obi.java.ebpf.PacketCapture;
import io.opentelemetry.obi.java.instrumentations.util.ByteBufferExtractor;
import java.io.File;
import java.lang.management.ManagementFactory;
import java.lang.reflect.Proxy;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;
import javax.net.ssl.SSLSession;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class SSLCaptureTest {
  private static final SocketAddress LOCAL = new InetSocketAddress("10.0.0.1", 9093);
  private static final SocketAddress REMOTE = new InetSocketAddress("10.0.0.2", 40000);
  private static final int RECORD = 16 * 1024;

  private final Random random = new Random(7);
  private List<PacketCapture.Packet> packets;

  // An engine whose handshake is over: its session has an id.
  static class EstablishedEngine extends SSLStorageTest.DummySSLEngine {
    private final SSLSession session =
        (SSLSession)
            Proxy.newProxyInstance(
                SSLSession.class.getClassLoader(),
                new Class<?>[] {SSLSession.class},
                (proxy, method, args) -> method.getName().equals("getId") ? new byte[] {1} : null);

    @Override
    public SSLSession getSession() {
      return session;
    }
  }

  @BeforeEach
  void capture() {
    packets = PacketCapture.start();
  }

  @AfterEach
  void release() {
    PacketCapture.stop();
    PacketCapture.heartbeat(null, 0);
    SSLStorage.nettyContext.remove();
    SSLStorage.reset();
  }

  private byte[] bytes(int length) {
    byte[] out = new byte[length];
    random.nextBytes(out);
    return out;
  }

  private static SSLEngineResult moved(int consumed, int produced) {
    return new SSLEngineResult(
        SSLEngineResult.Status.OK,
        SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING,
        consumed,
        produced);
  }

  // What the application does to receive one record: a socket read, then SSLEngine.unwrap.
  private byte[] receive(SSLEngine engine, Object channel) {
    byte[] ciphertext = bytes(200);
    byte[] plaintext = bytes(150);
    ByteBuffer net = ByteBuffer.allocate(512);
    net.put(ciphertext);
    SSLCapture.afterRead(channel, LOCAL, REMOTE, net, ciphertext.length);
    ((java.nio.Buffer) net).flip();
    String key = SSLCapture.beforeUnwrap(engine, net);
    ByteBuffer app = ByteBuffer.allocate(512);
    app.put(plaintext);
    SSLCapture.afterUnwrap(engine, key, app, moved(ciphertext.length, plaintext.length));
    return plaintext;
  }

  // What the application does to send one record: SSLEngine.wrap, then a socket write.
  private byte[] wrap(SSLEngine engine, ByteBuffer net) {
    byte[] plaintext = bytes(120);
    ByteBuffer app = ByteBuffer.wrap(plaintext);
    ((java.nio.Buffer) app).position(plaintext.length);
    net.put(bytes(170));
    SSLCapture.afterWrap(engine, app, net, moved(plaintext.length, 170));
    return plaintext;
  }

  private byte[] send(SSLEngine engine, Object channel) {
    ByteBuffer net = ByteBuffer.allocate(512);
    byte[] plaintext = wrap(engine, net);
    ((java.nio.Buffer) net).flip();
    SSLCapture.beforeWrite(channel, LOCAL, REMOTE, net);
    return plaintext;
  }

  @Test
  void aConnectionIsMatchedOnceAndThenReportedWithoutKeysOrKeptPlaintext() {
    SSLEngine engine = new EstablishedEngine();
    Object channel = new Object();

    byte[] request = receive(engine, channel);
    assertEquals(1, packets.size());
    assertEquals(OperationType.RECEIVE.code, packets.get(0).operation);
    assertArrayEquals(request, packets.get(0).payload);
    Connection connection = SSLStorage.getChannel(channel);
    assertNotNull(connection);
    assertArrayEquals(connection.recvInfo(), packets.get(0).connection);
    assertTrue(connection.bound);

    ByteBuffer more = ByteBuffer.wrap(bytes(64));
    assertNull(SSLCapture.beforeUnwrap(engine, more), "a matched engine needs no buffer key");

    ByteBuffer net = ByteBuffer.allocate(512);
    byte[] response = wrap(engine, net);
    assertEquals(1, packets.size(), "the first record waits for the socket write that carries it");
    assertEquals(1, SSLStorage.unencryptedBufferCount());
    ((java.nio.Buffer) net).flip();
    SSLCapture.beforeWrite(channel, LOCAL, REMOTE, net);
    assertEquals(2, packets.size());
    assertEquals(OperationType.SEND.code, packets.get(1).operation);
    assertArrayEquals(connection.sendInfo(), packets.get(1).connection);
    assertArrayEquals(response, packets.get(1).payload);
    assertEquals(0, SSLStorage.unencryptedBufferCount());
    assertTrue(connection.inlineSend);

    response = wrap(engine, ByteBuffer.allocate(512));
    assertEquals(3, packets.size(), "wrap reports the next records itself");
    assertArrayEquals(response, packets.get(2).payload);
    assertEquals(0, SSLStorage.unencryptedBufferCount());
  }

  @Test
  void aRecordWrittenByAnotherThreadKeepsWaitingForItsSocketWrite() throws Exception {
    SSLEngine engine = new EstablishedEngine();
    Object channel = new Object();
    receive(engine, channel);

    for (int i = 0; i < 3; i++) {
      ByteBuffer net = ByteBuffer.allocate(512);
      byte[][] plaintext = new byte[1][];
      Thread encryptor = new Thread(() -> plaintext[0] = wrap(engine, net));
      encryptor.start();
      encryptor.join();
      assertEquals(1 + i, packets.size());
      ((java.nio.Buffer) net).flip();
      SSLCapture.beforeWrite(channel, LOCAL, REMOTE, net);
      assertEquals(2 + i, packets.size());
      assertArrayEquals(plaintext[0], packets.get(1 + i).payload);
    }
    assertFalse(SSLStorage.getChannel(channel).inlineSend);
  }

  @Test
  void anEngineWhoseRecordsNoSocketClaimsStopsKeepingPlaintext() {
    SSLEngine engine = new EstablishedEngine();
    for (int i = 0; i < 10_000; i++) {
      wrap(engine, ByteBuffer.allocate(512));
    }
    assertEquals(SSLCapture.MAX_UNCLAIMED, SSLStorage.unencryptedBufferCount());
    assertEquals(0, packets.size());
  }

  @Test
  void aConnectionWithoutTlsStopsBeingTracked() {
    Object channel = new Object();
    String lastKey = null;
    for (int i = 0; i < 1_000; i++) {
      ByteBuffer net = ByteBuffer.allocate(128);
      net.put(bytes(100));
      SSLCapture.afterRead(channel, LOCAL, REMOTE, net, 100);
      lastKey = ByteBufferExtractor.keyFromUsedBuffer(net);
    }
    assertTrue(SSLStorage.getChannel(channel).plain);
    assertNull(SSLStorage.getConnectionForBuf(lastKey));
    assertEquals(SSLCapture.MAX_UNBOUND_READS, SSLStorage.getChannel(channel).unboundReads - 1);
  }

  @Test
  void aSocketIsMatchedAgainAfterItsEngineCloses() {
    Object channel = new Object();
    SSLEngine first = new EstablishedEngine();
    receive(first, channel);
    send(first, channel);
    SSLStorage.forgetSession(first);
    packets.clear();

    SSLEngine second = new EstablishedEngine();
    byte[] request = receive(second, channel);
    byte[] response = send(second, channel);

    assertEquals(2, packets.size());
    assertArrayEquals(request, packets.get(0).payload);
    assertArrayEquals(SSLStorage.getChannel(channel).recvInfo(), packets.get(0).connection);
    assertArrayEquals(response, packets.get(1).payload);
    assertSame(SSLStorage.getSession(second).connection, SSLStorage.getChannel(channel));
  }

  @Test
  void trafficSeenWhileTheAdviceIsInstalledDoesNotGiveUpOnAConnection() {
    Object channel = new Object();
    SSLEngine engine = new EstablishedEngine();
    Heartbeat.installing();
    try {
      for (int i = 0; i <= SSLCapture.MAX_UNBOUND_READS; i++) {
        ByteBuffer net = ByteBuffer.allocate(512);
        net.put(bytes(200));
        SSLCapture.afterRead(channel, LOCAL, REMOTE, net, 200);
      }
      for (int i = 0; i <= SSLCapture.MAX_UNCLAIMED; i++) {
        wrap(engine, ByteBuffer.allocate(512));
      }
    } finally {
      Heartbeat.installed();
    }
    assertNull(SSLStorage.getChannel(channel));
    assertNull(SSLStorage.getSession(engine));

    byte[] request = receive(engine, channel);
    byte[] response = send(engine, channel);

    assertEquals(2, packets.size());
    assertArrayEquals(request, packets.get(0).payload);
    assertArrayEquals(response, packets.get(1).payload);
  }

  @Test
  void aReadThatBroughtNothingCostsNothing() {
    Object channel = new Object();
    SSLCapture.afterRead(channel, LOCAL, REMOTE, ByteBuffer.allocate(16), 0);
    SSLCapture.afterRead(channel, LOCAL, REMOTE, ByteBuffer.allocate(16), -1);
    assertNull(SSLStorage.getChannel(channel));
  }

  @Test
  void severalBuffersAreReportedFromWhereTheCallStartedInEach() {
    SSLEngine engine = new EstablishedEngine();
    Object channel = new Object();
    receive(engine, channel);
    send(engine, channel);
    packets.clear();

    byte[] head = bytes(40);
    byte[] tail = bytes(60);
    ByteBuffer[] srcs = {ByteBuffer.wrap(head), ByteBuffer.wrap(tail)};
    ((java.nio.Buffer) srcs[0]).position(10);
    int[] positions = SSLCapture.positions(srcs);
    ((java.nio.Buffer) srcs[0]).position(40);
    ((java.nio.Buffer) srcs[1]).position(25);
    SSLCapture.afterWrap(engine, srcs, positions, ByteBuffer.allocate(128), moved(55, 80));

    assertEquals(1, packets.size());
    byte[] expected = new byte[55];
    System.arraycopy(head, 10, expected, 0, 30);
    System.arraycopy(tail, 0, expected, 30, 25);
    assertArrayEquals(expected, packets.get(0).payload);
  }

  @Test
  void nettyRecordsAreReportedOnTheConnectionOfTheirChannel() {
    SSLEngine engine = new EstablishedEngine();
    SSLStorage.nettyContext.set(new NettyContext());

    byte[] plaintext = wrap(engine, ByteBuffer.allocate(512));

    assertEquals(1, packets.size());
    assertArrayEquals(plaintext, packets.get(0).payload);
    Connection connection = SSLStorage.getSession(engine).connection;
    assertArrayEquals(connection.sendInfo(), packets.get(0).connection);
    assertEquals(9200, connection.getLocalPort());
    assertEquals(0, SSLStorage.unencryptedBufferCount());

    SSLStorage.nettyContext.set(null);
    assertNull(SSLCapture.beforeUnwrap(engine, ByteBuffer.wrap(bytes(64))));
    wrap(engine, ByteBuffer.allocate(512));
    assertEquals(2, packets.size(), "the channel is read once per engine");
  }

  public static class NettyContext {
    public NettyContext channel() {
      return this;
    }

    public InetSocketAddress localAddress() {
      return new InetSocketAddress("10.0.0.1", 9200);
    }

    public InetSocketAddress remoteAddress() {
      return new InetSocketAddress("10.0.0.3", 50000);
    }
  }

  // What the agent remembers must not follow the number of connections a JVM has served.
  @Test
  void closedConnectionsLeaveNothingBehind() {
    for (int i = 0; i < 30_000; i++) {
      SSLEngine engine = new EstablishedEngine();
      Object channel = new Object();
      receive(engine, channel);
      send(engine, channel);
      send(engine, channel);
      if (i % 2 == 0) {
        SSLStorage.forgetChannel(channel);
      } else {
        SSLStorage.forgetSession(engine);
        SSLStorage.forgetChannel(channel);
      }
    }
    assertEquals(0, SSLStorage.sessionCount());
    assertEquals(0, SSLStorage.channelCount());
    assertEquals(0, SSLStorage.unencryptedBufferCount());
    assertEquals(90_000, packets.size());
  }

  // The regression this design exists for: the unchanged agent copied every record twice, about
  // 32 KiB of garbage and one direct buffer per 16 KiB record.
  @Test
  void aMatchedConnectionAllocatesNothingPerRecord() {
    com.sun.management.ThreadMXBean threads =
        (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
    SSLEngine engine = new EstablishedEngine();
    Object channel = new Object();
    receive(engine, channel);
    send(engine, channel);
    int[] sent = PacketCapture.startCounting();

    ByteBuffer netIn = ByteBuffer.wrap(bytes(RECORD));
    ByteBuffer appIn = ByteBuffer.wrap(bytes(RECORD));
    ByteBuffer appOut = ByteBuffer.allocateDirect(RECORD);
    ByteBuffer netOut = ByteBuffer.wrap(bytes(RECORD));
    ((java.nio.Buffer) appIn).position(RECORD);
    ((java.nio.Buffer) appOut).position(RECORD);
    SSLEngineResult result = moved(RECORD, RECORD);
    int records = 20_000;
    long allocated = 0;
    for (int round = 0; round < 2; round++) {
      long before = threads.getThreadAllocatedBytes(Thread.currentThread().getId());
      for (int i = 0; i < records; i++) {
        SSLCapture.afterRead(channel, LOCAL, REMOTE, netIn, RECORD);
        String key = SSLCapture.beforeUnwrap(engine, netIn);
        SSLCapture.afterUnwrap(engine, key, appIn, result);
        SSLCapture.afterWrap(engine, appOut, netOut, result);
        SSLCapture.beforeWrite(channel, LOCAL, REMOTE, netOut);
      }
      allocated = threads.getThreadAllocatedBytes(Thread.currentThread().getId()) - before;
    }

    assertEquals(4 * records, sent[0]);
    // A direct source buffer costs one small view object unless the JIT removes it.
    assertTrue(
        allocated / records <= 128,
        "bytes allocated per received and sent record: " + allocated / records);
  }

  @Test
  void nothingIsCapturedOrRememberedOnceObiIsGone() throws Exception {
    File heartbeat = File.createTempFile("obi-java-agent", ".alive");
    heartbeat.deleteOnExit();
    long now = heartbeat.lastModified();
    PacketCapture.heartbeat(heartbeat.getPath(), now + 1_000);
    SSLEngine engine = new EstablishedEngine();
    Object channel = new Object();
    receive(engine, channel);
    wrap(engine, ByteBuffer.allocate(512));
    assertEquals(1, SSLStorage.sessionCount());
    assertEquals(1, SSLStorage.unencryptedBufferCount());

    PacketCapture.heartbeat(heartbeat.getPath(), now + 60_000);
    assertEquals(0, SSLStorage.sessionCount(), "what the agent held is released");
    assertEquals(0, SSLStorage.channelCount());
    assertEquals(0, SSLStorage.unencryptedBufferCount());
    packets.clear();
    receive(engine, channel);
    send(engine, channel);
    assertNull(SSLCapture.positions(new ByteBuffer[2]));
    assertEquals(0, packets.size());
    assertEquals(0, SSLStorage.sessionCount());
    assertEquals(0, SSLStorage.channelCount());
    assertEquals(0, SSLStorage.unencryptedBufferCount());

    PacketCapture.heartbeat(heartbeat.getPath(), now + 2_000);
    byte[] request = receive(engine, channel);
    assertEquals(1, packets.size(), "OBI is back: the connection is matched again");
    assertArrayEquals(request, packets.get(0).payload);
    assertTrue(Arrays.equals(SSLStorage.getChannel(channel).recvInfo(), packets.get(0).connection));
  }
}
