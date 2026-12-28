/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.obi.java.ebpf;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.opentelemetry.obi.java.instrumentations.data.Connection;
import java.io.File;
import java.lang.management.BufferPoolMXBean;
import java.lang.management.ManagementFactory;
import java.net.InetAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class PacketPoolTest {
  private List<PacketCapture.Packet> packets;
  private Connection connection;

  @BeforeEach
  void capture() throws Exception {
    packets = PacketCapture.start();
    connection =
        new Connection(
            InetAddress.getByName("10.0.0.1"), 9093, InetAddress.getByName("10.0.0.2"), 40000);
  }

  @AfterEach
  void release() {
    PacketCapture.stop();
    Heartbeat.unwatch();
  }

  private static byte[] bytes(int length) {
    byte[] out = new byte[length];
    for (int i = 0; i < length; i++) {
      out[i] = (byte) (i * 31 + 7);
    }
    return out;
  }

  private static BufferPoolMXBean directPool() {
    for (BufferPoolMXBean pool : ManagementFactory.getPlatformMXBeans(BufferPoolMXBean.class)) {
      if (pool.getName().equals("direct")) {
        return pool;
      }
    }
    throw new IllegalStateException("no direct buffer pool");
  }

  @Test
  void sendsTheSelectedBytesOfAHeapAndOfADirectBuffer() {
    byte[] data = bytes(100);
    ByteBuffer heap = ByteBuffer.wrap(data);
    ByteBuffer direct = ByteBuffer.allocateDirect(100);
    direct.put(data);

    PacketPool.send(OperationType.SEND, connection, heap, 10, 20);
    PacketPool.send(OperationType.RECEIVE, connection, direct, 10, 20);

    assertEquals(2, packets.size());
    assertEquals(OperationType.SEND.code, packets.get(0).operation);
    assertArrayEquals(connection.sendInfo(), packets.get(0).connection);
    assertArrayEquals(Arrays.copyOfRange(data, 10, 30), packets.get(0).payload);
    assertEquals(OperationType.RECEIVE.code, packets.get(1).operation);
    assertArrayEquals(connection.recvInfo(), packets.get(1).connection);
    assertArrayEquals(Arrays.copyOfRange(data, 10, 30), packets.get(1).payload);
    assertEquals(0, heap.position(), "the application's buffer is not moved");
    assertEquals(100, direct.position(), "the application's buffer is not moved");
  }

  @Test
  void sendsWhatSeveralBuffersMovedAndStopsAtOneRecord() {
    ByteBuffer first = ByteBuffer.wrap(bytes(10_000));
    ByteBuffer second = ByteBuffer.allocateDirect(20_000);
    second.put(bytes(20_000));
    ((java.nio.Buffer) first).position(10_000);
    int[] starts = {4_000, -1, 0};

    PacketPool.send(OperationType.SEND, connection, new ByteBuffer[] {first, null, second}, starts);

    assertEquals(1, packets.size());
    byte[] payload = packets.get(0).payload;
    assertEquals(PacketPool.MAX_PAYLOAD, payload.length);
    assertArrayEquals(
        Arrays.copyOfRange(bytes(10_000), 4_000, 10_000), Arrays.copyOf(payload, 6_000));
    assertArrayEquals(
        Arrays.copyOf(bytes(20_000), PacketPool.MAX_PAYLOAD - 6_000),
        Arrays.copyOfRange(payload, 6_000, PacketPool.MAX_PAYLOAD));
  }

  @Test
  void sendsALargeStreamWriteAsRecordsUpToWhatTheKernelReads() {
    byte[] data = bytes(100_000);

    PacketPool.send(OperationType.SEND, (Socket) null, data, 1, 99_999);

    assertEquals(4, packets.size());
    int offset = 1;
    for (PacketCapture.Packet packet : packets) {
      assertEquals(PacketPool.MAX_PAYLOAD, packet.payload.length);
      assertArrayEquals(
          Arrays.copyOfRange(data, offset, offset + PacketPool.MAX_PAYLOAD), packet.payload);
      offset += PacketPool.MAX_PAYLOAD;
    }
  }

  @Test
  void aFailingSendNeverReachesTheApplicationAndKeepsThePoolWhole() {
    PacketPool.testSink =
        mem -> {
          throw new IllegalStateException("no eBPF side");
        };
    for (int i = 0; i < PacketPool.SIZE * 3; i++) {
      PacketPool.send(OperationType.SEND, connection, bytes(8), 0, 8);
    }
    packets = PacketCapture.start();
    PacketPool.send(OperationType.SEND, connection, bytes(8), 0, 8);
    assertEquals(1, packets.size(), "every packet went back to the pool");
  }

  // The regression this pool exists for: a direct buffer per TLS record made the direct memory of
  // the application grow with its traffic until the next garbage collection.
  @Test
  void directMemoryDoesNotGrowWithTheNumberOfRecords() {
    BufferPoolMXBean direct = directPool();
    ByteBuffer record = ByteBuffer.wrap(bytes(PacketPool.MAX_PAYLOAD));
    byte[] stream = bytes(PacketPool.MAX_PAYLOAD);
    packets.clear();
    int[] sent = PacketCapture.startCounting();
    long buffersBefore = direct.getCount();
    long bytesBefore = direct.getMemoryUsed();

    for (int i = 0; i < 100_000; i++) {
      PacketPool.send(OperationType.SEND, connection, record, 0, PacketPool.MAX_PAYLOAD);
      PacketPool.send(OperationType.RECEIVE, (Socket) null, stream, 0, stream.length);
    }

    assertEquals(200_000, sent[0]);
    assertEquals(buffersBefore, direct.getCount(), "3 GiB of records, no new direct buffer");
    assertEquals(bytesBefore, direct.getMemoryUsed());
    assertTrue(
        (long) PacketPool.SIZE * (IOCTLPacket.packetPrefixSize + PacketPool.MAX_PAYLOAD)
            <= 8L * 1024 * 1024,
        "the pool itself is a few megabytes");
  }

  @Test
  void nothingIsSentOnceTheHeartbeatOfObiIsStale() throws Exception {
    File heartbeat = File.createTempFile("obi-java-agent", ".alive");
    heartbeat.deleteOnExit();
    long now = heartbeat.lastModified();

    PacketCapture.heartbeat(heartbeat.getPath(), now + 1_000);
    PacketPool.send(OperationType.SEND, connection, bytes(8), 0, 8);
    assertEquals(1, packets.size());

    Heartbeat.refresh(now + Heartbeat.STALE_AFTER_MILLIS + 1_000);
    PacketPool.send(OperationType.SEND, connection, bytes(8), 0, 8);
    assertEquals(1, packets.size(), "OBI is gone: the agent stops copying");

    Heartbeat.refresh(now + 2_000);
    PacketPool.send(OperationType.SEND, connection, bytes(8), 0, 8);
    assertEquals(2, packets.size(), "OBI is back");

    assertTrue(heartbeat.delete());
    Heartbeat.refresh(now + 3_000);
    PacketPool.send(OperationType.SEND, connection, bytes(8), 0, 8);
    assertEquals(2, packets.size(), "no file, no OBI");
  }
}
