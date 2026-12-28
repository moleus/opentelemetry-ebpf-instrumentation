/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.obi.java.ebpf;

import java.util.ArrayList;
import java.util.List;

/** Lets tests of other packages see the packets the agent would hand to the eBPF side. */
public final class PacketCapture {
  private PacketCapture() {}

  public static final class Packet {
    public final byte operation;
    public final byte[] connection;
    public final byte[] payload;

    Packet(NativeMemory mem) {
      operation = mem.getBuffer().get(0);
      connection = new byte[ConnectionInfo.SIZE];
      int len = mem.getInt(1 + ConnectionInfo.SIZE);
      payload = new byte[len];
      for (int i = 0; i < connection.length; i++) {
        connection[i] = mem.getBuffer().get(1 + i);
      }
      for (int i = 0; i < len; i++) {
        payload[i] = mem.getBuffer().get(IOCTLPacket.packetPrefixSize + i);
      }
    }
  }

  public static List<Packet> start() {
    List<Packet> packets = new ArrayList<>();
    PacketPool.init(true);
    PacketPool.testSink = mem -> packets.add(new Packet(mem));
    return packets;
  }

  // Counts packets without keeping them, for tests that measure what a send allocates.
  public static int[] startCounting() {
    int[] count = new int[1];
    PacketPool.init(true);
    PacketPool.testSink = mem -> count[0]++;
    return count;
  }

  public static void stop() {
    PacketPool.testSink = null;
  }

  public static int poolSize() {
    return PacketPool.SIZE;
  }

  public static void heartbeat(String path, long nowMillis) {
    if (path == null) {
      Heartbeat.unwatch();
      return;
    }
    Heartbeat.setFile(path);
    Heartbeat.refresh(nowMillis);
  }
}
