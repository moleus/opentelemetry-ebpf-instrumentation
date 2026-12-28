/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.obi.java.ebpf;

import io.opentelemetry.obi.java.Agent;
import io.opentelemetry.obi.java.instrumentations.data.Connection;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.function.Consumer;

// Sends TLS payloads from native packets that are allocated once. A send that finds every packet
// claimed is dropped: nothing here may allocate, block or throw into the application.
public class PacketPool {
  public static final int MAX_PAYLOAD = 16 * 1024;
  // k_ioctl_max_payload_len on the eBPF side.
  static final int MAX_STREAM_PAYLOAD = 64 * 1024;

  static final int SIZE = poolSize();
  private static final AtomicIntegerArray claimed = new AtomicIntegerArray(SIZE);
  private static NativeMemory[] packets;
  private static volatile boolean ready;

  static Consumer<NativeMemory> testSink;

  private static int poolSize() {
    int threads = Math.max(Runtime.getRuntime().availableProcessors() * 2, 64);
    int size = Integer.highestOneBit(threads);
    return size < threads ? size << 1 : size;
  }

  public static void init() {
    init(false);
  }

  static synchronized void init(boolean testing) {
    if (ready) {
      return;
    }
    NativeMemory[] allocated = new NativeMemory[SIZE];
    for (int i = 0; i < SIZE; i++) {
      int size = IOCTLPacket.packetPrefixSize + MAX_PAYLOAD;
      allocated[i] = testing ? new NativeMemory(size, true) : new NativeMemory(size);
    }
    packets = allocated;
    ready = true;
  }

  private static int claim() {
    if (!ready || !Heartbeat.alive()) {
      return -1;
    }
    int start = (int) Thread.currentThread().getId() & (SIZE - 1);
    for (int i = 0; i < SIZE; i++) {
      int slot = (start + i) & (SIZE - 1);
      if (claimed.compareAndSet(slot, 0, 1)) {
        return slot;
      }
    }
    return -1;
  }

  private static void emit(NativeMemory packet) {
    Consumer<NativeMemory> sink = testSink;
    if (sink != null) {
      sink.accept(packet);
      return;
    }
    Agent.NativeLib.ioctl(0, Agent.IOCTL_CMD, packet.getAddress());
  }

  public static void send(OperationType type, Connection conn, byte[] src, int offset, int length) {
    if (src == null || length <= 0) {
      return;
    }
    int slot = claim();
    if (slot < 0) {
      return;
    }
    try {
      NativeMemory packet = packets[slot];
      int len = Math.min(length, MAX_PAYLOAD);
      int off = IOCTLPacket.writePacketPrefix(packet, 0, type, conn, len);
      packet.write(off, src, offset, len);
      emit(packet);
    } catch (Throwable ignored) {
    } finally {
      claimed.set(slot, 0);
    }
  }

  public static void send(OperationType type, Socket socket, byte[] src, int offset, int length) {
    if (src == null || length <= 0) {
      return;
    }
    int slot = claim();
    if (slot < 0) {
      return;
    }
    try {
      NativeMemory packet = packets[slot];
      int end = offset + Math.min(length, MAX_STREAM_PAYLOAD);
      while (offset < end) {
        int len = Math.min(end - offset, MAX_PAYLOAD);
        int off = IOCTLPacket.writePacketPrefix(packet, 0, type, socket, len);
        packet.write(off, src, offset, len);
        emit(packet);
        offset += len;
      }
    } catch (Throwable ignored) {
    } finally {
      claimed.set(slot, 0);
    }
  }

  public static void send(
      OperationType type, Connection conn, ByteBuffer src, int position, int length) {
    if (src == null || length <= 0 || position < 0) {
      return;
    }
    int slot = claim();
    if (slot < 0) {
      return;
    }
    try {
      NativeMemory packet = packets[slot];
      int len = Math.min(length, MAX_PAYLOAD);
      int off = IOCTLPacket.writePacketPrefix(packet, 0, type, conn, len);
      packet.write(off, src, position, len);
      emit(packet);
    } catch (Throwable ignored) {
    } finally {
      claimed.set(slot, 0);
    }
  }

  // Sends, for every buffer, the bytes between its start and its current position.
  public static void send(OperationType type, Connection conn, ByteBuffer[] bufs, int[] starts) {
    if (bufs == null || starts == null) {
      return;
    }
    int slot = claim();
    if (slot < 0) {
      return;
    }
    try {
      NativeMemory packet = packets[slot];
      int total = 0;
      for (int i = 0; i < bufs.length && i < starts.length && total < MAX_PAYLOAD; i++) {
        if (bufs[i] == null || starts[i] < 0) {
          continue;
        }
        int len = Math.min(((java.nio.Buffer) bufs[i]).position() - starts[i], MAX_PAYLOAD - total);
        if (len <= 0) {
          continue;
        }
        packet.write(IOCTLPacket.packetPrefixSize + total, bufs[i], starts[i], len);
        total += len;
      }
      if (total > 0) {
        IOCTLPacket.writePacketPrefix(packet, 0, type, conn, total);
        emit(packet);
      }
    } catch (Throwable ignored) {
    } finally {
      claimed.set(slot, 0);
    }
  }
}
