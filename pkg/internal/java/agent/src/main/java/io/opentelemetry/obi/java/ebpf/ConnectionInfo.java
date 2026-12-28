/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.obi.java.ebpf;

import io.opentelemetry.obi.java.instrumentations.data.Connection;
import java.net.InetAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;

public class ConnectionInfo {
  public static final int SIZE = 36;
  private static final byte[] EMPTY = new byte[SIZE];

  private static void putInetAddress(byte[] out, int off, InetAddress addr) {
    if (addr == null) {
      return;
    }
    byte[] data = addr.getAddress();
    if (data.length == 16) { // IPv6
      System.arraycopy(data, 0, out, off, 16);
    } else if (data.length == 4) { // IPv4
      out[off + 10] = (byte) 0xff;
      out[off + 11] = (byte) 0xff;
      System.arraycopy(data, 0, out, off + 12, 4);
    } else {
      throw new RuntimeException("unknown InetAddress format");
    }
  }

  // connection_info_t
  public static byte[] encode(
      InetAddress firstAddress, int firstPort, InetAddress secondAddress, int secondPort) {
    byte[] out = new byte[SIZE];
    putInetAddress(out, 0, firstAddress);
    putInetAddress(out, 16, secondAddress);
    ByteBuffer ports = ByteBuffer.wrap(out, 32, 4).order(ByteOrder.nativeOrder());
    ports.putShort((short) firstPort);
    ports.putShort((short) secondPort);
    return out;
  }

  public static int writeRecvConnectionInfo(NativeMemory mem, int off, Socket sock) {
    Connection c =
        new Connection(
            sock.getLocalAddress(), sock.getLocalPort(), sock.getInetAddress(), sock.getPort());
    return writeRecvConnectionInfo(mem, off, c);
  }

  public static int writeRecvConnectionInfo(NativeMemory mem, int off, Connection conn) {
    mem.write(off, conn.recvInfo(), 0, SIZE);
    return off + SIZE;
  }

  public static int writeSendConnectionInfo(NativeMemory mem, int off, Socket sock) {
    Connection c =
        new Connection(
            sock.getLocalAddress(), sock.getLocalPort(), sock.getInetAddress(), sock.getPort());
    return writeSendConnectionInfo(mem, off, c);
  }

  public static int writeSendConnectionInfo(NativeMemory mem, int off, Connection conn) {
    mem.write(off, conn.sendInfo(), 0, SIZE);
    return off + SIZE;
  }

  public static int writeEmptyConnectionInfo(NativeMemory mem, int off) {
    mem.write(off, EMPTY, 0, SIZE);
    return off + SIZE;
  }
}
