/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.obi.java.instrumentations;

import io.opentelemetry.obi.java.instrumentations.data.SSLCapture;
import io.opentelemetry.obi.java.instrumentations.data.SSLStorage;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import net.bytebuddy.agent.builder.AgentBuilder;
import net.bytebuddy.asm.Advice;
import net.bytebuddy.description.type.TypeDescription;
import net.bytebuddy.matcher.ElementMatcher;
import net.bytebuddy.matcher.ElementMatchers;

public class SocketChannelInst {
  public static ElementMatcher<? super TypeDescription> type() {
    return ElementMatchers.isSubTypeOf(SocketChannel.class)
        .and(ElementMatchers.not(ElementMatchers.isAbstract()))
        .and(ElementMatchers.not(ElementMatchers.isInterface()))
        .and(ElementMatchers.declaresField(ElementMatchers.named("localAddress")))
        .and(ElementMatchers.declaresField(ElementMatchers.named("remoteAddress")));
  }

  public static boolean matches(Class<?> clazz) {
    return SocketChannel.class.isAssignableFrom(clazz);
  }

  public static AgentBuilder.Transformer transformer() {
    return (builder, type, classLoader, module, protectionDomain) ->
        builder
            .visit(
                Advice.to(WriteAdvice.class)
                    .on(
                        ElementMatchers.named("write")
                            .and(ElementMatchers.takesArgument(0, ByteBuffer.class))))
            .visit(
                Advice.to(WriteAdviceArray.class)
                    .on(
                        ElementMatchers.named("write")
                            .and(ElementMatchers.takesArgument(0, ByteBuffer[].class))))
            .visit(
                Advice.to(ReadAdvice.class)
                    .on(
                        ElementMatchers.named("read")
                            .and(ElementMatchers.takesArguments(1))
                            .and(ElementMatchers.takesArgument(0, ByteBuffer.class))))
            .visit(
                Advice.to(ReadAdviceArray.class)
                    .on(
                        ElementMatchers.named("read")
                            .and(ElementMatchers.takesArguments(3))
                            .and(ElementMatchers.takesArgument(0, ByteBuffer[].class))))
            .visit(
                Advice.to(CleanupAdvice.class)
                    .on(
                        ElementMatchers.named("shutdownInput")
                            .or(ElementMatchers.named("shutdownOutput"))
                            .or(ElementMatchers.named("kill"))
                            .or(ElementMatchers.named("tryClose"))));
  }

  public static final class WriteAdvice {
    // Report before ciphertext reaches the peer: its response may complete send()
    // and release the header reservation before SocketChannel.write() returns.
    @Advice.OnMethodEnter(suppress = Throwable.class)
    public static void write(
        @Advice.This final Object channel,
        @Advice.Argument(0) final ByteBuffer src,
        @Advice.FieldValue("localAddress") SocketAddress localSocket,
        @Advice.FieldValue("remoteAddress") SocketAddress remoteSocket) {
      SSLCapture.beforeWrite(channel, localSocket, remoteSocket, src);
    }
  }

  public static final class WriteAdviceArray {
    @Advice.OnMethodEnter(suppress = Throwable.class)
    public static void write(
        @Advice.This final Object channel,
        @Advice.Argument(0) final ByteBuffer[] srcs,
        @Advice.FieldValue("localAddress") SocketAddress localSocket,
        @Advice.FieldValue("remoteAddress") SocketAddress remoteSocket) {
      SSLCapture.beforeWrite(channel, localSocket, remoteSocket, srcs);
    }
  }

  public static final class ReadAdvice {
    @Advice.OnMethodExit(suppress = Throwable.class)
    public static void read(
        @Advice.This final Object channel,
        @Advice.Argument(0) final ByteBuffer dst,
        @Advice.Return final int bytesRead,
        @Advice.FieldValue("localAddress") SocketAddress localSocket,
        @Advice.FieldValue("remoteAddress") SocketAddress remoteSocket) {
      SSLCapture.afterRead(channel, localSocket, remoteSocket, dst, bytesRead);
    }
  }

  public static final class ReadAdviceArray {
    @Advice.OnMethodExit(suppress = Throwable.class)
    public static void read(
        @Advice.This final Object channel,
        @Advice.Argument(0) final ByteBuffer[] dsts,
        @Advice.Return final long bytesRead,
        @Advice.FieldValue("localAddress") SocketAddress localSocket,
        @Advice.FieldValue("remoteAddress") SocketAddress remoteSocket) {
      SSLCapture.afterRead(channel, localSocket, remoteSocket, dsts, bytesRead);
    }
  }

  public static final class CleanupAdvice {
    @Advice.OnMethodEnter(suppress = Throwable.class)
    public static void cleanup(@Advice.This final Object channel) {
      SSLStorage.forgetChannel(channel);
    }
  }
}
