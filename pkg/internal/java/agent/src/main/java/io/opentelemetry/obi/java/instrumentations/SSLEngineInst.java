/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.obi.java.instrumentations;

import io.opentelemetry.obi.java.instrumentations.data.SSLCapture;
import io.opentelemetry.obi.java.instrumentations.data.SSLStorage;
import java.nio.ByteBuffer;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;
import net.bytebuddy.agent.builder.AgentBuilder;
import net.bytebuddy.asm.Advice;
import net.bytebuddy.description.type.TypeDescription;
import net.bytebuddy.matcher.ElementMatcher;
import net.bytebuddy.matcher.ElementMatchers;

public class SSLEngineInst {

  public static ElementMatcher<? super TypeDescription> type() {
    return ElementMatchers.isSubTypeOf(SSLEngine.class);
  }

  public static boolean matches(Class<?> clazz) {
    return SSLEngine.class.isAssignableFrom(clazz);
  }

  public static AgentBuilder.Transformer transformer() {
    return (builder, type, classLoader, module, protectionDomain) ->
        builder
            .visit(
                Advice.to(UnwrapAdvice.class)
                    .on(
                        ElementMatchers.named("unwrap")
                            .and(ElementMatchers.takesArguments(2))
                            .and(ElementMatchers.takesArgument(1, ByteBuffer.class))))
            .visit(
                Advice.to(UnwrapAdviceArray.class)
                    .on(
                        ElementMatchers.named("unwrap")
                            .and(ElementMatchers.takesArguments(2))
                            .and(ElementMatchers.takesArgument(1, ByteBuffer[].class))))
            .visit(
                Advice.to(WrapAdvice.class)
                    .on(
                        ElementMatchers.named("wrap")
                            .and(ElementMatchers.takesArguments(2))
                            .and(ElementMatchers.takesArgument(0, ByteBuffer.class))))
            .visit(
                Advice.to(WrapAdviceArray.class)
                    .on(
                        ElementMatchers.named("wrap")
                            .and(ElementMatchers.takesArguments(2))
                            .and(ElementMatchers.takesArgument(0, ByteBuffer[].class))))
            .visit(
                Advice.to(CloseAdvice.class)
                    .on(
                        ElementMatchers.named("closeOutbound")
                            .and(ElementMatchers.takesArguments(0))));
  }

  // Inlined into SSLEngine classes: call bootstrap-injected classes only.
  public static final class UnwrapAdvice {
    @Advice.OnMethodEnter(suppress = Throwable.class)
    public static String unwrap(
        @Advice.This final javax.net.ssl.SSLEngine engine,
        @Advice.Argument(0) final ByteBuffer src) {
      return SSLCapture.beforeUnwrap(engine, src);
    }

    @Advice.OnMethodExit(suppress = Throwable.class)
    public static void unwrap(
        @Advice.This final javax.net.ssl.SSLEngine engine,
        @Advice.Enter String srcBufKey,
        @Advice.Argument(1) final ByteBuffer dst,
        @Advice.Return SSLEngineResult result) {
      SSLCapture.afterUnwrap(engine, srcBufKey, dst, result);
    }
  }

  public static final class UnwrapAdviceArray {
    @Advice.OnMethodEnter(suppress = Throwable.class)
    public static String unwrap(
        @Advice.This final javax.net.ssl.SSLEngine engine,
        @Advice.Argument(0) final ByteBuffer src,
        @Advice.Argument(1) final ByteBuffer[] dsts,
        @Advice.Local("positions") int[] positions) {
      positions = SSLCapture.positions(dsts);
      return SSLCapture.beforeUnwrap(engine, src);
    }

    @Advice.OnMethodExit(suppress = Throwable.class)
    public static void unwrap(
        @Advice.This final javax.net.ssl.SSLEngine engine,
        @Advice.Enter String srcBufKey,
        @Advice.Argument(1) final ByteBuffer[] dsts,
        @Advice.Local("positions") int[] positions,
        @Advice.Return SSLEngineResult result) {
      SSLCapture.afterUnwrap(engine, srcBufKey, dsts, positions, result);
    }
  }

  public static final class WrapAdvice {
    @Advice.OnMethodExit(suppress = Throwable.class)
    public static void wrap(
        @Advice.This final javax.net.ssl.SSLEngine engine,
        @Advice.Argument(0) final ByteBuffer src,
        @Advice.Argument(1) final ByteBuffer dst,
        @Advice.Return SSLEngineResult result) {
      SSLCapture.afterWrap(engine, src, dst, result);
    }
  }

  public static final class WrapAdviceArray {
    @Advice.OnMethodEnter(suppress = Throwable.class)
    public static int[] wrap(@Advice.Argument(0) final ByteBuffer[] srcs) {
      return SSLCapture.positions(srcs);
    }

    @Advice.OnMethodExit(suppress = Throwable.class)
    public static void wrap(
        @Advice.This final javax.net.ssl.SSLEngine engine,
        @Advice.Enter int[] positions,
        @Advice.Argument(0) final ByteBuffer[] srcs,
        @Advice.Argument(1) final ByteBuffer dst,
        @Advice.Return SSLEngineResult result) {
      SSLCapture.afterWrap(engine, srcs, positions, dst, result);
    }
  }

  public static final class CloseAdvice {
    @Advice.OnMethodExit(suppress = Throwable.class)
    public static void closeOutbound(@Advice.This final javax.net.ssl.SSLEngine engine) {
      SSLStorage.forgetSession(engine);
    }
  }
}
