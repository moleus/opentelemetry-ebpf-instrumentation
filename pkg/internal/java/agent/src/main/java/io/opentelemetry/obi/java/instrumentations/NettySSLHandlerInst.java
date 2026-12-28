/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.obi.java.instrumentations;

import io.opentelemetry.obi.java.instrumentations.data.SSLStorage;
import net.bytebuddy.agent.builder.AgentBuilder;
import net.bytebuddy.asm.Advice;
import net.bytebuddy.description.type.TypeDescription;
import net.bytebuddy.matcher.ElementMatcher;
import net.bytebuddy.matcher.ElementMatchers;

public class NettySSLHandlerInst {
  private static final String instClassName = "io.netty.handler.ssl.SslHandler";

  public static ElementMatcher<? super TypeDescription> type() {
    return ElementMatchers.named(instClassName);
  }

  public static boolean matches(Class<?> clazz) {
    return clazz.getName().equals(instClassName);
  }

  public static AgentBuilder.Transformer transformer() {
    return (builder, type, classLoader, module, protectionDomain) ->
        builder
            .visit(
                Advice.to(UnwrapAdvice.class)
                    .on(ElementMatchers.named("unwrap").and(ElementMatchers.takesArguments(3))))
            .visit(
                Advice.to(WrapAdvice.class)
                    .on(ElementMatchers.named("wrap").and(ElementMatchers.takesArguments(2))));
  }

  public static final class UnwrapAdvice {
    @Advice.OnMethodEnter(suppress = Throwable.class)
    public static Object unwrap(@Advice.Argument(0) final Object ctx) {
      try {
        @SuppressWarnings("unchecked")
        ThreadLocal<Object> threadLocal =
            (ThreadLocal<Object>)
                SSLStorage.getBootNettyContextField()
                    .get(null); // static field, so null as instance
        Object outer = threadLocal.get();
        threadLocal.set(ctx);
        return outer;
      } catch (Exception x) {
        System.err.println("[NettySSLHandlerInst] Failed unwrap enter: " + x.getMessage());
      }
      return null;
    }

    @Advice.OnMethodExit(onThrowable = Throwable.class, suppress = Throwable.class)
    public static void exit(@Advice.Enter Object outer) {
      try {
        @SuppressWarnings("unchecked")
        ThreadLocal<Object> threadLocal =
            (ThreadLocal<Object>)
                SSLStorage.getBootNettyContextField()
                    .get(null); // static field, so null as instance
        // Not remove(): the next call on this thread would allocate the entry again.
        threadLocal.set(outer);
      } catch (Exception x) {
        System.err.println("[NettySSLHandlerInst] Failed unwrap exit: " + x.getMessage());
      }
    }
  }

  public static final class WrapAdvice {
    @Advice.OnMethodEnter(suppress = Throwable.class)
    public static Object wrap(@Advice.Argument(0) final Object ctx) {
      try {
        @SuppressWarnings("unchecked")
        ThreadLocal<Object> threadLocal =
            (ThreadLocal<Object>)
                SSLStorage.getBootNettyContextField()
                    .get(null); // static field, so null as instance
        Object outer = threadLocal.get();
        threadLocal.set(ctx);
        return outer;
      } catch (Exception x) {
        System.err.println("[NettySSLHandlerInst] Failed wrap enter: " + x.getMessage());
      }
      return null;
    }

    @Advice.OnMethodExit(onThrowable = Throwable.class, suppress = Throwable.class)
    public static void exit(@Advice.Enter Object outer) {
      try {
        @SuppressWarnings("unchecked")
        ThreadLocal<Object> threadLocal =
            (ThreadLocal<Object>)
                SSLStorage.getBootNettyContextField()
                    .get(null); // static field, so null as instance
        threadLocal.set(outer);
      } catch (Exception x) {
        System.err.println("[NettySSLHandlerInst] Failed wrap exit: " + x.getMessage());
      }
    }
  }
}
