package com.xgen.mongot.util;

import java.util.concurrent.RejectedExecutionException;

/**
 * Thrown when the query heap circuit breaker acts: a reservation that would push the node past the
 * limit is refused, or the largest running query cancels itself over the limit.
 *
 * <p>Mapped by both protocol edges to error code 530 (SearchRequestCanceledDueToOverload) with the
 * {@code SystemOverloadedError} and {@code RetryableError} labels, alongside {@link
 * com.xgen.mongot.server.executors.LoadSheddingRejectedException}'s 489. Those are the right
 * semantics: the breaker is load-dependent and transient, so the same request legitimately succeeds
 * when the node is calm, and retry is the correct client behavior.
 *
 * <p>It does not extend {@link com.xgen.mongot.server.executors.LoadSheddingRejectedException},
 * which would have reused that mapping for free, because that class lives in {@code
 * server.executors}, a package that already depends on the query packages that need to throw this.
 * Living in {@code util} keeps it visible to both a leaf collector and the protocol edges. Sharing
 * the code and labels while keeping the types separate is also more honest: this is not the
 * server's admission control system.
 *
 * <p>Unchecked (via {@link RejectedExecutionException}), which is what lets it be thrown from deep
 * inside a collector without a signature change on every frame in between.
 */
public class HeapLimitExceededException extends RejectedExecutionException {

  public HeapLimitExceededException(String message) {
    super(message);
  }
}
