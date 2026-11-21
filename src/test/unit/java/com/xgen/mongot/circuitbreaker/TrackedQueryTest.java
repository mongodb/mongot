package com.xgen.mongot.circuitbreaker;

import static com.google.common.truth.Truth.assertThat;

import org.junit.Test;

public class TrackedQueryTest {

  private static final long MIN_QUERY_BYTES = 32L * 1024 * 1024;

  @Test
  public void isSmallAfter_trueOnlyWhileUnderTheMinimum() {
    TrackedQuery query = new TrackedQuery(1, "");
    query.reserve(MIN_QUERY_BYTES - 2);

    assertThat(query.isSmallAfter(0, MIN_QUERY_BYTES)).isTrue();
    assertThat(query.isSmallAfter(1, MIN_QUERY_BYTES)).isTrue();
    assertThat(query.isSmallAfter(2, MIN_QUERY_BYTES)).isFalse();
  }
}
