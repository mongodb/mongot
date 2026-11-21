package com.xgen.mongot.circuitbreaker;

import static com.google.common.truth.Truth.assertThat;

import org.junit.Test;

public class SizeEstimatorTest {

  @Test
  public void estimateIntArrayBytes_anyLength_isFourBytesPerElementPlusHeader() {
    assertThat(SizeEstimator.estimateIntArrayBytes(1000) - SizeEstimator.estimateIntArrayBytes(0))
        .isEqualTo(4000);
    assertThat(SizeEstimator.estimateIntArrayBytes(0)).isGreaterThan(0L);
  }

  @Test
  public void estimateLongArrayBytes_anyLength_isEightBytesPerElementPlusHeader() {
    assertThat(SizeEstimator.estimateLongArrayBytes(1000) - SizeEstimator.estimateLongArrayBytes(0))
        .isEqualTo(8000);
  }

  @Test
  public void estimateBitSetBytes_partialWord_roundsUpToWholeWords() {
    assertThat(SizeEstimator.estimateBitSetBytes(1))
        .isEqualTo(SizeEstimator.estimateLongArrayBytes(1));
    assertThat(SizeEstimator.estimateBitSetBytes(64))
        .isEqualTo(SizeEstimator.estimateLongArrayBytes(1));
    assertThat(SizeEstimator.estimateBitSetBytes(65))
        .isEqualTo(SizeEstimator.estimateLongArrayBytes(2));
  }

  /** A negative length is a caller bug, but it must not report a negative footprint. */
  @Test
  public void estimate_negativeLength_isNeverNegative() {
    assertThat(SizeEstimator.estimateIntArrayBytes(-5))
        .isEqualTo(SizeEstimator.estimateIntArrayBytes(0));
    assertThat(SizeEstimator.estimateBitSetBytes(-5))
        .isEqualTo(SizeEstimator.estimateLongArrayBytes(0));
  }

  @Test
  public void estimateBitSetBytes_maxIntBits_doesNotOverflow() {
    long words = (Integer.MAX_VALUE + 63L) / 64L;
    assertThat(SizeEstimator.estimateBitSetBytes(Integer.MAX_VALUE))
        .isEqualTo(SizeEstimator.estimateLongArrayBytes((int) words));
  }
}
