package com.xgen.mongot.index;

import static com.google.common.truth.Truth.assertThat;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.Test;

public class UpdateToDeleteConversionTrackerTest {

  private static final Duration WINDOW = Duration.ofMinutes(30);

  private final AtomicLong nanos = new AtomicLong(1_000_000_000L);
  private final UpdateToDeleteConversionTracker tracker =
      new UpdateToDeleteConversionTracker(this.nanos::get);

  @Test
  public void hasConversionWithin_nothingRecorded_returnsFalse() {
    assertThat(this.tracker.hasConversionWithin(WINDOW)).isFalse();
  }

  @Test
  public void hasConversionWithin_justRecorded_returnsTrue() {
    this.tracker.recordConversion();

    assertThat(this.tracker.hasConversionWithin(WINDOW)).isTrue();
  }

  @Test
  public void hasConversionWithin_atEdgeOfWindow_returnsTrue() {
    this.tracker.recordConversion();

    this.nanos.addAndGet(WINDOW.toNanos());

    assertThat(this.tracker.hasConversionWithin(WINDOW)).isTrue();
  }

  @Test
  public void hasConversionWithin_pastWindow_returnsFalse() {
    this.tracker.recordConversion();

    this.nanos.addAndGet(WINDOW.toNanos() + 1);

    assertThat(this.tracker.hasConversionWithin(WINDOW)).isFalse();
  }

  @Test
  public void hasConversionWithin_recordedAgainAfterExpiry_returnsTrue() {
    this.tracker.recordConversion();
    this.nanos.addAndGet(WINDOW.toNanos() + 1);

    this.tracker.recordConversion();

    assertThat(this.tracker.hasConversionWithin(WINDOW)).isTrue();
  }

  @Test
  public void hasConversionWithin_clockBeforeEpochOrigin_stillWorks() {
    this.nanos.set(-5_000_000_000L);
    this.tracker.recordConversion();

    this.nanos.addAndGet(1_000L);

    assertThat(this.tracker.hasConversionWithin(WINDOW)).isTrue();
  }
}
