package com.xgen.mongot.index.definition;

import static com.google.common.truth.Truth.assertThat;

import com.xgen.mongot.index.version.IndexFormatVersion;
import org.junit.Test;

public class IndexCapabilitiesDoubleV2GuaranteeTest {

  @Test
  public void searchCapabilities_featureVersionBelowFour_doesNotGuaranteeDoubleV2() {
    assertThat(
            new SearchIndexCapabilities(IndexFormatVersion.CURRENT, 3).hasDoubleV2OnEveryDocument())
        .isFalse();
  }

  @Test
  public void searchCapabilities_featureVersionFourOrAbove_guaranteesDoubleV2() {
    assertThat(
            new SearchIndexCapabilities(IndexFormatVersion.CURRENT, 4).hasDoubleV2OnEveryDocument())
        .isTrue();
    assertThat(
            new SearchIndexCapabilities(IndexFormatVersion.CURRENT, 5).hasDoubleV2OnEveryDocument())
        .isTrue();
  }

  @Test
  public void searchCapabilities_doubleV2Gate_matchesEmbeddedNumericAndDateV2Gate() {
    // Pins that the doubleV2 re-gate cannot change search-index behavior: both gates carry the
    // same IFV 4 boundary.
    SearchIndexCapabilities ifv3 = new SearchIndexCapabilities(IndexFormatVersion.CURRENT, 3);
    SearchIndexCapabilities ifv4 = new SearchIndexCapabilities(IndexFormatVersion.CURRENT, 4);

    assertThat(ifv3.hasDoubleV2OnEveryDocument())
        .isEqualTo(ifv3.supportsEmbeddedNumericAndDateV2());
    assertThat(ifv4.hasDoubleV2OnEveryDocument())
        .isEqualTo(ifv4.supportsEmbeddedNumericAndDateV2());
  }

  @Test
  public void vectorCapabilities_featureVersionBelowFive_doesNotGuaranteeDoubleV2() {
    // Documents indexed before CLOUDP-471732 hold no doubleV2 field.
    assertThat(
            new VectorIndexCapabilities(IndexFormatVersion.CURRENT, 3).hasDoubleV2OnEveryDocument())
        .isFalse();
    assertThat(
            new VectorIndexCapabilities(IndexFormatVersion.CURRENT, 4).hasDoubleV2OnEveryDocument())
        .isFalse();
  }

  @Test
  public void vectorCapabilities_featureVersionFiveOrAbove_guaranteesDoubleV2() {
    assertThat(
            new VectorIndexCapabilities(IndexFormatVersion.CURRENT, 5).hasDoubleV2OnEveryDocument())
        .isTrue();
    assertThat(
            new VectorIndexCapabilities(IndexFormatVersion.CURRENT, 6).hasDoubleV2OnEveryDocument())
        .isTrue();
  }

  @Test
  public void
      currentVectorCapabilities_currentFeatureVersionIsBelowFive_doesNotGuaranteeDoubleV2() {
    // The gate stays inert until CURRENT_FEATURE_VERSION is bumped to 5.
    assertThat(VectorIndexCapabilities.CURRENT.hasDoubleV2OnEveryDocument()).isFalse();
  }
}
