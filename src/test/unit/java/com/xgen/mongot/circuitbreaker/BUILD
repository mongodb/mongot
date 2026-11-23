load("//bazel/java:test.bzl", "java_test_suite")

java_test_suite(
    name = "circuitbreaker",
    srcs = [
        "CircuitBreakerModeTest.java",
        "CircuitBreakerRegistryTest.java",
        "HeapLimitTrackerTest.java",
        "SizeEstimatorTest.java",
        "TrackedQueryTest.java",
    ],
    tags = ["unit"],
    deps = [
        "//src/main/java/com/xgen/mongot/circuitbreaker",
        "//src/main/java/com/xgen/mongot/util",
        "@maven//:com_google_flogger_flogger_slf4j_backend",  # keep: Flogger backend for tests
        "@maven//:com_google_truth_truth",
        "@maven//:io_micrometer_micrometer_core",
        "@maven//:junit_junit",
    ],
)
