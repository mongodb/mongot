load("//bazel/java:package.bzl", "java_library")

java_library(
    name = "custom",
    srcs = [
        "BitScorer.java",
        "DocAndScoreQuery.java",
        "ExactVectorSearchQuery.java",
        "FullScanVectorSearchQuery.java",
        "MongotKnnByteQuery.java",
        "MongotKnnFloatQuery.java",
        "NullnessAwareIndexSortRangeQuery.java",
        "WrappedKnnQuery.java",
        "WrappedQuery.java",
    ],
    visibility = ["//visibility:public"],
    exports = [
        "//src/main/java/com/xgen/mongot/util",
        "//src/main/java/com/xgen/mongot/util/bson",
        "@maven//:org_apache_lucene_lucene_core",
    ],
    deps = [
        "//src/main/java/com/xgen/mongot/featureflag",
        "//src/main/java/com/xgen/mongot/index",
        "//src/main/java/com/xgen/mongot/index/lucene/explain/tracing",
        "//src/main/java/com/xgen/mongot/index/lucene/field",
        "//src/main/java/com/xgen/mongot/index/lucene/util",
        "//src/main/java/com/xgen/mongot/util",
        "//src/main/java/com/xgen/mongot/util/bson",
        "@maven//:com_google_errorprone_error_prone_annotations",
        "@maven//:com_google_guava_guava",
        "@maven//:org_apache_lucene_lucene_core",
        "@maven//:org_jetbrains_annotations",
    ],
)
