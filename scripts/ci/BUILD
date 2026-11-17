load("@rules_python//python:defs.bzl", "py_library", "py_test")
load("@rules_shell//shell:sh_test.bzl", "sh_test")

sh_test(
    name = "ecr-login_test",
    size = "small",
    srcs = ["ecr-login_test.sh"],
    args = ["$(location :ecr-login.sh)"],
    data = [":ecr-login.sh"],
    tags = ["unit"],
)

py_library(
    name = "affected_tests_lib",
    srcs = ["affected_tests.py"],
)

py_test(
    name = "affected_tests_test",
    size = "small",
    srcs = ["affected_tests_test.py"],
    tags = ["unit"],
    deps = [":affected_tests_lib"],
)
