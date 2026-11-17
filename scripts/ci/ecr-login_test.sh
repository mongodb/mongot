#!/usr/bin/env bash
set -euo pipefail

script=$(cd "$(dirname "$1")" && pwd)/$(basename "$1")
test_dir=$(mktemp -d "${TEST_TMPDIR:-${TMPDIR:-.}}/ecr-login-test.XXXXXX")
trap 'rm -rf "$test_dir"' EXIT
mkdir "$test_dir/bin"

# One executable supplies isolated aws/docker/sleep mocks through symlinks.
cat > "$test_dir/bin/mock" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail

case "$(basename "$0")" in
  aws)
    if [ "$*" = "--version" ]; then
      echo "aws-cli/$MOCK_AWS_VERSION.0.0 Python/3.11 Linux" >&2
      exit 0
    fi
    if [ "$MOCK_AWS_VERSION" = "1" ]; then
      [ "$*" = "ecr get-login --region us-east-1" ] || exit 99
      echo "docker login -u AWS -p hunter1"
    else
      [ "$*" = "ecr get-login-password --region us-east-1" ] || exit 99
      echo "hunter1"
    fi
    echo "$*" >> "$MOCK_STATE_DIR/aws.calls"
    attempt=$(wc -l < "$MOCK_STATE_DIR/aws.calls")
    # Even a partial password response must not reach Docker when AWS fails.
    if [ "$attempt" -le "$MOCK_AWS_FAILURES" ]; then
      echo "$MOCK_AWS_ERROR" >&2
      exit 42
    fi
    ;;
  docker)
    [ "$*" = "login --username AWS --password-stdin 901841024863.dkr.ecr.us-east-1.amazonaws.com" ] || exit 99
    [ "$(cat)" = "hunter1" ] || exit 99
    echo "$*" >> "$MOCK_STATE_DIR/docker.calls"
    attempt=$(wc -l < "$MOCK_STATE_DIR/docker.calls")
    if [ "$attempt" -le "$MOCK_DOCKER_FAILURES" ]; then
      if [ "$attempt" -eq 1 ]; then
        echo "$MOCK_DOCKER_ERROR" >&2
      else
        echo "$MOCK_DOCKER_ERROR_AFTER_FIRST" >&2
      fi
      exit 17
    fi
    echo "Login Succeeded"
    ;;
  sleep)
    echo "$*" >> "$MOCK_STATE_DIR/sleep.calls"
    ;;
  *) exit 99 ;;
esac
EOF
chmod +x "$test_dir/bin/mock"
for command in aws docker sleep; do
  ln -s mock "$test_dir/bin/$command"
done

fail() {
  echo "FAIL($case_name): $*" >&2
  cat "$test_dir/output" >&2
  exit 1
}

timeout_error='Error response from daemon: Get "https://901841024863.dkr.ecr.us-east-1.amazonaws.com/v2/": net/http: request canceled while waiting for connection (Client.Timeout exceeded while awaiting headers)'

# run_case NAME AWS_VERSION AWS_FAILURES DOCKER_FAILURES EXIT_CODE AWS_CALLS DOCKER_CALLS DELAYS
# Error text can be overridden with aws_error/docker_error/docker_error_after_first.
run_case() {
  case_name="$1 (AWS CLI v$2)"
  expected_code=$5
  expected_aws_calls=$6
  expected_docker_calls=$7
  expected_delays=$8
  : > "$test_dir/aws.calls"
  : > "$test_dir/docker.calls"
  : > "$test_dir/sleep.calls"

  exit_code=0
  env PATH="$test_dir/bin:$PATH" \
    MOCK_STATE_DIR="$test_dir" \
    MOCK_AWS_VERSION="$2" \
    MOCK_AWS_FAILURES="$3" \
    MOCK_DOCKER_FAILURES="$4" \
    MOCK_AWS_ERROR="${aws_error:-simulated AWS failure}" \
    MOCK_DOCKER_ERROR="${docker_error-$timeout_error}" \
    MOCK_DOCKER_ERROR_AFTER_FIRST="${docker_error_after_first-${docker_error-$timeout_error}}" \
    bash "$script" > "$test_dir/output" 2>&1 || exit_code=$?

  [ "$exit_code" -eq "$expected_code" ] || fail "expected exit $expected_code, got $exit_code"
  aws_attempts=$(wc -l < "$test_dir/aws.calls")
  docker_attempts=$(wc -l < "$test_dir/docker.calls")
  [ "$aws_attempts" -eq "$expected_aws_calls" ] || fail "expected $expected_aws_calls AWS calls, got $aws_attempts"
  [ "$docker_attempts" -eq "$expected_docker_calls" ] || fail "expected $expected_docker_calls Docker calls, got $docker_attempts"
  delays=$(cat "$test_dir/sleep.calls")
  [ "$delays" = "$expected_delays" ] || fail "expected delays '$expected_delays', got '$delays'"
  sleep_calls=$(wc -l < "$test_dir/sleep.calls")
  retry_messages=$(grep -c '^ECR login failed (login_status=17); retrying in ' "$test_dir/output" || true)
  [ "$retry_messages" -eq "$sleep_calls" ] || fail "expected $sleep_calls retry messages, got $retry_messages"
  if [ "$sleep_calls" -gt 0 ]; then
    grep -Fq "ECR login failed (login_status=17); retrying in 5 seconds" "$test_dir/output" || fail "missing first retry message with login_status=17"
  fi
  if [ "$sleep_calls" -gt 1 ]; then
    grep -Fq "ECR login failed (login_status=17); retrying in 10 seconds" "$test_dir/output" || fail "missing second retry message with login_status=17"
  fi
  if [ "$3" -gt 0 ]; then
    grep -Fq "${aws_error:-simulated AWS failure}" "$test_dir/output" || fail "AWS error was not preserved"
    grep -Fq "ECR password retrieval failed (login_status=42); not retrying" "$test_dir/output" || fail "missing AWS fail-fast message"
  fi
  if [ "$4" -gt 0 ] && [ "$expected_docker_calls" -gt 0 ]; then
    grep -Fq "${docker_error-$timeout_error}" "$test_dir/output" || fail "Docker error was not preserved"
  fi
  if grep -q hunter1 "$test_dir/output"; then
    fail "password leaked into logs"
  fi
  echo "PASS($case_name)"
}

for version in 1 2; do
  run_case immediate_success "$version" 0 0 0 1 1 ""
  run_case timeout_recovers_second_attempt "$version" 0 1 0 2 2 "5"
  run_case timeout_recovers_third_attempt "$version" 0 2 0 3 3 $'5\n10'
  run_case timeout_exhausted "$version" 0 8 17 3 3 $'5\n10'
  docker_error='unauthorized: authentication required' \
    run_case docker_unauthorized_fails_fast "$version" 0 8 17 1 1 ""
  docker_error='denied: access forbidden' \
    run_case docker_permission_denied_fails_fast "$version" 0 8 17 1 1 ""
  docker_error='x509: certificate signed by unknown authority' \
    run_case docker_certificate_error_fails_fast "$version" 0 8 17 1 1 ""
  docker_error='unknown registry failure' \
    run_case docker_unknown_error_fails_fast "$version" 0 8 17 1 1 ""
  docker_error='' \
    run_case docker_empty_error_fails_fast "$version" 0 8 17 1 1 ""
  docker_error_after_first='unknown registry failure' \
    run_case timeout_then_unknown_error_stops_retrying "$version" 0 8 17 2 2 "5"
  run_case aws_error_fails_fast "$version" 8 0 42 1 0 ""
  aws_error='An error occurred (AccessDeniedException) when calling the GetAuthorizationToken operation' \
    run_case aws_access_denied_fails_fast "$version" 8 0 42 1 0 ""
  aws_error='An error occurred (ExpiredTokenException) when calling the GetAuthorizationToken operation' \
    run_case aws_expired_credentials_fail_fast "$version" 8 0 42 1 0 ""
  aws_error="$timeout_error" \
    run_case aws_timeout_text_does_not_trigger_docker_retry "$version" 8 8 42 1 0 ""
done
