#!/usr/bin/env bash
set -euo pipefail

registry=901841024863.dkr.ecr.us-east-1.amazonaws.com
aws_major_version=$(aws --version 2>&1 | cut -d " " -f1 | cut -d "/" -f2 | cut -d "." -f1)

get_login_password() {
  if [ "$aws_major_version" = "1" ]; then
    aws ecr get-login --region us-east-1 | cut -d " " -f6
  else
    aws ecr get-login-password --region us-east-1
  fi
}

error_dir=$(mktemp -d)
trap 'rm -rf "$error_dir"' EXIT

retry_delay=5
for attempt in 1 2 3; do
  echo "ECR login attempt $attempt/3" >&2
  login_status=0
  password=$(get_login_password) || login_status=$?
  if [ "$login_status" -ne 0 ]; then
    echo "ECR password retrieval failed (login_status=$login_status); not retrying" >&2
    exit "$login_status"
  fi

  if printf '%s\n' "$password" | docker login --username AWS --password-stdin "$registry" 2> "$error_dir/docker.stderr"; then
    exit 0
  else
    login_status=$?
  fi
  unset password
  cat "$error_dir/docker.stderr" >&2

  # Retry only the known registry timeout, not authentication or unknown errors.
  if ! grep -Fq 'Client.Timeout exceeded while awaiting headers' "$error_dir/docker.stderr"; then
    echo "ECR login failed (login_status=$login_status); error is not retryable" >&2
    exit "$login_status"
  fi

  if [ "$attempt" -lt 3 ]; then
    echo "ECR login failed (login_status=$login_status); retrying in $retry_delay seconds" >&2
    sleep "$retry_delay"
    retry_delay=$((retry_delay * 2))
  fi
done

echo "ECR login failed after 3 attempts" >&2
exit "$login_status"
