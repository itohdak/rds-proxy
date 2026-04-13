#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 1 ]]; then
  echo "usage: $0 <aws-region> [project-name]" >&2
  exit 1
fi

REGION="$1"
PROJECT_NAME="${2:-rds-proxy-lab}"

APP_STACK="${PROJECT_NAME}-app"
PROXY_STACK="${PROJECT_NAME}-proxy"
DB_STACK="${PROJECT_NAME}-db"

stack_exists() {
  local stack_name="$1"
  aws cloudformation describe-stacks \
    --region "$REGION" \
    --stack-name "$stack_name" >/dev/null 2>&1
}

delete_stack_request_if_exists() {
  local stack_name="$1"

  if ! stack_exists "$stack_name"; then
    echo "skip: stack not found: $stack_name"
    return 0
  fi

  echo "deleting stack: $stack_name"
  aws cloudformation delete-stack \
    --region "$REGION" \
    --stack-name "$stack_name"

}

wait_delete_complete_if_exists() {
  local stack_name="$1"

  if ! stack_exists "$stack_name"; then
    echo "already deleted: $stack_name"
    return 0
  fi

  echo "waiting for delete complete: $stack_name"
  if aws cloudformation wait stack-delete-complete \
    --region "$REGION" \
    --stack-name "$stack_name"; then
    echo "deleted: $stack_name"
    return 0
  fi

  if stack_exists "$stack_name"; then
    echo "delete failed: $stack_name" >&2
    return 1
  fi

  echo "deleted: $stack_name"
}

delete_stack_request_if_exists "$APP_STACK"
delete_stack_request_if_exists "$PROXY_STACK"

wait_delete_complete_if_exists "$APP_STACK"
wait_delete_complete_if_exists "$PROXY_STACK"

delete_stack_request_if_exists "$DB_STACK"
wait_delete_complete_if_exists "$DB_STACK"

echo "stack teardown finished for project: $PROJECT_NAME"
