#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 1 ]]; then
  echo "usage: $0 <stack-name>" >&2
  exit 1
fi

STACK_NAME="$1"
shift

aws cloudformation deploy \
  --stack-name "$STACK_NAME" \
  --template-file infra/database-stack.yaml \
  --capabilities CAPABILITY_NAMED_IAM \
  "$@"
