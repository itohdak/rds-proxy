#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 5 ]]; then
  echo "usage: $0 <cluster-name> <task-definition> <subnet-ids-comma> <security-group-id> <mode> [assign-public-ip]" >&2
  exit 1
fi

CLUSTER_NAME="$1"
TASK_DEFINITION="$2"
SUBNET_IDS="$3"
SECURITY_GROUP_ID="$4"
MODE="$5"
ASSIGN_PUBLIC_IP="${6:-ENABLED}"
if [[ $# -ge 6 ]]; then
  shift 6
else
  shift 5
fi

aws ecs run-task \
  --cluster "$CLUSTER_NAME" \
  --launch-type FARGATE \
  --task-definition "$TASK_DEFINITION" \
  --network-configuration "awsvpcConfiguration={subnets=[$SUBNET_IDS],securityGroups=[$SECURITY_GROUP_ID],assignPublicIp=$ASSIGN_PUBLIC_IP}" \
  --overrides "$(printf '{"containerOverrides":[{"name":"app","environment":[{"name":"APP_MODE","value":"%s"}]}]}' "$MODE")" \
  "$@"
