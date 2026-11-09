#!/bin/bash
# Generates the list of approved origins after DATE (YYYY-MM-DD) for
# input to FabAID M0.3 Newly integrated data repositories

set -euo pipefail

if [[ $# -ne 1 || ! "$1" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]]; then
    echo "Usage: $0 YYYY-MM-DD" >&2
    exit 1
fi

DATE="$1"

curl -s https://osdf-registry.osg-htc.org/api/v1.0/registry_ui/servers \
  | jq -r --arg date "$DATE" '
    [ .[]
      | select(.is_origin)
      | {name, approved: ([.registration[].admin_metadata.approved_at
            | select(. != null and . >= $date)] | min)}
      | select(.approved != null) ]
    | sort_by(.approved)
    | .[]
    | "\(.name),\(.approved)"'
