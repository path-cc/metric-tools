#!/usr/bin/env bash
# Generates the list used as input for FabAID metric M1.2 Hosted Server Efficiency
# Usage: ./list.sh > servers.csv
set -euo pipefail

REG_URL=${REG_URL:-https://osdf-registry.osg-htc.org/api/v1.0/registry_ui/servers}
DIR_URL=${DIR_URL:-https://osdf-director.osg-htc.org/api/v1.0/director_ui/servers}

tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
curl -fsS "$REG_URL" -o "$tmp/reg.json"
curl -fsS "$DIR_URL" -o "$tmp/dir.json"

jq -r --slurpfile reg "$tmp/reg.json" '
  # registry id -> earliest approval date among Approved registrations
  ($reg[0]
    | map({key: .id,
           value: ([.registration[]
                    | select(.admin_metadata.status == "Approved")
                    | .admin_metadata.approved_at] | min)})
    | from_entries) as $approved
  | ["type","name","approved_at","url"],
    ( map(select(.url | test("^https?://[^/:]*(chtc\\.wisc\\.edu|chtc\\.io|osg-htc\\.org|nationalresearchplatform\\.org|internet2\\.edu)(:[0-9]+)?(/|$)"))
          | {type, name, url, approved: ($approved[.serverId] // null)})
      # group by type, then ascending approval date; unapproved last
      | sort_by([.type, (.approved == null), .approved])
      | .[]
      | [.type, .name, (.approved // ""), .url] )
  | @csv
' "$tmp/dir.json"
