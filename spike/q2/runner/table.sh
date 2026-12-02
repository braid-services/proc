#!/bin/bash
# A markdown table of a runner's results by file: killed, lived, timed out,
# not viable, with a total row.
set -euo pipefail
echo "| File | Killed | Lived | Timed out | Not viable |"
echo "|---|---|---|---|---|"
for f in $(awk '{print $3}' "$1" | sort -u); do
	awk -v f="$f" '$3 == f {n[$1]++} END {printf "| %s | %d | %d | %d | %d |\n", f, n["killed"], n["lived"], n["timeout"], n["notviable"]}' "$1"
done
awk '{n[$1]++; all++} END {printf "| **all %d** | **%d** | **%d** | **%d** | **%d** |\n", all, n["killed"], n["lived"], n["timeout"], n["notviable"]}' "$1"
