#!/bin/bash
# Lines of FILE where go-mutesting's mutants (runner OUT dir) lived, split by
# whether a gremlins mutant also lived there (gremlins-survivors.txt).
set -euo pipefail
OUT=$1 FILE=$2 GREM=$3
grem=$(grep "^$FILE:" "$GREM" | cut -d: -f2 | sort -nu)
for d in "$OUT"/diffs/*.diff; do
	# the first changed line: the hunk's start plus the context lines before the first '-'
	awk '/^@@/ {split($2, a, ","); line = -a[1]; next} /^-/ && !/^---/ {print line; exit} /^ / {line++}' "$d"
done | sort -n | uniq -c | while read -r count line; do
	if grep -qx "$line" <<<"$grem"; then both=both; else both=only-mutesting; fi
	printf "%s %s %s %s\n" "$both" "$line" "$count" "$(sed -n "${line}p" "$(dirname "$GREM")/pristine/$FILE" | sed 's/^[[:space:]]*//' | cut -c1-90)"
done
