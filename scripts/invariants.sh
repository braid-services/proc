#!/usr/bin/env bash
# Checks docs/INVARIANTS.md against its guards. A guard is a line
# "// Guards I07." (several IDs comma-separated) right above a test or fuzz
# func in a *_test.go file, or above a property in spec/*.qnt. It fails,
# listing them, when a row has no guard, a guard names no row, a Guards line
# in a test file is not right above a test, or a row's Guards column differs
# from the tests marked for it.
set -euo pipefail
cd "$(dirname "$0")/.."

doc=docs/INVARIANTS.md
status=0
fail() {
	echo "$@"
	status=1
}

# "ID Test" for each test marked, and "MISPLACED file:line" for each Guards
# line that is not right above one.
marked=$(find . -name '*_test.go' -not -path './.git/*' -print0 | xargs -0 awk '
	FNR == 1 && pending != "" { print "MISPLACED", where; pending = "" }
	pending != "" {
		if (match($0, /^func (Test|Fuzz)[A-Za-z0-9_]*\(/)) {
			name = substr($0, 6, RLENGTH - 6)
			n = split(pending, ids, " ")
			for (i = 1; i <= n; i++) print ids[i], name
		} else {
			print "MISPLACED", FILENAME ":" FNR - 1
		}
		pending = ""
	}
	/^[ \t]*\/\/ Guards I[0-9][0-9](, I[0-9][0-9])*\.$/ {
		where = FILENAME ":" FNR
		line = $0
		while (match(line, /I[0-9][0-9]/)) {
			pending = pending " " substr(line, RSTART, RLENGTH)
			line = substr(line, RSTART + RLENGTH)
		}
	}
	END { if (pending != "") print "MISPLACED", where }' | sort -u)
model=$( (grep -rhE --include='*.qnt' '^[[:space:]]*// Guards I[0-9]{2}(, I[0-9]{2})*\.$' . || true) | (grep -oE 'I[0-9]{2}' || true) | sort -u)

misplaced=$(echo "$marked" | awk '$1 == "MISPLACED" { print $2 }')
tests=$(echo "$marked" | awk '$1 != "MISPLACED" && NF == 2')
rows=$(awk -F'|' '/^\| I[0-9][0-9] \|/ { gsub(/ /, "", $2); print $2 }' "$doc" | sort -u)
listed=$(awk -F'|' '/^\| I[0-9][0-9] \|/ {
	id = $2; gsub(/ /, "", id)
	n = split($5, names, ",")
	for (i = 1; i <= n; i++) { t = names[i]; gsub(/ /, "", t); if (t != "") print id, t }
}' "$doc" | sort -u)
guarded=$( (echo "$tests" | awk 'NF { print $1 }'; echo "$model") | awk 'NF' | sort -u)

[ -z "$misplaced" ] || fail "Guards lines not right above a test or fuzz func:" $misplaced
unguarded=$(comm -23 <(echo "$rows") <(echo "$guarded"))
[ -z "$unguarded" ] || fail "rows of $doc that no test guards:" $unguarded
unknown=$(comm -13 <(echo "$rows") <(echo "$guarded"))
[ -z "$unknown" ] || fail "guards that name no row of $doc:" $unknown
unmarked=$(comm -23 <(echo "$listed") <(echo "$tests"))
[ -z "$unmarked" ] || fail "$(printf 'in the Guards column, but not marked so in a test:\n%s' "$unmarked")"
unlisted=$(comm -13 <(echo "$listed") <(echo "$tests"))
[ -z "$unlisted" ] || fail "$(printf 'marked in a test, but not in the Guards column:\n%s' "$unlisted")"
exit $status
