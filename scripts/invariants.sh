#!/usr/bin/env bash
# Checks docs/INVARIANTS.md against its guards. A guard is a line
# "// Guards I07." (several IDs comma-separated) right above a test or fuzz
# func in a *_test.go file, or above a property in spec/*.qnt. It fails,
# listing them, when an invariant (a "## I07 ..." section) has no guard, a
# guard names none, a Guards line in a test file is not right above a test,
# or a section's Guards item differs from the tests marked for it.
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
rows=$(awk '/^## I[0-9][0-9] / { print $2 }' "$doc" | sort -u)
# "ID Test" for each name in a section's "- **Guards:**" item, which may
# wrap onto lines indented under it.
listed=$(awk '
	/^## / { if (in_guards) emit(); id = ($2 ~ /^I[0-9][0-9]$/) ? $2 : ""; in_guards = 0; next }
	in_guards && /^  [^ ]/ { names = names " " $0; next }
	in_guards { emit(); in_guards = 0 }
	id != "" && /^- \*\*Guards:\*\* / { names = substr($0, 15); in_guards = 1 }
	function emit(   n, i, t, list) {
		n = split(names, list, ",")
		for (i = 1; i <= n; i++) { t = list[i]; gsub(/[ \t]/, "", t); if (t != "") print id, t }
	}
	END { if (in_guards) emit() }' "$doc" | sort -u)
guarded=$( (echo "$tests" | awk 'NF { print $1 }'; echo "$model") | awk 'NF' | sort -u)

[ -z "$misplaced" ] || fail "Guards lines not right above a test or fuzz func:" $misplaced
unguarded=$(comm -23 <(echo "$rows") <(echo "$guarded"))
[ -z "$unguarded" ] || fail "invariants of $doc that no test guards:" $unguarded
unknown=$(comm -13 <(echo "$rows") <(echo "$guarded"))
[ -z "$unknown" ] || fail "guards that name no invariant of $doc:" $unknown
unmarked=$(comm -23 <(echo "$listed") <(echo "$tests"))
[ -z "$unmarked" ] || fail "$(printf 'in a Guards item, but not marked so in a test:\n%s' "$unmarked")"
unlisted=$(comm -13 <(echo "$listed") <(echo "$tests"))
[ -z "$unlisted" ] || fail "$(printf 'marked in a test, but not in its Guards item:\n%s' "$unlisted")"
exit $status
