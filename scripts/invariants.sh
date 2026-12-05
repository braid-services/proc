#!/usr/bin/env bash
# Checks docs/INVARIANTS.md against its guards. A guard is a line
# "// Guards I07." (several IDs comma-separated) right above a test or fuzz
# func in a *_test.go file, or right above a property of a *.qnt model: a
# val, def or temporal of the module, not one inside another. An ID is
# written one way: I01 to I09, then I10 and on. It fails, listing them,
# when no test guards an invariant (a "## I07 ..." section), a guard names
# none, an ID is written another way, two sections share an ID, a guard is
# not right above a test or property, a // comment of a test or model that
# looks like a guard does not read as one, or a section's Guards or Model
# item differs from the tests or properties marked for it. The files read
# are those git has or would add: none it ignores.
set -euo pipefail
cd "$(dirname "$0")/.."

doc=docs/INVARIANTS.md
status=0
fail() {
	echo "$@"
	status=1
}

# "TEST ID Test" for each test marked, "MODEL ID Property" for each property,
# "MISPLACED file:line" for each Guards line right above neither, and
# "MALFORMED file:line" for each comment that looks like a guard but does not
# read as one.
files() {
	git ls-files -z --cached --others --exclude-standard -- '*.go' '*.qnt' |
		while IFS= read -r -d '' f; do [ ! -e "$f" ] || printf './%s\0' "$f"; done
}
marked=$(files | xargs -0 awk '
	FNR == 1 { if (pending != "") print "MISPLACED", where; pending = ""; depth = 0 }
	{ at = depth } # how deep in braces a model line is: 1 is the module itself
	FILENAME ~ /\.qnt$/ { code = $0; gsub(/"[^"]*"/, "", code); sub(/\/\/.*/, "", code); depth += gsub(/\{/, "{", code) - gsub(/\}/, "}", code) }
	pending != "" {
		kind = ""
		if (FILENAME ~ /\.qnt$/) {
			if (at == 1 && match($0, /^[ \t]*(pure[ \t]+)?(val|def|temporal)[ \t]+[A-Za-z_][A-Za-z0-9_]*[ \t]*[:=]/)) {
				kind = "MODEL"
				name = substr($0, RSTART, RLENGTH)
				sub(/^[ \t]*(pure[ \t]+)?(val|def|temporal)[ \t]+/, "", name)
				sub(/[ \t]*[:=]$/, "", name)
			}
		} else if (FILENAME ~ /_test\.go$/ && match($0, /^func (Test|Fuzz)[A-Za-z0-9_]*\(/)) {
			kind = "TEST"
			name = substr($0, 6, RLENGTH - 6)
		}
		if (kind == "") {
			print "MISPLACED", where
		} else {
			n = split(pending, ids, " ")
			for (i = 1; i <= n; i++) print kind, ids[i], name
		}
		pending = ""
	}
	# A // comment of a test or a model that looks like a guard, in either
	# case, must read as one: one that starts with "guards" and a number, or
	# names an ID after "guards". Elsewhere only one that reads so is looked at.
	$0 !~ /^[ \t]*\/\/ Guards I[0-9]+(, I[0-9]+)*\.$/ {
		l = tolower($0)
		if (FILENAME ~ /(_test\.go|\.qnt)$/ && (l ~ /^[ \t]*\/\/[ \t]*guards?[: \t]*i?[0-9]/ || l ~ /^[ \t]*\/\/(.*[^a-z])?guards?[: \t]*i[0-9]/)) print "MALFORMED", FILENAME ":" FNR
		next
	}
	{
		where = FILENAME ":" FNR
		line = $0
		while (match(line, /I[0-9]+/)) {
			pending = pending " " substr(line, RSTART, RLENGTH)
			line = substr(line, RSTART + RLENGTH)
		}
	}
	END { if (pending != "") print "MISPLACED", where }' | sort -u)

misplaced=$(echo "$marked" | sed -n 's/^MISPLACED //p')
malformed=$(echo "$marked" | sed -n 's/^MALFORMED //p')
tests=$(echo "$marked" | awk '$1 == "TEST" { print $2, $3 }' | sort -u)
modeled=$(echo "$marked" | awk '$1 == "MODEL" { print $2, $3 }' | sort -u)
# "ID heading" for each section: a heading "## I" and a digit, whose ID is
# the I and the digits it starts with, whatever follows them.
headings=$(awk '/^## I[0-9]/ { match($2, /^I[0-9]+/); print substr($2, 1, RLENGTH), $2 }' "$doc")
rows=$(echo "$headings" | awk 'NF { print $1 }' | sort -u)
twice=$(echo "$headings" | awk 'NF { print $1 }' | sort | uniq -d)
# "ID Name" for each name in a section's "- **Guards:**" or "- **Model:**"
# item, which may wrap onto lines indented under it. In a Model item, words
# in parentheses and all after a colon are prose.
items() {
	awk -v item="$1" '
		/^## / { if (in_item) emit(); id = ""; if (match($2, /^I[0-9]+/)) id = substr($2, 1, RLENGTH); in_item = 0; next }
		in_item && /^  [^ ]/ { names = names " " $0; next }
		in_item { emit(); in_item = 0 }
		id != "" && index($0, "- **" item ":** ") == 1 { names = substr($0, length(item) + 9); in_item = 1 }
		function emit(   n, i, t, list) {
			if (item == "Model") { sub(/:.*/, "", names); gsub(/\([^)]*\)/, "", names) }
			n = split(names, list, ",")
			for (i = 1; i <= n; i++) {
				t = list[i]
				sub(/^[ \t]+/, "", t)
				if (item == "Model") { gsub(/[ \t]+/, " ", t); sub(/ $/, "", t) } else gsub(/[ \t]/, "", t)
				if (t != "") print id, t
			}
		}
		END { if (in_item) emit() }' "$doc" | sort -u
}
listed=$(items Guards)
models=$(items Model)
guarded=$( (echo "$tests"; echo "$modeled") | awk 'NF { print $1 }' | sort -u)
odd=$( (echo "$headings" | awk 'NF { print $2 }'; echo "$guarded") | awk 'NF && $1 !~ /^I(0[1-9]|[1-9][0-9]+)$/' | sort -u)

list() { fail "$(printf '%s\n%s' "$1" "$2")"; }
[ -z "$malformed" ] || list 'comments that look like a guard but do not read "// Guards I07." or "// Guards I07, I08.":' "$malformed"
[ -z "$odd" ] || list "IDs not written I01 to I09, then I10 and on:" "$odd"
[ -z "$twice" ] || list "IDs of $doc that two sections share:" "$twice"
[ -z "$misplaced" ] || list "Guards lines not right above a test or fuzz func in a *_test.go file, or a property of a *.qnt model:" "$misplaced"
unguarded=$(comm -23 <(echo "$rows") <(echo "$tests" | awk 'NF { print $1 }' | sort -u))
[ -z "$unguarded" ] || list "invariants of $doc that no test guards:" "$unguarded"
unknown=$(comm -13 <(echo "$rows") <(echo "$guarded"))
[ -z "$unknown" ] || list "guards that name no invariant of $doc:" "$unknown"
unmarked=$(comm -23 <(echo "$listed") <(echo "$tests"))
[ -z "$unmarked" ] || fail "$(printf 'in a Guards item, but not marked so in a test:\n%s' "$unmarked")"
unlisted=$(comm -13 <(echo "$listed") <(echo "$tests"))
[ -z "$unlisted" ] || fail "$(printf 'marked in a test, but not in its Guards item:\n%s' "$unlisted")"
unmodeled=$(comm -23 <(echo "$models") <(echo "$modeled"))
[ -z "$unmodeled" ] || fail "$(printf 'in a Model item, but not marked so in a model:\n%s' "$unmodeled")"
unnamed=$(comm -13 <(echo "$models") <(echo "$modeled"))
[ -z "$unnamed" ] || fail "$(printf 'marked in a model, but not in its Model item:\n%s' "$unnamed")"
exit $status
