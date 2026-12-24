# Verify exact 100% statement coverage from a Go coverprofile without %.1f%%
# rounding. Blocks are aggregated by file:range so merged multi-suite profiles
# count a block as covered whenever at least one suite executes it.

/^mode:/ || NF == 0 {
	next
}

NF != 3 || $2 !~ /^[0-9]+$/ || $3 !~ /^[0-9]+$/ {
	print "Error: malformed coverprofile line: " $0
	bad = 1
	exit 1
}

{
	stmts[$1] = $2 + 0
	hits[$1] += $3 + 0
}

END {
	if (bad) {
		exit 1
	}

	total = 0
	covered = 0
	uncovered = 0
	for (b in stmts) {
		total += stmts[b]
		if (hits[b] > 0) {
			covered += stmts[b]
		} else {
			uncovered += stmts[b]
			miss[b] = stmts[b]
		}
	}

	if (total == 0) {
		print "Error: coverprofile contains no statements (required: 100%)"
		exit 1
	}

	if (uncovered > 0) {
		printf "Error: statement coverage is %d/%d (%.4f%%) - %d uncovered statement(s) (required: 100%%):\n", \
			covered, total, (100.0 * covered / total), uncovered
		for (b in miss) {
			printf "  %s (%d stmts)\n", b, miss[b]
		}
		exit 1
	}
}
