package schema

import (
	"crypto/sha256"
	"encoding/hex"
	"sort"
	"strings"
)

// ContentHashSkew returns the migration versions that have a recorded content
// hash on BOTH sides but whose hashes DIFFER — i.e. two clones applied divergent
// content for the same migration version. That is the silent schema fork from
// gastownhall/beads#4259: two clones report the same MAX(version) yet ran
// different migration content, which only surfaces (cryptically) when a merge
// fails.
//
// Versions missing from either side, or carrying an empty/unknown (NULL) hash on
// either side, are ignored — only a definite hash-vs-hash mismatch counts. The
// result is sorted ascending. It is a pure comparison so any caller (a doctor
// check, a future pre-merge gate, either storage mode) can reuse it.
//
// Two hashes that are both sanctioned contents of the same migration file
// (its current bytes and a prior content registered in
// migrationPriorContentHashes, gf-4c9 row 1) are NOT skew: a clone that
// recorded the original bytes and a fresh init that applied the edited file
// ran the same migration on the same lineage.
func ContentHashSkew(local, remote map[int]string) []int {
	var skewed []int
	sanctioned := sanctionedMainContentHashes(true)
	for version, localHash := range local {
		remoteHash, ok := remote[version]
		if !ok || localHash == "" || remoteHash == "" {
			continue
		}
		if !contentHashesEquivalent(sanctioned, version, localHash, remoteHash) {
			skewed = append(skewed, version)
		}
	}
	sort.Ints(skewed)
	return skewed
}

// ContentHashesEquivalent reports whether two recorded content hashes for the
// same main-chain migration version are the SAME lineage: equal, or both
// sanctioned contents of that version's file (its current bytes and a prior
// content registered in migrationPriorContentHashes). It is the one
// equivalence every reader of a recorded hash pair must share — the skew check
// above, the smart migrate gate behind it, and the merge resolver
// (versioncontrolops.schemaMigrationsConflictsAreVintageOnly, gf-4c9 codex
// round 2): two clones that applied 0072 with the old and the new binary
// carry different row-72 hashes and must still merge. An empty hash on either
// side is unknown, not skew, and reads as equivalent here as it does in
// ContentHashSkew.
func ContentHashesEquivalent(version int, a, b string) bool {
	if a == "" || b == "" {
		return true
	}
	// The resolver's set leaves upstream's files out at the fork-numbered rows:
	// see sanctionedMainContentHashes.
	return contentHashesEquivalent(sanctionedMainContentHashes(false), version, a, b)
}

func contentHashesEquivalent(sanctioned map[int]map[string]bool, version int, a, b string) bool {
	return a == b || (sanctioned[version][a] && sanctioned[version][b])
}

// sanctionedMainContentHashes maps a main-chain version to the set of hashes
// this lineage accepts for it. Two sources:
//
//   - a file with a registered prior content: its current sha256 plus every
//     migrationPriorContentHashes entry, at the version the file carries;
//   - the v1.4.0 upmerge renumbering: the fork's files were recorded as rows
//     70-73 by every store of this lineage until the upmerge moved them to
//     0075-0078 and gave the numbers to upstream. So at each of 70-73 the
//     fork file's contents (current and prior) and upstream's file of that
//     number are all this lineage's. A clone still on the fork's numbering
//     and a remote already migrated differ on exactly these four rows; read
//     as skew, the smart gate told the clone its schema had forked
//     (smartForkSkew) when the right verdict is to adopt the remote.
//
// Versions with neither are absent (their only sanctioned hash is the current
// one, and ContentHashSkew's plain comparison covers it).
//
// upstreamAtForkRows selects the second source's last part. The skew check
// (ContentHashSkew, which only ever decides between "adopt the remote" and
// "stop and ask") passes true. The merge resolver's equivalence
// (ContentHashesEquivalent) passes false: there a match AUTO-RESOLVES a
// schema_migrations conflict to this side, and a conflict at rows 70-73
// between the fork's content and upstream's means two clones applied the two
// lineages from a common ancestor below them. That is an operator's decision,
// as it was before the upmerge; only the fork's own contents of one file are
// one lineage for the resolver.
func sanctionedMainContentHashes(upstreamAtForkRows bool) map[int]map[string]bool {
	out := map[int]map[string]bool{}
	add := func(version int, hashes ...string) {
		if out[version] == nil {
			out[version] = map[string]bool{}
		}
		for _, h := range hashes {
			out[version][h] = true
		}
	}
	fileHash := func(file string) (string, bool) {
		data, err := mainSource.files.ReadFile(mainSource.dir + "/" + file)
		if err != nil {
			return "", false
		}
		sum := sha256.Sum256(data)
		return hex.EncodeToString(sum[:]), true
	}
	for file, priors := range migrationPriorContentHashes {
		if strings.HasPrefix(file, "ignored/") {
			continue
		}
		version, err := parseVersion(file)
		if err != nil {
			continue
		}
		current, ok := fileHash(file)
		if !ok {
			continue
		}
		add(version, current)
		add(version, priors...)
	}
	upstreamAt := map[int]string{}
	for _, mf := range mainSource.list() {
		upstreamAt[mf.version] = mf.name
	}
	for row, forkFile := range upmergeMainFiles {
		if current, ok := fileHash(forkFile); ok {
			add(row, current)
		}
		add(row, migrationPriorContentHashes[forkFile]...)
		if name, ok := upstreamAt[row]; ok && upstreamAtForkRows {
			if current, ok := fileHash(name); ok {
				add(row, current)
			}
		}
	}
	return out
}
