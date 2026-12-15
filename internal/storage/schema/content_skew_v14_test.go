package schema

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
)

// The v1.4.0 upmerge gave main 0070-0073 back to upstream and moved the
// fork's files to 0075-0078. Until a store is migrated by a binary that
// carries the upmerge, its cursor rows 70-73 record the fork's files; after
// it, the same rows record upstream's. A clone still on the fork's numbering
// and a remote already migrated therefore differ on exactly these four rows,
// and both are this lineage: the comparison every reader of a recorded hash
// pair shares must not call that a schema fork.

// forkRows70to73Hashes is what a store of this lineage recorded at rows
// 70-73 before the upmerge: the fork files' current bytes.
func forkRows70to73Hashes(t *testing.T) map[int]string {
	t.Helper()
	out := map[int]string{}
	for row, file := range upmergeMainFiles {
		out[row] = forkFileHash(t, mainSource, file)
	}
	return out
}

// upstreamRows70to73Hashes is what a migrated store records at rows 70-73:
// the bytes of the file that carries each number now, which must be
// upstream's (none of the fork's own).
func upstreamRows70to73Hashes(t *testing.T) map[int]string {
	t.Helper()
	fork := map[string]bool{}
	for _, file := range upmergeMainFiles {
		fork[file] = true
	}
	out := map[int]string{}
	for _, mf := range mainSource.list() {
		if mf.version < 70 || mf.version > 73 {
			continue
		}
		if fork[mf.name] {
			t.Fatalf("%s still carries number %04d; the fork's files were to move above upstream's range", mf.name, mf.version)
		}
		out[mf.version] = forkFileHash(t, mainSource, mf.name)
	}
	if len(out) != 4 {
		t.Fatalf("found %d upstream files at 0070-0073, want 4", len(out))
	}
	return out
}

// TestContentHashSkewAcceptsForkRows70to73AgainstUpstreams: the fork's
// numbering on one side and the migrated numbering on the other is no skew,
// in either direction and row by row for every reader of a hash pair.
func TestContentHashSkewAcceptsForkRows70to73AgainstUpstreams(t *testing.T) {
	fork, upstream := forkRows70to73Hashes(t), upstreamRows70to73Hashes(t)
	for row := 70; row <= 73; row++ {
		if fork[row] == upstream[row] {
			t.Fatalf("row %d: the fork's file and upstream's hash the same; the pair records nothing", row)
		}
	}
	if got := ContentHashSkew(fork, upstream); len(got) != 0 {
		t.Fatalf("ContentHashSkew(fork rows 70-73, upstream rows 70-73) = %v, want no skew", got)
	}
	if got := ContentHashSkew(upstream, fork); len(got) != 0 {
		t.Fatalf("ContentHashSkew(upstream rows 70-73, fork rows 70-73) = %v, want no skew", got)
	}
	for row := 70; row <= 73; row++ {
		// The merge resolver's equivalence is narrower on purpose: a match
		// there auto-resolves a schema_migrations conflict, and a conflict
		// between the fork's content and upstream's at one of these rows is
		// an operator's decision (two clones applied the two lineages from a
		// common ancestor below them).
		if ContentHashesEquivalent(row, fork[row], upstream[row]) {
			t.Errorf("ContentHashesEquivalent(%d, fork, upstream) = true; the merge resolver must not auto-resolve the two lineages' contents", row)
		}
	}
	// A store that recorded row 72 against an earlier text of the fork's
	// add_comment_external_ref file is the same lineage against a migrated
	// remote too.
	for _, prior := range migrationPriorContentHashes[upmergeMainFiles[72]] {
		local := map[int]string{70: fork[70], 71: fork[71], 72: prior, 73: fork[73]}
		if got := ContentHashSkew(local, upstream); len(got) != 0 {
			t.Errorf("ContentHashSkew(fork rows with prior %.8s at 72, upstream rows) = %v, want no skew", prior, got)
		}
	}
}

// TestContentHashSkewStillRefusesForeignContentAtForkRows is the control: the
// equivalence is per row and per registered content. A hash this lineage
// never shipped at row 71 is skew against either numbering, and one row's
// content is not sanctioned at another row.
func TestContentHashSkewStillRefusesForeignContentAtForkRows(t *testing.T) {
	fork, upstream := forkRows70to73Hashes(t), upstreamRows70to73Hashes(t)
	foreign := strings.Repeat("ab", 32)
	for name, remote := range map[string]map[int]string{"upstream's numbering": upstream, "the fork's numbering": fork} {
		local := map[int]string{70: fork[70], 71: foreign, 72: fork[72], 73: fork[73]}
		if got := ContentHashSkew(local, remote); !reflect.DeepEqual(got, []int{71}) {
			t.Errorf("ContentHashSkew(foreign content at row 71, %s) = %v, want [71]", name, got)
		}
		if got := ContentHashSkew(remote, local); !reflect.DeepEqual(got, []int{71}) {
			t.Errorf("ContentHashSkew(%s, foreign content at row 71) = %v, want [71]", name, got)
		}
	}
	// Row 70's fork content recorded at row 71 against upstream's row 71.
	if got := ContentHashSkew(map[int]string{71: fork[70]}, map[int]string{71: upstream[71]}); !reflect.DeepEqual(got, []int{71}) {
		t.Errorf("ContentHashSkew(row 70's fork content at row 71, upstream's 71) = %v, want [71]: the sanction is per row", got)
	}
	// Outside 70-73 nothing changed: two different hashes are skew.
	if got := ContentHashSkew(map[int]string{69: fork[70]}, map[int]string{69: upstream[70]}); !reflect.DeepEqual(got, []int{69}) {
		t.Errorf("ContentHashSkew at row 69 = %v, want [69]: the pair is sanctioned for rows 70-73 only", got)
	}
}

// TestSmartGateRoutesAForkNumberedCloneToAdoptAMigratedRemote is the same
// equivalence at the smart router: a clone at the fork's v73 whose cached
// remote ref is already at this binary's latest is told to ADOPT the remote
// (the remote is ahead and nothing forked), not that its schema has forked.
func TestSmartGateRoutesAForkNumberedCloneToAdoptAMigratedRemote(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	defer db.Close()

	latest := LatestVersion()
	local := map[int]string{66: "h66"}
	for row, hash := range forkRows70to73Hashes(t) {
		local[row] = hash
	}
	remote := map[int]string{66: "h66"}
	for _, mf := range mainSource.list() {
		if mf.version > 66 {
			remote[mf.version] = forkFileHash(t, mainSource, mf.name)
		}
	}
	expectSmartRemoteRead(mock, local, remote)

	decision, skew, ref, atLatest := routeSmartGate(context.Background(), db, 73, latest, "", nil)
	if decision == smartForkSkew || len(skew) != 0 {
		t.Fatalf("decision = %v with skew %v; a fork-numbered clone against a migrated remote is not a schema fork", decision, skew)
	}
	if decision != smartAdopt {
		t.Fatalf("decision = %v, want the adopt verdict (%v): the remote is ahead and no ancestry callback is wired", decision, smartAdopt)
	}
	if !atLatest {
		t.Error("atLatest = false, want true: the remote's max version is this binary's latest")
	}
	if ref != "remotes/"+smartGateDefaultRemote+"/main" {
		t.Errorf("ref = %q, want the cached default remote ref", ref)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}
