package schema

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path"
	"strconv"
	"strings"
	"testing"
)

// The two allowlists scripts/check-migration-hygiene.sh consults beside
// frozen-edit-allowlist.txt (gf-xid finding 2g) are each pinned here to the
// Go fact they stand on, so the script can never sanction more than the
// binary carries: a rename row must be one the lineage reconciler
// fingerprints (upmergeMainFiles, v14UpmergeIgnoredFiles), and a prepared-DML
// row must name
// the file's current bytes and a file the fresh bundle overrides with direct
// SQL (cliCompatibleMigrationSQL).

// allowlistRows returns the non-comment, non-blank rows of a migrations/
// allowlist as whitespace-split fields, with their 1-based line numbers.
func allowlistRows(t *testing.T, name string) map[int][]string {
	t.Helper()
	data, err := os.ReadFile(path.Join("migrations", name))
	if err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	rows := map[int][]string{}
	for i, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		rows[i+1] = strings.Fields(line)
	}
	return rows
}

func isLowerHexSHA256(s string) bool {
	return len(s) == 64 && strings.Trim(s, "0123456789abcdef") == ""
}

// TestFrozenRenameAllowlistMatchesTheReconcilersRows pins
// migrations/frozen-rename-allowlist.txt to the reconciler's own maps: every
// row renames the file a cursor row was recorded under (its old number is the
// row) to the file that row maps to now — upmergeMainFiles for the main
// chain, v14UpmergeIgnoredFiles for the ignored one — the hash is the current
// bytes of the new file, the two names differ only by their number, and every
// reconciler row has exactly one up.sql row. A .down.sql row is accepted only
// beside the up.sql row of the same rename (cursors record up migrations
// only, so the reconciler has no row of its own for it). A rename the
// reconciler does not fingerprint is refused here before the script could
// ever sanction it.
func TestFrozenRenameAllowlistMatchesTheReconcilersRows(t *testing.T) {
	rows := allowlistRows(t, "frozen-rename-allowlist.txt")
	type chain struct {
		prefix string
		files  map[int]string
	}
	chains := map[string]chain{
		"main":    {"", upmergeMainFiles},
		"ignored": {"ignored/", v14UpmergeIgnoredFiles},
	}
	type key struct {
		chain   string
		version int
	}
	seenUp := map[key]string{}
	seenDown := map[key]string{}
	for lineNo, fields := range rows {
		if len(fields) < 4 {
			t.Fatalf("frozen-rename-allowlist.txt:%d: want <old> <new> <sha256> <justification>, got %q", lineNo, strings.Join(fields, " "))
		}
		oldPath, newPath, hash := fields[0], fields[1], fields[2]
		if !isLowerHexSHA256(hash) {
			t.Fatalf("frozen-rename-allowlist.txt:%d: %q is not a lowercase hex sha256", lineNo, hash)
		}
		chainName := "main"
		if strings.HasPrefix(oldPath, "ignored/") || strings.HasPrefix(newPath, "ignored/") {
			chainName = "ignored"
		}
		c := chains[chainName]
		oldName, okOld := strings.CutPrefix(oldPath, c.prefix)
		newName, okNew := strings.CutPrefix(newPath, c.prefix)
		if !okOld || !okNew || strings.Contains(oldName, "/") || strings.Contains(newName, "/") {
			t.Fatalf("frozen-rename-allowlist.txt:%d: a rename stays inside its chain, got %s -> %s", lineNo, oldPath, newPath)
		}
		version, err := strconv.Atoi(strings.SplitN(oldName, "_", 2)[0])
		if err != nil {
			t.Fatalf("frozen-rename-allowlist.txt:%d: old name %q does not start with a version number", lineNo, oldName)
		}
		wantUp, ok := c.files[version]
		if !ok {
			t.Errorf("frozen-rename-allowlist.txt:%d: %s cursor row %d is not one the reconciler maps", lineNo, chainName, version)
			continue
		}
		if oldSuffix, newSuffix := strings.SplitN(oldName, "_", 2)[1], strings.SplitN(newName, "_", 2)[1]; oldSuffix != newSuffix {
			t.Errorf("frozen-rename-allowlist.txt:%d: %s and %s differ beyond their number", lineNo, oldName, newName)
		}
		k := key{chainName, version}
		seen, want := seenUp, wantUp
		if strings.HasSuffix(newName, ".down.sql") {
			seen, want = seenDown, strings.TrimSuffix(wantUp, ".up.sql")+".down.sql"
		}
		if newName != want {
			t.Errorf("frozen-rename-allowlist.txt:%d: %s row %d renames to %s, the reconciler maps it to %s", lineNo, chainName, version, newName, want)
		}
		data, err := os.ReadFile(path.Join("migrations", newPath))
		if err != nil {
			t.Errorf("frozen-rename-allowlist.txt:%d: %s is not in the tree: %v", lineNo, newPath, err)
			continue
		}
		sum := sha256.Sum256(data)
		if current := hex.EncodeToString(sum[:]); current != hash {
			t.Errorf("frozen-rename-allowlist.txt:%d: hash %s is not the current bytes of %s (%s); a rename that also edits is never sanctioned", lineNo, hash, newPath, current)
		}
		if strings.HasSuffix(newName, ".up.sql") {
			src := mainSource
			if chainName == "ignored" {
				src = ignoredSource
			}
			if embedded := forkFileHash(t, src, newName); embedded != hash {
				t.Errorf("frozen-rename-allowlist.txt:%d: hash %s is not the embedded bytes of %s (%s)", lineNo, hash, newPath, embedded)
			}
		}
		if prev, dup := seen[k]; dup {
			t.Errorf("frozen-rename-allowlist.txt:%d: %s row %d is listed twice (%s and %s)", lineNo, chainName, version, prev, newName)
		}
		seen[k] = newName
	}
	for chainName, c := range chains {
		for version, file := range c.files {
			if _, ok := seenUp[key{chainName, version}]; !ok {
				t.Errorf("the reconciler maps %s row %d -> %s, which frozen-rename-allowlist.txt does not list", chainName, version, file)
			}
		}
	}
	for k, down := range seenDown {
		if _, ok := seenUp[k]; !ok {
			t.Errorf("frozen-rename-allowlist.txt lists %s for %s row %d without its up.sql row", down, k.chain, k.version)
		}
	}
}

// TestPreparedDMLAllowlistPinsAnOverriddenMigration pins
// migrations/prepared-dml-allowlist.txt to the two facts an entry asserts:
// the hash is the file's CURRENT bytes (so an edit re-trips check E until the
// entry is re-justified), and the fresh bundle substitutes direct SQL for the
// file (cliCompatibleMigrationSQL returns something other than the source
// text), which is why its prepared writes never reach `dolt sql`.
func TestPreparedDMLAllowlistPinsAnOverriddenMigration(t *testing.T) {
	rows := allowlistRows(t, "prepared-dml-allowlist.txt")
	if len(rows) == 0 {
		t.Fatal("prepared-dml-allowlist.txt lists nothing; 0072 is expected")
	}
	for lineNo, fields := range rows {
		if len(fields) < 3 {
			t.Fatalf("prepared-dml-allowlist.txt:%d: want <file> <sha256> <justification>, got %q", lineNo, strings.Join(fields, " "))
		}
		file, hash := fields[0], fields[1]
		if !isLowerHexSHA256(hash) {
			t.Fatalf("prepared-dml-allowlist.txt:%d: %q is not a lowercase hex sha256", lineNo, hash)
		}
		if strings.Contains(file, "/") {
			t.Fatalf("prepared-dml-allowlist.txt:%d: check E scans main-plane files only, got %s", lineNo, file)
		}
		data, err := mainSource.files.ReadFile(mainSource.dir + "/" + file)
		if err != nil {
			t.Fatalf("prepared-dml-allowlist.txt:%d: %s is not an embedded main migration: %v", lineNo, file, err)
		}
		if current := forkFileHash(t, mainSource, file); current != hash {
			t.Errorf("prepared-dml-allowlist.txt:%d: hash %s is not the current bytes of %s (%s); the exemption was written for other bytes", lineNo, hash, file, current)
		}
		if substituted := cliCompatibleMigrationSQL(file, string(data)); substituted == string(data) {
			t.Errorf("prepared-dml-allowlist.txt:%d: the fresh bundle does not override %s, so its prepared DML would reach dolt sql; the exemption does not hold", lineNo, file)
		}
	}
}
