package schema

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/steveyegge/beads/internal/storage/dberrors"
)

// Fork-lineage cursor reconciliation (bd-dn6).
//
// Before the v1.1.0-rc.1 upstream merge, the fork shipped four main-chain
// migrations as 0051-0054 (create_linear_label_snapshots,
// linear_snapshots_dolt_ignore, add_comment_external_ref, create_attachments)
// and two ignored-chain migrations as 0010-0011 (create_linear_issue_snapshots,
// create_linear_project_snapshots). Upstream v1.1.0-rc.1 ships different
// migrations under the same numbers: main 0051-0053 (drop_aux_id_defaults,
// add_date_indexes, repair_rig_wisps) and ignored 0010
// (drop_wisp_id_defaults). The fork files were renumbered byte-identically to
// main 0070-0073 and ignored 0020-0021 (renumbered again to ignored 0025-0026
// by the 2026-08 upmerge, and a third time, to main 0075-0078 and ignored
// 0032-0033, by the v1.4.0 upmerge — see both blocks below).
//
// Databases migrated by a pre-merge fork binary record MAX(version)=54 (main)
// and MAX(version)=11 (ignored) with fork semantics. Because the cursors are
// MAX-based, this binary would otherwise treat upstream's 0051-0053 and
// ignored 0010 as already applied and silently skip their DDL — leaving the
// database without the date indexes, aux-id default drops, and rig-wisp
// repair while claiming the same version as databases that have them.
//
// The reconciliation verifies the fork DDL is actually present (column-by-
// column INFORMATION_SCHEMA probes, plus content-hash cross-checks where the
// cursor recorded hashes) and then deletes the fork's cursor rows (main
// 51-54, ignored 10-11). That demotes the cursors to 50/9, so the same
// migration pass applies upstream 0051-0053 / ignored 0010 for real and
// re-runs the renumbered fork migrations as guarded no-ops (CREATE TABLE IF
// NOT EXISTS / INFORMATION_SCHEMA-guarded ALTERs / REPLACE INTO), re-recording
// them at 0070-0073 / 0020-0021 with correct content hashes. After one pass
// the cursor state is indistinguishable from a database that migrated through
// the merged lineage from scratch, and this reconciliation never fires again
// (the trigger rows 54/11 no longer exist).
const (
	forkPreMergeMainMax    = 54
	forkPreMergeIgnoredMax = 11
)

// forkRenumberedMainFiles maps each pre-merge fork main-chain cursor row to
// the renumbered migration file carrying the byte-identical content that row
// was recorded against.
var forkRenumberedMainFiles = map[int]string{
	51: "0075_create_linear_label_snapshots.up.sql",
	52: "0076_linear_snapshots_dolt_ignore.up.sql",
	53: "0077_add_comment_external_ref.up.sql",
	54: "0078_create_attachments.up.sql",
}

// forkRenumberedIgnoredFiles is the ignored-chain equivalent of
// forkRenumberedMainFiles. The 2026-08 upmerge renumbered the fork ignored
// files a second time (0020-0021 → 0025-0026) and the v1.4.0 upmerge a third
// (→ 0032-0033, see both reconciliations below); the content stays
// byte-identical, so the pre-merge rows 10-11 are still verified against the
// same bytes under the new names.
var forkRenumberedIgnoredFiles = map[int]string{
	10: "0032_create_linear_issue_snapshots.up.sql",
	11: "0033_create_linear_project_snapshots.up.sql",
}

// ---- 2026-08 upstream-main upmerge reconciliation ----
//
// The 2026-08 upmerge brings upstream main's migrations 0056-0065 and ignored
// 0014-0024 into a lineage whose databases already recorded the fork's
// migrations at main 0070-0073 and ignored 0020-0022 (the pre-upmerge fork
// numbers for create_linear_issue_snapshots, create_linear_project_snapshots
// and add_wisp_comment_external_ref — renumbered by this upmerge to ignored
// 0025-0027 because upstream now owns 0020-0022). Because the cursors are
// MAX-based, such a database (main MAX=73, ignored MAX=22) would silently
// skip every upstream migration numbered below its cursor — leaving it
// without storage_class, provenance_events, the events journal, the
// lease granted_node column and the rest, while claiming a version at or
// above databases that have them.
//
// Same cure as bd-dn6 above: verify that the DDL the fork rows recorded is
// actually present (content-hash cross-checks where recorded), then delete
// the fork cursor rows. Main drops to 55, so the same pass applies upstream
// 0056-0065 for real and re-runs the fork's guarded 0070-0073, re-recording
// them; ignored drops to 13, so the pass applies upstream 0014-0024 and the
// renumbered fork 0025-0027. After one pass the cursor state is
// indistinguishable from a database that migrated through the merged lineage
// from scratch, and the triggers (a fork row coexisting with the absence of
// upstream's 0056 / 0014 row) never fire again.

// upmergeRenumberedIgnoredFiles maps each pre-upmerge fork ignored cursor row
// to the renumbered migration file carrying the byte-identical content that
// row was recorded against.
var upmergeRenumberedIgnoredFiles = map[int]string{
	20: "0032_create_linear_issue_snapshots.up.sql",
	21: "0033_create_linear_project_snapshots.up.sql",
	22: "0034_add_wisp_comment_external_ref.up.sql",
}

// upmergeMainFiles maps the fork main-chain rows 70-73 to the files that
// carry their content (0075-0078 since the v1.4.0 upmerge; the bytes are
// unchanged), for hash verification before the rows are deleted and
// re-recorded. Both the 2026-08 and the v1.4.0 main reconciliations verify
// against it: the two shapes record the same fork content under the same
// four numbers and differ only in which upstream rows stand beside them.
var upmergeMainFiles = map[int]string{
	70: "0075_create_linear_label_snapshots.up.sql",
	71: "0076_linear_snapshots_dolt_ignore.up.sql",
	72: "0077_add_comment_external_ref.up.sql",
	73: "0078_create_attachments.up.sql",
}

// ---- upstream v1.4.0 upmerge reconciliation ----
//
// Upstream v1.4.0 owns main 0067-0074 (versioned beads schema, attribution
// status, the issue_versions datetime widening, participation generation,
// the removed restriction, epoch-minted addresses, arrival_seq, id
// tombstones) and ignored 0025-0031 (events journal actor, the dep-rekey
// marker, three wisps columns, wisp id tombstones, the pre-flip events
// restore). This lineage's databases recorded the fork's migrations at main
// 0070-0073 and ignored 0025-0027, with upstream v1.3.1's ignored 0025/0026
// renumbered behind them as 0028/0029. So main 70-73 and ignored 25-29 name
// different migrations in the two lineages, and a MAX-based cursor at main 73
// / ignored 29 would skip upstream's main 0067-0073 and ignored 0027-0029
// while claiming a version above databases that have them.
//
// The v1.4.0 upmerge gives every number back to upstream: the fork's files
// move, byte for byte, to main 0075-0078 and ignored 0032-0034, and
// upstream's ignored 0025/0026 return to their own numbers (the 0028/0029
// copies are gone; the bytes are the same). Same cure as the two chains
// above: verify what the fork rows recorded, then delete them.
//
//   - Main: row 73 with row 56 present (the 2026-08 upmerge has run) and row
//     67 absent. Upstream's series records 0067 before it can record 0073,
//     and a pass cut short records prefixes only, so 73 without 67 is this
//     lineage's create_attachments. Rows 70-73 are deleted, the cursor drops
//     to 66, and the same pass applies upstream 0067-0074 for real and
//     re-runs the fork's guarded files at 0075-0078.
//   - Ignored: row 27 while wisps.current_revision is absent. Upstream's
//     ignored 0027 adds that column, so a recorded row 27 without it is the
//     fork's add_wisp_comment_external_ref. Rows 25..MAX (27 on a store an
//     older fork build left, 29 on one the v1.3.1 build opened) are deleted
//     and the pass runs 0025-0034; every file in that range guards its own
//     DDL, as upstream's own floor replay already requires of them.
//
// The ignored chain is clone-local and is fingerprinted on its own: a clone
// that PULLS a main chain another clone already migrated arrives with main
// rows 1-78 (no main fingerprint) and its own ignored cursor still in the
// fork's numbering, and must still run upstream's ignored 0027-0031.

// v14UpmergeIgnoredFiles maps the fork-numbered ignored cursor rows 25-29 to
// the files that carry the content each row was recorded against: the fork's
// three (now 0032-0034) and upstream v1.3.1's two (back at 0025/0026).
var v14UpmergeIgnoredFiles = map[int]string{
	25: "0032_create_linear_issue_snapshots.up.sql",
	26: "0033_create_linear_project_snapshots.up.sql",
	27: "0034_add_wisp_comment_external_ref.up.sql",
	28: "0025_add_events_journal_actor.up.sql",
	29: "0026_dep_rekey_dedup_marker.up.sql",
}

// v14UpmergeScheme names the v1.4.0 renumbering in a ForkLineageReport.
const v14UpmergeScheme = "v1.4.0 upmerge"

// v14ForkIgnoredMin and v14ForkIgnoredMax bound the recorded MAX(version) of
// a fork-numbered ignored cursor: 27 is the fork's last own file, 29 the
// renumbered copy of upstream v1.3.1's last.
const (
	v14ForkIgnoredMin = 27
	v14ForkIgnoredMax = 29
)

// migrationPriorContentHashes lists, per migration file, the sha256 of every
// EARLIER byte content this lineage shipped under the same version. Shipped
// migrations are frozen (scripts/check-migration-hygiene.sh check C) because a
// cursor row records the content hash it applied; the one sanctioned reason
// to edit a shipped file in place is a statement that fails before any later
// migration could fix it forward — add_comment_external_ref's wisp ALTERs on a
// clone that has no wisp_comments yet (gf-4c9 row 1). A cursor row recorded against a prior
// content is still this binary's own lineage: verifyForkCursorHashes accepts
// it, and migrations/frozen-edit-allowlist.txt names the same (file, hash)
// pair for the hygiene check. TestFrozenEditAllowlistMatchesPriorContentHashes
// keeps the two in step.
var migrationPriorContentHashes = map[string][]string{
	// The file is upstream's again, byte for byte (the v1.4.0 upmerge). From
	// 2026-08-30 until then this lineage shipped it with one comment line
	// changed, naming the ignored-series twin by the number the fork then
	// gave it (ignored/0028; it is back at upstream's ignored/0025). Every
	// store that ran 0066 under a fork build of that period recorded the
	// edited bytes' hash as row 66, and it stays this lineage's (gf-jr0
	// finding 2a registered the pair the other way round, when the edited
	// bytes were the current ones). 0066 is the only upstream file this
	// lineage ever edited; with it restored, no upstream migration file
	// differs here.
	"0066_add_events_journal_actor.up.sql": {"4fcb31077205ecb9c6e6fa2890aa2b4cf9dabf96cd0498ecac1c7a6d97a651c7"},
	// Every text this file has had, oldest first (gf-pu2 finding 2d: the
	// registry holds the whole lineage, so a store that applied any of them
	// opens without a skew refusal and runs no migration). The file was
	// numbered 0072 until the v1.4.0 upmerge moved it to 0077:
	//  - cc12cfba…: the fork's duplicate-numbered 0024, the first shipping
	//    of these statements;
	//  - ef072196…: the fork's 0053 and the renumbered 0072 before gf-4c9
	//    (COLUMNS-only probes on the three wisp statements), recorded as
	//    row 72 by every store that migrated through the fork lineage
	//    before 2026-10-12;
	//  - 0425363f…: the gf-4c9 row-1 bytes (the wisp statements guarded on
	//    the table's existence), before the updated_at backfill.
	"0077_add_comment_external_ref.up.sql": {
		"cc12cfba4fcd5e51d6059dafe58056ecc155f188f576258189e95515645e8c8b",
		"ef072196333301e0fa50a0d6eac9f23f529da8e04b5586d96c753a37da0d78c2",
		"0425363f7ff7adbae17329fa32d9ac533eeecb986a3aa1284d26dcf021161066",
	},
}

// migrationContentHashMatches reports whether recorded is the sha256 of the
// embedded file's current bytes or of a prior content this lineage shipped
// under the same name (migrationPriorContentHashes).
func migrationContentHashMatches(file, current, recorded string) bool {
	if recorded == current {
		return true
	}
	for _, prior := range migrationPriorContentHashes[file] {
		if recorded == prior {
			return true
		}
	}
	return false
}

// ---- upstream v1.4.0 upmerge planners ----
//
// (The upstream-1.3.1 ignored-base reconciliation that stood here until the
// v1.4.0 upmerge is gone with the renumbering it compensated for: upstream's
// ignored 0025/0026 are back at their own numbers, so a store whose rows 25/26
// carry upstream's hashes is simply correct and resumes at 0027.)

// hasPreV14MainCursor reports the fork-numbered main cursor the v1.4.0
// upmerge reconciles: row 73 (the fork's create_attachments) beside row 56
// (the 2026-08 upmerge has run) and without row 67 (upstream's
// add_versioned_beads_schema). Upstream's series records 0067 before it can
// record 0073 and a pass cut short records prefixes only — it can leave 67
// without 73, never 73 without 67. Row 56 keeps this fingerprint and the
// 2026-08 one (73 without 56) mutually exclusive.
func hasPreV14MainCursor(ctx context.Context, db DBConn) (bool, error) {
	has73, err := cursorRowExists(ctx, db, mainSource.cursorTable, 73)
	if err != nil || !has73 {
		return false, err
	}
	has56, err := cursorRowExists(ctx, db, mainSource.cursorTable, 56)
	if err != nil || !has56 {
		return false, err
	}
	has67, err := cursorRowExists(ctx, db, mainSource.cursorTable, 67)
	return !has67, err
}

func planV14UpmergeMainCursor(ctx context.Context, db DBConn) (*cursorRewrite, error) {
	preV14, err := hasPreV14MainCursor(ctx, db)
	if err != nil || !preV14 {
		return nil, err
	}

	current, err := cursorMaxVersion(ctx, db, mainSource.cursorTable)
	if err != nil {
		return nil, err
	}
	if current != 73 {
		return nil, fmt.Errorf(
			"schema_migrations has fork row 73 without upstream row 67 but MAX(version)=%d; cursor state is neither the fork's v73 (MAX=73) nor merged-lineage (row 67 present) — %w",
			current, errRefusedRewrite)
	}

	// The same four effects the 2026-08 chain verifies: the fork DDL recorded
	// under 70-73 must be present before the rows that say so are deleted.
	for _, p := range upmergeMainEffectProbes(ctx, db) {
		ok, err := p.ok()
		if err != nil {
			return nil, fmt.Errorf("verifying pre-v1.4.0 lineage (%s): %w", p.desc, err)
		}
		if !ok {
			return nil, fmt.Errorf(
				"schema_migrations records fork migrations 70-73 but %s is missing; schema does not match the recorded cursor — %w",
				p.desc, errRefusedRewrite)
		}
	}

	if err := verifyForkCursorHashes(ctx, db, mainSource, upmergeMainFiles); err != nil {
		return nil, err
	}
	return &cursorRewrite{desc: "pre-v1.4.0 main cursor", table: mainSource.cursorTable, lo: 70, hi: 73}, nil
}

func hasPreV14IgnoredCursor(ctx context.Context, db DBConn) (bool, error) {
	return hasPreV14IgnoredCursorFrom(ctx, db, ignoredSource)
}

// hasPreV14IgnoredCursorFrom reports the fork-numbered ignored cursor: row 27
// recorded while wisps exists without current_revision. Upstream's ignored
// 0027 adds that column, so on upstream's numbering the row cannot stand
// without it; on the fork's, row 27 is add_wisp_comment_external_ref and the
// column has never been added. A clone whose wisps table is missing
// altogether is not this shape: the cursor-reality check reads its cursor as
// 0 and the pass replays the whole series by itself.
func hasPreV14IgnoredCursorFrom(ctx context.Context, db DBConn, src migrationSource) (bool, error) {
	has27, err := cursorRowExists(ctx, db, src.cursorTable, 27)
	if err != nil || !has27 {
		return false, err
	}
	hasWisps, err := tableExists(ctx, db, "wisps")
	if err != nil || !hasWisps {
		return false, err
	}
	hasRevision, err := columnExists(ctx, db, "wisps", "current_revision")
	return !hasRevision, err
}

func planV14UpmergeIgnoredCursor(ctx context.Context, db DBConn) (*cursorRewrite, error) {
	return planV14UpmergeIgnoredCursorFrom(ctx, db, ignoredSource)
}

func planV14UpmergeIgnoredCursorFrom(ctx context.Context, db DBConn, src migrationSource) (*cursorRewrite, error) {
	preV14, err := hasPreV14IgnoredCursorFrom(ctx, db, src)
	if err != nil || !preV14 {
		return nil, err
	}

	// The recorded MAX, not currentVersion's healed reading: on this shape
	// wisp_id_tombstones (upstream ignored 0030) is absent and the reality
	// check floors the reading. See cursorMaxVersion.
	current, err := cursorMaxVersion(ctx, db, src.cursorTable)
	if err != nil {
		return nil, err
	}
	if current < v14ForkIgnoredMin || current > v14ForkIgnoredMax {
		return nil, fmt.Errorf(
			"ignored_schema_migrations has row 27 without wisps.current_revision but MAX(version)=%d; cursor state is neither the fork's numbering (MAX %d-%d) nor merged-lineage (upstream ignored 0027 applied) — %w",
			current, v14ForkIgnoredMin, v14ForkIgnoredMax, errRefusedRewrite)
	}

	// No effect probes on this chain: every file the rewrite makes pending
	// (0025-0034) guards its own DDL, so a clone-local table lost out of band
	// is re-created by the re-run rather than refused here. The recorded
	// content hashes are still cross-checked — a row recorded against bytes
	// this binary has never seen is not this lineage's.
	if err := verifyForkCursorHashes(ctx, db, src, v14UpmergeIgnoredFiles); err != nil {
		return nil, err
	}
	return &cursorRewrite{desc: "pre-v1.4.0 ignored cursor", table: ignoredSource.cursorTable, lo: 25, hi: current}, nil
}

// cursorRewrite is one verified fork-cursor rewrite. The reconcile pass is
// split into a planning half that only READS (every fingerprint probe, every
// schema probe and every content-hash cross-check, for every chain) and an
// apply half that only WRITES, so a refusal on any chain happens before the
// first DELETE and leaves the working set exactly as it was found. Before the
// split the upmerge main DELETE (rows 70-73) ran before the ignored chain was
// even probed; when the ignored chain then refused, that DELETE stayed in the
// working set uncommitted (HEAD intact, dolt_status dirty) and the previous
// binary read the store as "row 54 but MAX=55" until an operator ran
// DOLT_CHECKOUT('schema_migrations') — boomtown's 2026-09-11 write outage
// (gp-w0nu).
type cursorRewrite struct {
	// desc names the chain in errors.
	desc string
	// prepare is a write that must precede the DELETE and is only safe once
	// every chain has verified: the bd-dn6 pre-squash issues column-drift
	// repair. nil for the other chains.
	prepare func(ctx context.Context, db DBConn) error
	table   string
	lo, hi  int
}

// deleteRows is the rewrite itself: the cursor rows the chain verified, gone
// in one statement. It is only ever issued inside the transaction
// applyForkLineageRewrites opens over every planned chain.
func (r cursorRewrite) deleteRows(ctx context.Context, db DBConn) error {
	//nolint:gosec // G202: r.table is one of the two hardcoded cursor table names.
	if _, err := db.ExecContext(ctx,
		"DELETE FROM "+r.table+" WHERE version BETWEEN ? AND ?", r.lo, r.hi); err != nil {
		return fmt.Errorf("rewriting %s: %w", r.desc, err)
	}
	return nil
}

// cursorMaxVersion reads the cursor table's recorded MAX(version): the number
// every refusal text in this file compares against.
//
// It deliberately bypasses migrationSource.currentVersion. currentVersion
// heals a cursor whose clone-local sentinel effects are absent by reading it
// as 0 (gh 5033), and on exactly the shapes reconciled here a sentinel is
// legitimately absent: a pre-upmerge ignored chain (1-13, 20-22) never ran
// upstream ignored 0016, so leases.granted_node is missing and the cursor
// reads as 0 while MAX(version) on the wire is 22. Comparing the fingerprint
// precondition against the healed reading refused every pre-upmerge store
// with "row 22 without row 14 but MAX(version)=0" (boomtown, 2026-09-11,
// gp-w0nu). The heal is right for the migration pass, which re-runs the
// re-runnable series from that reading; the fingerprint check needs the
// number the cursor actually records. A missing table reads as 0 — callers
// probe a fingerprint row first, so this never issues the first (poisoning,
// be-bv7x) statement against an absent table.
func cursorMaxVersion(ctx context.Context, db DBConn, table string) (int, error) {
	var current int
	//nolint:gosec // G202: table is one of the two hardcoded cursor table names.
	err := db.QueryRowContext(ctx, "SELECT COALESCE(MAX(version), 0) FROM "+table).Scan(&current)
	if err != nil {
		if dberrors.IsTableNotExist(err) {
			return 0, nil
		}
		return 0, fmt.Errorf("reading %s MAX(version): %w", table, err)
	}
	return current, nil
}

type lineageEffectProbe struct {
	desc string
	ok   func() (bool, error)
}

func hasPreUpmergeMainCursor(ctx context.Context, db DBConn) (bool, error) {
	// Row 73 (fork create_attachments) without row 56 (upstream
	// add_comments_keyset_index) is the pre-upmerge fingerprint: any database
	// that migrated through the merged lineage records 0056 before it can
	// record 0073, and a crash mid-pass records prefixes only — it can leave
	// 56 without 73, never 73 without 56.
	has73, err := cursorRowExists(ctx, db, mainSource.cursorTable, 73)
	if err != nil || !has73 {
		return false, err
	}
	has56, err := cursorRowExists(ctx, db, mainSource.cursorTable, 56)
	return !has56, err
}

func upmergeMainEffectProbes(ctx context.Context, db DBConn) []lineageEffectProbe {
	// Verify the fork DDL recorded under 70-73 actually ran here before
	// deleting the rows that say it did. 0071 (dolt_ignore registration) has
	// no INFORMATION_SCHEMA footprint; its re-run is a pair of idempotent
	// REPLACE INTOs, so it needs no verification.
	return []lineageEffectProbe{
		{"table linear_label_snapshots (fork 0070)", func() (bool, error) { return tableExists(ctx, db, "linear_label_snapshots") }},
		{"column comments.external_ref (fork 0072)", func() (bool, error) { return columnExists(ctx, db, "comments", "external_ref") }},
		{"column comments.updated_at (fork 0072)", func() (bool, error) { return columnExists(ctx, db, "comments", "updated_at") }},
		{"table attachments (fork 0073)", func() (bool, error) { return tableExists(ctx, db, "attachments") }},
	}
}

func planUpmergeMainCursor(ctx context.Context, db DBConn) (*cursorRewrite, error) {
	preUpmerge, err := hasPreUpmergeMainCursor(ctx, db)
	if err != nil || !preUpmerge {
		return nil, err
	}

	current, err := cursorMaxVersion(ctx, db, mainSource.cursorTable)
	if err != nil {
		return nil, err
	}
	if current != 73 {
		return nil, fmt.Errorf(
			"schema_migrations has pre-upmerge row 73 without row 56 but MAX(version)=%d; cursor state is neither pre-upmerge (MAX=73) nor merged-lineage (row 56 present) — %w",
			current, errRefusedRewrite)
	}

	for _, p := range upmergeMainEffectProbes(ctx, db) {
		ok, err := p.ok()
		if err != nil {
			return nil, fmt.Errorf("verifying pre-upmerge lineage (%s): %w", p.desc, err)
		}
		if !ok {
			return nil, fmt.Errorf(
				"schema_migrations records fork migrations 70-73 but %s is missing; schema does not match the recorded cursor — %w",
				p.desc, errRefusedRewrite)
		}
	}

	if err := verifyForkCursorHashes(ctx, db, mainSource, upmergeMainFiles); err != nil {
		return nil, err
	}
	return &cursorRewrite{desc: "pre-upmerge main cursor", table: mainSource.cursorTable, lo: 70, hi: 73}, nil
}

func hasPreUpmergeIgnoredCursor(ctx context.Context, db DBConn) (bool, error) {
	return hasPreUpmergeIgnoredCursorFrom(ctx, db, ignoredSource)
}

func hasPreUpmergeIgnoredCursorFrom(ctx context.Context, db DBConn, src migrationSource) (bool, error) {
	// Row 22 (fork add_wisp_comment_external_ref) without row 14 (upstream
	// add_wisp_comments_keyset_index) is the pre-upmerge ignored fingerprint,
	// by the same prefix argument as the main chain: the merged series
	// records 14 before anything can record 22.
	has22, err := cursorRowExists(ctx, db, src.cursorTable, 22)
	if err != nil || !has22 {
		return false, err
	}
	has14, err := cursorRowExists(ctx, db, src.cursorTable, 14)
	return !has14, err
}

func upmergeIgnoredEffectProbes(ctx context.Context, db DBConn) []lineageEffectProbe {
	return []lineageEffectProbe{
		{"table linear_issue_snapshots (fork ignored 0020)", func() (bool, error) { return tableExists(ctx, db, "linear_issue_snapshots") }},
		{"table linear_project_snapshots (fork ignored 0021)", func() (bool, error) { return tableExists(ctx, db, "linear_project_snapshots") }},
		{"column wisp_comments.external_ref (fork ignored 0022)", func() (bool, error) { return columnExists(ctx, db, "wisp_comments", "external_ref") }},
	}
}

func planUpmergeIgnoredCursor(ctx context.Context, db DBConn) (*cursorRewrite, error) {
	return planUpmergeIgnoredCursorFrom(ctx, db, ignoredSource)
}

func planUpmergeIgnoredCursorFrom(ctx context.Context, db DBConn, src migrationSource) (*cursorRewrite, error) {
	preUpmerge, err := hasPreUpmergeIgnoredCursorFrom(ctx, db, src)
	if err != nil || !preUpmerge {
		return nil, err
	}

	// The recorded MAX, not currentVersion's healed reading: on this shape
	// leases.granted_node (upstream ignored 0016) is legitimately absent and
	// the reality check reads the cursor as 0. See cursorMaxVersion.
	current, err := cursorMaxVersion(ctx, db, src.cursorTable)
	if err != nil {
		return nil, err
	}
	if current != 22 {
		return nil, fmt.Errorf(
			"ignored_schema_migrations has pre-upmerge row 22 without row 14 but MAX(version)=%d; cursor state is neither pre-upmerge (MAX=22) nor merged-lineage (row 14 present) — %w",
			current, errRefusedRewrite)
	}

	for _, probe := range upmergeIgnoredEffectProbes(ctx, db) {
		ok, err := probe.ok()
		if err != nil {
			return nil, fmt.Errorf("verifying pre-upmerge lineage (%s): %w", probe.desc, err)
		}
		if !ok {
			return nil, fmt.Errorf(
				"ignored_schema_migrations records fork migrations 20-22 but %s is missing; schema does not match the recorded cursor — %w",
				probe.desc, errRefusedRewrite)
		}
	}

	if err := verifyForkCursorHashes(ctx, db, src, upmergeRenumberedIgnoredFiles); err != nil {
		return nil, err
	}
	return &cursorRewrite{desc: "pre-upmerge ignored cursor", table: ignoredSource.cursorTable, lo: 20, hi: 22}, nil
}

// errRefusedRewrite is the sentinel every refuse-to-rewrite guard in this file
// wraps, so the caller can tell a refusal (the cursor state is one this binary
// declines to rewrite) from a transient SQL error on the same probes.
var errRefusedRewrite = errors.New("refusing to rewrite, repair manually")

// planForkLineageCursors is the read-only half of the fork-lineage cursor
// reconciliation: it detects a database whose migration cursors were written
// by a pre-merge or pre-upmerge fork binary and returns the rewrites that
// carry them to the renumbered scheme, in apply order. MigrateUp runs it
// BEFORE the pass writes anything (the dolt_ignore seed, the unstaging of
// pre-existing staged tables, the seed commit), so an error here leaves the
// working set exactly as it was found: a refusal says so, and a transient SQL
// error on the same probes only says that no cursor row was rewritten (the
// two must not share the refusal's wording). A no-op on fresh databases,
// upstream-lineage databases, and databases already reconciled.
func planForkLineageCursors(ctx context.Context, db DBConn) ([]cursorRewrite, error) {
	rewrites, err := planForkLineageRewrites(ctx, db)
	if err != nil {
		if errors.Is(err, errRefusedRewrite) {
			return nil, fmt.Errorf("%w (refused before any cursor rewrite; the working set was left as found)", err)
		}
		return nil, fmt.Errorf("%w (no cursor row was rewritten)", err)
	}
	return rewrites, nil
}

// applyForkLineageRewrites is the write half: it applies the rewrites
// planForkLineageCursors verified, after MigrateUp has unstaged pre-existing
// staged tables and committed the dolt_ignore seed, and before pending
// versions are computed. Returns whether any cursor was changed. The DELETEs
// only touch the cursor tables and are committed with the rest of the pass.
//
// Every chain's DELETE rides ONE transaction on the pass's connection (each
// caller of MigrateUp pins a *sql.Conn, so START TRANSACTION and COMMIT land
// where the DELETEs do), and a cut between them rolls the ones issued back.
// Before, each DELETE autocommitted on its own: a pass cut between the bd-dn6
// main DELETE (rows 51-54) and the ignored one (rows 10-11) left row 54 gone
// and row 11 standing, and because the ignored fingerprint is only read
// beside the main one (upstream also owns an ignored 0011,
// planForkLineageRewrites), the retry planned nothing for the ignored chain
// and resumed above 11 — upstream's ignored 0010 (drop_wisp_id_defaults) and
// 0011 (cleanup_orphaned_child_counters) were never applied while the
// cursor went on to report latest (gf-c7n finding 2h, the gf-xid vs-v1.3.1
// gate on af1eaddfc). With both fingerprints intact after a cut, the next
// pass plans both chains again.
//
// The prepare writes (the bd-dn6 pre-squash drift repair: per-column guarded
// ALTERs and their own Dolt commit) run before the transaction opens. A Dolt
// commit inside an open SQL transaction is not a shape this pass relies on,
// and a repair cut short is re-probed, re-verified and re-planned on the
// next pass like every other write here.
func applyForkLineageRewrites(ctx context.Context, db DBConn, rewrites []cursorRewrite) (bool, error) {
	if len(rewrites) == 0 {
		return false, nil
	}
	for _, r := range rewrites {
		if r.prepare != nil {
			if err := r.prepare(ctx, db); err != nil {
				return true, err
			}
		}
	}
	if _, err := db.ExecContext(ctx, "START TRANSACTION"); err != nil {
		return true, fmt.Errorf("opening the cursor rewrite transaction: %w", err)
	}
	for _, r := range rewrites {
		if err := r.deleteRows(ctx, db); err != nil {
			return true, rollbackCursorRewrites(ctx, db, err)
		}
	}
	if _, err := db.ExecContext(ctx, "COMMIT"); err != nil {
		return true, rollbackCursorRewrites(ctx, db, fmt.Errorf("committing the cursor rewrites: %w", err))
	}
	return true, nil
}

// cursorRewriteRollbackTimeout bounds the ROLLBACK a cut leaves to issue: long
// enough for a live server, short enough that a dead one does not hold the
// pass's caller past the failure it is already reporting.
const cursorRewriteRollbackTimeout = 10 * time.Second

// rollbackCursorRewrites discards the cursor rewrite transaction a cut left
// open, so no chain's DELETE outlives the others'. The rollback's own failure
// is reported beside the cause, never instead of it.
//
// The ROLLBACK runs under its own bounded context, not the pass's: the cause
// may BE the pass's context (canceled or expired between the DELETEs), and a
// ROLLBACK sent under it would never reach the database while the pinned
// session carried the open transaction to its next borrower, whose implicit
// START TRANSACTION commits the orphaned DELETEs (the uow layer's poisonConn
// rationale; codex round 1 on gf-c7n 2h). When even the rollback fails, the
// session's transaction state is unknown and the pinned connection is
// discarded so the pool closes it instead of handing it out again.
func rollbackCursorRewrites(ctx context.Context, db DBConn, cause error) error {
	rbCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cursorRewriteRollbackTimeout)
	defer cancel()
	if _, err := db.ExecContext(rbCtx, "ROLLBACK"); err != nil {
		if discardPinnedSession(db) {
			return fmt.Errorf("%w (and rolling the cursor rewrites back failed: %v; the pinned session was discarded)", cause, err)
		}
		return fmt.Errorf("%w (and rolling the cursor rewrites back failed: %v; the session may still hold the open transaction)", cause, err)
	}
	return cause
}

// discardPinnedSession poisons a pinned *sql.Conn whose transaction state is
// unknown: driver.ErrBadConn from Raw makes database/sql close the underlying
// connection and drop it from the pool instead of handing it to the next
// borrower (internal/storage/uow's poisonConn). It reports whether db was a
// connection it could discard; a DBConn that is not one (a *sql.Tx, a *sql.DB,
// a mock) has no session to poison.
func discardPinnedSession(db DBConn) bool {
	raw, ok := db.(interface {
		Raw(func(driverConn any) error) error
	})
	if !ok {
		return false
	}
	_ = raw.Raw(func(any) error { return driver.ErrBadConn })
	return true
}

// forkIgnoredCursorSource selects the rows the untrack repair will leave in
// the live ignored cursor. A crash after DROP can leave its only copy in the
// scratch table: verify that copy before seeding, restoring, or committing
// anything. The planners still target their DELETEs at the restored live table.
// A live cursor always wins over stale scratch, including operator rollbacks.
func forkIgnoredCursorSource(ctx context.Context, db DBConn) (migrationSource, error) {
	src := ignoredSource
	present, err := schemaTableExists(ctx, db, src.cursorTable)
	if err != nil || present {
		return src, err
	}
	scratch, err := schemaTableExists(ctx, db, ignoredCursorUntrackTempTable)
	if err != nil || !scratch {
		return src, err
	}

	// Match restore eligibility AFTER seedDoltIgnorePatterns, without writing.
	// Seeding adds the exact-name true pattern when absent (even over a broad
	// false wildcard), but INSERT IGNORE preserves an exact operator override.
	rows, err := db.QueryContext(ctx,
		"SELECT pattern, ignored FROM dolt_ignore WHERE ? LIKE pattern", src.cursorTable)
	if err != nil {
		return src, fmt.Errorf("reading ignored cursor recovery policy: %w", err)
	}
	defer rows.Close()
	restore := true
	for rows.Next() {
		var pattern string
		var ignored bool
		if err := rows.Scan(&pattern, &ignored); err != nil {
			return src, err
		}
		if strings.EqualFold(pattern, src.cursorTable) {
			restore = ignored
		}
	}
	if err := rows.Err(); err != nil {
		return src, err
	}
	if restore {
		src.cursorTable = ignoredCursorUntrackTempTable
	}
	return src, nil
}

// planForkLineageRewrites runs every chain's verification and returns the
// cursor rewrites to apply, in apply order. It issues no writes.
func planForkLineageRewrites(ctx context.Context, db DBConn) ([]cursorRewrite, error) {
	var rewrites []cursorRewrite
	ignoredPlanned := false

	preMain, err := planForkMainCursor(ctx, db)
	if err != nil {
		return nil, err
	}
	ignoredCursor, err := forkIgnoredCursorSource(ctx, db)
	if err != nil {
		return nil, err
	}
	if preMain != nil {
		rewrites = append(rewrites, *preMain)
		// Since the upstream-20260710 merge, upstream also owns an ignored
		// migration 0011 (cleanup_orphaned_child_counters), so the ignored
		// fingerprint row 11 is only meaningful together with the main one:
		// running the ignored pass on a genuine upstream database would trip
		// its refuse-to-rewrite guard.
		preIgnored, err := planForkIgnoredCursorFrom(ctx, db, ignoredCursor)
		if err != nil {
			return nil, err
		}
		if preIgnored != nil {
			rewrites = append(rewrites, *preIgnored)
			ignoredPlanned = true
		}
	}

	// 2026-08 upmerge (see the block comment above the upmerge maps). The two
	// upmerge chains are probed independently: unlike bd-dn6's ignored row 11,
	// the fingerprints (row 73 without 56, row 22 without 14) are unambiguous
	// on their own, and a crash between the two DELETEs must leave each chain
	// individually recoverable on the next pass.
	upMain, err := planUpmergeMainCursor(ctx, db)
	if err != nil {
		return nil, err
	}
	if upMain != nil {
		rewrites = append(rewrites, *upMain)
	}
	upIgnored, err := planUpmergeIgnoredCursorFrom(ctx, db, ignoredCursor)
	if err != nil {
		return nil, err
	}
	if upIgnored != nil {
		rewrites = append(rewrites, *upIgnored)
	}
	// v1.4.0 upmerge (see the block comment above v14UpmergeIgnoredFiles).
	// The main fingerprint (73 beside 56, without 67) excludes the 2026-08 one
	// (73 without 56) by construction. The two v1.4.0 chains are probed
	// independently, like the 2026-08 pair and for one reason more: a clone
	// that pulled an already-migrated main chain shows no main fingerprint
	// and still owes its clone-local ignored chain the rewrite.
	v14Main, err := planV14UpmergeMainCursor(ctx, db)
	if err != nil {
		return nil, err
	}
	if v14Main != nil {
		rewrites = append(rewrites, *v14Main)
	}
	// The ignored fingerprint (row 27 without wisps.current_revision) is read
	// only when no older ignored rewrite was planned: the shapes are mutually
	// exclusive by their recorded MAX (bd-dn6 11, pre-upmerge 22, this one
	// 27-29), and a chain already being rewritten from below 25 re-runs the
	// whole range anyway.
	if !ignoredPlanned && upIgnored == nil {
		v14Ignored, err := planV14UpmergeIgnoredCursorFrom(ctx, db, ignoredCursor)
		if err != nil {
			return nil, err
		}
		if v14Ignored != nil {
			rewrites = append(rewrites, *v14Ignored)
		}
	}
	return rewrites, nil
}

func forkMainEffectProbes(ctx context.Context, db DBConn) []lineageEffectProbe {
	// Column-by-column verification that the fork DDL recorded under 51-54
	// actually ran here. 0052 (dolt_ignore registration) has no
	// INFORMATION_SCHEMA footprint; its renumbered re-run (0071) is a pair of
	// idempotent REPLACE INTOs, so it needs no verification.
	return []lineageEffectProbe{
		{"table linear_label_snapshots (fork 0051)", func() (bool, error) { return tableExists(ctx, db, "linear_label_snapshots") }},
		{"column comments.external_ref (fork 0053)", func() (bool, error) { return columnExists(ctx, db, "comments", "external_ref") }},
		{"column comments.updated_at (fork 0053)", func() (bool, error) { return columnExists(ctx, db, "comments", "updated_at") }},
		{"table attachments (fork 0054)", func() (bool, error) { return tableExists(ctx, db, "attachments") }},
	}
}

func planForkMainCursor(ctx context.Context, db DBConn) (*cursorRewrite, error) {
	// Row 54 is the fork-lineage fingerprint: upstream's chain has never had a
	// migration 0054 (it jumps 0053 → this merge's 0070), so only a pre-merge
	// fork binary can have recorded it.
	has54, err := cursorRowExists(ctx, db, mainSource.cursorTable, forkPreMergeMainMax)
	if err != nil || !has54 {
		return nil, err
	}

	// Post-merge disambiguation: since the upstream-20260710 merge, upstream
	// ALSO owns a migration 0054 (add_lease_columns, schema v54), so row 54
	// alone no longer proves pre-merge fork lineage. Fork 0054 was
	// create_attachments and never touched issues; upstream's 0054 adds
	// issues.lease_expires_at. If the lease column is present, row 54 came
	// from upstream's chain (a genuine upstream database, or a fork database
	// already reconciled that then applied upstream 0054) — nothing to
	// rewrite, and the strict MAX(version) check below must not fire.
	hasLease, err := columnExists(ctx, db, "issues", "lease_expires_at")
	if err != nil {
		return nil, fmt.Errorf("disambiguating fork lineage (issues.lease_expires_at): %w", err)
	}
	if hasLease {
		return nil, nil
	}

	// Upstream 0055 (move_leases_to_table) DROPS the lease columns 0054
	// added, destroying the disambiguating evidence above on exactly the
	// stores that have migrated furthest. Row 55 is equivalent evidence: the
	// pre-merge fork chain ended at 54, so only upstream's chain can have
	// recorded a migration 0055 — and a store that ran upstream 0055
	// necessarily ran upstream 0054 first, making row 54 upstream's lease
	// migration rather than the fork fingerprint. Observed on the hw clone
	// after the 2026-08 upmerge applied 0055 (hw-augjs): row 54 + no lease
	// columns + MAX=73 tripped the refusal below on every subsequent open,
	// wedging that clone's still-pending ignored chain; row 54's recorded
	// content hash there is upstream 0054's, proving the misread.
	has55, err := cursorRowExists(ctx, db, mainSource.cursorTable, 55)
	if err != nil {
		return nil, fmt.Errorf("disambiguating fork lineage (row 55): %w", err)
	}
	if has55 {
		return nil, nil
	}

	current, err := cursorMaxVersion(ctx, db, mainSource.cursorTable)
	if err != nil {
		return nil, err
	}
	if current != forkPreMergeMainMax {
		return nil, fmt.Errorf(
			"schema_migrations has fork-lineage row %d but MAX(version)=%d; cursor state is neither pre-merge fork (MAX=%d) nor reconciled (no row %d) — %w",
			forkPreMergeMainMax, current, forkPreMergeMainMax, forkPreMergeMainMax, errRefusedRewrite)
	}

	for _, p := range forkMainEffectProbes(ctx, db) {
		ok, err := p.ok()
		if err != nil {
			return nil, fmt.Errorf("verifying fork lineage (%s): %w", p.desc, err)
		}
		if !ok {
			return nil, fmt.Errorf(
				"schema_migrations records fork migrations 51-%d but %s is missing; schema does not match the recorded cursor — %w",
				forkPreMergeMainMax, p.desc, errRefusedRewrite)
		}
	}

	if err := verifyForkCursorHashes(ctx, db, mainSource, forkRenumberedMainFiles); err != nil {
		return nil, err
	}

	// The pre-squash drift repair is a write (ALTERs plus its own commit), so
	// it runs in the apply half, after every chain has verified.
	return &cursorRewrite{
		desc:    "fork main cursor",
		prepare: repairForkIssueColumnDrift,
		table:   mainSource.cursorTable,
		lo:      51,
		hi:      forkPreMergeMainMax,
	}, nil
}

// forkIssueDriftColumns are the gt-role columns that exist only in the
// squashed 0001_create_issues: no ALTER migration ever added them, so
// fork-lineage databases created before the squash carry an issues table
// without them (observed on 2 of the 15 prod databases). Upstream migration
// 0053_repair_rig_wisps lists these columns in its promote-INSERT and fails
// where they are missing. Definitions mirror 0001 (and the wisps twin in
// 0020) verbatim.
var forkIssueDriftColumns = []struct {
	name string
	ddl  string
}{
	{"hook_bead", "VARCHAR(255) DEFAULT ''"},
	{"role_bead", "VARCHAR(255) DEFAULT ''"},
	{"agent_state", "VARCHAR(32) DEFAULT ''"},
	{"last_activity", "DATETIME"},
	{"role_type", "VARCHAR(32) DEFAULT ''"},
	{"rig", "VARCHAR(255) DEFAULT ''"},
}

// repairForkIssueColumnDrift converges a pre-squash fork issues table to the
// canonical 0001 shape by adding whichever gt-role columns are missing. Runs
// only on the verified fork-lineage path, is guarded per column, and heals
// exactly the drift class the content-hash/doctor machinery exists to catch:
// same recorded version, different actual schema.
//
// The ALTERs are committed here, before MigrateUp snapshots dirty tables —
// otherwise the repair itself would make issues "pre-existing dirty" and the
// pass's own guard would refuse to run 0052 (which indexes issues). For the
// same reason the repair refuses to touch an issues table that already has
// uncommitted changes: committing would sweep user writes into the repair
// commit.
func repairForkIssueColumnDrift(ctx context.Context, db DBConn) error {
	altered := false
	for _, col := range forkIssueDriftColumns {
		present, err := columnExists(ctx, db, "issues", col.name)
		if err != nil {
			return fmt.Errorf("probing issues.%s: %w", col.name, err)
		}
		if present {
			continue
		}
		if !altered {
			// Refuse when issues itself is dirty (the repair would commit
			// user data changes alongside the ALTERs) or when ANY table is
			// still staged (DOLT_COMMIT commits the whole staged set, so a
			// staged user change would be swept into the repair commit).
			// This is the apply half: it runs after MigrateUp's
			// unstagePreExistingTables and its dolt_ignore seed commit, so
			// a staged table here is unexpected and the guard is the last
			// line of defense, not the first.
			var blocked int
			if err := db.QueryRowContext(ctx,
				"SELECT COUNT(*) FROM dolt_status WHERE table_name = 'issues' OR staged = true").Scan(&blocked); err != nil {
				return fmt.Errorf("reading dolt_status before drift repair: %w", err)
			}
			if blocked > 0 {
				return fmt.Errorf(
					"issues is missing column %s (pre-squash drift) but the working set has uncommitted or staged changes; commit the working set, then rerun",
					col.name)
			}
		}
		if _, err := db.ExecContext(ctx,
			"ALTER TABLE issues ADD COLUMN "+col.name+" "+col.ddl); err != nil {
			return fmt.Errorf("repairing issues.%s drift: %w", col.name, err)
		}
		altered = true
	}
	if !altered {
		return nil
	}
	if _, err := db.ExecContext(ctx, "CALL DOLT_ADD('issues')"); err != nil {
		return fmt.Errorf("staging issues drift repair: %w", err)
	}
	if _, err := db.ExecContext(ctx,
		"CALL DOLT_COMMIT('-m', 'schema: repair pre-squash issues column drift (bd-dn6)')"); err != nil {
		return fmt.Errorf("committing issues drift repair: %w", err)
	}
	return nil
}

func forkIgnoredEffectProbes(ctx context.Context, db DBConn) []lineageEffectProbe {
	return []lineageEffectProbe{
		{"table linear_issue_snapshots (fork ignored 0010)", func() (bool, error) { return tableExists(ctx, db, "linear_issue_snapshots") }},
		{"table linear_project_snapshots (fork ignored 0011)", func() (bool, error) { return tableExists(ctx, db, "linear_project_snapshots") }},
	}
}

func planForkIgnoredCursor(ctx context.Context, db DBConn) (*cursorRewrite, error) {
	return planForkIgnoredCursorFrom(ctx, db, ignoredSource)
}

func planForkIgnoredCursorFrom(ctx context.Context, db DBConn, src migrationSource) (*cursorRewrite, error) {
	// Row 11 is the ignored-chain fork fingerprint: upstream's ignored chain
	// tops out at 0010 and this merge renumbers the fork's 0011 to 0021, so
	// only a pre-merge fork binary can have recorded row 11.
	has11, err := cursorRowExists(ctx, db, src.cursorTable, forkPreMergeIgnoredMax)
	if err != nil || !has11 {
		return nil, err
	}

	// The recorded MAX, not currentVersion's healed reading (see
	// cursorMaxVersion): a pre-merge ignored chain predates every sentinel
	// column the reality check looks for.
	current, err := cursorMaxVersion(ctx, db, src.cursorTable)
	if err != nil {
		return nil, err
	}
	if current != forkPreMergeIgnoredMax {
		return nil, fmt.Errorf(
			"ignored_schema_migrations has fork-lineage row %d but MAX(version)=%d; cursor state is neither pre-merge fork (MAX=%d) nor reconciled (no row %d) — %w",
			forkPreMergeIgnoredMax, current, forkPreMergeIgnoredMax, forkPreMergeIgnoredMax, errRefusedRewrite)
	}

	for _, probe := range forkIgnoredEffectProbes(ctx, db) {
		ok, err := probe.ok()
		if err != nil {
			return nil, fmt.Errorf("verifying fork lineage (%s): %w", probe.desc, err)
		}
		if !ok {
			return nil, fmt.Errorf(
				"ignored_schema_migrations records fork migrations 10-%d but %s is missing; schema does not match the recorded cursor — %w",
				forkPreMergeIgnoredMax, probe.desc, errRefusedRewrite)
		}
	}

	if err := verifyForkCursorHashes(ctx, db, src, forkRenumberedIgnoredFiles); err != nil {
		return nil, err
	}
	return &cursorRewrite{desc: "fork ignored cursor", table: ignoredSource.cursorTable, lo: 10, hi: forkPreMergeIgnoredMax}, nil
}

// verifyForkCursorHashes cross-checks each recorded content hash in the
// fork's cursor rows against the renumbered (byte-identical) migration file,
// or against a prior content of that file this lineage shipped
// (migrationPriorContentHashes). Rows recorded before the content_hash column
// shipped carry NULL and are skipped — the INFORMATION_SCHEMA probes above
// carry the evidence for those. A non-NULL hash that matches neither means the
// row was recorded against content this binary has never seen; refuse to
// rewrite in that case.
func verifyForkCursorHashes(ctx context.Context, db DBConn, src migrationSource, files map[int]string) error {
	hasHash, err := src.hasContentHashColumn(ctx, db)
	if err != nil {
		return err
	}
	if !hasHash {
		return nil
	}
	versions := make([]int, 0, len(files))
	for v := range files {
		versions = append(versions, v)
	}
	sort.Ints(versions)
	for _, version := range versions {
		file := files[version]
		var recorded sql.NullString
		err := db.QueryRowContext(ctx,
			"SELECT content_hash FROM "+src.cursorTable+" WHERE version = ?", version).Scan(&recorded)
		if err == sql.ErrNoRows {
			continue
		}
		if err != nil {
			return fmt.Errorf("reading %s content hash for version %d: %w", src.cursorTable, version, err)
		}
		if !recorded.Valid || recorded.String == "" {
			continue
		}
		data, err := src.files.ReadFile(src.dir + "/" + file)
		if err != nil {
			return fmt.Errorf("reading embedded %s: %w", file, err)
		}
		sum := sha256.Sum256(data)
		if want := hex.EncodeToString(sum[:]); !migrationContentHashMatches(file, want, recorded.String) {
			return fmt.Errorf(
				"%s version %d content hash %s does not match fork migration %s (%s); the recorded migration content is unknown to this binary — %w",
				src.cursorTable, version, recorded.String, file, want, errRefusedRewrite)
		}
	}
	return nil
}

// ForkLineageStatus classifies a database's position relative to the fork
// migration renumberings (bd-dn6, the 2026-08 upmerge, the v1.4.0 upmerge).
// Used by `bd doctor` to verify prod databases before and after the binary
// swap.
type ForkLineageStatus string

const (
	// ForkLineagePreMerge: fork-numbered cursor rows present (main 54 and/or
	// ignored 11; pre-upmerge main 73 / ignored 22 without upstream rows
	// 56 / 14; or the pre-v1.4.0 main 73 without upstream row 67 / ignored 27
	// without wisps.current_revision); reconciliation will run on the next
	// migration pass.
	ForkLineagePreMerge ForkLineageStatus = "pre-merge"
	// ForkLineageReconciled: renumbered rows recorded and every verified
	// effect from both lineages is present.
	ForkLineageReconciled ForkLineageStatus = "reconciled"
	// ForkLineageNotApplicable: no fork fingerprint and the cursor is below
	// the renumbered range — a fresh, behind, or upstream-lineage database
	// with nothing to reconcile or verify yet.
	ForkLineageNotApplicable ForkLineageStatus = "not-applicable"
	// ForkLineageInconsistent: the cursor claims a state the actual schema
	// contradicts — the silent-skew condition this machinery exists to catch.
	ForkLineageInconsistent ForkLineageStatus = "inconsistent"
)

// forkMainRenumberedMin is the first main-chain number the fork's own files
// occupy since the v1.4.0 upmerge (0075-0078). A main cursor at or past it
// has the renumbered rows to verify.
const forkMainRenumberedMin = 75

// forkIgnoredRenumberedMax is the last ignored-chain number the fork's own
// files occupy since the v1.4.0 upmerge (0032-0034).
const forkIgnoredRenumberedMax = 34

// ForkLineageReport is the result of VerifyForkLineageState.
type ForkLineageReport struct {
	Status         ForkLineageStatus
	MainVersion    int
	IgnoredVersion int
	// IgnoredCursorMax is the recorded MAX(version) of ignored_schema_migrations.
	// It differs from IgnoredVersion when the cursor-reality check (gh 5033)
	// has floored the reading because a clone-local sentinel is absent — the
	// pre-upmerge shape whose refusal read "MAX(version)=0" (gp-w0nu).
	// IgnoredCursorNote then says so in one line; the reconciler compares the
	// recorded MAX (cursorMaxVersion), so the doctor's fingerprint arithmetic
	// below uses it too.
	IgnoredCursorMax  int
	IgnoredCursorNote string
	Problems          []string // populated when Status == ForkLineageInconsistent
	// PreMergeSchemes names the detected renumberings: bd-dn6, 2026-08
	// upmerge and/or v1.4.0 upmerge. Populated even when a cursor MAX is
	// inconsistent.
	PreMergeSchemes []string
}

// preMergeExpectedProbe retains the planner's refusal for its own effects;
// additional tail probes report their existing descriptions directly.
type preMergeExpectedProbe struct {
	lineageEffectProbe
	problem string
}

// forkRows70to73Probes are the four fork cursor rows of a store that recorded
// the fork's main files at 70-73 (the 2026-08 and the pre-v1.4.0 shapes).
func forkRows70to73Probes(ctx context.Context, db DBConn) []lineageEffectProbe {
	return []lineageEffectProbe{
		{"cursor row 0070 (fork create_linear_label_snapshots)", func() (bool, error) { return cursorRowExists(ctx, db, mainSource.cursorTable, 70) }},
		{"cursor row 0071 (fork linear_snapshots_dolt_ignore)", func() (bool, error) { return cursorRowExists(ctx, db, mainSource.cursorTable, 71) }},
		{"cursor row 0072 (fork add_comment_external_ref)", func() (bool, error) { return cursorRowExists(ctx, db, mainSource.cursorTable, 72) }},
		{"cursor row 0073 (fork create_attachments)", func() (bool, error) { return cursorRowExists(ctx, db, mainSource.cursorTable, 73) }},
	}
}

// mainLineageTailProbes are the effects every main chain past the bd-dn6
// reconcile shows whatever numbers its fork rows carry: the fork's
// external_ref index and upstream's 0051/0052.
func mainLineageTailProbes(ctx context.Context, db DBConn) []lineageEffectProbe {
	return []lineageEffectProbe{
		{"index comments.idx_comments_external_ref (fork add_comment_external_ref)", func() (bool, error) { return indexExists(ctx, db, "comments", "idx_comments_external_ref") }},
		{"index issues.idx_issues_status_updated_at (upstream 0052)", func() (bool, error) { return indexExists(ctx, db, "issues", "idx_issues_status_updated_at") }},
		{"index issues.idx_issues_defer_until (upstream 0052)", func() (bool, error) { return indexExists(ctx, db, "issues", "idx_issues_defer_until") }},
		{"events.id DEFAULT dropped (upstream 0051)", func() (bool, error) { return columnDefaultAbsent(ctx, db, "events", "id") }},
		{"comments.id DEFAULT dropped (upstream 0051)", func() (bool, error) { return columnDefaultAbsent(ctx, db, "comments", "id") }},
	}
}

func preMergeMainExpectedProbes(ctx context.Context, db DBConn, preUpmerge bool) []preMergeExpectedProbe {
	if preUpmerge {
		return combinePreMergeExpectedProbes(upmergeMainEffectProbes(ctx, db),
			append(forkRows70to73Probes(ctx, db), mainLineageTailProbes(ctx, db)...),
			"schema_migrations records fork migrations 70-73 but %s is missing; schema does not match the recorded cursor")
	}
	// bd-dn6 has not applied upstream 0051 onward. Reconciliation renumbers
	// the fork cursor, then applies those migrations; only fork effects are
	// required beforehand. An August store has already applied them.
	return combinePreMergeExpectedProbes(forkMainEffectProbes(ctx, db), nil,
		fmt.Sprintf("schema_migrations records fork migrations 51-%d but %%s is missing; schema does not match the recorded cursor", forkPreMergeMainMax))
}

// preV14MainExpectedProbes is the pre-v1.4.0 main chain's expected set: the
// planner's four fork effects, the four fork rows and the lineage tail. The
// shape differs from the 2026-08 one only in the upstream rows beside it, so
// the set is the same.
func preV14MainExpectedProbes(ctx context.Context, db DBConn) []preMergeExpectedProbe {
	return preMergeMainExpectedProbes(ctx, db, true)
}

func preMergeIgnoredExpectedProbes(ctx context.Context, db DBConn, preUpmerge bool, recordedMax int) []preMergeExpectedProbe {
	if preUpmerge {
		// Use the recorded cursor, not the healed reading: a pre-upmerge
		// cursor at 22 requires the tail's 20 block but not its renumbered
		// block.
		return combinePreMergeExpectedProbes(upmergeIgnoredEffectProbes(ctx, db), ignoredReconciledProbes(ctx, db, recordedMax),
			"ignored_schema_migrations records fork migrations 20-22 but %s is missing; schema does not match the recorded cursor")
	}
	// On bd-dn6, upstream ignored 0010 onward has not run yet; the next
	// pass applies it after renumbering the fork's 0010-0011.
	return combinePreMergeExpectedProbes(forkIgnoredEffectProbes(ctx, db), nil,
		fmt.Sprintf("ignored_schema_migrations records fork migrations 10-%d but %%s is missing; schema does not match the recorded cursor", forkPreMergeIgnoredMax))
}

func combinePreMergeExpectedProbes(planner, tail []lineageEffectProbe, refusal string) []preMergeExpectedProbe {
	var probes []preMergeExpectedProbe
	seen := make(map[string]bool)
	for _, group := range []struct {
		probes  []lineageEffectProbe
		wording string
	}{{planner, refusal}, {tail, "%s"}} {
		for _, probe := range group.probes {
			if !seen[probe.desc] {
				seen[probe.desc] = true
				probes = append(probes, preMergeExpectedProbe{probe, fmt.Sprintf(group.wording, probe.desc)})
			}
		}
	}
	return probes
}

// mainReconciledProbes verifies the main chain once its cursor is in the
// renumbered range (0075-0078 since the v1.4.0 upmerge).
func mainReconciledProbes(ctx context.Context, db DBConn) []lineageEffectProbe {
	probes := []lineageEffectProbe{
		{"cursor row 0075 (fork create_linear_label_snapshots)", func() (bool, error) { return cursorRowExists(ctx, db, mainSource.cursorTable, 75) }},
		{"cursor row 0076 (fork linear_snapshots_dolt_ignore)", func() (bool, error) { return cursorRowExists(ctx, db, mainSource.cursorTable, 76) }},
		{"cursor row 0077 (fork add_comment_external_ref)", func() (bool, error) { return cursorRowExists(ctx, db, mainSource.cursorTable, 77) }},
		{"cursor row 0078 (fork create_attachments)", func() (bool, error) { return cursorRowExists(ctx, db, mainSource.cursorTable, 78) }},
		{"cursor row 0067 (upstream add_versioned_beads_schema)", func() (bool, error) { return cursorRowExists(ctx, db, mainSource.cursorTable, 67) }},
		{"table linear_label_snapshots (fork 0075)", func() (bool, error) { return tableExists(ctx, db, "linear_label_snapshots") }},
		{"column comments.external_ref (fork 0077)", func() (bool, error) { return columnExists(ctx, db, "comments", "external_ref") }},
		{"column comments.updated_at (fork 0077)", func() (bool, error) { return columnExists(ctx, db, "comments", "updated_at") }},
		{"table attachments (fork 0078)", func() (bool, error) { return tableExists(ctx, db, "attachments") }},
	}
	return append(probes, mainLineageTailProbes(ctx, db)...)
}

func ignoredReconciledProbes(ctx context.Context, db DBConn, version int) []lineageEffectProbe {
	var probes []lineageEffectProbe
	// The ignored chain is clone-local; a fresh clone of a reconciled
	// database legitimately has an empty ignored cursor until its first
	// migration pass materializes the local tables. Only verify the ignored
	// effects once the cursor reached the range that carries them.
	if version >= 20 {
		probes = append(probes,
			// Row 20 carried the fork's create_linear_issue_snapshots before
			// the 2026-08 upmerge and carries upstream's add_wisp_storage_class
			// after it; either way a cursor at or past 20 must have the row.
			lineageEffectProbe{"cursor row 0020 (ignored chain)", func() (bool, error) { return cursorRowExists(ctx, db, ignoredSource.cursorTable, 20) }},
			lineageEffectProbe{"cursor row 0021 (ignored chain)", func() (bool, error) { return cursorRowExists(ctx, db, ignoredSource.cursorTable, 21) }},
			lineageEffectProbe{"wisp_events.id DEFAULT dropped (upstream ignored 0010)", func() (bool, error) { return columnDefaultAbsent(ctx, db, "wisp_events", "id") }},
		)
	}
	// Past the v1.4.0 upmerge renumbering the fork's ignored migrations are
	// recorded at 32-34, above upstream's 0025-0031. A cursor between 25 and
	// 33 is upstream's numbering on its way up and has no fork row to show
	// yet.
	if version >= forkIgnoredRenumberedMax {
		probes = append(probes,
			lineageEffectProbe{"cursor row 0032 (fork ignored create_linear_issue_snapshots)", func() (bool, error) { return cursorRowExists(ctx, db, ignoredSource.cursorTable, 32) }},
			lineageEffectProbe{"cursor row 0033 (fork ignored create_linear_project_snapshots)", func() (bool, error) { return cursorRowExists(ctx, db, ignoredSource.cursorTable, 33) }},
			lineageEffectProbe{"cursor row 0034 (fork ignored add_wisp_comment_external_ref)", func() (bool, error) { return cursorRowExists(ctx, db, ignoredSource.cursorTable, 34) }},
			lineageEffectProbe{"table linear_issue_snapshots (fork ignored 0032)", func() (bool, error) { return tableExists(ctx, db, "linear_issue_snapshots") }},
			lineageEffectProbe{"table linear_project_snapshots (fork ignored 0033)", func() (bool, error) { return tableExists(ctx, db, "linear_project_snapshots") }},
			lineageEffectProbe{"column wisps.current_revision (upstream ignored 0027)", func() (bool, error) { return columnExists(ctx, db, "wisps", "current_revision") }},
		)
	}
	return probes
}

// VerifyForkLineageState probes the cursors and the actual schema
// (column-by-column) and classifies the database. Read-only.
func VerifyForkLineageState(ctx context.Context, db DBConn) (ForkLineageReport, error) {
	report := ForkLineageReport{}
	var err error
	if report.MainVersion, err = mainSource.currentVersion(ctx, db); err != nil {
		return report, err
	}
	if report.IgnoredVersion, err = ignoredSource.currentVersion(ctx, db); err != nil {
		return report, err
	}
	if report.IgnoredCursorMax, err = cursorMaxVersion(ctx, db, ignoredSource.cursorTable); err != nil {
		return report, err
	}
	if report.IgnoredCursorMax != report.IgnoredVersion {
		report.IgnoredCursorNote = fmt.Sprintf(
			"ignored_schema_migrations records MAX(version)=%d but the cursor-reality check reads it as %d because a clone-local sentinel table or column is absent; the ignored series is clone-local and the next migration pass re-runs it from %d — the fork reconciler compares the recorded MAX, not this reading",
			report.IgnoredCursorMax, report.IgnoredVersion, report.IgnoredVersion)
	}
	has54, err := cursorRowExists(ctx, db, mainSource.cursorTable, forkPreMergeMainMax)
	if err != nil {
		return report, err
	}
	has11, err := cursorRowExists(ctx, db, ignoredSource.cursorTable, forkPreMergeIgnoredMax)
	if err != nil {
		return report, err
	}

	// Post-merge disambiguation (see reconcileForkMainCursor): since the
	// upstream-20260710 merge, upstream owns a main 0054 (add_lease_columns)
	// and an ignored 0011 (cleanup_orphaned_child_counters), so those cursor
	// rows are only fork fingerprints on a database that has NOT applied
	// upstream's 0054 (issues.lease_expires_at absent).
	if has54 || has11 {
		hasLease, leaseErr := columnExists(ctx, db, "issues", "lease_expires_at")
		if leaseErr != nil {
			return report, leaseErr
		}
		if hasLease {
			has54, has11 = false, false
		}
	}
	if has54 || has11 {
		// Same 0055 complement as reconcileForkMainCursor: once upstream
		// 0055 has dropped the lease columns, row 55 carries the
		// upstream-lineage evidence.
		has55, err := cursorRowExists(ctx, db, mainSource.cursorTable, 55)
		if err != nil {
			return report, err
		}
		if has55 {
			has54, has11 = false, false
		}
	}

	preUpmergeMain, err := hasPreUpmergeMainCursor(ctx, db)
	if err != nil {
		return report, err
	}
	preUpmergeIgnored, err := hasPreUpmergeIgnoredCursor(ctx, db)
	if err != nil {
		return report, err
	}
	preV14Main, err := hasPreV14MainCursor(ctx, db)
	if err != nil {
		return report, err
	}
	preV14Ignored, err := hasPreV14IgnoredCursor(ctx, db)
	if err != nil {
		return report, err
	}
	if has54 || has11 {
		report.PreMergeSchemes = append(report.PreMergeSchemes, "bd-dn6")
	}
	if preUpmergeMain || preUpmergeIgnored {
		report.PreMergeSchemes = append(report.PreMergeSchemes, "2026-08 upmerge")
	}
	if preV14Main || preV14Ignored {
		report.PreMergeSchemes = append(report.PreMergeSchemes, v14UpmergeScheme)
	}
	// Check every detected fingerprint before returning PreMerge: one chain
	// may need reconciliation while the other has a cursor it will refuse.
	// MainVersion is the recorded MAX (mainSource has no healing sentinels);
	// the ignored chain must use IgnoredCursorMax, never its healed version.
	for _, fingerprint := range []struct {
		present bool
		table   string
		row     int
		minMax  int
		maxMax  int
		gotMax  int
	}{
		{has54, mainSource.cursorTable, forkPreMergeMainMax, forkPreMergeMainMax, forkPreMergeMainMax, report.MainVersion},
		{has11, ignoredSource.cursorTable, forkPreMergeIgnoredMax, forkPreMergeIgnoredMax, forkPreMergeIgnoredMax, report.IgnoredCursorMax},
		{preUpmergeMain, mainSource.cursorTable, 73, 73, 73, report.MainVersion},
		{preUpmergeIgnored, ignoredSource.cursorTable, 22, 22, 22, report.IgnoredCursorMax},
		{preV14Main, mainSource.cursorTable, 73, 73, 73, report.MainVersion},
		{preV14Ignored, ignoredSource.cursorTable, 27, v14ForkIgnoredMin, v14ForkIgnoredMax, report.IgnoredCursorMax},
	} {
		if fingerprint.present && (fingerprint.gotMax < fingerprint.minMax || fingerprint.gotMax > fingerprint.maxMax) {
			report.Problems = append(report.Problems, fmt.Sprintf(
				"%s row %d coexists with MAX(version)=%d; reconciliation will refuse this cursor",
				fingerprint.table, fingerprint.row, fingerprint.gotMax))
		}
	}
	if len(report.Problems) > 0 {
		report.Status = ForkLineageInconsistent
		return report, nil
	}
	// Verify the complete expected set for each pre-merge scheme after all
	// MAX checks. Planner effects lead, followed by any additional tail
	// effects that must already be present for this scheme. The pre-v1.4.0
	// ignored chain has no expected set: its planner verifies recorded
	// hashes only, because every file its rewrite re-runs guards its own DDL.
	for _, chain := range []struct {
		present bool
		probes  []preMergeExpectedProbe
	}{
		{has54, preMergeMainExpectedProbes(ctx, db, false)},
		{has11, preMergeIgnoredExpectedProbes(ctx, db, false, report.IgnoredCursorMax)},
		{preUpmergeMain, preMergeMainExpectedProbes(ctx, db, true)},
		{preUpmergeIgnored, preMergeIgnoredExpectedProbes(ctx, db, true, report.IgnoredCursorMax)},
		{preV14Main, preV14MainExpectedProbes(ctx, db)},
	} {
		if !chain.present {
			continue
		}
		for _, probe := range chain.probes {
			ok, err := probe.ok()
			if err != nil {
				return report, fmt.Errorf("verifying %s: %w", probe.desc, err)
			}
			if !ok {
				report.Problems = append(report.Problems, probe.problem)
			}
		}
	}
	// Reconciliation only repairs the pre-merge chains. Before promising it,
	// verify any other chain already in its reconciled range using the same
	// probes as the fully reconciled path below. A clone that pulled a main
	// chain another clone migrated is the standing case: main reconciled,
	// its own ignored chain still to rewrite.
	if len(report.PreMergeSchemes) > 0 {
		var probes []lineageEffectProbe
		if !has54 && !preUpmergeMain && !preV14Main && report.MainVersion >= forkMainRenumberedMin {
			probes = append(probes, mainReconciledProbes(ctx, db)...)
		}
		if !has11 && !preUpmergeIgnored && !preV14Ignored {
			probes = append(probes, ignoredReconciledProbes(ctx, db, report.IgnoredVersion)...)
		}
		for _, p := range probes {
			ok, err := p.ok()
			if err != nil {
				return report, fmt.Errorf("verifying %s: %w", p.desc, err)
			}
			if !ok {
				report.Problems = append(report.Problems, p.desc)
			}
		}
	}
	if len(report.Problems) > 0 {
		report.Status = ForkLineageInconsistent
		return report, nil
	}
	if len(report.PreMergeSchemes) > 0 {
		report.Status = ForkLineagePreMerge
		return report, nil
	}

	if report.MainVersion < forkMainRenumberedMin {
		report.Status = ForkLineageNotApplicable
		return report, nil
	}

	// Main cursor is in the renumbered range: verify both lineages' effects.
	probes := append(mainReconciledProbes(ctx, db), ignoredReconciledProbes(ctx, db, report.IgnoredVersion)...)
	for _, p := range probes {
		ok, err := p.ok()
		if err != nil {
			return report, fmt.Errorf("verifying %s: %w", p.desc, err)
		}
		if !ok {
			report.Problems = append(report.Problems, p.desc)
		}
	}
	if len(report.Problems) > 0 {
		report.Status = ForkLineageInconsistent
		return report, nil
	}
	report.Status = ForkLineageReconciled
	return report, nil
}

// indexExists reports whether the named index is present on table.
func indexExists(ctx context.Context, db DBConn, table, index string) (bool, error) {
	var count int
	if err := db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM INFORMATION_SCHEMA.STATISTICS
		 WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND INDEX_NAME = ?`,
		table, index).Scan(&count); err != nil {
		return false, err
	}
	return count > 0, nil
}

// columnDefaultAbsent reports whether table.column exists and carries no
// DEFAULT. A missing table or column reads as false (the probe's caller
// treats that as a problem, which it is).
func columnDefaultAbsent(ctx context.Context, db DBConn, table, column string) (bool, error) {
	var columnDefault sql.NullString
	err := db.QueryRowContext(ctx,
		`SELECT COLUMN_DEFAULT FROM INFORMATION_SCHEMA.COLUMNS
		 WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND COLUMN_NAME = ?`,
		table, column).Scan(&columnDefault)
	if err == sql.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return !columnDefault.Valid, nil
}

// cursorRowExists reports whether the cursor table has a row for version.
// A missing cursor table reads as "no row" (fresh database).
func cursorRowExists(ctx context.Context, db DBConn, table string, version int) (bool, error) {
	var count int
	err := db.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM "+table+" WHERE version = ?", version).Scan(&count)
	if err != nil {
		if dberrors.IsTableNotExist(err) {
			return false, nil
		}
		return false, fmt.Errorf("probing %s for version %d: %w", table, version, err)
	}
	return count > 0, nil
}

// tableExists reports whether a table is present in the current schema.
func tableExists(ctx context.Context, db DBConn, table string) (bool, error) {
	var count int
	if err := db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES
		 WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?`,
		table).Scan(&count); err != nil {
		return false, err
	}
	return count > 0, nil
}

// consentPendingVersions is the pending list the migration-consent refusal
// counts (checkMigrateConsent): PendingVersions, the fork-aware projection
// the remote-migrate gate counts with, so both tell the operator how many
// migrations the pass will really apply. On a store of this lineage at 73
// that is the twelve migrations 67-78 (the reconcile takes rows 70-73 back
// out first), not the five a count from MAX(version) gives.
//
// A fork-numbered cursor the reconcile would refuse (errRefusedRewrite: its
// recorded rows and the schema disagree) has no projection. The consent check
// is not where that is reported. Without consent such a store still gets the
// consent refusal, counted from the cursor as it was before this function
// existed, so the working-set-reconcile commands keep their way past it; with
// consent the pass itself refuses, with the full diagnosis and before any
// write.
func consentPendingVersions(ctx context.Context, db DBConn) ([]int, error) {
	pending, err := PendingVersions(ctx, db)
	if err != nil && errors.Is(err, errRefusedRewrite) {
		return mainSource.pendingVersions(ctx, db)
	}
	return pending, err
}

// mainVersionAfterForkReconcile projects the verified rewrite plan over the
// existing cursor rows. A gap below the deleted range is significant: a
// pre-upmerge cursor loses 70-73 and falls back to 55, not 69.
func mainVersionAfterForkReconcile(ctx context.Context, db DBConn, current int) (int, error) {
	// Pending main work must not validate clone-local ignored tables. The
	// migration path verifies every chain before applying any rewrite.
	var mainRewrites []cursorRewrite
	for _, plan := range []func(context.Context, DBConn) (*cursorRewrite, error){planForkMainCursor, planUpmergeMainCursor, planV14UpmergeMainCursor} {
		rewrite, err := plan(ctx, db)
		if err != nil {
			return 0, err
		}
		if rewrite != nil {
			mainRewrites = append(mainRewrites, *rewrite)
		}
	}
	if len(mainRewrites) == 0 {
		return current, nil
	}
	rows, err := db.QueryContext(ctx, "SELECT version FROM schema_migrations")
	if err != nil {
		return 0, fmt.Errorf("projecting fork cursor rewrites: %w", err)
	}
	defer rows.Close()
	remaining := 0
	for rows.Next() {
		var version int
		if err := rows.Scan(&version); err != nil {
			return 0, fmt.Errorf("reading fork cursor version: %w", err)
		}
		removed := false
		for _, rewrite := range mainRewrites {
			if version >= rewrite.lo && version <= rewrite.hi {
				removed = true
				break
			}
		}
		if !removed && version > remaining {
			remaining = version
		}
	}
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("reading fork cursor versions: %w", err)
	}
	return remaining, nil
}
