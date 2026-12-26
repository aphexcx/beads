package schema

import (
	"context"
	"fmt"
	"slices"
	"sort"
)

// refuseDirtyTablesBeforeWrites is the pass's dirty-table guard (#4566), asked
// before the pass writes anything: before the dolt_ignore seed and its commit,
// the tracked ignored-cursor heal, the unstaging of pre-existing staged tables
// and the fork-lineage cursor rewrites. A pass this guard refuses leaves the
// store exactly as it found it — HEAD, the staged and working sets, dolt_ignore
// and both cursors — so the recovery the refusal prints (commit the working set
// at the current schema, then migrate) starts from the store the operator had.
//
// Asked any later, the refusal came after those writes. On a store this
// lineage's v1.3.1 build left (main 73, ignored 29) the pass had committed its
// seed and deleted cursor rows 70-73 and 25-29 before it refused, so a refused
// `bd migrate schema` left the store between two schemas, its cursors reading
// 66 and 24 (the beads 15 upmerge reviews, row 33).
//
// It reads the store as the preparations will leave it, without making them:
//   - the committable dirty set as it reads once seedDoltIgnorePatterns has
//     inserted its missing patterns (a table those patterns ignore is
//     clone-local and is not refused, exactly as after the seed);
//   - each cursor as it reads once the planned rewrites have deleted their
//     rows. On the v73 store the pending main migrations are 67-78, not 74-78,
//     and 0067 alters issues: a check against the cursor as recorded would let
//     a dirty issues table through to the late guard, after the writes.
//
// The dependency re-key has a dirty-table refusal of its own
// (rekeyDependencyIDs): it runs after the main series, so on a store whose
// only dirty table is an edge table it must rewrite, the refusal came with the
// whole main series applied and committed. Its plan only reads, so it is asked
// here as well (dependencyRekeyBlockedTables). The re-key itself stays where
// it is, behind the schema migration 0050 asserts, and still plans again.
//
// The same guard still runs in migrateUpAfterReconcile, on the state the
// preparations did leave: it refuses there only if that state differs from
// the one read here (another client of a shared server writing in between).
func refuseDirtyTablesBeforeWrites(ctx context.Context, db DBConn, forkRewrites []cursorRewrite) error {
	dirty, err := committableDirtyTablesAfterSeed(ctx, db)
	if err != nil {
		return fmt.Errorf("reading pre-migration status: %w", err)
	}
	if len(dirty) == 0 {
		return nil
	}
	// An interrupted ignored-cursor repair (#4356) can leave the live cursor
	// dropped with its rows only in the scratch copy, which the heal restores
	// (or declines to restore) before the late guard reads the cursor. That
	// cursor cannot be read here as the pass will read it, so on such a store
	// the decision stays with the late guard, as it was before this check:
	// a fault state, which the heal clears on the next open.
	stray, err := showTableExists(ctx, db, ignoredCursorUntrackTempTable)
	if err != nil {
		return fmt.Errorf("probing %s: %w", ignoredCursorUntrackTempTable, err)
	}
	if stray {
		return nil
	}
	mainVersion, err := mainSource.currentVersionAfterRewrites(ctx, db, forkRewrites)
	if err != nil {
		return fmt.Errorf("reading pre-migration schema version: %w", err)
	}
	ignoredVersion, err := ignoredSource.currentVersionAfterRewrites(ctx, db, forkRewrites)
	if err != nil {
		return fmt.Errorf("reading pre-migration ignored schema version: %w", err)
	}
	auxRekeyExempt, err := auxRekeyExemptTablesFor(ctx, db, mainVersion, ignoredSource.pendingVersionsAfter(ignoredVersion), dirty)
	if err != nil {
		return err
	}
	for name := range auxRekeyExempt {
		delete(dirty, name)
	}
	touched, err := mainSource.pendingMigrationDirtyTablesAfter(mainVersion, dirty)
	if err != nil {
		return fmt.Errorf("checking dirty tables against pending migrations: %w", err)
	}
	touchedIgnored, err := ignoredSource.pendingMigrationDirtyTablesAfter(ignoredVersion, dirty)
	if err != nil && len(touched) == 0 {
		return fmt.Errorf("checking dirty tables against pending ignored migrations: %w", err)
	}
	tables := append(touched, touchedIgnored...)
	rekeyBlocked, err := dependencyRekeyBlockedTables(ctx, db, dirty, tables)
	// As for the ignored read above: a failed read must not mask a refusal
	// already found.
	if err != nil && len(tables) == 0 {
		return fmt.Errorf("rekey dependency ids: %w", err)
	}
	tables = append(tables, rekeyBlocked...)
	if len(tables) == 0 {
		return nil
	}
	sort.Strings(tables)
	tables = slices.Compact(tables)
	return &DirtyTablesError{Tables: tables, StagedOnly: stagedOnlyTables(ctx, db, dirty, tables)}
}

// stagedOnlyTables returns the refused tables whose change exists only in the
// staged set: staged, and then taken back in the working set, which reads as
// HEAD again. `bd dolt commit` cannot clear that state (see
// DirtyTablesError.StagedOnly), so the refusal names another step for it. It
// only words the refusal: a table it cannot compare is left out and keeps the
// usual advice. dolt_diff_summary leaves out a change of schema alone, so
// dolt_schema_diff is asked too.
func stagedOnlyTables(ctx context.Context, db DBConn, dirty map[string]dirtyTableState, tables []string) []string {
	var stagedOnly []string
	for _, table := range tables {
		if !dirty[table].staged {
			continue
		}
		var changes int
		if err := db.QueryRowContext(ctx,
			"SELECT (SELECT COUNT(*) FROM dolt_diff_summary('HEAD', 'WORKING', ?)) + (SELECT COUNT(*) FROM dolt_schema_diff('HEAD', 'WORKING', ?))",
			table, table).Scan(&changes); err == nil && changes == 0 {
			stagedOnly = append(stagedOnly, table)
		}
	}
	return stagedOnly
}

// committableDirtyTablesAfterSeed is committableDirtyTables, less dolt_ignore,
// as it reads once seedDoltIgnorePatterns has run, without running it. The
// seed inserts each missing pattern as ignored, and committableDirtyTables
// leaves out every dirty table an ignored pattern matches; so a dirty table
// that a missing pattern matches is left out here too. The match is the
// database's own LIKE, the comparison dirtyTables uses. A store that is
// already seeded reads no further than committableDirtyTables, and a clean
// one stops after the one status read.
func committableDirtyTablesAfterSeed(ctx context.Context, db DBConn) (map[string]dirtyTableState, error) {
	tables, err := committableDirtyTables(ctx, db)
	if err != nil {
		return nil, err
	}
	delete(tables, "dolt_ignore")
	if len(tables) == 0 {
		return tables, nil
	}
	for _, pattern := range missingDoltIgnorePatterns(ctx, db, doltIgnoreSeedCandidates(ctx, db)) {
		rows, err := db.QueryContext(ctx, "SELECT s.table_name FROM dolt_status s WHERE s.table_name LIKE ?", pattern)
		if err != nil {
			return nil, fmt.Errorf("matching dirty tables against dolt_ignore pattern %q: %w", pattern, err)
		}
		for rows.Next() {
			var table string
			if err := rows.Scan(&table); err != nil {
				_ = rows.Close()
				return nil, err
			}
			delete(tables, table)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, err
		}
		_ = rows.Close()
	}
	return tables, nil
}

// currentVersionAfterRewrites is currentVersion as it reads once the planned
// fork-lineage rewrites on this source's cursor table have deleted their rows,
// without deleting them: the highest version outside every rewritten range,
// clamped by the same schema-reality floor readCursor applies. With no rewrite
// planned for this table it is currentVersion itself.
func (m migrationSource) currentVersionAfterRewrites(ctx context.Context, db DBConn, rewrites []cursorRewrite) (int, error) {
	var own []cursorRewrite
	for _, r := range rewrites {
		if r.table == m.cursorTable {
			own = append(own, r)
		}
	}
	if len(own) == 0 {
		return m.currentVersion(ctx, db)
	}
	//nolint:gosec // G202: m.cursorTable is one of the two hardcoded cursor table names.
	rows, err := db.QueryContext(ctx, "SELECT version FROM "+m.cursorTable)
	if err != nil {
		return 0, fmt.Errorf("projecting %s rewrites: %w", m.cursorTable, err)
	}
	remaining := 0
	for rows.Next() {
		var version int
		if err := rows.Scan(&version); err != nil {
			_ = rows.Close()
			return 0, fmt.Errorf("reading %s version: %w", m.cursorTable, err)
		}
		removed := false
		for _, r := range own {
			if version >= r.lo && version <= r.hi {
				removed = true
				break
			}
		}
		if !removed && version > remaining {
			remaining = version
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return 0, fmt.Errorf("reading %s versions: %w", m.cursorTable, err)
	}
	_ = rows.Close()
	if remaining == 0 {
		return 0, nil
	}
	floor, limited, err := m.cursorRealityFloor(ctx, db)
	if err != nil {
		return 0, err
	}
	if limited && floor < remaining {
		remaining = floor
	}
	return remaining, nil
}
