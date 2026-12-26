package schema

import "strings"

// DirtyTablesError is returned by MigrateUp when pending schema migrations,
// from either the main or the ignored series, would alter committable tables
// that already have uncommitted changes in the working set. Both series are
// checked before MigrateUp writes anything, so that refusal leaves the store
// as it was: no dolt_ignore seed, no cursor heal, no unstaging, no cursor
// rewrite, no migration (refuseDirtyTablesBeforeWrites). The dependency
// re-key returns this type too, when it would rewrite such a table. That
// question is part of the same early check; the re-key asks it again when it
// runs, after the main series (each step committed) and the custom status and
// type backfill, and refuses there only if the store changed in between or the
// early check had left the decision to the later guards. Dolt-ignored tables
// (wisps, wisp_comments, ...) are exempt: their rows are clone-local and never
// staged into the migration commit, so migrations alter them in place
// (gastownhall/beads#5816). The guard protects dirty user
// data from being entangled with a migration: committing a migration's
// DDL/DML together with unrelated uncommitted rows in the same table makes
// the two impossible to separate later.
//
// The documented recovery is "bd dolt commit" (or "bd vc commit"), which
// commits the working set at the current schema so the migration can then
// run cleanly. But those commit commands also open the store, and an open
// runs MigrateUp - hitting this same guard before the commit that would
// clear the dirty state ever gets a chance to run (gastownhall/beads#4566).
// To break that deadlock, working-set-reconcile opens detect this error type
// at open time via errors.As and skip the migration instead of failing the
// open, so the commit can proceed and clear the working set. Both storage
// modes do this — embeddeddolt.OpenForWorkingSetReconcile and server mode's
// dolt.Config.LenientOpen — so the recovery this message names is reachable
// wherever the guard fires.
type DirtyTablesError struct {
	Tables []string
	// StagedOnly lists those of Tables whose change is staged and no longer in
	// the working set, which reads as HEAD again. The commit commands stage the
	// working set and commit that (DOLT_COMMIT '-Am'): with no other change
	// there Dolt answers "nothing to commit" and keeps the staged one, and the
	// next pass refuses again. bd never leaves a table so; a DOLT_ADD by hand
	// can. Resetting the table clears it.
	StagedOnly []string
}

func (e *DirtyTablesError) Error() string {
	const commit = "run 'bd dolt commit' to commit the working set at the current schema"
	advice := commit
	if len(e.StagedOnly) > 0 {
		advice = "the change in " + strings.Join(e.StagedOnly, ", ") +
			" is only staged, the working set no longer has it, and 'bd dolt commit' does not commit it: discard it with \"CALL DOLT_RESET('" +
			strings.Join(e.StagedOnly, "', '") + "')\" in SQL, or 'dolt reset " +
			strings.Join(e.StagedOnly, " ") + "' in the database directory"
		if len(e.StagedOnly) < len(e.Tables) {
			advice += ", " + commit
		}
	}
	return "pending schema migrations alter pre-existing dirty tables: " + strings.Join(e.Tables, ", ") +
		"; " + advice + ", then re-run the migration (gastownhall/beads#4566)"
}
