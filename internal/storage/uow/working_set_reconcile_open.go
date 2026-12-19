package uow

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"

	"github.com/cenkalti/backoff/v4"

	db "github.com/steveyegge/beads/internal/storage/domain/db"
	"github.com/steveyegge/beads/internal/storage/schema"
)

// warnWorkingSetReconcileRefusal reports whether a working-set reconcile open
// (providerOptions.workingSetReconcile: bd dolt commit) may continue past err,
// a refusal of the migration its open runs, warning on stderr when it may.
//
// It tolerates what server mode's lenient open tolerates for the same
// commands (internal/storage/dolt warnLenientOpenRefusal), with the same
// words: the #4566 dirty-table refusal, whose documented recovery IS the
// commit this open exists to run; the migration-consent refusal; the
// shared-store or remote-migrate gate's refusal, which the commit's own open
// meets on any behind database because the commit carries no consent; and a
// deferred ignored-cursor restore. Every other failure still fails the open,
// and the forward-drift refusal (a database ahead of this binary) is not
// among these. Before, this provider tolerated none of them, so on a
// proxied-server workspace the refusal's advice could not be followed: the
// commit's open refused, and the store stayed dirty and behind (dy-b679n).
//
// It and migrateSchemaCommand are free functions, not provider methods, for
// readThroughRefusedMigration's reason: the parity test that enumerates
// doltSQLProvider's method set as the capability surface would otherwise
// demand the notifying wrapper answer a startup helper.
func warnWorkingSetReconcileRefusal(err error, proxiedServerMode bool) bool {
	if errors.Is(err, schema.ErrIgnoredCursorRestoreDeferred) && !schema.IsMigrationLockError(err) {
		fmt.Fprintf(os.Stderr, "Warning: %v; continuing on the current schema with the saved cursor.\n", err)
		return true
	}
	var dirtyErr *schema.DirtyTablesError
	if errors.As(err, &dirtyErr) {
		fmt.Fprintf(os.Stderr,
			"Warning: %v\n"+
				"  Committing the working set at the current schema; when it completes,\n"+
				"  re-run '%s'.\n",
			dirtyErr, migrateSchemaCommand(proxiedServerMode))
		return true
	}
	var consentErr *schema.MigrateConsentError
	if errors.As(err, &consentErr) {
		fmt.Fprint(os.Stderr, consentErr.WorkingSetWarning())
		return true
	}
	var gateErr *schema.RemoteMigrateGateError
	if errors.As(err, &gateErr) {
		gateErr.Proxied = proxiedServerMode
		fmt.Fprintf(os.Stderr,
			"Warning: %s"+
				"  Working-set reconcile command: continuing on schema v%d without\n"+
				"  migrating; the commit applies to the working set at the current schema.\n",
			gateErr.UserMessage(), gateErr.CurrentVersion)
		return true
	}
	return false
}

// migrateSchemaCommand is the migrate verb this workspace's operator runs
// after the commit: a proxied-server workspace refuses the bare verb and
// takes it with --force (bd-n5e58c); every other front door takes it bare.
func migrateSchemaCommand(proxiedServerMode bool) string {
	if proxiedServerMode {
		return schema.SharedConsentCommandForced
	}
	return schema.SharedConsentCommand
}

// attachForWorkingSetReconcile puts the refused attempt's session on the
// database the commit is for, at its current schema, as the read-through of
// a refused read does (readThroughRefusedMigration). A database that cannot
// even be attached reports the refusal, the actionable half.
func attachForWorkingSetReconcile(ctx context.Context, conn *sql.Conn, database string, refusal error) error {
	if err := db.NewDDLSQLRepository(conn).UseDatabase(ctx, database); err != nil {
		if isSerializationError(err) {
			return fmt.Errorf("uow: switching to database: %w", err)
		}
		return backoff.Permanent(refusal)
	}
	return nil
}
