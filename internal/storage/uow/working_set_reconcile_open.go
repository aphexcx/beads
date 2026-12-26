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

// workingSetReconcileWarning reports whether a working-set reconcile open
// (providerOptions.workingSetReconcile: bd dolt commit) may continue past err,
// a refusal of the migration its open runs, and the warning it then prints
// (attachForWorkingSetReconcile prints it, once the open does continue).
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
// commit's open refused, and the store stayed dirty and behind.
//
// It and migrateSchemaCommand are free functions, not provider methods, for
// readThroughRefusedMigration's reason: the parity test that enumerates
// doltSQLProvider's method set as the capability surface would otherwise
// demand the notifying wrapper answer a startup helper.
func workingSetReconcileWarning(err error, proxiedServerMode bool) (string, bool) {
	if errors.Is(err, schema.ErrIgnoredCursorRestoreDeferred) && !schema.IsMigrationLockError(err) {
		return fmt.Sprintf("Warning: %v; continuing on the current schema with the saved cursor.\n", err), true
	}
	var dirtyErr *schema.DirtyTablesError
	if errors.As(err, &dirtyErr) {
		return fmt.Sprintf(
			"Warning: %v\n"+
				"  Committing the working set at the current schema; when it completes,\n"+
				"  re-run '%s'.\n",
			dirtyErr, migrateSchemaCommand(proxiedServerMode)), true
	}
	var consentErr *schema.MigrateConsentError
	if errors.As(err, &consentErr) {
		return consentErr.WorkingSetWarning(), true
	}
	var gateErr *schema.RemoteMigrateGateError
	if errors.As(err, &gateErr) {
		gateErr.Proxied = proxiedServerMode
		return fmt.Sprintf(
			"Warning: %s"+
				"  Working-set reconcile command: continuing on schema v%d without\n"+
				"  migrating; the commit applies to the working set at the current schema.\n",
			gateErr.UserMessage(), gateErr.CurrentVersion), true
	}
	return "", false
}

// migrateSchemaCommand is the migrate command this workspace's operator runs
// after a dirty-table refusal and the commit. A proxied-server open asks the
// shared-store gate first, so it reaches that refusal only past the gate: on a
// database with a remote that takes --force (or the variable it stands for),
// and on one without a remote the plain command does too, where --force is
// accepted as well. The forced form is therefore right for both. Every other
// front door takes the plain command.
func migrateSchemaCommand(proxiedServerMode bool) string {
	if proxiedServerMode {
		return schema.SharedConsentCommandForced
	}
	return schema.SharedConsentCommand
}

// attachForWorkingSetReconcile puts the refused attempt's session on the
// database the commit is for, at its current schema, as the read-through of
// a refused read does (readThroughRefusedMigration), and prints warning once
// it is there: an attach that fails, or is retried, must not already have said
// that the open continues. A database that cannot even be attached reports the
// refusal, the actionable half.
func attachForWorkingSetReconcile(ctx context.Context, conn *sql.Conn, database string, refusal error, warning string) error {
	if err := db.NewDDLSQLRepository(conn).UseDatabase(ctx, database); err != nil {
		if isSerializationError(err) {
			return fmt.Errorf("uow: switching to database: %w", err)
		}
		return backoff.Permanent(refusal)
	}
	fmt.Fprint(os.Stderr, warning)
	return nil
}
