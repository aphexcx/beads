package schema

// Consent for the smart gate's automatic fast-forward. This is a fork patch
// on upstream's remote-migrate gate: upstream's remote_migrate_gate.go calls
// fastForwardConsent in one place, and the stores set
// FastForwardAdopter.RemoteSync.
//
// When the cached remote ref is already migrated and this clone is a strict
// ancestor of it with a clean working set, the smart gate can adopt the
// remote without loss: CALL DOLT_MERGE('--ff-only', ref) lands the clone on
// the remote's schema (smartAdoptFastForward, attemptFastForward). Lossless
// is not the same as harmless. The fast-forward IS this clone's schema
// migration: it is one-way, and every bd built for the older schema refuses
// the store from then on. Upstream runs it on any writable open, which in
// embedded mode includes the open behind `bd list`. So a clone whose remote
// had been fetched was migrated by a read, at an hour nobody chose, and the
// consent every other migration of an existing database needs
// (migrate_consent.go) was never asked, because by the time MigrateUp looked
// the main chain had nothing pending.
//
// The rule here: the fast-forward runs only when the command is itself the
// operator's decision to take the remote's state, or the migration consent
// is given.
//
//   - `bd dolt pull` (FastForwardAdopter.RemoteSync): pulling the remote is
//     asking for what the remote has, its schema included.
//   - `bd migrate schema`, --force on a migrate command, or BD_ALLOW_MIGRATE
//     (BD_ALLOW_REMOTE_MIGRATE as its alias): the same consent sources
//     MigrateUp accepts, read through the same decision function, so the two
//     cannot drift apart.
//
// Every other command gets the migration-consent refusal before any write:
// the same *MigrateConsentError, with the same remedy (`bd migrate schema`),
// that a store with no remote gets. The recommendation to adopt is not
// withdrawn: with consent the gate adopts exactly as before, and the cases
// that were never auto-executed (a shared store, a remote not at this
// binary's latest, a store that cannot write) keep their adopt directives.
//
// The count in the refusal is the gate's own pending count, which is the
// fork-aware projection (PendingVersions): on a store of this lineage at 73
// that is the twelve migrations 67-78, not the five a count from MAX gives.

// fastForwardConsent reports whether this open may execute the automatic
// fast-forward to an already-migrated remote: nil when it may, the typed
// *MigrateConsentError when it must ask first. It reads no database state and
// writes nothing. current and pending are the gate's own reads.
func fastForwardConsent(adopt *FastForwardAdopter, current, pending int) error {
	if adopt != nil && adopt.RemoteSync {
		return nil
	}
	return migrateConsentDecision(current, pending)
}
