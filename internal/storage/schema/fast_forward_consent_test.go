package schema

import (
	"context"
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
)

// The smart gate's automatic fast-forward moves this clone's schema to the
// remote's, one way: a bd built for the older schema refuses the store from
// then on. It is a schema migration of this clone like any other, so it needs
// the consent every other migration needs (migrate_consent.go). These tests
// pin who may run it. The real-Dolt halves are
// TestForkV73FetchedMigratedRemoteAsksBeforeFastForwardOnSQLServer here and
// TestEmbeddedFetchedMigratedRemoteAsksBeforeFastForward in embeddeddolt.

// expectFastForwardable scripts the gate's reads for a clone at the
// convergence floor whose cached remote ref is at this binary's latest, with
// no skew: the state in which the router picks smartAdoptFastForward and the
// fast-forward would land exactly at latest.
func expectFastForwardable(mock sqlmock.Sqlmock) map[int]string {
	floor := LastNonDeterministicMigration
	expectSmartFiringGate(mock, floor)
	local := map[int]string{floor: "h1"}
	remote := map[int]string{floor: "h1", LatestVersion(): "h2"}
	expectSmartRemoteRead(mock, local, remote)
	return remote
}

func TestSmartGateFastForwardNeedsMigrateConsent(t *testing.T) {
	floor := LastNonDeterministicMigration
	latest := LatestVersion()

	t.Run("no consent: the consent refusal, and FastForward is never called", func(t *testing.T) {
		resetConsentState(t)
		t.Setenv(SmartGateEnv, "1")
		db, mock, _ := sqlmock.New()
		defer db.Close()
		remote := expectFastForwardable(mock)
		// Scripted so that a build which still fast-forwards here fails on
		// the assertions below and not on an unexpected query. A build that
		// asks first never issues it.
		expectRemoteMaxReread(mock, "", remote)

		fa := &fakeAdopter{ancestorResult: true, cleanResult: true, withFastForward: true}
		err := CheckRemoteMigrateGateForRemoteWithRemoteCheckAndAdopt(context.Background(), db, "", nil, fa.adopter())
		if fa.ffCalls != 0 {
			t.Errorf("FastForward calls = %d, want 0: a command that is neither a pull nor a migrate moved the schema without consent", fa.ffCalls)
		}
		var consentErr *MigrateConsentError
		if !errors.As(err, &consentErr) {
			t.Fatalf("gate error = %T (%v), want *MigrateConsentError", err, err)
		}
		if consentErr.CurrentVersion != floor || consentErr.LatestVersion != latest {
			t.Errorf("refusal names v%d -> v%d, want v%d -> v%d", consentErr.CurrentVersion, consentErr.LatestVersion, floor, latest)
		}
		if want := latest - floor; consentErr.Pending != want {
			t.Errorf("refusal counts %d pending, want %d", consentErr.Pending, want)
		}
	})

	for _, tc := range []struct {
		name    string
		consent func(t *testing.T)
		pull    bool
	}{
		{name: "bd migrate schema: its recorded consent lets the fast-forward run", consent: func(t *testing.T) {
			SetLocalMigrateConsent(true)
		}},
		{name: "BD_ALLOW_MIGRATE=1 lets the fast-forward run", consent: func(t *testing.T) {
			t.Setenv(AllowMigrateEnv, "1")
		}},
		{name: "bd dolt pull: the pull's own open fast-forwards with no other consent", consent: func(t *testing.T) {}, pull: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resetConsentState(t)
			t.Setenv(SmartGateEnv, "1")
			tc.consent(t)
			db, mock, _ := sqlmock.New()
			defer db.Close()
			remote := expectFastForwardable(mock)
			expectRemoteMaxReread(mock, "", remote)

			fa := &fakeAdopter{ancestorResult: true, cleanResult: true, withFastForward: true}
			adopt := fa.adopter()
			adopt.RemoteSync = tc.pull
			if err := CheckRemoteMigrateGateForRemoteWithRemoteCheckAndAdopt(context.Background(), db, "", nil, adopt); err != nil {
				t.Fatalf("gate = %v, want nil: with consent the remote's migrated schema is adopted", err)
			}
			if fa.ffCalls != 1 {
				t.Errorf("FastForward calls = %d, want 1", fa.ffCalls)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatalf("unmet expectations: %v", err)
			}
		})
	}

	// A store served to other workspaces never fast-forwards on its own,
	// consent or not: that stop is the shared gate's and stays as it was.
	for _, consented := range []bool{false, true} {
		name := "shared store, no consent: the adopt directive, no fast-forward"
		if consented {
			name = "shared store, migrate consent: still the adopt directive, no fast-forward"
		}
		t.Run(name, func(t *testing.T) {
			resetConsentState(t)
			t.Setenv(SmartGateEnv, "1")
			SetLocalMigrateConsent(consented)
			db, mock, _ := sqlmock.New()
			defer db.Close()
			expectFastForwardable(mock)

			// Not even for the pull: the shared arm is decided before the
			// fast-forward's consent is looked at.
			fa := &fakeAdopter{ancestorResult: true, cleanResult: true, withFastForward: true}
			adopt := fa.adopter()
			adopt.RemoteSync = true
			err := checkRemoteMigrateGate(context.Background(), db, "", nil, adopt, true)
			var gateErr *RemoteMigrateGateError
			if !errors.As(err, &gateErr) {
				t.Fatalf("gate error = %T (%v), want *RemoteMigrateGateError", err, err)
			}
			if gateErr.Decision != gateDecisionAdoptFastForward {
				t.Errorf("Decision = %q, want %q", gateErr.Decision, gateDecisionAdoptFastForward)
			}
			if fa.ffCalls != 0 {
				t.Errorf("FastForward calls = %d, want 0 on a shared store", fa.ffCalls)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatalf("unmet expectations: %v", err)
			}
		})
	}
}
