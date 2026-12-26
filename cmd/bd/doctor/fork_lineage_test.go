package doctor

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	sqlmock "github.com/DATA-DOG/go-sqlmock"

	"github.com/steveyegge/beads/internal/config"
	"github.com/steveyegge/beads/internal/configfile"
)

// TestForkLineageStoreHasServer pins the predicate behind the fork-lineage
// server fallback: it agrees with the storage-mode predicate SharedStore used
// (an empty dolt_mode on a localhost host is embedded and has no server to
// ask), and it also honors shared-server intent from config.yaml, which the
// storage-mode predicate reads only from the environment (codex round 2,
// gp-0i4o: a YAML shared-server store with no local database directory
// otherwise lost the diagnostic).
func TestForkLineageStoreHasServer(t *testing.T) {
	// No inherited server-mode signal: the cases below set their own.
	t.Setenv("BEADS_DOLT_SERVER_MODE", "")
	t.Setenv("BEADS_DOLT_SHARED_SERVER", "")
	t.Setenv("BEADS_DOLT_SERVER_HOST", "")
	t.Setenv("BEADS_DOLT_HOST", "")
	// No user-global config.yaml (dolt.port, dolt.shared-server) may leak in.
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(home, "xdg"))
	t.Setenv("BEADS_TEST_IGNORE_REPO_CONFIG", "1")

	cases := []struct {
		name string
		cfg  configfile.Config
		yaml string
		env  map[string]string
		want bool
	}{
		{
			name: "embedded default: empty dolt_mode, localhost, no shared-server intent",
			cfg:  configfile.Config{Backend: configfile.BackendDolt, DoltDatabase: "beads_test"},
			want: false,
		},
		{
			name: "metadata.json dolt_mode=server",
			cfg:  configfile.Config{Backend: configfile.BackendDolt, DoltDatabase: "beads_test", DoltMode: configfile.DoltModeServer},
			want: true,
		},
		{
			name: "BEADS_DOLT_SHARED_SERVER=1 (the storage predicate's own shared-server leg)",
			cfg:  configfile.Config{Backend: configfile.BackendDolt, DoltDatabase: "beads_test"},
			env:  map[string]string{"BEADS_DOLT_SHARED_SERVER": "1"},
			want: true,
		},
		{
			name: "config.yaml dolt.shared-server: true (read by bd's open path, not by the storage predicate)",
			cfg:  configfile.Config{Backend: configfile.BackendDolt, DoltDatabase: "beads_test"},
			yaml: "dolt:\n  shared-server: true\n",
			want: true,
		},
		{
			name: "config.yaml dolt.mode: server",
			cfg:  configfile.Config{Backend: configfile.BackendDolt, DoltDatabase: "beads_test"},
			yaml: "dolt:\n  mode: server\n",
			want: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			beadsDir := filepath.Join(t.TempDir(), ".beads")
			if err := os.MkdirAll(beadsDir, 0o755); err != nil {
				t.Fatal(err)
			}
			cfg := tc.cfg
			if err := cfg.Save(beadsDir); err != nil {
				t.Fatalf("save metadata.json: %v", err)
			}
			if tc.yaml != "" {
				if err := os.WriteFile(filepath.Join(beadsDir, "config.yaml"), []byte(tc.yaml), 0o644); err != nil {
					t.Fatalf("write config.yaml: %v", err)
				}
			}
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			// config.yaml is read through the global viper state, the way
			// bd's own open path reads dolt.shared-server.
			t.Setenv("BEADS_DIR", beadsDir)
			config.ResetForTesting()
			if err := config.Initialize(); err != nil {
				t.Fatalf("config.Initialize: %v", err)
			}
			t.Cleanup(config.ResetForTesting)

			if got := forkLineageStoreHasServer(beadsDir); got != tc.want {
				t.Fatalf("forkLineageStoreHasServer = %v, want %v", got, tc.want)
			}
		})
	}
}

// lineageScript scripts the statements schema.VerifyForkLineageState issues,
// in order, against a sqlmock. It names each probe by what the classifier
// asks rather than by the production probe lists.
type lineageScript struct {
	mock sqlmock.Sqlmock
}

func (s lineageScript) query(sql string, value any, args ...any) {
	expectation := s.mock.ExpectQuery(regexp.QuoteMeta(sql))
	if len(args) == 1 {
		expectation.WithArgs(args[0])
	}
	if len(args) == 2 {
		expectation.WithArgs(args[0], args[1])
	}
	expectation.WillReturnRows(sqlmock.NewRows([]string{"value"}).AddRow(value))
}

// showTable answers one SHOW TABLES listing: the cursor-existence probe and
// the cursor-reality sentinels read the whole listing and look the name up.
func (s lineageScript) showTable(table string, present bool) {
	rows := sqlmock.NewRows([]string{"Tables_in_testdb"}).AddRow("issues")
	if present {
		rows.AddRow(table)
	}
	s.mock.ExpectQuery("^SHOW TABLES$").WillReturnRows(rows)
}

// cursor answers one chain's current-version read: the usable-database probe,
// the cursor table's presence, then its recorded MAX.
func (s lineageScript) cursor(table string, max int) {
	s.query("SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name = DATABASE()", 1)
	s.showTable(table, true)
	s.query("SELECT COALESCE(MAX(version), 0) FROM "+table, max)
}

// sentinels answers the cursor-reality probes of a non-zero ignored cursor:
// the two sentinel tables, the four floored tables, then leases.granted_node.
// tombstones is whether wisp_id_tombstones (upstream ignored 0030, floor 29)
// exists; grantedNode whether the column (floor 11) does.
func (s lineageScript) sentinels(tombstones, grantedNode bool) {
	for _, table := range []string{"wisps", "wisp_dependencies", "events", "bd_events_journal", "bd_events_seq"} {
		s.showTable(table, true)
	}
	s.showTable("wisp_id_tombstones", tombstones)
	s.showTable("leases", true)
	rows := sqlmock.NewRows([]string{"Field", "Type", "Null", "Key", "Default", "Extra"})
	if grantedNode {
		rows.AddRow("granted_node", "varchar(255)", "YES", "", nil, "")
	}
	s.mock.ExpectQuery(regexp.QuoteMeta("SHOW COLUMNS FROM leases LIKE 'granted_node'")).WillReturnRows(rows)
}

func (s lineageScript) row(table string, version int, present bool) {
	s.query("SELECT COUNT(*) FROM "+table+" WHERE version = ?", lineageCount(present), version)
}

func (s lineageScript) table(name string, present bool) {
	s.query("SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES", lineageCount(present), name)
}

// column answers one column probe: the session's current database, the SHOW
// TABLES listing holding table, then SHOW COLUMNS of that one table, which
// lists column only when present.
func (s lineageScript) column(table, column string, present bool) {
	s.mock.ExpectQuery(`^SELECT DATABASE\(\)$`).
		WillReturnRows(sqlmock.NewRows([]string{"DATABASE()"}).AddRow("testdb"))
	s.showTable(table, true)
	rows := sqlmock.NewRows([]string{"Field", "Type", "Null", "Key", "Default", "Extra"}).
		AddRow("zz_other_column", "int", "YES", "", nil, "")
	if present {
		rows.AddRow(column, "varchar(255)", "YES", "", nil, "")
	}
	s.mock.ExpectQuery("^SHOW COLUMNS FROM `" + table + "`$").WillReturnRows(rows)
}

func (s lineageScript) index(table, index string, present bool) {
	s.query("SELECT COUNT(*) FROM INFORMATION_SCHEMA.STATISTICS", lineageCount(present), table, index)
}

func (s lineageScript) defaultDropped(table string) {
	s.query("SELECT COLUMN_DEFAULT FROM INFORMATION_SCHEMA.COLUMNS", nil, table, "id")
}

// mainForkEffects answers the four effects of the fork's main files.
func (s lineageScript) mainForkEffects(externalRef bool) {
	s.table("linear_label_snapshots", true)
	s.column("comments", "external_ref", externalRef)
	s.column("comments", "updated_at", true)
	s.table("attachments", true)
}

// mainTail answers what every main chain past the bd-dn6 reconcile shows.
func (s lineageScript) mainTail(deferIndex bool) {
	s.index("comments", "idx_comments_external_ref", true)
	s.index("issues", "idx_issues_status_updated_at", true)
	s.index("issues", "idx_issues_defer_until", deferIndex)
	s.defaultDropped("events")
	s.defaultDropped("comments")
}

func lineageCount(present bool) int {
	if present {
		return 1
	}
	return 0
}

// A pre-upmerge ignored cursor is clamped to 11 because leases.granted_node
// does not exist yet. Doctor must still name the scheme, or report the
// recorded MAX refusal, rather than claim the schema was verified. The same
// holds for a store on the fork's numbering before the v1.4.0 upmerge, which
// doctor names by its own scheme; a store at this lineage's latest numbers
// reads as reconciled.
func TestCheckForkMigrationLineage_CursorSchemes(t *testing.T) {
	type shape int
	const (
		bdDn6 shape = iota
		upmerge2026
		bothOlder
		forkV73
		reconciled
	)
	cases := []struct {
		name                string
		shape               shape
		mainMax, ignoredMax int
		missingDeferIndex   bool
		missingExternalRef  bool
		status              string
		detail              string
	}{
		{name: "bd-dn6", shape: bdDn6, mainMax: 54, ignoredMax: 11, status: StatusWarning, detail: "This database shows the bd-dn6 scheme."},
		{name: "2026-08 upmerge", shape: upmerge2026, mainMax: 73, ignoredMax: 22, status: StatusWarning, detail: "This database shows the 2026-08 upmerge scheme."},
		{name: "both schemes", shape: bothOlder, mainMax: 54, ignoredMax: 22, status: StatusWarning, detail: "This database shows the bd-dn6 and 2026-08 upmerge schemes."},
		{name: "missing upstream tail effect", shape: upmerge2026, mainMax: 73, ignoredMax: 22, missingDeferIndex: true, status: StatusError, detail: "Missing: index issues.idx_issues_defer_until (upstream 0052)."},
		{name: "missing main effect", shape: upmerge2026, mainMax: 73, ignoredMax: 22, missingExternalRef: true, status: StatusError, detail: "schema_migrations records fork migrations 70-73 but column comments.external_ref (fork 0072) is missing; schema does not match the recorded cursor"},
		{name: "unexpected main MAX", shape: upmerge2026, mainMax: 74, ignoredMax: 22, status: StatusError, detail: "schema_migrations row 73 coexists with MAX(version)=74; reconciliation will refuse this cursor"},
		{name: "unexpected ignored MAX", shape: upmerge2026, mainMax: 73, ignoredMax: 26, status: StatusError, detail: "ignored_schema_migrations row 22 coexists with MAX(version)=26; reconciliation will refuse this cursor"},
		{name: "v1.4.0 upmerge", shape: forkV73, mainMax: 73, ignoredMax: 29, status: StatusWarning, detail: "This database shows the v1.4.0 upmerge scheme."},
		{name: "v1.4.0 upmerge missing main effect", shape: forkV73, mainMax: 73, ignoredMax: 29, missingExternalRef: true, status: StatusError, detail: "schema_migrations records fork migrations 70-73 but column comments.external_ref (fork 0072) is missing; schema does not match the recorded cursor"},
		{name: "v1.4.0 upmerge unexpected ignored MAX", shape: forkV73, mainMax: 73, ignoredMax: 30, status: StatusError, detail: "ignored_schema_migrations row 27 coexists with MAX(version)=30; reconciliation will refuse this cursor"},
		{name: "reconciled", shape: reconciled, mainMax: 78, ignoredMax: 34, status: StatusOK},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			s := lineageScript{mock}

			// Which upstream migrations each shape has run decides the
			// sentinels: the pre-upmerge ignored chain has neither
			// leases.granted_node nor wisp_id_tombstones; the fork's
			// numbering has the column and not the table; the reconciled
			// chain has both.
			olderIgnored := tc.shape == bdDn6 || tc.shape == upmerge2026 || tc.shape == bothOlder
			s.cursor("schema_migrations", tc.mainMax)
			s.cursor("ignored_schema_migrations", tc.ignoredMax)
			s.sentinels(tc.shape == reconciled, !olderIgnored)
			s.query("SELECT COALESCE(MAX(version), 0) FROM ignored_schema_migrations", tc.ignoredMax)

			// bd-dn6 fingerprints, cleared by upstream's row 55 on every
			// store that went through the 2026-08 upmerge.
			oldMain := tc.shape == bdDn6 || tc.shape == bothOlder
			s.row("schema_migrations", 54, true)
			s.row("ignored_schema_migrations", 11, tc.shape != bothOlder)
			s.column("issues", "lease_expires_at", false)
			s.row("schema_migrations", 55, !oldMain)

			// The 2026-08 fingerprints (73 without 56, 22 without 14)...
			merged2026 := tc.shape == forkV73 || tc.shape == reconciled
			s.row("schema_migrations", 73, !oldMain)
			if !oldMain {
				s.row("schema_migrations", 56, merged2026)
			}
			ignored22 := tc.shape != bdDn6
			s.row("ignored_schema_migrations", 22, ignored22)
			if ignored22 {
				s.row("ignored_schema_migrations", 14, merged2026)
			}
			// ...then the v1.4.0 ones (73 beside 56 without 67; 27 without
			// wisps.current_revision).
			s.row("schema_migrations", 73, !oldMain)
			if !oldMain {
				s.row("schema_migrations", 56, merged2026)
				if merged2026 {
					s.row("schema_migrations", 67, tc.shape == reconciled)
				}
			}
			ignored27 := merged2026
			s.row("ignored_schema_migrations", 27, ignored27)
			if ignored27 {
				s.table("wisps", true)
				s.column("wisps", "current_revision", tc.shape == reconciled)
			}

			unexpectedMax := strings.Contains(tc.detail, "coexists with MAX")
			switch {
			case unexpectedMax:
				// The MAX refusal is reported before any effect is probed.
			case tc.shape == bdDn6:
				s.mainForkEffects(true)
				s.table("linear_issue_snapshots", true)
				s.table("linear_project_snapshots", true)
			case tc.shape == bothOlder:
				s.mainForkEffects(true)
				s.table("linear_issue_snapshots", true)
				s.table("linear_project_snapshots", true)
				s.column("wisp_comments", "external_ref", true)
				s.row("ignored_schema_migrations", 20, true)
				s.row("ignored_schema_migrations", 21, true)
				s.defaultDropped("wisp_events")
			case tc.shape == upmerge2026:
				s.mainForkEffects(!tc.missingExternalRef)
				for _, v := range []int{70, 71, 72, 73} {
					s.row("schema_migrations", v, true)
				}
				s.mainTail(!tc.missingDeferIndex)
				s.table("linear_issue_snapshots", true)
				s.table("linear_project_snapshots", true)
				s.column("wisp_comments", "external_ref", true)
				s.row("ignored_schema_migrations", 20, true)
				s.row("ignored_schema_migrations", 21, true)
				s.defaultDropped("wisp_events")
			case tc.shape == forkV73:
				// The main chain's expected set is the 2026-08 one; the
				// ignored chain has none (its rewrite re-runs guarded files).
				s.mainForkEffects(!tc.missingExternalRef)
				for _, v := range []int{70, 71, 72, 73} {
					s.row("schema_migrations", v, true)
				}
				s.mainTail(true)
			case tc.shape == reconciled:
				for _, v := range []int{75, 76, 77, 78, 67} {
					s.row("schema_migrations", v, true)
				}
				s.mainForkEffects(true)
				s.mainTail(true)
				s.row("ignored_schema_migrations", 20, true)
				s.row("ignored_schema_migrations", 21, true)
				s.defaultDropped("wisp_events")
				for _, v := range []int{32, 33, 34} {
					s.row("ignored_schema_migrations", v, true)
				}
				s.table("linear_issue_snapshots", true)
				s.table("linear_project_snapshots", true)
				s.column("wisps", "current_revision", true)
			}

			check := checkForkMigrationLineage(context.Background(), db)
			if check.Status != tc.status {
				t.Fatalf("Status = %q, want %q; check: %+v", check.Status, tc.status, check)
			}
			if !strings.Contains(check.Detail, tc.detail) {
				t.Fatalf("Detail = %q, want %q", check.Detail, tc.detail)
			}
			if tc.status == StatusOK {
				if !strings.Contains(check.Message, "Reconciled (main=v78, ignored=v34)") || !strings.Contains(check.Message, "verified") {
					t.Fatalf("Message = %q, want the reconciled reading with both versions", check.Message)
				}
			} else if strings.Contains(check.Message, "verified") {
				t.Fatalf("false verification: %s", check.Message)
			}
			if tc.status == StatusWarning {
				for _, text := range []string{
					"bd-dn6 (the fork's main 0051-0054 and ignored 0010-0011)",
					"2026-08 upmerge (the fork's main 0070-0073 re-recorded after upstream 0056-0066, ignored 0020-0022)",
					"v1.4.0 upmerge (the fork's main 0070-0073 → 0075-0078 above upstream's 0067-0074, ignored 0025-0027 → 0032-0034 above upstream's 0025-0031)",
					"`bd migrate schema`",
				} {
					if !strings.Contains(check.Detail, text) {
						t.Errorf("Detail does not contain %q: %s", text, check.Detail)
					}
				}
				// The recorded-versus-read cursor note appears only when the
				// two disagree: a pre-upmerge chain recorded at 22 is read
				// as 11; one recorded at 11, and the fork's numbering at 29
				// (floored at 29), read as recorded.
				wantNote := olderIgnored && tc.ignoredMax > 11
				if got := strings.Contains(check.Detail, "cursor-reality check"); got != wantNote {
					t.Errorf("recorded-versus-read cursor note present = %t for recorded ignored cursor %d, want %t", got, tc.ignoredMax, wantNote)
				}
				if check.Fix != "Run `bd migrate schema` with the new binary to reconcile (one-way: older bd builds refuse the migrated database)." {
					t.Fatalf("unexpected Fix: %s", check.Fix)
				}
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// Reconciliation of the ignored chain cannot repair drift in a main chain
// that is already at its reconciled numbers.
func TestCheckForkMigrationLineage_MixedChainMissingMainEffect(t *testing.T) {
	for _, tc := range []struct {
		name       string
		ignoredMax int
		scheme     string
	}{
		{"pre-upmerge ignored chain", 22, "2026-08 upmerge"},
		{"fork-numbered ignored chain after a pulled main", 29, "v1.4.0 upmerge"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			s := lineageScript{mock}
			preUpmerge := tc.ignoredMax == 22

			s.cursor("schema_migrations", 78)
			s.cursor("ignored_schema_migrations", tc.ignoredMax)
			s.sentinels(false, !preUpmerge)
			s.query("SELECT COALESCE(MAX(version), 0) FROM ignored_schema_migrations", tc.ignoredMax)
			s.row("schema_migrations", 54, true)
			s.row("ignored_schema_migrations", 11, true)
			s.column("issues", "lease_expires_at", false)
			s.row("schema_migrations", 55, true)
			s.row("schema_migrations", 73, true)
			s.row("schema_migrations", 56, true)
			s.row("ignored_schema_migrations", 22, true)
			s.row("ignored_schema_migrations", 14, !preUpmerge)
			s.row("schema_migrations", 73, true)
			s.row("schema_migrations", 56, true)
			s.row("schema_migrations", 67, true)
			s.row("ignored_schema_migrations", 27, !preUpmerge)
			if preUpmerge {
				// The pre-upmerge ignored chain's expected set.
				s.table("linear_issue_snapshots", true)
				s.table("linear_project_snapshots", true)
				s.column("wisp_comments", "external_ref", true)
				s.row("ignored_schema_migrations", 20, true)
				s.row("ignored_schema_migrations", 21, true)
				s.defaultDropped("wisp_events")
			} else {
				s.table("wisps", true)
				s.column("wisps", "current_revision", false)
			}
			// The main chain, verified at its reconciled numbers before any
			// next-write promise: comments.external_ref is missing.
			for _, version := range []int{75, 76, 77, 78, 67} {
				s.row("schema_migrations", version, true)
			}
			s.mainForkEffects(false)
			s.mainTail(true)

			report, check := classifyForkMigrationLineage(context.Background(), db)
			if check.Status != StatusError || !strings.Contains(check.Detail, "Missing: column comments.external_ref (fork 0077).") {
				t.Fatalf("check = %+v; want error naming the missing reconciled-main column", check)
			}
			if len(report.PreMergeSchemes) != 1 || report.PreMergeSchemes[0] != tc.scheme {
				t.Fatalf("report = %+v; want the ignored chain's scheme %q retained", report, tc.scheme)
			}
			if strings.Contains(check.Detail, "will reconcile the cursor") || strings.Contains(check.Message, "verified") {
				t.Fatalf("check promises reconciliation of a missing reconciled-main effect: %+v", check)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
}
