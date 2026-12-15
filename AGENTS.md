# Beads — Contributor Agent Instructions

This file is for agents and humans **developing beads** (`bd`). If you are
using `bd` to track work in your own project, read the user docs instead:
[docs site](https://beads.gascity.com/) and
[IDE and agent setup](docs/getting-started/ide-setup.md).

<!-- Contributor-only file. Do not run `bd setup` or `bd init` against this
checkout: they would inject the end-user beads integration block here. -->

Nested `AGENTS.md` files hold area-specific rules; the routing table at the
end lists them. `CLAUDE.md` files are symlinks to their sibling `AGENTS.md`.

## How work flows here

GitHub Issues is the public tracker. Use an issue when it adds context
reviewers need: a user-visible bug, a behavior or design change worth
discussing, or work that spans several PRs. The issue carries the
reproduction, impact, and evidence for a bug, or the motivation, impact, risk,
and verification plan for a change. Small, self-explanatory changes (typos,
flaky tests, refactors, CI or docs tweaks) can go straight to a PR whose body
explains the why.

1. If the change warrants an issue, find or file one with the bug or feature
   form. It does not need maintainer approval first; file it before or
   alongside the PR.
2. Work on a branch, open a PR against `main` (its body says
   `Closes #<issue>` when there is one), and let CI and review run.
3. Maintainers triage issues with `status/needs-triage`, `status/needs-info`,
   `status/needs-repro`, `status/needs-design`, and `status/accepted`
   (confirmed); see [CONTRIBUTING.md](CONTRIBUTING.md).

Maintainers also keep an internal bd ledger. It is optional for contributors
and not a substitute for the GitHub issue.

## Agent contribution policy

- File an issue when the change warrants one (see above). When you do, use
  the bug or feature form fields, fill each from evidence, and answer
  `NOT_ENOUGH_INFO` where the evidence runs out.
- A human reviews and stands behind every issue and PR an agent drafts.
  Evidence that the change works end-to-end is required; "unit tests pass"
  alone is not evidence.
- Before implementing work, opening a PR, or merging/closing a PR, run the PR
  preflight:
  ```bash
  scripts/pr-preflight.sh --search "<topic keywords>" --repo gastownhall/beads
  scripts/pr-preflight.sh <pr-number> --repo gastownhall/beads
  ```
  The preflight is the agent gate for PR handling; do not rely on
  auto-discovery of CONTRIBUTING.md.
- Use `gh` for GitHub issues and PRs, not browser tools. Write PR, issue,
  comment, and review bodies to a file, run `scripts/gh-body-lint <body-file>`,
  and pass the file with `gh ... --body-file`. Sign agent-written GitHub
  comments and reviews per [engdocs/AGENT_SIGNING.md](engdocs/AGENT_SIGNING.md).

## Contributor protection

External contributor PRs have priority. Read [CONTRIBUTING.md](CONTRIBUTING.md)
— it contains promises we've made to contributors — and, before triaging,
reviewing, landing, closing, or otherwise maintaining PRs,
[PR_MAINTAINER_GUIDELINES.md](PR_MAINTAINER_GUIDELINES.md). The maintainer
policy is to maximize community throughput: find useful contributor value,
absorb or transform it locally when practical, preserve attribution, and use
request-changes only as a last resort.

Before implementing any feature or fix, check for existing open PRs on the
same topic. If one exists:

1. **Review it first** — read the diff, understand the approach.
2. **Build on their work, don't rewrite it** — check out their branch,
   fix/adapt as needed.
3. **Preserve their tests** — keep them unless they're wrong.
4. **Attribute properly** — `Co-authored-by:` in commits, reference their PR.
5. **Never close or supersede their PR silently.** If a rewrite is
   unavoidable, explain why on the original PR and credit their design/tests.

## Scope: where a change belongs

Read [engdocs/PROJECT_CHARTER.md](engdocs/PROJECT_CHARTER.md) before adding
feature surface area. Beads owns issue tracking primitives and should not
encode orchestration-layer policy, become a storage engine, or casually expand
the database schema when metadata would work. Prefer, in order: issue
metadata over new fields, a flag on an existing command over a new command,
an integration or plugin over core, and leave orchestration policy to the
orchestration layer.

**Storage boundary.** Beads talks to storage through a driver interface
(`dolthub/driver` for Dolt). Do not add beads-side flocks, engine
introspection, storage-specific retry or crash-recovery logic, or public SDK
return types that leak driver internals. If the boundary is too narrow, widen
the interface or route the issue to the driver instead of patching around it
in beads. One maintainer-granted exception: `databaseLocked` in
`internal/doltserver` takes a shared, non-blocking lock on Dolt's own
`.dolt/noms/LOCK` and releases it at once (it never creates or writes the
file), only to decide whether the workspace's Dolt database directory (the
store's CLI directory: `.beads/dolt/<db>` by default, or `<db>` under a
custom `dolt_data_dir` or under the shared server's data directory) is served
by a live dolt process, so bd runs the dolt CLI there only for a served
directory. A busy lock (another process holds it, as every dolt process with
the database open does) counts as served. A probe
that cannot open the file, or whose lock call fails for any other reason,
counts as not served, which sends bd through the SQL server (the safe
direction). The exception ends once the Dolt driver can report whether a
directory is served, and covers no other lock (the test-only
`testutil.HoldDoltDatabaseLock` is outside it). The same proof also reads
Dolt's `.dolt/sql-server.info` for the port and PID it names, as the dolt CLI
does, the way bd already reads the remotes in Dolt's repo state file
(`PersistedRemoteInfos`). `bd doctor` support for
embedded mode is enabled one subcommand at a time, each human-vetted
(GH#3794): do not lift the embedded-mode gate in
`cmd/bd/doctor.go` wholesale, and keep database-layer checks and fixes
server-gated until the driver interface covers them.

**Layering.** Schema → `internal/storage/issueops` → `cmd/bd`. Add new
primitives at the lowest layer first, one layer per PR, stacked when a fix
spans layers. See
[CONTRIBUTING_PR_GUIDELINES.md](CONTRIBUTING_PR_GUIDELINES.md).

## Build, test, lint

Bazel is the build and test system: CI gates on the `bazel test` lanes in
`.github/workflows/bazel.yml`, and nogo (lint + vet), gofmt and the repository
guards exist only as Bazel targets. Install
[Bazelisk](https://github.com/bazelbuild/bazelisk) as `bazel`; the pre-commit
and pre-push hooks need it.

```bash
make test          # bazel test //... --config=ci: the CI test lane (nogo, gofmt, guards, unit tests)
make check         # testing.Short policy + make ci-pr-lint + make test
make ci-pr-lint    # nogo lint + vet gate, native plus windows/darwin
make check-docs    # bazel docsync + doc freshness, then the CLI flag check
make bazel-sync    # after adding/removing/renaming Go files or changing imports/go.mod
make install       # build and install bd to ~/.local/bin (canonical)
```

- Each other tier has its own lane (`--config=integration`, `doltserver`,
  `embedded`, ...); [engdocs/TESTING.md](engdocs/TESTING.md) lists the exact
  command per lane and is the canonical source for test selection, design,
  and PR-readiness gates.
- Where actions run: contributors add `--config=fork-cache` (rbe-west's
  anonymous read-only cache; nothing is uploaded), maintainers with an rbe-west
  certificate `--config=remote-exec`, agent hosts whose `~/.bazelrc` names the
  executor neither. Make yours the default with a `build --config=...` line in
  the gitignored `.bazelrc.local`, or pass `BAZEL_FLAGS=...` to make.
- Agents run tests only with `bazel test`, also while iterating on one
  behavior:

  ```bash
  bazel test //cmd/bd:bd_test --config=ci --test_filter='^TestName$' --test_output=all
  ```

  A target also passes when the test never ran (a filter that matches
  nothing, a skip, a file the configuration does not compile), so count a run
  only when its log shows `--- PASS: TestName` and no `--- SKIP` for the test
  or a `TestName/...` subtest: Go prints `--- PASS` for a test whose every
  subtest skipped. "Check That the Test Ran" in
  [engdocs/TESTING.md](engdocs/TESTING.md) names the tests `--config=ci` does
  not run (Dolt-backed, `-short`-gated, integration-tagged, `TestEmbedded*`
  and embedded-Dolt, files `BUILD.bazel` does not list) and the way into
  each. An unchanged target returns its cached result, which is the same
  evidence. Finish with `make test`.
- Agents do not run `go test` (`./scripts/test.sh`, `make test-go`): CI does
  not enforce it, it skips nogo, gofmt and the guards, and agent hosts may
  refuse it. It stays a convenience for humans working offline. The exception
  is regenerating golden files (`make corpus-regen`, `make githooks-regen`,
  `BD_UPDATE_GOLDEN=1`), which Bazel cannot do: see "Regenerating Golden
  Files" in [engdocs/TESTING.md](engdocs/TESTING.md).
- **Do NOT** use `go build -o bd ./cmd/bd`, `go install ./cmd/bd`, or raw
  `go run ./cmd/bd ...`: they bypass the canonical build path, leave stale
  binaries, and raw `go run` misses the `gms_pure_go` tag. Use `make install`,
  `./bd`, or `go run -tags gms_pure_go ./cmd/bd ...`.
- All new features need tests.
- **Never pollute a production database with test issues.** Use `t.TempDir()`
  in Go tests and a disposable working directory for manual `bd` experiments.
- `make ci-pr-lint` must pass with zero issues; see
  [engdocs/LINTING.md](engdocs/LINTING.md).
- If BUILD files are out of sync and you cannot run `make bazel-sync`, CI
  syncs them: on same-repo PRs the bazel-autofix workflow pushes the fix to
  your branch (pull before pushing again); fork PRs get a comment with an
  apply recipe.
- If you changed behavior, update the user docs (`docs/`, via the
  `beads-docs` skill) or README in the same PR.

## Commits and PRs

- Conventional Commits: `type(scope): summary` (`fix`, `feat`, `docs`,
  `test`, `refactor`, `chore`, `ci`, `perf`).
- For agent-prepared commits, include the `Agent-Signature:` trailer described
  in [engdocs/AGENT_SIGNING.md](engdocs/AGENT_SIGNING.md). Use
  `unknown-model` or `unknown-reasoning` when reliable runtime metadata is
  unavailable.
- Maintainers working from the internal ledger may also end the subject with
  the bead ID, e.g. `(bd-abc)`, so `bd doctor` can detect orphaned issues.
- Work on a feature branch and open a PR against `main`; direct pushes to
  `main` are reserved for releases and narrow operational fixes.
- When the user asks to bump the version, use `./scripts/bump-version.sh`; the
  full release process is in [RELEASING.md](RELEASING.md).

## Ending a session

Do not push to `main`. Before handing off:

1. Run the quality gates your change needs (`make test`, `make ci-pr-lint`,
   and the other Bazel lanes [engdocs/TESTING.md](engdocs/TESTING.md)
   selects). If gates are broken on `main`, report it as a P0 issue.
2. Record follow-up work as GitHub issues (or ledger beads, for maintainers).
3. Commit, push, or open a PR only when the person you are working for asked
   you to. Report changed files, validation run, and anything left open.

## CLI output

**NEVER use emoji-style icons** (🔴🟠🟡🔵⚪) in CLI output. **ALWAYS use small
Unicode symbols** with semantic colors: status `○ ◐ ● ✓ ❄`; priority as a
`P0`–`P4` label with color (no status glyph). The full visual design system
and CLI design principles are in
[engdocs/UI_PHILOSOPHY.md](engdocs/UI_PHILOSOPHY.md).

## Non-interactive shell commands

Agents cannot answer prompts. Use `cp -f`, `mv -f`, `rm -f`, `rm -rf`,
`cp -rf` (these may be aliased to `-i`); `scp`/`ssh -o BatchMode=yes`;
`apt-get -y`; `HOMEBREW_NO_AUTO_UPDATE=1 brew`. **DO NOT use `bd edit`** — it
opens `$EDITOR`; use `bd update <id> --title/--description/--design/--acceptance/--append-notes`
(pipe text with special characters via `--description=-`).

## Routing table

| When you are touching… | Read first |
|---|---|
| `cmd/bd/` (commands, output, proxied-server routes) | [cmd/bd/AGENTS.md](cmd/bd/AGENTS.md) |
| `engdocs/` (contributor and internals docs) | [engdocs/AGENTS.md](engdocs/AGENTS.md) |
| `docs/` (the published user docs) | `.claude/skills/beads-docs/SKILL.md` |
| Any Go test | [engdocs/TESTING.md](engdocs/TESTING.md) |
| Lint failures or `.golangci.yml` | [engdocs/LINTING.md](engdocs/LINTING.md) |
| A new storage operation or issueops role | [engdocs/ADDING_AN_ISSUEOPS_ROLE.md](engdocs/ADDING_AN_ISSUEOPS_ROLE.md) |
| Schema migrations | [internal/storage/schema/migrations/README.md](internal/storage/schema/migrations/README.md) |
| Dolt concurrency, server vs embedded mode | [engdocs/design/dolt-concurrency.md](engdocs/design/dolt-concurrency.md) |
| Errors returned to users | [engdocs/ERROR_HANDLING.md](engdocs/ERROR_HANDLING.md) |
| The `bd serve` HTTP surface | [engdocs/SERVE_RUNBOOK.md](engdocs/SERVE_RUNBOOK.md) |
| A new example under `examples/` | `examples/README.md` — give the example its own README and link it there |
| Releases and version bumps | [RELEASING.md](RELEASING.md) |
| Scope questions | [engdocs/PROJECT_CHARTER.md](engdocs/PROJECT_CHARTER.md) |
| Planned work and priorities | [ROADMAP.md](ROADMAP.md) |

## Citadel Codex lane environment recipe

Last checked: 2026-09-14 for `aphexcx/beads`, base
`integrated-20260831` at `ca61b9bbcccb346a5c2a39d1593eec26c7926318`.
Citadel dispatches should link to this section. These are host and fork facts
from the five 2026-09-12 rounds, not upstream requirements. The 14 facts below
name the papercuts they retire; records live in the city's `.papercuts.jsonl`.
Use [engdocs/TESTING.md](engdocs/TESTING.md) for test selection.

### 1. Use the assigned fork workspace

When a beads assignment explicitly calls for a cross-repository checkout,
fetch `origin integrated-20260831` from `/Users/tailor512/code/beads` and create
the assigned branch under `/Users/tailor512/code/beads-wt/<bead-id>`. Record the
fetched base SHA and compare the branch with `gc.work_branch`, updating that
metadata through GC if needed. The gascity-packs lane is a different repository;
leave that lane and the human clone checkouts untouched. This is the explicit
bead-specific workspace exception, not a general instruction to create worktrees.
Retires: `pc_dee0377ecf38`.

### 2. Source the Go build flags

Use `gms_pure_go` for both vet and test: the default CGO regex path needs
`go-icu-regex`'s `unicode/regex.h`, absent from this host's default include paths.
Source [.buildflags](.buildflags) in the command's shell; it exports the tag in
`GOFLAGS`. For explicit tags, compose them as `-tags=gms_pure_go,integration`.
Retires: `pc_9290edaca46c`.

```bash
(
  source .buildflags
  go vet ./...
  env -u BEADS_DOLT_SERVER_PORT -u BEADS_DOLT_PORT \
    go test -tags=gms_pure_go ./test/docsync
)
```

### 3. Own the SQL test server

Run SQL-server tests on a disposable, test-owned `dolt sql-server`, bound to
`127.0.0.1` on a free port, with temporary data and home directories, a readiness
check, and cleanup of that exact child process. The OrbStack Docker socket may
be unavailable. The existing `startScratchDoltServer` in
`internal/storage/schema/fork_reconcile_sqlserver_test.go` implements this
lifecycle; its tests need the local `dolt` binary and must actually run rather
than skip when supplying integration evidence. Retires: `pc_a7caea63ea55`.

Set `BEADS_TEST_SERVER=1` explicitly in the test/client process, alongside
`BEADS_TEST_MODE=1`, only after establishing ownership of the disposable server:
test-prefixed databases can otherwise be refused even on the intended fixture.
These flags do not redirect a connection or make a live server disposable.
Retires: `pc_340a5f16101b`.

### 4. Clear the live port before test subprocesses

Unset both ambient `BEADS_DOLT_SERVER_PORT` and legacy `BEADS_DOLT_PORT` for
test subprocesses: this lane can inherit the live server's port `10232`, and
direct package tests do not all sanitize it. Let a test-owned helper choose
its port; if a fixture client requires port variables, set them only to the
verified disposable server's port after clearing the inherited values.
Retires: `pc_687cae568aaa`.

```bash
env -u BEADS_DOLT_SERVER_PORT -u BEADS_DOLT_PORT \
  BEADS_TEST_MODE=1 BEADS_TEST_SERVER=1 \
  go test -tags=gms_pure_go -count=1 -v \
    ./internal/storage/schema -run '^TestForkReconcile_.*OnSQLServer$'
```

Check the verbose output for actual runs and named skips. The ordinary
`scripts/test.sh` runner deliberately defaults to skipping Dolt; consult its
documented opt-ins when choosing that runner.

### 5. Keep source-only Git hooks process-local

For an authorized source-only commit or push, use `git -c
core.hooksPath=/dev/null` after running the relevant checks directly:
`.githooks/pre-commit`, `prepare-commit-msg`, and `pre-push` invoke installed
`bd` against repository state, including for non-Go commits. Do not persist a
hooksPath change or edit the hooks. Retires: `pc_3b8598004f18`, `pc_80035df1c222`.

```bash
git -c core.hooksPath=/dev/null commit -F "$commit_message_file"
```

### 6. Use the stored aphexcx identity for the fork

The lane's session credential resolved to `citadel-mayor`, which lacks fork
write access; the SSH alternative had no authorized key. Use the stored
`aphexcx` login process-locally for both HTTPS Git and `gh`, and verify the login
name without printing credentials. Clear ambient token overrides when loading
the profile. Never write the loaded token to a file, remote URL, or evidence,
and do not switch shared authentication state. Retires: `pc_d0bf719fcdc1`,
`pc_f12bf25c0676`, `pc_cd45d4de133c`.

After validation and review, this subshell pushes the current assigned branch;
run it only in that branch's beads worktree. Prepare `pr_body_file` beforehand
and keep the PR draft for the mayor's gate, Fable read, and Afik's merge word.

```bash
(
  set +x
  set -e
  unset GH_TOKEN GITHUB_TOKEN
  export GH_CONFIG_DIR=/Users/tailor512/.config/gh-aphexcx
  GH_TOKEN="$(gh auth token --hostname github.com --user aphexcx)"
  test -n "$GH_TOKEN"
  export GH_TOKEN
  test "$(gh api user --jq .login)" = aphexcx
  lane_branch="$(git branch --show-current)"
  test -n "$lane_branch"
  git -c core.hooksPath=/dev/null -c credential.helper= \
    -c 'credential.helper=!gh auth git-credential' \
    push -u origin "HEAD:refs/heads/$lane_branch"
  gh pr create --repo aphexcx/beads --base integrated-20260831 \
    --head "$lane_branch" --draft --title "$pr_title" --body-file "$pr_body_file"
)
```

### 7. Select Bash 5 for scripts using mapfile

`/usr/bin/env bash` resolves to macOS Bash 3.2 in this lane; it lacks `mapfile`,
which `scripts/check-build-tags.sh` needs. The installed Bash 5.3.3 was verified
at the path below on the date above. Recheck its version if the Nix store
changes; do not assume `/opt/homebrew/bin/bash` exists. Put the Bash 5 directory
first on the command's `PATH` so nested env-bash scripts also use it.
Retires: `pc_f05016715a76`.

```bash
lane_bash=/nix/store/i2yfb9hqscbws8nqw7hkdq811x5fyc1n-bash-5.3p3/bin/bash
"$lane_bash" --version
env PATH="$(dirname "$lane_bash"):$PATH" make ci-pr-policy
```

### 8. Extract regular files for base comparisons

Filter a `git archive` extraction to regular files and directories: tracked
absolute `.claude/skills` symlinks point outside the tree and safe tar extraction
rejects them. A source comparison does not need those external skill targets.
Retires: `pc_487e31dda5de`, `pc_fb324f51c6c5`.

```bash
python3 - <<'PY'
import io
import subprocess
import tarfile
import tempfile

base_ref = "ca61b9bbcccb346a5c2a39d1593eec26c7926318"  # Use the recorded base.
archive = subprocess.check_output(["git", "archive", base_ref])
base_dir = tempfile.mkdtemp(prefix="beads-source-base-")
with tarfile.open(fileobj=io.BytesIO(archive)) as source:
    members = [entry for entry in source if entry.isfile() or entry.isdir()]
    source.extractall(base_dir, members=members, filter="data")
print(base_dir)
PY
```

### 9. Serialize Go lint and isolate its cache

Wait for each `golangci-lint` invocation to finish before starting another,
including `make ci-pr-lint`: its linter refuses a parallel run. Shared cache
diagnostics can name a sibling worktree even when `go list` resolves the current
checkout. Use one task-local `GOLANGCI_LINT_CACHE` for sequential invocations,
and `BD_LINT_NEW_FROM_MERGE_BASE=origin/integrated-20260831` for the PR wrapper's
intended scope. Retires: `pc_4fc96e5c0d1d`, `pc_b7a4a128d24b`.

### 10. Discover files without unmatched zsh globs

Use `rg --files scripts` and pass discovered, quoted paths to subsequent reads:
zsh aborts an unmatched glob such as `scripts/ci-pr-lint*` before the command
runs. Retires: `pc_ff6a923455eb`.

### 11. Distinguish recorded base failures from regressions

At `ca61b9bbc`, `make test` reproduced two `internal/storage/uow` failures:
`TestInitSchemaAcquiresMigrationLockBeforeBootstrapDDL` and
`TestInitSchemaConvergenceProbeRunsWithNoSessionDatabase`. Both report
`uow pin connection: expected a connection to be available` instead of the
migration sentinel. Compare against the same recorded base and keep the logs;
these observations are not permission to dismiss a new failure.
Retires: `pc_71dd7b139964`, `pc_b191ee6ca43e`.

That base also fails `scripts/check-testing-short.sh` and its
`TestCheckTestingShort*` regression. The fix is
[aphexcx/beads#5](https://github.com/aphexcx/beads/pull/5), still OPEN/DRAFT on
2026-09-14 and awaiting Afik's merge word. Treat this as a known base failure
until that fix lands; recheck the new base afterward. Retires: `pc_9302145f10b2`.

### 12. Provision the Linear fixtures and report body failures

The local fixture sites are `setupLabelSyncTest` in
`cmd/bd/linear_roundtrip_test.go` (the `integration` tag), `newPullProjectsEnv`
in `internal/linear/project_pull_integration_test.go`, and the four snapshot
CRUD/empty cases in `internal/storage/embeddeddolt/linear_{issue,project}_snapshots_test.go`.
They need initialized disposable Dolt fixtures, not live Linear credentials.
PR #5 introduces the named `BEADS_TEST_SKIP=linear-fixture` opt-out; do not
assume that helper exists on `ca61b9bbc` or count skipped cases as exercised.

With initialized fixtures, the eight label roundtrip cases reached their bodies
but failed because existing issue literals omit `IssueType`; the unchanged base
reproduced this. Retires: `pc_f1c0f7dcbe75`.
The unchanged `TestLinearSyncRequestProfile`, with `BEADS_PROFILE_N=10`, imported
all ten issues then failed when its HTTP mock rejected `TeamLabels` with HTTP
400. Its normal 300-issue workload retains a large-fixture short-mode skip.
Provisioning the fixture does not repair either body failure; report them
separately from prerequisite skips. Retires: `pc_1478ee93ef58`.

### 13. Resolve each skill's own catalog root

Expand the root alias attached to the specific skill using the current session's
skill-roots table, then read that skill's `SKILL.md`: skills can live under
different roots. For example, an `r1/openai-docs/SKILL.md` entry must use `r1`,
not another skill's `.agents` root. Alias numbers are session-specific.
Retires: `pc_3b87f44693c1`.

### 14. Retain optional evidence when cleanup is refused

Keep the task-created archive or lint cache and record its path if a command
guard refuses optional cleanup: deleting generated evidence is not required
for a valid comparison or handoff. Do not work around the guard.
Retires: `pc_3b1d58f34fed`, `pc_487e31dda5de`.

## Codex Review Gate (any agent shipping code)

If you're about to ship code — opening a PR, pushing a branch you intend to
merge, running `gt done`, or otherwise putting a change on a path to
production — you MUST run a local codex review on the diff first.

**This applies to crew, mayor, polecats, and any other agent producing
code.** Polecats already see this gate explicitly in `mol-polecat-work`'s
`submit-and-exit` step (via formula overlay); crew and others read it
here.

### Gate steps

1. On **Citadel**, run your own independent Codex review round through
   **`codex exec -p city -m gpt-6-astra`**, using the city's
   `/Users/tailor512/city/assets/ops/mayor-tools/codex-gate.sh` helper.
   This is the fork's reviewer route of record; no `/codex:rescue` skill
   is required. Use the bead's **QUICK / STANDARD / DEEP** class, including
   for docs when the bead explicitly requires review. Commit the changes
   first, keep the worktree clean, and review the full branch delta against
   the actual PR target (`origin/integrated-20260831` for this fork).

   For **QUICK**, run from the assigned beads worktree, replacing
   `<bead-id>` with the claimed bead:
   ```bash
   gate=/Users/tailor512/city/assets/ops/mayor-tools/codex-gate.sh
   evidence="/Users/tailor512/city/assets/pr-evidence/<bead-id>"
   mkdir -p "$evidence"
   "$gate" review --base origin/integrated-20260831 -C "$PWD" \
     --model gpt-6-astra --output "$evidence/worker-review.txt"
   ```
   The helper's `review` mode is QUICK only. For **STANDARD / DEEP**, define
   `gate` and `evidence` and create the directory as above, then write a
   prompt file there naming the required
   class, the immutable merge-base and HEAD SHAs (`git merge-base
   origin/integrated-20260831 HEAD` and `git rev-parse HEAD`), the bead's
   requirements, and the full diff to inspect. Request actionable
   CRITICAL/MAJOR/MINOR findings with file:line and a final standalone
   `VERDICT: CLEAN` or `VERDICT: BLOCK`. Then run:
   ```bash
   "$gate" exec "$evidence/worker-review-prompt.txt" -C "$PWD" \
     --model gpt-6-astra --output "$evidence/worker-review.txt"
   ```
   Both modes invoke a separate `codex exec` process with the city profile
   and a read-only review contract. Save the final answer and `.log`
   transcript; record the reviewed base/head and class with the evidence.
   A nonzero exit, missing verdict, or failed invocation does not clear the gate.
2. Address EVERY CRITICAL and MAJOR finding. MINORs may be deferred to
   followup beads (`bd create`) only if genuinely out of scope; explain
   why in the commit body.
3. Commit fixes and re-run the same class of review until clean (no
   CRITICAL/MAJOR/MINOR findings outstanding, or only deferred MINORs
   tracked by followups). Read the findings: the helper's `VERDICT: CLEAN`
   checks CRITICAL/MAJOR only, so it does not waive this MINOR requirement.
4. Add a review trailer to one of your commits and the PR body. For a
   clean QUICK round, use:
   ```
   Codex-Reviewed-By: gpt-6-astra QUICK via codex-gate.sh review -> codex exec -p city (clean: no CRITICAL/MAJOR/MINOR findings)
   ```
   For STANDARD / DEEP, name the actual class and `codex-gate.sh exec`
   route. If you deferred MINORs, for example:
   ```
   Codex-Reviewed-By: gpt-6-astra STANDARD via codex-gate.sh exec -> codex exec -p city (clean: CRITICAL/MAJOR addressed; MINORs deferred to bd-xxx)
   Followups: bd-xxx, bd-yyy
   ```
   Link the evidence in the PR prose. Keep the trailers in the final
   contiguous block, one `Key: value` per line, with a blank line before
   the block and no `---` separator or non-trailer lines inside it. Include
   `Bead:`, `Codex-Reviewed-By:`, `Fable-Reviewed-By:`, and `Co-Authored-By:`
   as the bead requires; use `Fable-Reviewed-By: pending (mayor read follows
   READY)` until that review happens. Agent-prepared commits also require
   `Agent-Signature:` per [engdocs/AGENT_SIGNING.md](engdocs/AGENT_SIGNING.md);
   use reliable runtime metadata or its `unknown-model` / `unknown-reasoning`
   placeholders, not the reviewer's identity. Amend the commit message to
   add trailers after review; a message-only amend preserves the reviewed
   tree, while any file change requires another review. The worker round
   precedes READY; the mayor's gate, Fable read, and Afik's merge approval
   remain separate requirements of the assigned bead.

### Why

The GitHub-side codex bot also reviews PRs but has been empirically less
rigorous than the independent local Codex review (it missed CRITICAL bugs
that local codex caught). The local gate is your one chance to catch
real bugs before they merge. Skipping it has shipped CRITICAL
regressions to production.

### When the gate does NOT apply

- Exploration / read-only investigation (no code change)
- Reverts and emergency rollbacks (urgency overrides; document why)
- Pure docs/config changes you've already eyeballed, unless the bead requires review
- Trivial typo fixes < ~5 lines
