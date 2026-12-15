# This fork's lane recipe and review gate

These two sections are this fork's own. They stood in the root `AGENTS.md` and `CLAUDE.md` until the
v1.4.0 upmerge; upstream now keeps the root `AGENTS.md` under a size budget and checks every path it
names, so they live here, word for word but for three links, and the root file's routing table points at this page.

## Citadel Codex lane environment recipe

Last checked: 2026-09-14 for `aphexcx/beads`, base
`integrated-20260831` at `ca61b9bbcccb346a5c2a39d1593eec26c7926318`.
Citadel dispatches should link to this section. These are host and fork facts
from the five 2026-09-12 rounds, not upstream requirements. The 14 facts below
name the papercuts they retire; records live in the city's `.papercuts.jsonl`.
Use [engdocs/TESTING.md](TESTING.md) for test selection.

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
Source `.buildflags` in the command's shell; it exports the tag in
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
   `Agent-Signature:` per [engdocs/AGENT_SIGNING.md](AGENT_SIGNING.md);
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
