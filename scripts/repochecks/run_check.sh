#!/usr/bin/env bash
# run_check.sh: run a repository guard over a declared slice of the checkout.
#
#   run_check.sh [--tree MANIFEST]... [--env NAME=RLOCATION]... \
#       [--path RLOCATION]... -- PROGRAM [ARG...]
#
# The guards under scripts/ (check-build-tags.sh, fmt-check.sh, ...) walk the
# repository root above their own directory, often with `git ls-files` or
# `git grep`. Under `bazel test` they get instead a throwaway checkout built
# from exactly their declared inputs:
#
#   --tree MANIFEST    a repo_subset manifest (tools/bazel/repo_subset.bzl),
#                      as an rlocation path: every file it lists is copied
#                      (dereferenced) to its checkout path and entered in the
#                      index, so git ls-files/grep see those files. The index
#                      holds their paths, not their contents (git add -N):
#                      git show and git grep --cached find nothing there.
#   --env NAME=RLOC    export NAME as the absolute path of a runfile (e.g.
#                      GOFMT=<the registered SDK's gofmt>).
#   --path RLOC        put the runfile's directory first on PATH.
#
# PROGRAM is a checkout path (scripts/check-build-tags.sh) when the tree holds
# it, so the guard resolves its repository root to the tree; otherwise an
# rlocation path (a Bazel-built tool). It runs from the tree's root.
set -euo pipefail

runfiles="${TEST_SRCDIR:?run_check.sh runs under bazel test}"
tree="${TEST_TMPDIR:?}/checkout"
manifests=()
path_dirs=()
envs=()
while [[ $# -gt 0 ]]; do
	case "$1" in
	--tree) manifests+=("$2"); shift 2 ;;
	--env) envs+=("$2"); shift 2 ;;
	--path) path_dirs+=("$2"); shift 2 ;;
	--) shift; break ;;
	*) echo "run_check.sh: unknown argument $1" >&2; exit 2 ;;
	esac
done
[[ $# -ge 1 ]] || { echo "run_check.sh: no PROGRAM" >&2; exit 2; }
[[ ${#manifests[@]} -gt 0 ]] || { echo "run_check.sh: no --tree" >&2; exit 2; }

rm -rf "$tree"
mkdir -p "$tree"

# The largest slice is the whole checkout, thousands of files, and a busy Mac
# can need tens of milliseconds to start a process or to create a file. So the
# files go through a few tar pipes, not a few processes per file; the pipes run
# side by side, because the disk creates several files at once in the time of
# one; and `git add -N` does not write an object per file.
copy_jobs=8

# copy_paths copies ${paths[@]} from $from to $to. -h follows the runfiles
# symlinks; -m and -o leave the sources' times and owner behind, as cp does;
# COPYFILE_DISABLE keeps macOS tar from carrying extended attributes along.
files=0
paths=()
from=""
to=""
copy_paths() {
	local count=${#paths[@]} path dir last_dir="" size start pid
	local dirs=() pids=()
	[[ $count -gt 0 ]] || return 0
	# Every directory first: two GNU tars older than 1.35 that create the same
	# one at the same time fail with "Cannot open: No such file or directory".
	for path in "${paths[@]}"; do
		dir="$to/${path%/*}"
		[[ "$dir" == "$last_dir" ]] || dirs+=("$dir")
		last_dir="$dir"
	done
	printf '%s\0' "${dirs[@]}" | xargs -0 mkdir -p
	# tar -x may leave at the end-of-archive mark; cat takes the padding after
	# it, or now and then tar -c fails with "Write error" on the closed pipe.
	size=$(((count + copy_jobs - 1) / copy_jobs))
	for ((start = 0; start < count; start += size)); do
		{
			printf '%s\n' "${paths[@]:start:size}" |
				COPYFILE_DISABLE=1 tar -c -h -f - -C "$from" -T - |
				{ tar -x -m -o -f - -C "$to" && cat >/dev/null; }
		} &
		pids+=("$!")
	done
	# One wait per pipe: a bare `wait` would hide a pipe that failed.
	for pid in "${pids[@]}"; do
		wait "$pid"
	done
	files=$((files + count))
	paths=()
}

for m in "${manifests[@]}"; do
	while read -r rel rloc; do
		[[ -n "$rel" ]] || continue
		# rloc is <repository>/<path>, rel is <tree_prefix><path>.
		path="${rloc#*/}"
		next_from="$runfiles/${rloc%%/*}"
		next_to="$tree/${rel%"$path"}"
		if [[ "$next_from" != "$from" || "$next_to" != "$to" ]]; then
			copy_paths
			from="$next_from"
			to="$next_to"
		fi
		paths+=("./$path")
	done <"$runfiles/$m"
done
copy_paths
# macOS tar copies a link that leads nowhere as a link, without an error, and
# git grep would then pass over that file.
stray="$(find "$tree" ! -type d ! -type f)"
[[ -z "$stray" ]] || { echo "run_check.sh: not regular files: $stray" >&2; exit 1; }
echo "run_check.sh: checkout of $files declared files"

git -C "$tree" init -q
git -C "$tree" add -f -N .

for e in "${envs[@]+"${envs[@]}"}"; do
	export "${e%%=*}=$runfiles/${e#*=}"
done
for p in "${path_dirs[@]+"${path_dirs[@]}"}"; do
	PATH="$(dirname "$runfiles/$p"):$PATH"
done
export PATH

program="$1"
shift
if [[ -e "$tree/$program" ]]; then
	program="$tree/$program"
else
	program="$runfiles/$program"
fi
cd "$tree"
exec "$program" "$@"
