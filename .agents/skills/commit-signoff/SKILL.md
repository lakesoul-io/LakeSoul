---
name: commit-signoff
description: Use when creating, amending, rewording, rebasing, squashing, or fixing up commits in jj or Git. Verify DCO sign-off and AI co-authorship on every resulting commit.
---

# Commit sign-off

Use **jj** when the workspace has `.jj/` or `jj root` succeeds, even if it also
has `.git/`. Use **Git** only in a Git-only checkout. If jj fails in a known
jj workspace, resolve the error instead of switching to `git commit`.

Every commit the AI creates or modifies needs both trailers:

- `Signed-off-by` for the configured committer. Stop if Git's `user.name` or
  `user.email` is missing. Never invent an identity.
- `Co-Authored-By` for the actual AI tool. Set `ai` to the exact `Name <email>`
  from the user's instructions or repository convention. Ask if unknown.

Preserve existing trailers and avoid adding duplicate identities. Use a concise
`[Component] Description` subject. Keep personal identities out of chat output.

## jj workspace

1. Review `jj status` and `jj diff`. Select only the intended paths or hunks.
   Use jj for snapshots, commits and rewrites, not the Git index or HEAD.
2. In Bash, set `ai` as above and `message` to the full proposed description.
   For an existing change, start with its current description:
   `message=$(jj log --no-graph -r "$rev" -T 'description')`.
3. Build the trailer block without creating a Git commit. `jj git root` also
   locates the Git configuration in a secondary workspace.

```bash
set -euo pipefail
: "${ai:?Set the approved AI co-author}" "${message:?Set the commit description}"
git_dir=$(jj git root)
name=$(git --git-dir="$git_dir" config --get user.name)
email=$(git --git-dir="$git_dir" config --get user.email)
: "${name:?Missing Git user.name}" "${email:?Missing Git user.email}"
message=$(printf '%s\n' "$message" | git interpret-trailers --no-divider \
  --if-exists addIfDifferent \
  --trailer "Co-Authored-By: $ai" \
  --trailer "Signed-off-by: $name <$email>")
```

4. Run **one** of these commands:
   - New commit: `jj commit -m "$message" -- path/to/file` (replace with the
     reviewed paths; omit the paths only if all changes belong together).
   - Update a description or repair trailers: `jj describe "$rev" -m "$message"`.
     Use `jj squash` for content fixups, then check the destination description.
5. Verify the committed change, not the new empty `@`. Use `rev=@-` after
   `jj commit` or the affected change ID after a rewrite. Inspect the output
   locally for both expected identities, then check `jj status` for leftovers.

```bash
jj log --no-graph -r "$rev" -T 'description' | git interpret-trailers --parse
```

## Git-only checkout

1. Review `git status --short`, stage explicit paths with `git add -- path/to/file`,
   and inspect `git diff --cached`. Confirm the Git identity is configured.
2. For a new commit, set `message` to the subject and body, then run
   `git commit -s -m "$message" -m "Co-Authored-By: $ai"`. Git appends the
   sign-off to the trailer block.
3. Before amending, check the existing trailers. Keep commands non-interactive
   (do not open an editor):
   - To keep the existing message and only repair trailers, run
     `git commit --amend --no-edit`, passing `--signoff` only if the
     committer's sign-off is missing (repeating `--signoff` can duplicate a
     sign-off that is not the last trailer) and `--trailer "Co-Authored-By: $ai"`
     if the AI trailer is missing.
   - To rewrite the message, pass the full updated text with `-m` together with
     any needed `--signoff` and `--trailer` flags (or pipe the message through
     `git interpret-trailers` first).
4. Verify both identities with `git log -1 --format=%B | git interpret-trailers --parse`.

## Rewrites and publishing

After a rebase, squash or fixup, verify **each** resulting commit, not just the
head. Repair missing trailers on the affected revisions before publishing.

Push only with user authorization. Prefer `jj git push --remote <remote> -b <bookmark>`
in jj. Run required checks even when jj does not invoke Git hooks. If a hook
requires a Git push, push the explicit ref without creating another commit.
For rewritten history pushed with Git, use `--force-with-lease`, never plain
`--force`.
