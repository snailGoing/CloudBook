# Repository Identity Cleanup Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:test-driven-development and execute each step in order.

**Goal:** Make the repository use `github.com/snailGoing/CloudBook` and `snailGoing <snailGoing@users.noreply.github.com>` without retaining the legacy organization identity in reachable Git history.

**Architecture:** A repository-level executable regression scans every reachable commit, Git identity, remotes, and the current module contract. The current tree is renamed first, then all branch history is rewritten for both content and author metadata from an external bundle-backed recovery point.

**Tech Stack:** Git, Bash, Go modules

**Spec:** User-confirmed repository identity in this task.

## Global Constraints

- Preserve all user-owned untracked files in the main worktree.
- Never run `git clean` or delete named Docker volumes.
- Rewrite both `master` and `feature/cloud-bookshelf-v7` before any push.
- Keep `origin` equal to `git@github.com:snailGoing/CloudBook.git`.
- Keep an external pre-rewrite bundle under `/tmp` until the user decides it is no longer needed.

---

### Task 1: Add The Repository Identity Gate

**Files:**
- Create: `scripts/check-repository-identity.sh`
- Modify: `Makefile`

**Interfaces:**
- Consumes: reachable Git refs, local Git config, remotes, and `go.mod`.
- Produces: `make test-identity`, which exits nonzero for any legacy identity occurrence.

- [ ] **Step 1: Write the failing executable test**

Create `scripts/check-repository-identity.sh` so it scans every commit returned by `git rev-list --all`, author and committer fields, remotes, local Git identity, and the module declaration.

- [ ] **Step 2: Verify RED**

Run: `bash scripts/check-repository-identity.sh`

Expected: FAIL because current files and reachable commits contain the legacy namespace and company email.

- [ ] **Step 3: Expose the gate through Make**

Add `test-identity` to `.PHONY` and make `test` depend on it.

### Task 2: Rename And Rewrite Repository Identity

**Files:**
- Modify: `go.mod`
- Modify: every tracked Go import using the old module path
- Modify: tracked historical report output containing the old module path

**Interfaces:**
- Consumes: `git@github.com:snailGoing/CloudBook.git` and the confirmed Git identity.
- Produces: rewritten branch history with unchanged application behavior and new commit SHAs.

- [ ] **Step 1: Set repository-local identity**

Run:

```bash
git config --local user.name snailGoing
git config --local user.email snailGoing@users.noreply.github.com
```

- [ ] **Step 2: Rename the module and imports**

Build the old owner from adjacent shell strings, replace the exact old module path with `github.com/snailGoing/CloudBook`, then run `go mod tidy`.

- [ ] **Step 3: Commit the current-tree change**

Run identity, Go, race, vet, Node, shell, and Compose checks, then commit with the confirmed identity.

- [ ] **Step 4: Back up and rewrite history**

Create a full bundle in a new `mktemp -d` directory. Use `git filter-branch` over `--all` with a tree filter for the old module path and an environment filter that sets both author and committer to the confirmed identity.

- [ ] **Step 5: Remove old in-repository references**

Delete `refs/original`, expire all reflogs, and prune unreachable objects. Do not delete the external bundle.

- [ ] **Step 6: Verify GREEN**

Run `make test-identity`, full Go tests, race, vet, Node checks, shell syntax, Compose config, `git fsck`, branch ancestry checks, and clean-worktree checks.

