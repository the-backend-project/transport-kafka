---
name: release
description: Release the library of a repository of the-backend-project to GitHub Packages, raise main to the next snapshot, and open issues in the repositories that have to adapt. Use when the user says "/release", "/release 0.6.0", "Release 0.6.0" or "Make a release".
argument-hint: <version>
---

Release the library of the repository whose checkout the skill runs in, as in
`/release` or `/release 0.6.0`. Below, V stands for the version to release, such as
`0.6.0`, and S for the next snapshot, such as `0.7.0-SNAPSHOT`.

A release is a GitHub release whose tag is the version, without a `v`. Creating it
starts the repository's workflow `maven-deploy.yml`, which sets the version of the
poms to the tag and publishes the library to GitHub Packages. GitHub Packages
doesn't replace a version that has been published, so a release can't be taken
back: a wrong one is followed by the next version. That is why the skill stops for
confirmation before it creates the release.

Find out once which repository it is and what the user can do:

```sh
git remote -v
```

The remote whose URL points to `github.com/the-backend-project/<name>` is `<base>`
below (usually `origin`), and `the-backend-project/<name>` is `<repo>`. Then:

```sh
gh repo view <repo> --json viewerPermission --jq .viewerPermission
```

Only `WRITE`, `MAINTAIN` or `ADMIN` can create a release. With less, or if no
remote points to the organization, stop and tell the user that someone who can
write to the repository has to make the release.

Write the repository's name, the version and the other values into each command,
as in `gh release list --repo the-backend-project/backend ...`, rather than keeping
them in shell variables or passing them with command substitution (`$(...)`).
Agents ask before running commands that use them, even ones the project's settings
allow. The repository's `AGENTS.md`, where there is one, says how to build it, and
its contributing guide or README may describe releases too, such as `backend`'s
`CONTRIBUTING.md` ("Making a release"). Follow what they add, but where they differ
from the steps below, the steps win: a guide's own command for the release, such
as `gh release create ... --target main`, doesn't replace step 4's, which releases
the commit whose build was checked and starts the notes at the last release.

1. **Check that you were started in a worktree.** The pull request of step 6 needs a
   branch, and the main checkout may hold the user's work in progress. Compare the
   two directories git reports:

   ```sh
   git rev-parse --path-format=absolute --git-dir --git-common-dir
   ```

   If they are the same, you are in the main checkout: stop, and ask the user to
   start you again in a worktree outside it, created with the worktree option of
   JetBrains Air or by hand from the main checkout (see "Worktrees" in
   https://github.com/the-backend-project/agents#worktrees):

   ```sh
   git fetch <base>
   git worktree add --no-track -b release-V <worktree-dir>/<repository>-release-V <base>/main
   ```

   With V in the names if the user gave it, or `release` in place of `release-V`
   if not.

   If `git status` shows changes, they may be the user's: stop, and ask the user to
   commit or move them, or to start you in a fresh worktree. Commits on the
   worktree's branch stay where they are: step 6 starts a branch of its own from
   `main`, so they don't go into its pull request.

2. **Check what is to be released.** Fetch the branches and tags:

   ```sh
   git fetch <base> --tags
   git rev-parse <base>/main
   ```

   The printed commit is the one to release, written `<sha>` below. Check that the
   repository publishes a library the way this skill expects, before anything else:

   ```sh
   git ls-tree --name-only <sha> -- pom.xml .github/workflows/maven-deploy.yml
   ```

   If it doesn't print both files, the repository has no library to release, or
   publishes it another way: stop, and tell the user what is missing. Don't create a
   release there, since a release and its tag are public as soon as they exist.

   Step 6 runs Maven after the release, when it can't be taken back, so check now
   that Maven can read every pom of `<sha>`, in a worktree of its own, which the
   worktree you are in may not match, and remove it again:

   ```sh
   git worktree add --detach <scratch-dir>/<repository>-<sha> <sha>
   mvn -B -q validate -f <scratch-dir>/<repository>-<sha>/pom.xml
   git worktree remove --force <scratch-dir>/<repository>-<sha>
   ```

   `<scratch-dir>` is a directory for temporary files outside the checkout. If
   Maven fails, stop before releasing and tell the user why. A project whose
   parent or dependencies come from GitHub Packages, such as a pom whose `<parent>`
   is `backend-parent`, needs a token for it: in a sandbox the kit
   [github-packages](https://github.com/the-backend-project/agents#reading-from-github-packages),
   outside one a `settings.xml` with the credentials of the repository the pom
   names. Maven then fails with `401 Unauthorized`.

   If the user
   named pull requests or issues that the release must have, check that each is in
   `<sha>`, not only merged: one merged after the fetch is merged, but not in
   `<sha>`. For an issue, find the pull requests that closed it:

   ```sh
   gh issue view <number> --repo <repo> --json closedByPullRequestsReferences --jq '.closedByPullRequestsReferences[].url'
   ```

   A pull request of another repository isn't part of this release: tell the user,
   and don't count it as the issue's fix. Then find the commit that merged each
   pull request, by its number or the URL printed above, and check that it is an
   ancestor of `<sha>`:

   ```sh
   gh pr view <number-or-url> --repo <repo> --json state,mergeCommit --jq '.state + " " + .mergeCommit.oid'
   git merge-base --is-ancestor <merge-commit> <sha>
   ```

   The second exits with 0 if it is. If it doesn't, because the pull request isn't
   merged, or was merged after the fetch, fetch again and start this step over
   with the new `<sha>` once it is merged. List the pull requests still open
   against `main`, `gh pr list --repo <repo> --base main --state open`, and tell
   the user about any that look meant for this release. Don't release without one
   the user asked for. A pull request that raises the version, titled "Raise the
   version to ...", isn't one: the release sets the version of the poms from its
   tag, whatever `main` has. Don't merge it first. Step 3 checks the version on
   `main`, and step 6 closes a raise that the release makes stale.

   Then check that the build of `<sha>` passed. The rulesets of `main` take only
   pull requests, which must pass the repository's required checks with their
   branch up to date with `main`, so the required checks of the pull request that
   made `<sha>` are the build of its code. Find that pull request, the one whose
   merge commit is `<sha>`, and its required checks:

   ```sh
   gh api repos/<repo>/commits/<sha>/pulls --jq '.[] | select(.merge_commit_sha == "<sha>") | "\(.number) \(.title)"'
   gh pr checks <number> --repo <repo> --required
   ```

   Don't take another pull request that contains `<sha>`, such as one whose branch
   merged `main` after `<sha>`: its checks built other code.

   Every required check must have passed, or been skipped. Don't take the runs of
   `<sha>` on `main` for the build instead: which of them build the code differs
   between repositories, and some, such as a deploy of the documentation, don't.
   Stop and ask the user if there is no such pull request, as when someone pushed
   to `main` past the rules, or if the pull request has no required checks.

   A run on `main` can still show that something is wrong with `<sha>`, so list
   them too:

   ```sh
   gh run list --repo <repo> --commit <sha> --json databaseId,workflowName,event,status,conclusion
   ```

   Wait for a run that is still going, with `gh run watch <id> --repo <repo>
   --exit-status`, given a timeout longer than the run takes, since the agent may
   stop a command after a few minutes and leave you without its exit status, or by
   checking `gh run view <id> --repo <repo> --json status,conclusion` until its
   status is `completed`. If a run failed, stop and tell the user: a release is made from
   a commit whose build passed. Don't release from another commit than `<sha>`
   without asking.

3. **Choose the version.** Find the last release, and the version on `main`, the
   project's own `<version>` in the root `pom.xml` (not that of its `<parent>`):

   ```sh
   gh release list --repo <repo> --exclude-drafts --exclude-pre-releases --limit 1000 --json tagName,publishedAt
   git show <sha>:pom.xml
   ```

   Pass `--limit`, since `gh release list` lists only the 30 newest otherwise. The
   last release is the one with the highest version among the tags, compared
   as numbers part by part (`0.10.0` is higher than `0.9.0`), not the first in the
   list, which is ordered by date: a patch of an older line, such as `0.5.2` made
   after `0.6.0`, comes first there.

   After a release, step 6 raises `main` to the next snapshot, so the version on
   `main` should be a snapshot above the last release, such as `0.7.0-SNAPSHOT`
   after `0.6.0`. If it doesn't end in `-SNAPSHOT`, or without `-SNAPSHOT` it isn't
   higher than the last release, as `0.6.0-SNAPSHOT` after `0.6.0` isn't, the raise
   after an earlier release wasn't merged. Tell the user, and look for it among the
   open pull requests that raise the version:

   ```sh
   gh pr list --repo <repo> --state open --search "Raise the version to in:title" --json number,title,headRefName,url
   ```

   Name what it prints, or say that there is none. Go on with the release: the
   version on `main` doesn't go into it, and step 6 closes the raise once `main`
   moves past it.

   List the pull requests merged since the last release from GitHub, not from the
   commit titles, which name the pull request only when it was squashed. Find the
   date of the commit where the last release and `<sha>` meet, which is the last
   release's own commit unless it was made on another branch, as a patch of an
   older line may be; the pull requests merged into `main` since; and the commits
   of the release:

   ```sh
   git merge-base <last-tag> <sha>
   git log -1 --format=%cI <merge-base>
   gh pr list --repo <repo> --base main --state merged --search "merged:>=<date>" --limit 1000 --json number,title,mergeCommit
   git rev-list <last-tag>..<sha>
   ```

   The release's pull requests are those whose `mergeCommit.oid` is among the
   commits `git rev-list` prints, whichever way they were merged: the squash
   commit, the merge commit, or the last of the rebased commits. The others were
   merged after `<sha>`, or into a release before. With no release yet, leave out
   `--search` and list the commits with `git rev-list <sha>`.

   Read those pull requests. A change is breaking if a repository that uses the
   library has to change to take the release: a public type, method, module or
   artifact renamed, changed or removed, a default or a behaviour changed that
   callers rely on, or a convention changed that another repository relies on,
   where the repository documents such conventions, as `backend`'s
   `docs/deployment.md` does.

   Work out the version these changes call for, whether or not the user gave one:

   - While below 1.0.0: the next minor version (`0.5.0` → `0.6.0`) if there is a
     breaking change since the last release, and the next patch version (`0.5.0` →
     `0.5.1`) otherwise.
   - From 1.0.0: the next major version for a breaking change, the next minor
     version for new features, and the next patch version for fixes only.
   - With no release yet: the version on `main` without `-SNAPSHOT`.

   If the user gave no version, ask them, with the agent's tool for asking the user
   questions if it has one, and propose that one. If they gave a version lower than
   that one, such as a patch version for a breaking change, warn them, and ask
   whether to go on with it or take the other, before step 4: a published version
   can't be replaced. Either way, name the breaking changes you found, or say that
   there are none, so the user can judge.

   Check that the version chosen is higher than the last release and isn't taken,
   by a tag or by a release, a draft included:

   ```sh
   git tag -l V
   gh release view V --repo <repo> --json tagName,isDraft
   ```

   The first should print nothing, and the second fail with "release not found".

4. **Confirm, then create the release.** Preview the notes GitHub generates from
   the pull requests since the last release of step 3, written `<last-tag>`. This
   creates nothing:

   ```sh
   gh api repos/<repo>/releases/generate-notes -f tag_name=V -f target_commitish=<sha> -f previous_tag_name=<last-tag> --jq .body
   ```

   Name `<last-tag>` here and below, so that the notes cover the changes of
   the pull requests of step 3: on its own, GitHub may start them from
   another release, such as a patch of an older line made later. With no release
   yet, leave out `previous_tag_name` here and `--notes-start-tag` below.

   Show the user the tag V, the commit `<sha>` with its title, the notes, and that
   creating the release publishes V, which can't be replaced. Then stop and ask
   the user to confirm, and don't go on until they do. If they want another
   version or commit, go back to step 2 or 3.

   Once confirmed, create the release on that commit, not on `main`, which may
   have moved:

   ```sh
   gh release create V --repo <repo> --target <sha> --title V --generate-notes --notes-start-tag <last-tag>
   ```

   Where the repository has a `.github/release.yml`, GitHub groups the notes by the
   labels it names.

5. **Check that the package was published.** Find the run of `maven-deploy.yml`
   that the release started, whose branch is the tag. It may take a few seconds to
   appear:

   ```sh
   gh run list --repo <repo> --workflow maven-deploy.yml --event release --limit 3 --json databaseId,headBranch,status,conclusion
   gh run watch <id> --repo <repo> --exit-status
   ```

   Wait for it as in step 2: a deploy of many modules can take longer than the
   agent lets a command run.

   If it failed, read why with `gh run view <id> --repo <repo> --log-failed` and
   stop: tell the user what failed, with the release's URL. A rerun, `gh run rerun
   <id> --repo <repo> --failed`, helps only with a failure outside the code, such
   as a network error, and only if nothing of V was published yet: GitHub Packages
   refuses to replace what was, so a rerun of a deploy that failed part way, after
   some modules were uploaded, fails again on the first of them. Look in the log of
   the run (`gh run view <id> --repo <repo> --log`) for the lines in which Maven
   uploaded an artifact of V, and propose a rerun, which the user has to agree to,
   only if there are none. Otherwise, and for a failure in the code, V stays as it
   is, and a fix goes on `main` for a release of the next version. Don't delete the
   release or its tag without asking.

6. **Raise the version on `main` to the next snapshot.** After a release V =
   `X.Y.Z`, the next snapshot S is `X.(Y+1).0-SNAPSHOT`, such as `0.7.0-SNAPSHOT`
   after `0.6.0`. Below, `<s>` is S in lower case, as in a branch name.

   First look for the open pull requests that raise the version, to S or to any
   other version, such as from an earlier run of the skill that stopped, from
   someone else, or one left open after an earlier release (step 3):

   ```sh
   gh pr list --repo <repo> --state open --search "Raise the version to in:title" --json number,title,headRefName,isCrossRepository,url
   ```

   The search matches the words anywhere in the title, so take only those whose
   title is "Raise the version to" followed by a version, and read the version from
   it. Each raises the version to S, to a version below S, such as V itself or the
   snapshot of V, which the release makes stale, or to one above S, such as the
   next major version, which someone may mean to merge later and which this step
   leaves alone. Note those below S: the end of this step closes them.

   Then look for a branch for S:

   ```sh
   git branch --list raise-version-to-<s>
   git ls-remote --heads <base> raise-version-to-<s>
   ```

   If an open pull request raises the version to S, it is the pull request of S:
   name it, and go on at the end of this step, which closes the stale raises. If
   only the branch exists, here or on `<base>`, ask the user whether to
   continue it (`git switch raise-version-to-<s>`, after `git switch --track
   <base>/raise-version-to-<s>` if it is only on `<base>`) or to remove it.

   Note the name of the branch the worktree is on (`git branch --show-current`).
   If it prints nothing, the worktree is on a detached HEAD: note the commit
   instead (`git rev-parse HEAD`). Then start a new branch from `main`, named after
   the change, such as `raise-version-to-0.7.0-snapshot`, so that nothing else on
   the worktree's branch goes into the pull request. `--no-track` keeps it from
   tracking `main` until it is pushed:

   ```sh
   git fetch <base>
   git switch --no-track -c raise-version-to-<s> <base>/main
   ```

   `main` may have moved since step 3, for example when someone raised the version
   already, so read the project's own `<version>` in the root `pom.xml` again. If
   it is already higher than V, as after a patch release, or already S, go back to
   the earlier branch with `git switch <previous-branch>`, or to the commit with
   `git switch --detach <commit>` from a detached HEAD, delete the new one with
   `git branch -D raise-version-to-<s>`, say so, and go on at the end of this step,
   which closes the stale raises.

   Delete the branch the worktree was on only if it was made for this session: the
   branch `release-V` or `release` of step 1, or one an editor such as Air made
   when it created the worktree, and only if it has no commits of its own
   (`git log <base>/main..<previous-branch>` prints nothing). Never delete `main`,
   or any other branch, which may be the user's. From a detached HEAD there is no
   branch to delete:

   ```sh
   git branch -D <previous-branch>
   ```

   Set the version of every pom, which also changes the versions of the modules in
   their dependencies on each other:

   ```sh
   mvn -B versions:set -DnewVersion=S -DgenerateBackupPoms=false
   ```

   Don't record the checksums of the versions plugin, if Maven resolves it: the
   build doesn't use it. `git status` should show only `pom.xml` files changed. Look for
   the version that `main` had, as the pom named it, such as `0.6.0-SNAPSHOT`,
   anywhere else, such as in the documentation, with `git grep -n -F
   0.6.0-SNAPSHOT`, and change it where it should follow.

   Commit as "Raise the version to S", sync with `main` (`git fetch <base>`,
   `git rebase <base>/main`), push and open a pull request, with the description in
   a quoted heredoc, never with `--body`:

   ```sh
   git push -u <base> raise-version-to-<s>
   gh pr create --repo <repo> --title "Raise the version to S" --body-file - <<'EOF'
   V is released (<release URL>), so `main` moves on to the next snapshot. ...
   EOF
   ```

   Say in the description which documentation changed, or that none needed to, and
   name the stale raises it supersedes, as in "Supersedes #10, which raises the
   version to 0.3.0-SNAPSHOT, released as 0.3.0." If the pull request of S existed
   already, name them in a comment on it instead, with `gh pr comment <number>
   --repo <repo> --body-file -`.

   Last, close the stale raises noted above, the open pull requests that raise the
   version to a version below S, once the pull request of S is open, or once you
   found `main` already at S or above:

   ```sh
   gh pr close <number> --repo <repo> --comment "Superseded by #<new>: V is released, so main moves on to S."
   ```

   If there is no pull request of S, because `main` was already at S or above, say
   in the comment instead that V is released and `main` is at its version, such as
   "V is released, and main is already at S." Then delete the branch of each one you
   closed, if the skill made it: one named `raise-version-to-<version>`, on
   `<base>`, not on a fork (`isCrossRepository` is `false`). Delete it here too if
   it is here and not checked out in a worktree (`git worktree list` shows the
   branch of each):

   ```sh
   git push <base> --delete raise-version-to-<version>
   git branch -D raise-version-to-<version>
   ```

   Leave a branch with any other name, or on a fork, as it is: it may be someone's,
   with more on it than the raise. Name it in the report.

7. **Open issues in the repositories that have to adapt.** This step needs
   judgement about what changed for whom, so read the pull requests of the release
   again (step 3) with each repository that uses the library in mind.

   Find the repositories of the organization that depend on the library, among
   those that aren't archived, with a `--limit` above their number, since only 30
   are listed otherwise
   (`gh repo list the-backend-project --no-archived --limit 1000 --json name`):

   - As a Maven dependency: the `groupId` and `artifactId`s the release publishes,
     in their poms, and the property that holds the version, such as
     `backend.version`. Read each repository's root pom, which usually names
     both:
     `gh api repos/the-backend-project/<name>/contents/pom.xml -H "Accept: application/vnd.github.raw"`,
     and the poms of its modules where the root pom doesn't, which
     `gh api "repos/the-backend-project/<name>/git/trees/HEAD?recursive=1" --jq '.tree[].path | select(endswith("pom.xml"))'`
     lists. Don't rely on `gh search code`, which misses most of the
     organization's repositories.
   - By the conventions they rely on, where the repository documents them, such
     as those `backend`'s `docs/deployment.md` describes for deploy-azure.
   - In their documentation, such as a README that names the repository or links
     to its docs.

   For each repository that depends on what the release changed, find whether an
   open issue covers it already, such as one to raise the version that is still
   open: `gh issue list --repo <dependent> --state open --search "<name> in:title"`
   with the library's or repository's name. Then:

   - If one does, comment on it with `gh issue comment <number> --repo <dependent>
     --body-file -`, saying that V supersedes the version it names, and what V
     changes for the repository.
   - Otherwise open one, titled after what the repository has to do, such as
     "Raise backend.version to 0.6.0, and read the new setting", with
     `gh issue create --repo <dependent> --title "..." --body-file - <<'EOF'`.

   Say in it which release it is, with its URL, what changed that the repository
   uses, linking the pull requests, and how to adapt: the code, configuration or
   documentation to change, as concretely as the pull requests allow. A release
   without breaking changes for the repository still needs an issue to raise its
   version where the repository pins the version and tests against it, such as in
   a property like `backend.version`. Pass the text with `--body-file` and a quoted heredoc, never
   with `--body` (see `AGENTS.md`).

   Add each new issue to the [board](https://github.com/orgs/the-backend-project/projects/1)
   as Todo, if the user has access to it. `item-add` prints the item's id, which
   goes in place of `<item-id>` in a separate command:

   ```sh
   gh project item-add 1 --owner the-backend-project \
     --url https://github.com/<dependent>/issues/<number> --format json --jq .id
   gh project item-edit --id <item-id> \
     --project-id PVT_kwDOCtCyDc4An_-_ \
     --field-id PVTSSF_lADOCtCyDc4An_-_zgfpLXU \
     --single-select-option-id f75ad846
   ```

8. **Report.** Tell the user the URL of the release, whether the package was
   published, the URL of the pull request of the next snapshot, the raises it
   superseded and closed, with the branches you deleted and those you left and why,
   the raises above S you left open, and the issues
   opened or commented on, each with its repository and URL. Name the repositories
   you looked at that needed no issue, and why. Give the absolute path of the
   worktree too: the pull request's review changes are made there, and the user
   removes it once the pull request is merged.
