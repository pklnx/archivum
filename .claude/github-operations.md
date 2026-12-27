# GitHub operations

Read before the first GitHub write (CLAUDE.md, "GitHub operations"). Sessions use `gh`.

| Operation | Command (`gh`) |
|---|---|
| Read an issue and its comments | `gh issue view <n> --comments` |
| Comment on an issue or PR | `gh issue comment` / `gh pr comment` |
| Change labels | `gh issue edit --add-label/--remove-label` |
| Create a sub-issue and link it | `gh issue create`, then `gh api -X POST repos/pklnx/archivum/issues/N/sub_issues -F sub_issue_id=<issue .id>` |
| Open a PR with a label | `gh pr create --label <l>` |
| Read a PR and its diff | `gh pr view`, `gh pr diff` |
| Post a PR review with comments on lines (`process.md` section 11) | `gh api -X POST repos/pklnx/archivum/pulls/<n>/reviews --input review.json`, with `{"commit_id": "<full sha>", "event": "COMMENT", "body": "...", "comments": [{"path": "a/b.go", "line": 12, "side": "RIGHT", "body": "..."}]}`; a range adds `start_line` and `start_side`; without `event` the review stays an unposted draft |
| List the review threads of a PR (id, state, place, first comment) | `gh api graphql --paginate -F pr=<n> -f query='query($pr: Int!, $endCursor: String) { repository(owner: "pklnx", name: "archivum") { pullRequest(number: $pr) { reviewThreads(first: 100, after: $endCursor) { pageInfo { hasNextPage endCursor } nodes { id isResolved path line comments(first: 1) { nodes { databaseId body } } } } } } }'` |
| Answer a review thread | `gh api -X POST repos/pklnx/archivum/pulls/<n>/comments/<databaseId of its first comment>/replies -F body=@reply.md` |
| Resolve a review thread (who may: `process.md` section 11) | `gh api graphql -f thread=<thread id> -f query='mutation($thread: ID!) { resolveReviewThread(input: {threadId: $thread}) { thread { isResolved } } }'` |
| Read check status once | `gh pr checks <n>` |
| Coordinator waits for CI (first wait until the checks appear) | background `gh pr checks <n> --watch --interval 120 >/dev/null 2>&1; gh pr checks <n>` |
| Merge | `gh pr merge <n> --squash --match-head-commit <sha>` |
| Create a milestone | `gh api -X POST repos/pklnx/archivum/milestones -f title=1.3.0 -f description='<goal>'` |
| Rename or close a milestone | `gh api -X PATCH repos/pklnx/archivum/milestones/<number> -f title=<X.Y.Z>` / `-f state=closed` |
| List milestones (with numbers) | `gh api 'repos/pklnx/archivum/milestones?state=all'` |
| Assign an issue or PR to a milestone | `gh issue edit <n> --milestone 1.3.0` (`gh pr edit` for a PR) |
