# Contract fixtures

GitHub's answers to the REST operations and GraphQL queries that Drasi's
GitHub components use.
`tests/contracts.rs` checks the simulator's fake GitHub against them, so the
fake can't drift from GitHub in a way those components would notice. Nothing
here contacts GitHub.

## Layout

| Directory | Holds |
|---|---|
| `observed/` | Answers recorded from api.github.com, redacted. |
| `documented/` | Shapes written from GitHub's REST reference (`openapi-example`) or GraphQL reference (`graphql-reference`), or derived from a recording (`derived`), for operations with no recording yet and for the items of arrays a recording has empty. |

When both directories have a fixture, `observed/` wins, so a recording replaces
a documented shape by being added.

Each fixture is JSON:

```json
{
  "provenance": {"source": "live api.github.com", "recorded": "2026-11-17", "api_version": "2022-11-28"},
  "request": {"method": "GET", "path": "repos/{owner}/{repo}/issues/360", "query": ""},
  "response": {"status": 200, "headers": {"link": "<...>; rel=\"next\""}, "body": {}}
}
```

## The fixtures

| Fixture | Operation | Read or sent by | Source |
|---|---|---|---|
| `issue.json` | `GET /repos/{o}/{r}/issues/{n}` | source, bootstrap | observed |
| `issues-list.json` | `GET /repos/{o}/{r}/issues` | bootstrap | derived from `issue.json` |
| `pull.json` | `GET /repos/{o}/{r}/pulls/{n}` | source, bootstrap | observed |
| `pulls-list.json` | `GET /repos/{o}/{r}/pulls` | bootstrap | derived from `pull.json` |
| `commit-pulls.json` | `GET /repos/{o}/{r}/commits/{sha}/pulls` | source | derived from `pull.json` |
| `pull-reviews.json` | `GET /repos/{o}/{r}/pulls/{n}/reviews` | source, bootstrap | documented |
| `check-runs.json` | `GET /repos/{o}/{r}/commits/{sha}/check-runs` | source, bootstrap | observed |
| `combined-status.json` | `GET /repos/{o}/{r}/commits/{sha}/status` | source, bootstrap | observed |
| `issue-comments.json` | `GET /repos/{o}/{r}/issues/{n}/comments`; its items are `GET …/issues/comments/{id}` | source | observed |
| `workflow-run.json` | `GET /repos/{o}/{r}/actions/runs/{id}` | source | documented |
| `owner-repositories.json` | `GET /orgs/{o}/repos`, `GET /users/{o}/repos` | source (`owner/*`) | derived from `pull.json` |
| `repository.json` | `GET /repos/{o}/{r}` | the reaction | derived from `pull.json` |
| `hook-deliveries.json` | `GET /repos/{o}/{r}/hooks/{id}/deliveries` (and the App's and an organization's) | source recovery | observed |
| `hook-deliveries-page-param.json` | the same with `page`: refused, `422` | source recovery | observed |
| `hook-delivery.json` | `GET …/deliveries/{id}` | source recovery | documented |
| `installation.json` | `GET /repos/{o}/{r}/installation`, `/orgs/{o}/installation`, `/users/{o}/installation` | `drasi.identity-provider/github-app` | documented |
| `access-token.json` | `POST /app/installations/{id}/access_tokens` | `drasi.identity-provider/github-app` | documented |
| `agent-task-post.json` | `POST /agents/repos/{o}/{r}/tasks` | the reaction | documented |
| `agent-task-get.json` | `GET /agents/repos/{o}/{r}/tasks/{id}` | the reaction | observed |
| `workflow-dispatch.json` | `POST /repos/{o}/{r}/actions/workflows/{file}/dispatches`: `204` | the reaction | documented |
| `workflow-dispatch-run-details.json` | the same with `return_run_details: true`: `200` | the reaction | documented |
| `pull-review-comments.json` | `GET /repos/{o}/{r}/pulls/{n}/comments`; its items are `GET …/pulls/comments/{id}` | source, bootstrap | documented |
| `milestones.json` | `GET /repos/{o}/{r}/milestones?state=open`; its items are `GET …/milestones/{n}` and an issue's `milestone` | source, bootstrap | documented |
| `release.json` | `GET /repos/{o}/{r}/releases/{id}` and `…/releases/latest` | source, bootstrap | documented |
| `release-latest-none.json` | `…/releases/latest` without a release: `404` | bootstrap | documented |
| `issue-parent-none.json` | `GET /repos/{o}/{r}/issues/{n}/parent` without a parent: `404` (with one, the parent, checked against `issue.json`) | source | documented |
| `graphql-closing-issues.json` | GraphQL `ClosingIssues`: the issues a pull request closes | source | documented |
| `graphql-closing-issues-missing.json` | the same for a pull request that doesn't exist: `null` and a `NOT_FOUND` error | source | documented |
| `graphql-open-pull-request-links.json` | GraphQL `OpenPullRequestLinks`: a page of open pull requests' closing issues and review threads | bootstrap | documented |
| `graphql-open-issue-parents.json` | GraphQL `OpenIssueParents`: a page of open issues' parents | bootstrap | documented |
| `graphql-release-commit.json` | GraphQL `ReleaseCommit`: the commit a release's tag points to | source, bootstrap | documented |
| `assignees.json` | `GET /repos/{o}/{r}/assignees`: `simple-user`s, the items of an issue's `assignees` | source, bootstrap | derived from `pull.json` |
| `issue-labels.json` | `GET /repos/{o}/{r}/issues/{n}/labels`: `label`s, the items of a pull request's `labels` | source, bootstrap | derived from `issue.json` |
| `combined-status-success.json` | `GET /repos/{o}/{r}/commits/{sha}/status` for a commit with statuses: the items of `statuses` | source, bootstrap | documented |

"The reaction" is Agent Activator's GitHub reaction. "Bootstrap" includes the
source's whole reads, which read what the bootstrap provider reads.

The REST shapes of `pull-review-comments.json`, `milestones.json`,
`release.json` and the two `404`s were checked against the schemas of
`@octokit/openapi-types` 26.0.0, which is generated from GitHub's OpenAPI
description. `combined-status-success.json` is the example GitHub's OpenAPI
description (`github/rest-api-description`, at API version `2026-03-10`)
gives for that operation, and `assignees.json` and `issue-labels.json` take
their items from the recordings: an issue's assignees are `simple-user`s,
as the recorded pull request's are, and a pull request's labels have the
fields of the recorded issue's label.

A GraphQL answer's shape is the query's selection set; its fixtures add
GitHub's conventions: `fullDatabaseId` is a `BigInt` sent as a string, and a
missing object is `null` with a `NOT_FOUND` error in a `200`.
The closing-issue connections include `pageInfo.hasNextPage` and
`pageInfo.endCursor`, matching the reader's paginated selection sets.

## What the tests check

For each operation, the tests set up the fake, send the request and check the
answer against the fixture:

- **Status.** The same as the fixture's.
- **Fields.** Every field of the answer is a field of the fixture's body,
  with a type the fixture gives it. `null` fits any type, either way. An
  array item fits if it fits one of the fixture's items, so an array with
  items doesn't fit an empty one.
- **Items.** Where a recording's array is empty (the recorded issue has no
  assignees, the pull request no labels, the commit no statuses), the tests
  first put in it the items of the documented fixture of their type:
  `assignees.json`, `issue-labels.json` and `combined-status-success.json`'s
  `statuses`. A recording with items there fails the test, so the documented
  items are then dropped.
- **Reads.** The fields a client reads are in the fixture's body and in the
  answer. A read through an array (`labels[].name`) needs an item in both,
  and a `null` on the way stands in for the fields below it only where the
  read says the field may be `null` (`parent?.fullDatabaseId`). The few a
  client reads only when present (such as an issue's `milestone`) must be in
  the fixture.
- **Paging.** A delivery log's `Link` header names the same relations as the
  recording, with a `cursor`, and `page` is refused with `422`.
- **GraphQL.** The same checks, on the whole answer (`data`, and `errors`
  when there are some). The recorder's query documents must be the reader's
  (`reader::queries`), so a recording is of what the source runs.

The fake returns a subset of GitHub's fields, so these checks don't require
every field of the fixture.

## Provenance and redaction

The observed fixtures were recorded read-only from api.github.com on
2026-11-17, from a private repository, with `X-GitHub-Api-Version:
2022-11-28`; `agent-task-get.json` was observed on 2026-11-19. They and the
fixtures derived from them are redacted as `record.mjs` redacts a new
recording: running its `redact()` over them changes nothing.

- **Text and names.** Titles, bodies, descriptions, messages, summaries,
  signatures, emails, logins and every `name`: of a person, repository,
  label, workflow, App or check run (a CI job). Status contexts too.
- **Places.** URLs and hrefs (`git_url` and `ssh_url` included), refs and
  branches (`ref`, `label`, `head_ref`, `base_ref`, `head_branch`,
  `target_commitish`), full names, paths, topics and diff hunks. A `Link`
  header keeps only its query, with `cursor=CURSOR`, and a request path
  names its webhook `{hook}`.
- **IDs.** Node IDs, which encode the account, repository or object they
  name, and the IDs of accounts (users, bots and organizations) and
  repositories, numbered 1, 2, ... in the order a fixture first names them,
  so it still shows which are the same.

Strings become `REDACTED` (URLs `https://example.invalid/REDACTED`).
Everything else is kept: keys, value types, nulls and empty strings, the IDs
of other objects (issues, pull requests, comments, labels, check runs and
deliveries), commit SHAs, counts, states and times. `agent-task-get.json` was
redacted by hand (`<task-id>` and the like), with its pull request's node ID
and branches replaced as above. The documented fixtures hold GitHub's
documented example values (`octocat`, `Hello-World`) or these placeholders.

## Recording again

`record.mjs` records the GET operations above into `observed/`, redacted,
with the API version Drasi's client pins (`2026-03-10`), and the GraphQL
queries through `gh api graphql`:

```sh
node contracts/record.mjs --repo OWNER/REPO --issue N --pull N --sha SHA --run ID --hook ID --tag TAG
```

`--pull` should name a pull request with review comments that closes an
issue, and `--tag` a published release's tag. `release.json` is recorded
from `releases/latest`, which answers the same shape.

It needs an authenticated `gh` and contacts GitHub, so run it only when that
is authorized. It reads only. A fixture whose value isn't given is skipped,
and so is a refused read. Review every file it writes before committing.

To try it without GitHub, point it at the simulator with
`--api http://127.0.0.1:PORT/ --token sim-token --output /tmp/recorded`.

## Follow-ups

- **Re-record at API version `2026-03-10`.** The observed fixtures are at
  `2022-11-28`. This needs the user's authorization to contact GitHub.
- **Record what `gh` can't.** That's the App's operations, which need a JWT,
  and the writes: agent tasks and dispatches. Confirm `return_run_details`
  in particular.
- **Compare whole shapes.** This fake returns the fields Drasi reads, so the
  checks require only that what it returns is GitHub's, not every field
  GitHub returns.
- **Record the GraphQL queries and the new REST reads.** Their fixtures
  are documented shapes. In particular, confirm that `reviewThreads
  { totalCount }` needs no `first`, and that `fullDatabaseId` is a string.
- **Record items for the empty arrays.** An assigned issue, a labelled pull
  request and a commit with statuses would replace `assignees.json`,
  `issue-labels.json` and `combined-status-success.json`.
- **Validate against GitHub's OpenAPI description.** Check requests and
  answers against `github/rest-api-description` as well; fetching it
  contacts GitHub too.
