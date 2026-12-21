# Private performance results in Azure Data Explorer

The benchmark VM lives in the **Drasi Test** tenant, which rotates every three months.
Deploy [main.bicep](main.bicep) once in a **different, stable subscription and tenant** so
the database, identities and replay window survive that rotation. The template creates
no VM and takes no test-subscription parameters.

| Who | Where they authenticate | Access granted here |
| --- | --- | --- |
| Staging controller, **after VM cleanup** | GitHub OIDC, dedicated `-stage` identity, exact trusted branch ref | Storage Blob Data Contributor on **`perf-runs` only**; no ADX access |
| Publisher | GitHub OIDC, separate `-publisher` identity, protected `kusto` environment | Storage Blob Data Reader on **`perf-runs` only**; database **Ingestor + Viewer** to submit rows and verify counts |
| Team | Stable-tenant Entra viewer group | Database Viewer; no access to the staging container |
| Database administrators | Explicit stable-tenant users/groups | Database Admin; optional, not granted to either workflow identity |

Blob Data Contributor is the least-privileged general-purpose **built-in** role that
supports block blob uploads. It is **not write-only**: it can also list, read,
overwrite and delete blobs and manage the scoped container. Use a dedicated container
and trust only workflows allowed those powers. Neither identity needs a subscription
role. Both jobs use `azure/login` with `id-token: write` and `allow-no-subscriptions: true`;
Blob operations use `--auth-mode login`. Never pass a stable token, account key, SAS,
or either login to the VM or add stable permissions to the rotating VM provisioner.

StorageV2/Standard_LRS requires HTTPS and TLS 1.2 or newer. Shared Key and anonymous
blob access are disabled; the container is private. Both Blob and ADX have reachable
public endpoints for GitHub-hosted runners: **private data, not a private network**.

## TEMPORARY: one-approval GitHub runner smoke test (remove before merge)

Use only for a fresh test deployment. This exception replaces the normal two-job
setup below. Both identities trust the same job, so **all code in that job can
use both roles**, even before the login steps. Do not use this for scheduled runs.

1. Create the `kusto-test` GitHub environment with **Selected branches and tags**:
   one exact **Branch** rule `drasi-kusto-results`, no tags. Require a trusted
   reviewer, disable administrator bypass, and review the exact commit before
   approval. Allow self-review only if team policy permits approving your own run.
2. Follow the deployment instructions below, adding `githubEnvironment=kusto-test`
   to **both** `what-if` and `create`. Do not use the previous branch-based preview.
   Expect `github-kusto-test` on the stager and `github-kusto` on the publisher,
   both with subject `repo:drasi-project/test-infra:environment:kusto-test`.
   Verify neither identity has any branch credentials. Incremental deployment
   does not remove old credentials. The test tenant can lose data at rotation.
3. Set these values **only in the `kusto-test` environment** from deployment outputs:
   secrets `KUSTO_STAGE_CLIENT_ID` (`stageClientId`), `KUSTO_CLIENT_ID` (`ciClientId`),
   `KUSTO_TENANT_ID` (`tenantId`); variables `KUSTO_STAGE_ACCOUNT` (`stageAccountName`),
   `KUSTO_CLUSTER_URI` (`clusterUri`), `KUSTO_DATABASE` (`databaseName`).
   Skip the normal repository settings and leave `KUSTO_PUBLISH_SCHEDULED` unset.
4. Set `CORE_REF` to a trusted `drasi-project/drasi-core` branch, tag or SHA
   compatible with the test-service path dependencies and lockfile. Run
   `gh workflow run e2e-building-comfort.yml --ref drasi-kusto-results -f kusto_test=true -f drasi_core_ref="$CORE_REF"`.
   Optionally append `-f drasi_server_ref="$SERVER_REF"` to build a trusted
   `drasi-project/drasi-server` revision instead of downloading the latest release.
   Prefer reviewed commit SHAs for both: these builds share the approved job.
   Core is checked out alongside test-infra and drasi-server. A server using
   sibling path dependencies will also build against that core checkout.

   **Recovery compatibility (temporary):** Add `-f recovery_infra_ref="$INFRA_REF"`
   alongside `drasi_server_ref` to build test-service and run the HTTP scenario
   from a trusted recovery test-infra branch, tag or SHA without native metrics hooks.
   The three refs can differ and must be compatible. Leave `recovery_infra_ref`
   blank to use the current test-infra checkout without recovery-specific steps.
   It builds the HTTP, SSE and query plugins from the selected core and wraps
   the recovery driver with this branch's metrics collector. The publisher stays
   on `drasi-kusto-results`. See `Runs.Config.benchmark_sha` for the driver revision.

   Approve once. The job uses `http_standard` and both queries; add
   `-f kusto_tracing=0.01` (or `0.1`, `1.0`) to also sample server traces into `Spans`.
   Other inputs are ignored. It stages privately, restores,
   publishes and verifies counts, then reports the original benchmark exit code.
   No Azure VM is created. Check `Runs | where RunId == "<numeric run ID>"` and
   `ReactionResults | where RunKey startswith "<numeric run ID>."` in ADX.
5. **Rollback before merge:** stop pending runs, revoke `github-kusto-test` on
   the stager and `github-kusto` on the test publisher, and verify neither identity
   trusts `environment:kusto-test` before deleting the environment. Revert the
   temporary workflow, handoff/test, template and guide changes. Use the normal
   protected setup below for future deployment. Removing trust does not stop
   cluster charges; stop or retire test resources separately when no longer needed.

## Before provisioning: establish the GitHub trust boundary

Do this **before creating the Azure federated credentials**, not just before setting
variables. Client and tenant IDs are identifiers, not a barrier to token exchange.

1. In the intended repository, protect `main` and each explicitly named trusted branch.
   Require reviewed PRs for changes, including to `.github/workflows/` and the publisher
   code in `e2e-test-framework/examples/kusto_publish/`; do not allow direct pushes
   or bypass of those reviews. Stage OIDC trusts
   **any eligible job on that ref**, not a particular workflow file. Use a non-environment
   job for staging, with `repo:<owner>/<repo>:ref:refs/heads/main`. To add a branch,
   pass its **exact short name** in `trustedStageBranches` (default `["main"]`).
2. In **Settings → Environments**, create `kusto`. Choose **Selected branches and tags**.
   Add an exact **Branch** rule for `main` and one per additional protected branch allowed
   to publish; add **no tag, wildcard, or pull-request rules**. The repository's default
   branch must be explicitly allowed for scheduled runs. Disable administrator bypass;
   do not rely on “Protected branches only” or the name `kusto` alone. Enforce these
   [protection rules](https://docs.github.com/en/actions/reference/workflows-and-actions/deployments-and-environments)
   for manual, reusable **and scheduled** jobs; if unavailable, do not enable publishing.
   `githubEnvironment` is a string defaulting to `kusto`. An override must match the
   publisher job's `environment:` exactly. Create and separately protect that environment
   with the same rules **before** provisioning; use its name for `--env` below.
3. If team policy permits **unattended nightly publishing**, use the exact branch
   allowlist and required PR review above without a per-deployment reviewer. If policy
   requires a person to approve each environment deployment, keep **required reviewers**
   and prevent self-review. Manual **and nightly** publishers then wait for approval;
   the schedule flag cannot bypass it.
4. Do not run staging or publishing on PRs or forks. Never execute PR/fork code or
   untrusted bundle contents on an OIDC-capable runner. The publisher token subject
   is `repo:<owner>/<repo>:environment:<environment>` and **does not contain a ref**:
   the environment's branch allowlist must reject untrusted refs before token issuance.
   Use exact OIDC subjects, not a wildcard or PR credential.

## Plan and deploy (operator only)

From the repository root, an offline check needs no Azure account:

```sh
az bicep build --file infra/azure/kusto/main.bicep --stdout > /dev/null
az bicep lint --file infra/azure/kusto/main.bicep
```

For a live deployment use an authorized stable-tenant operator, **not** the test or CI
login. Confirm the subscription, providers (Kusto, Storage and Managed Identity), quota
and regional support for managed identity federation and the ADX SKU. The operator
needs permission to provision the resources and assign roles at the container. The
[ADX script deployer](https://learn.microsoft.com/azure/data-explorer/database-script)
needs cluster Contributor and database Admin; the original cluster creator is
automatically an all-databases admin.

The default is one Basic `Dev(No SLA)_Standard_E2a_v4` instance with auto-stop **off**.
It has no SLA and costs money even with no runs. Budget for continuous compute, ADX
storage/cache and Blob storage, operations and transfers; check current regional
pricing, not an assumed monthly price. Disabling scheduled publishing does not stop
the cluster or its charges.

Set the following shell variables yourself: `STABLE_SUBSCRIPTION_ID`, `REGION`,
`RESOURCE_GROUP` (dedicated to this workload), `CLUSTER_NAME` (available name, 4–22
lowercase letters/digits, starting with a letter), and `STAGE_ACCOUNT` (dedicated,
globally available name, 3–24 lowercase letters/digits). Do not reuse a shared
account: Azure has one account-wide lifecycle policy resource. `stageAccountName`
also has a deterministic default if omitted. Set `VIEWER_GROUP_OBJECT_ID` to the
stable group's Entra object ID or `''` to skip it. The optional `admins` parameter
is a JSON array, e.g. `[{"principalId":"<stable-group-object-id>","principalType":"Group"}]`.

```bash
# Initial provisioning only: check account-name availability and SKU locations/restrictions.
az storage account check-name --subscription "$STABLE_SUBSCRIPTION_ID" --name "$STAGE_ACCOUNT"
az kusto cluster list-sku --subscription "$STABLE_SUBSCRIPTION_ID"
# If unavailable, choose an offered Basic dev SKU and pass skuName in both commands below.
az group create --subscription "$STABLE_SUBSCRIPTION_ID" --name "$RESOURCE_GROUP" --location "$REGION"
az deployment group what-if --subscription "$STABLE_SUBSCRIPTION_ID" --resource-group "$RESOURCE_GROUP" \
  --template-file infra/azure/kusto/main.bicep --parameters clusterName="$CLUSTER_NAME" \
  stageAccountName="$STAGE_ACCOUNT" viewerGroupObjectId="$VIEWER_GROUP_OBJECT_ID"
```

Only after reviewing the diff, names, scopes and cost:

```bash
az deployment group create --subscription "$STABLE_SUBSCRIPTION_ID" --resource-group "$RESOURCE_GROUP" \
  --name perf-kusto --template-file infra/azure/kusto/main.bicep --parameters clusterName="$CLUSTER_NAME" \
  stageAccountName="$STAGE_ACCOUNT" viewerGroupObjectId="$VIEWER_GROUP_OBJECT_ID"

outputs=$(az deployment group show --subscription "$STABLE_SUBSCRIPTION_ID" --resource-group "$RESOURCE_GROUP" \
  --name perf-kusto --query properties.outputs -o json)
out() { jq -er --arg name "$1" '.[$name].value' <<<"$outputs"; }
```

## Connect GitHub and release

The following are operator steps, **not** part of the template. Use the same
`REPO` as `githubRepo` (default `drasi-project/test-infra`). Map outputs to the
protected publisher **environment** (`kusto` in these examples):

```bash
gh secret set KUSTO_CLIENT_ID --env kusto --repo "$REPO" --body "$(out ciClientId)"
gh secret set KUSTO_TENANT_ID --env kusto --repo "$REPO" --body "$(out tenantId)"
gh variable set KUSTO_CLUSTER_URI --env kusto --repo "$REPO" --body "$(out clusterUri)"
gh variable set KUSTO_DATABASE --env kusto --repo "$REPO" --body "$(out databaseName)"
```

`clusterUri` is the query endpoint; `dataIngestionUri` is the separate queued-ingest
endpoint, not the value of `KUSTO_CLUSTER_URI`. Neither requires a password.

**Before release: enable the private handoff for manual testing.** Once the protections,
private staging resources and reviewed workflows are in place, set **all three staging
repository variables**. The workflow must send only the shareable summary to GitHub,
with no raw upload on success, failure, missing config or retry.

```bash
gh variable set KUSTO_STAGE_ACCOUNT --repo "$REPO" --body "$(out stageAccountName)"
gh variable set KUSTO_STAGE_CLIENT_ID --repo "$REPO" --body "$(out stageClientId)"
gh variable set KUSTO_STAGE_TENANT_ID --repo "$REPO" --body "$(out tenantId)"
```

Leave **only `KUSTO_PUBLISH_SCHEDULED` unset**. Dispatch the
[benchmark](../../../.github/workflows/building-comfort-azure.yml) now from an
explicitly allowed branch; for pre-release span testing, use a trusted telemetry-capable
source revision via `drasi_server_ref`. Check cleanup and staging in the
[VM suite](../../../.github/workflows/building-comfort-azure-suite.yml). Its resource-group
lock covers all VM sizes, but not publisher approval. Without staging configuration,
the benchmark still runs and no `kusto` approval is requested.

**Later: enable nightly staging and publishing.** Only after the manual checks pass
and scheduled benchmarks use a **telemetry-capable drasi-server release**, set
`gh variable set KUSTO_PUBLISH_SCHEDULED --repo "$REPO" --body true`. This enables
the scheduled path without changing branch restrictions or approval policy.

## Replay, access and maintenance

- The controller stages completed, allowlisted bundles under
  `perf-runs/runs/<numeric_run_id>/<original_attempt>/<vm_size>/`. Within the 90-day
  window, dispatch [the publisher](../../../.github/workflows/publish-kusto.yml) on a trusted branch using the **original numeric
  benchmark run ID**, not a Blob URL or the publisher's new run ID. The publisher reads
  completed bundles only and retains the original attempt/VM/variant in each `RunKey`.
  A missing scheduled SKU warns without blocking available bundles. If none are available,
  restore fails; inspect staging before retrying.
  Replay the same unmodified bundle; see the [publisher guide](../../../e2e-test-framework/examples/kusto_publish/README.md)
  for row-count checks and retries. Never copy raw inputs, traces, labels, logs or
  converted rows to GitHub. There is **no GitHub artifact fallback**.
- Only base block blobs with prefix `perf-runs/runs/` become eligible for lifecycle
  deletion after 90 days since last modification. Cleanup is asynchronous; Blob staging
  is not an archive, and expiry does not remove ingested ADX rows.
- Grant or revoke query access through membership in the viewer group. Test-tenant
  rotation changes only VM settings, never these stable identities. No client secret
  needs rotation. For a stable identity change, rebind the grants and GitHub settings,
  verify the replacement, then revoke the old grants and federated credentials.
  Incremental deployment does **not** revoke an omitted assignment or branch
  credential: explicitly remove stale credentials/grants (including on branch rename)
  and verify the old subject can no longer exchange tokens.
- Edit [schema.kql](schema.kql) using add-only columns and idempotent commands, then
  review what-if and redeploy. The script re-runs by default (`schemaUpdateTag`) and
  stops on errors. Database hot cache is 365 days; raw tables override it to 90 days.
  Cache age is not retention: the template sets no database `softDeletePeriod`.
- To remove test rows, a database admin first checks counts for the **numeric** run ID.
  Then repeat `.delete table T records <| T | where RunKey startswith "<run_id>."` for
  each of the eight tables in `schema.kql`, substituting the table name in both places.
  The trailing dot avoids matching another run's ID. This is separate from Blob expiry;
  replaying that bundle could reinsert the records.

## Query examples

Throughput is per query. `ChangesPerSec` is source changes per second through
that query, and `RecordsPerSec` is results delivered per second.

```kusto
ThroughputTrend() | where VmSize == "Standard_D4s_v6" | project StartedAt, Variant, ReactionId, ChangesPerSec, RecordsPerSec

ResourceTrend() | where Stat == "rss_peak_mib"

RunTimeline("<key>") | where Metric == "process_resident_memory_bytes" or Kind == "event"

SpanBreakdown("<key>")
```

One real capture contained **28,100 spans** across 2,080 traces; **1,575 traces had
complete source → query → sink chains**, confirmed by trace ID and direct parent
links. This supports per-stage timing for those events, not a claim that every event
was captured. A missing sink does not establish loss; the capture had no reported
drop count.
