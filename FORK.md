# CLIProxyAPI standalone fork

This fork follows the official router-for-me CLIProxyAPI. Its supported build
adds the small DataCosmos routing publication contract and the provider behavior
required by verified consumers. The official v8 management API remains the
management surface. See [the API contract](docs/management-api-v8.md).

- **main** mirrors the exact official upstream tip. The scheduled workflow on
  `dc-use` advances it by fast-forward only. No fork commits are pushed there.
  An equal tip is a no-op; a divergent tip fails without overwriting history.
- **dc-use** is the default, integration and release branch; every package
  ships from its tip. Bring the selected upstream
  tag into it with a reviewed merge PR. Keep a named delta with its consumer and
  evidence, and delete it when the official code provides the same behavior.
- **contrib/** starts from the official base and carries only the proposed
  upstream change. Open those PRs against the official repository; never send
  the integration branch upstream.
- **super-fork/** holds third-party code imports and large experiments.
  Integration takes only proven, reviewed changes from these branches.

A stable fork build uses the actual integrated upstream release plus the next
local revision, such as `v8.0.71-dc1`. Record the upstream tag and its peeled
commit in `.fork-upstream.env`. Dispatch from the qualified `dc-use` tip;
the archive matrix and the fork GHCR image use the verified tagged commit.
The Linux GLIBC archives enable native plugins; the portable archives have a
`_no-plugin` suffix. The release dispatcher waits for the exact-tag GHCR image before starting
the archive workflow, following each run ID returned by GitHub and verifying
its tag and commit before waiting. Publish the archive set and its checksums from a draft
after the matrix passes. Set `CLI_PROXY_IMAGE` to the qualified tag or digest
when running Compose. Preserve
historical tags and divergent refs. Only adopt a new artifact after verifying
its published bytes and its behavior in the installed consumer.

OpenCode Zen and Go registration takes exact canonical IDs from each gateway's
public `/v1/models` catalog and confirms the configured wire protocol against
the per-model `api` declaration. The gateway may label a Responses route
`type: chat`; that label does not select the wire format. Catalog membership
allows discovery only: AI Hub must still qualify the actual route and
credential through inference before publication.

The routing inventory reports time-bound non-quota blocks as a suspension with
reason `cooldown` and a resume instant. It keeps the credential unselectable
during that interval without copying provider error text into the inventory.
Quota cooldown remains a quota fact.

## Named fork deltas retained on v8.1.40

Every retained delta has an active consumer; everything else follows upstream.
The upstream official repository is the only base. The former CLIProxyAPIPlus
base is no longer maintained here and remains only as a reference source.

Removed Plus-only providers with no account and no consumer: Kiro, Cursor,
CodeBuddy, GitLab, iFlow, Qoder, ZAI, Amp, the legacy Gemini/Gemini CLI auth
and translators, and the separate `github-copilot` provider (the official
`copilot` provider remains). The code stays in the Git history.

Retained deltas:

- DataCosmos route publication contract (`PUT /v8dc/management/routing/config.yaml`
  and `GET /v8dc/management/routing/model-inventory`); consumer: AI Hub model
  pipeline (`src/ai_hub/config/models.yaml`).
- Per-candidate/model-routing failover and quota-domain handling
  (`internal/modelrouting/`, `sdk/cliproxy/auth/model_routing.go`,
  `conductor_model_routing.go`, `conductor_rate_limit.go`); consumer: AI Hub
  `ai-hub-balanced`/`ai-hub-fast`/`ai-hub-capable`/`ai-hub-frontier`.
- OpenCode Zen and OpenCode Go providers/executors; consumer: AI Hub
  `opencode-go` and OpenCode agents.
- Kilo provider/executor; consumer: Kilo Code (operator order 28/12/2026).
- Provider behavior required by the installed consumers (including streaming
  empty-completion handling and the provider adapters still projected by
  AI Hub).

Adjustment rule: use upstream functionality and configuration first. Fork code
exists only for a capability absent from upstream that has an active consumer;
anything expressible in configuration or a plugin must not be coded in the fork.
Every delta above is named with its consumer and is deleted when the official
code provides the same behavior. Plugin-capability improvements are proposed
upstream through `contrib/` branches before any fork-only implementation.

