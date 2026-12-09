# AI coding agents on AWS: extensions

Extensions to two open-source AWS projects, written as an engineering exercise:

- **ABCA** (background coding agents): [aws-samples/sample-autonomous-cloud-coding-agents](https://github.com/aws-samples/sample-autonomous-cloud-coding-agents), based on commit `681770d`
- **Agentic platform** (agents behind shared gateways): [aws-samples/sample-agentic-platform](https://github.com/aws-samples/sample-agentic-platform), based on commit `d94cc2f`

The work is in the real codebases, not a standalone copy, so every change runs against the projects' own tests.

## Branches

| Branch | Contents | Only my changes |
|---|---|---|
| `abca` | ABCA at `681770d` + my commits | [compare](../../compare/681770d5095e21c805d9678d94a9b2ccdc8b8e03...abca) |
| `agentic-platform` | agentic platform at `d94cc2f` + my commits | [compare](../../compare/d94cc2fe58f530e47a1c51e032fa30f269690198...agentic-platform) |

## What's in it

### E1: dependencies between tasks (ABCA)
`cdk/src/handlers/shared/orchestration-task-graph.ts`: submit a set of tasks with `depends_on` for any task, not just Linear/Jira sub-issues.

- It reuses the existing orchestration engine instead of building a new one: `declarativeGraphSource` → `discoverOrchestration` (DAG validation + seed) → release the root tasks.
- After that, the existing reconciler releases B only once A has succeeded, and starts B from A's branch.
- **Idempotent:** the orchestration id comes from the user id plus a caller request key, not a timestamp. The same request twice gives one orchestration and one start.
- **Tests:** `cdk/test/handlers/shared/orchestration-task-graph.test.ts`, 10 tests.

### D2: quality gates
- **ABCA, Cedar rule `write_ci_workflows`:** the agent needs human approval before editing `.github/workflows/*`. The rule is kept in sync with its CDK copy, the approval metrics and the tests.
- **Agentic platform, `.github/workflows/ci.yml`:** lint, unit tests and a gitleaks scan on every PR. On the base commit both gates are already red: 119 ruff errors, and tests for agents that no longer exist. That shows why the CI is needed.

### J1: three tests for an AI-proposed design (ABCA)
`cdk/test/handlers/shared/orchestration-task-graph-j1.test.ts`. The AI proposed: "add `depends_on`, scan every minute, start tasks whose dependencies are COMPLETED". The same three tests run against a literal fake of that design and against the E1 code.

| Test | Scan-every-minute design | E1 code |
|---|---|---|
| Two scans at the same time | starts B twice | starts B once (conditional claim) |
| A failed or cancelled | B still pending after 1,440 scans | A failed, B skipped |
| A cycle | accepted, stuck forever | rejected at submit |

### J2: secure `get_invoice` tool (agentic platform)
`src/agentic_platform/tool/billing/get_invoice_tool.py` with 26 tests in `tests/unit/tool/billing/`. It fixes a tool that built the URL from model input, used an admin key from a repo `.env`, stored the user's token, and logged headers.

- **Fixed destination:** the base URL is https from config; the model may pass only `invoice_id` (`INV-` + 6–12 digits); no redirects; GET only.
- **Key handling:** a read-only key from Secrets Manager, never logged.
- **Caller scoping:** the caller comes from the verified auth context, the owner is re-checked on the response, and "not yours" looks the same as "not found".

## Running the tests (no AWS needed)

```bash
# ABCA (Node 22, yarn 1): from the repo root
yarn install --ignore-engines
cd cdk
node ../node_modules/jest/bin/jest.js test/handlers/shared/orchestration-task-graph --coverage=false   # E1 + J1
node ../node_modules/typescript/bin/tsc --noEmit -p .

# agentic platform (uv)
uv sync
uv run pytest tests/unit/tool/billing/test_get_invoice_tool.py   # J2
```
