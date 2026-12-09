/**
 *  MIT No Attribution
 *
 *  Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
 *
 *  Permission is hereby granted, free of charge, to any person obtaining a copy of
 *  the Software without restriction, including without limitation the rights to
 *  use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of
 *  the Software, and to permit persons to whom the Software is furnished to do so.
 *
 *  THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 *  IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 *  FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 *  AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 *  LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 *  OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 *  SOFTWARE.
 */

/**
 * Dependent tasks for ANY caller, not only Linear/Jira sub-issues.
 *
 * The caller (an API/CLI request) supplies the graph itself: a list of tasks on
 * one repo, each with ``depends_on`` edges to other tasks in the same request.
 * This module does NOT add a new engine. It feeds that graph into the same
 * pipeline the Linear/Jira webhook processors use:
 *
 *   declarativeGraphSource → discoverOrchestration (validateDag → seed)
 *     → releaseReadyChildren (roots only) → applyTerminalCreateFailures
 *
 * After that the existing machinery takes over unchanged: the TaskTable-stream
 * reconciler releases a dependent once every predecessor is COMPLETED with
 * ``build_passed !== false``, stacks it on the predecessor's branch
 * (``selectBaseBranch``), skips it when a predecessor fails, and the 10-minute
 * stranded-orchestration sweep covers a lost stream event. ``releaseChild``'s
 * conditional claim (blocked|ready → releasing) plus its idempotency key keep a
 * child from starting twice.
 *
 * Idempotency: the orchestration id is derived from the CALLER's request key
 * (scoped to the user), never from a timestamp. Sending the same request again
 * returns the same orchestration and re-drives the release of any root still
 * ``ready`` (e.g. the first attempt crashed between seed and release); the
 * claim makes that safe. Reusing a key with a DIFFERENT graph is rejected, the
 * same way createTaskCore treats an idempotency key.
 */

import type { DynamoDBDocumentClient } from '@aws-sdk/lib-dynamodb';
import type { createTaskCore as CreateTaskCoreFn } from './create-task-core';
import { logger } from './logger';
import { discoverOrchestration } from './orchestration-discovery';
import { declarativeGraphSource } from './orchestration-graph-source';
import { isIntegrationNode } from './orchestration-integration-node';
import { applyTerminalCreateFailures, readConcurrencyBudget, releaseReadyChildren } from './orchestration-release';
import {
  deriveOrchestrationId,
  loadOrchestration,
  type OrchestrationChildRow,
  type OrchestrationReleaseContext,
} from './orchestration-store';
import { MAX_TASK_DESCRIPTION_LENGTH } from './validation';

/** One task of the graph, as the caller sends it. */
export interface TaskGraphNode {
  /** Caller-chosen id, unique within the request; ``depends_on`` refers to it. */
  readonly id: string;
  readonly task_description: string;
  /** Ids of tasks in the same request that must succeed first. */
  readonly depends_on?: readonly string[];
}

export interface SubmitTaskGraphParams {
  readonly ddb: DynamoDBDocumentClient;
  readonly orchestrationTableName: string;
  /** Authenticated platform user (Cognito sub). Never taken from the body. */
  readonly userId: string;
  /** ``owner/repo``; every task in the graph runs against it (B stacks on A's branch). */
  readonly repo: string;
  /** Caller-supplied idempotency key for the whole graph. */
  readonly requestKey: string;
  readonly tasks: readonly TaskGraphNode[];
  readonly createTaskCore: typeof CreateTaskCoreFn;
  /** ISO timestamp (injected for testability). */
  readonly now: string;
  readonly ttl?: number;
  /** When set, root releases are throttled to the user's free slots, as the reconciler does. */
  readonly concurrency?: { readonly tableName: string; readonly maxConcurrent: number };
}

export type SubmitTaskGraphResult =
  | {
    readonly kind: 'accepted';
    readonly orchestrationId: string;
    /** True when this request key had already been seeded (a retry). */
    readonly alreadyExisted: boolean;
    /** Child ids released by THIS call (a retry releases nothing already started). */
    readonly releasedIds: readonly string[];
  }
  | { readonly kind: 'rejected'; readonly reason: string; readonly message: string }
  | { readonly kind: 'error'; readonly message: string };

// Ids become the OrchestrationTable sort key and part of releaseChild's
// idempotency key (``orch_<32hex>_<id>[_<ulid>]``, charset [A-Za-z0-9_-], max
// 128). No '#' keeps them clear of the '#meta' row; no '_' keeps them clear of
// the synthetic '<orch>__integration' node; 40 chars keeps the salted key < 128.
const NODE_ID_PATTERN = /^[A-Za-z0-9-]{1,40}$/;
const REQUEST_KEY_PATTERN = /^[A-Za-z0-9_-]{1,64}$/;
/** Same order of magnitude as an epic; a bigger graph is a planning problem, not an API one. */
const MAX_TASK_GRAPH_SIZE = 25;

/** The orchestration id a request key maps to (exported so a status endpoint can look it up). */
export function taskGraphOrchestrationId(userId: string, requestKey: string): string {
  return deriveOrchestrationId(taskGraphParentRef(userId, requestKey));
}

function taskGraphParentRef(userId: string, requestKey: string): string {
  // User-scoped: two users choosing the same key get two orchestrations.
  return `api:${userId}:${requestKey}`;
}

function reject(reason: string, message: string): SubmitTaskGraphResult {
  return { kind: 'rejected', reason, message };
}

/** Shape checks the DAG validator does not do. Cycles/dangling/dupes are left to validateDag. */
function validateRequest(p: SubmitTaskGraphParams): SubmitTaskGraphResult | null {
  if (!REQUEST_KEY_PATTERN.test(p.requestKey)) {
    return reject('invalid_request_key', 'request key must match [A-Za-z0-9_-]{1,64}.');
  }
  if (p.tasks.length === 0) return reject('empty_graph', 'At least one task is required.');
  if (p.tasks.length > MAX_TASK_GRAPH_SIZE) {
    return reject('graph_too_large', `At most ${MAX_TASK_GRAPH_SIZE} tasks per request.`);
  }
  for (const t of p.tasks) {
    if (!NODE_ID_PATTERN.test(t.id)) {
      return reject('invalid_task_id', `Task id "${t.id}" must match [A-Za-z0-9-]{1,40}.`);
    }
    const text = t.task_description.trim();
    if (!text || text.length > MAX_TASK_DESCRIPTION_LENGTH) {
      return reject('invalid_task_description', `Task "${t.id}" needs a description of 1-${MAX_TASK_DESCRIPTION_LENGTH} characters.`);
    }
  }
  return null;
}

/** Canonical form of a graph, to tell "same request again" from "key reused for another graph". */
function fingerprint(repo: string, nodes: ReadonlyArray<{ id: string; depends_on: readonly string[]; text: string }>): string {
  const sorted = [...nodes]
    .sort((a, b) => a.id.localeCompare(b.id))
    .map((n) => [n.id, [...new Set(n.depends_on)].sort(), n.text]);
  return JSON.stringify([repo, sorted]);
}

function storedFingerprint(repo: string, children: readonly OrchestrationChildRow[]): string {
  return fingerprint(repo, children
    .filter((c) => !isIntegrationNode(c.sub_issue_id))
    .map((c) => ({ id: c.sub_issue_id, depends_on: c.depends_on, text: c.description ?? '' })));
}

/**
 * Validate, seed and start a caller-supplied task graph. Never throws.
 * Only roots are released here; every later release is the reconciler's.
 */
export async function submitTaskGraph(params: SubmitTaskGraphParams): Promise<SubmitTaskGraphResult> {
  const invalid = validateRequest(params);
  if (invalid) return invalid;

  const { ddb, orchestrationTableName: table, userId, repo, requestKey, now } = params;
  const parentIssueRef = taskGraphParentRef(userId, requestKey);
  const orchestrationId = deriveOrchestrationId(parentIssueRef);
  const nodes = params.tasks.map((t) => ({
    id: t.id,
    depends_on: [...new Set(t.depends_on ?? [])],
    // No title: releaseChild then uses the description verbatim as the task text.
    description: t.task_description.trim(),
  }));
  const requested = fingerprint(repo, nodes.map((n) => ({ ...n, text: n.description })));

  try {
    // Replay check BEFORE discovery: on an existing orchestration discovery
    // would EXTEND it with any new nodes (right for an epic that grew, wrong for
    // an idempotency key reused with a different body).
    const existing = await loadOrchestration(ddb, table, orchestrationId);
    let alreadyExisted = existing !== null;
    if (existing && storedFingerprint(existing.meta.repo, existing.children) !== requested) {
      return reject('idempotency_key_reused', 'This request key was already used for a different task graph.');
    }

    if (!existing) {
      const releaseContext: OrchestrationReleaseContext = { platform_user_id: userId, channel_source: 'api' };
      const discovery = await discoverOrchestration({
        ddb,
        tableName: table,
        parentIssueRef,
        credentialsRef: `api:${userId}`,
        repo,
        now,
        releaseContext,
        graphSource: declarativeGraphSource(nodes),
        ...(params.ttl !== undefined && { ttl: params.ttl }),
      });
      if (discovery.kind === 'rejected') return reject(discovery.reason, discovery.message);
      if (discovery.kind === 'error') return { kind: 'error', message: discovery.message };
      // A concurrent identical request seeded between our read and the seed.
      if (discovery.kind === 'extended') alreadyExisted = true;
      // 'single_task' cannot happen: the graph is non-empty (validated above).
    }

    // Release the roots, exactly as the Linear/Jira processors do at seed time.
    // releaseReadyChildren only touches rows still 'ready', and releaseChild's
    // conditional claim makes a concurrent or repeated call a no-op.
    const snapshot = await loadOrchestration(ddb, table, orchestrationId);
    if (!snapshot) return { kind: 'error', message: 'Task graph was not persisted. Retry with the same request key.' };
    const budget = params.concurrency
      ? await readConcurrencyBudget(ddb, params.concurrency.tableName, userId, params.concurrency.maxConcurrent)
      : undefined;
    const results = await releaseReadyChildren(
      ddb, table, snapshot.children, snapshot.meta.release_context,
      params.createTaskCore, now, snapshot.children, 'main', budget,
    );
    await applyTerminalCreateFailures(ddb, table, orchestrationId, snapshot.children, results, now);

    const releasedIds = results.filter((r) => r.kind === 'released').map((r) => r.subIssueId);
    logger.info('Task graph accepted', {
      orchestration_id: orchestrationId,
      user_id: userId,
      task_count: nodes.length,
      released: releasedIds.length,
      already_existed: alreadyExisted,
    });
    return { kind: 'accepted', orchestrationId, alreadyExisted, releasedIds };
  } catch (err) {
    logger.error('Task graph submission failed', {
      orchestration_id: orchestrationId,
      error: err instanceof Error ? err.message : String(err),
    });
    return { kind: 'error', message: 'Could not submit the task graph. Retry with the same request key.' };
  }
}
