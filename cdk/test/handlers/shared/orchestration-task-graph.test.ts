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

import { BatchWriteCommand, GetCommand, PutCommand, QueryCommand, UpdateCommand } from '@aws-sdk/lib-dynamodb';
import { releaseReadyChildren } from '../../../src/handlers/shared/orchestration-release';
import { loadOrchestration } from '../../../src/handlers/shared/orchestration-store';
import { submitTaskGraph, taskGraphOrchestrationId } from '../../../src/handlers/shared/orchestration-task-graph';

jest.mock('../../../src/handlers/shared/logger', () => ({
  logger: { info: jest.fn(), warn: jest.fn(), error: jest.fn() },
}));

// ── Stateful in-memory OrchestrationTable ────────────────────────────
// Models what this path issues: Get/Put/BatchWrite/Query by partition, and
// Update with a SET/REMOVE list plus the two conditions the release path uses
// (`child_status IN (:blocked, :ready)` for the claim, `child_status = :releasing`
// for finalize/rollback). Modelling the claim matters: a fake that ignores
// `:releasing` lets two releasers through and hides the exactly-once guard.
type Item = Record<string, unknown>;
const rows = new Map<string, Item>();
const keyOf = (k: Item) => `${String(k.orchestration_id)}|${String(k.sub_issue_id)}`;

function conditionalFailure(): Error {
  const e = new Error('The conditional request failed');
  e.name = 'ConditionalCheckFailedException';
  return e;
}

function applyUpdate(input: Item): void {
  const key = keyOf(input.Key as Item);
  const current = rows.get(key);
  const vals = (input.ExpressionAttributeValues ?? {}) as Item;
  const cond = input.ConditionExpression as string | undefined;
  if (cond) {
    const status = current?.child_status;
    const ok = cond.includes('child_status IN')
      ? status === vals[':blocked'] || status === vals[':ready']
      : cond === 'child_status = :releasing' ? status === vals[':releasing'] : false;
    if (!ok) throw conditionalFailure();
  }
  const next: Item = { ...(current ?? (input.Key as Item)) };
  const [setPart, removePart] = String(input.UpdateExpression).split(/\s+REMOVE\s+/);
  for (const assignment of setPart.replace(/^SET\s+/, '').split(',')) {
    const [attr, placeholder] = assignment.split('=').map((s) => s.trim());
    next[attr] = vals[placeholder];
  }
  for (const attr of (removePart ?? '').split(',').map((s) => s.trim()).filter(Boolean)) delete next[attr];
  rows.set(key, next);
}

const send = jest.fn(async (cmd: unknown) => {
  if (cmd instanceof GetCommand) return { Item: rows.get(keyOf(cmd.input.Key as Item)) };
  if (cmd instanceof PutCommand) {
    rows.set(keyOf(cmd.input.Item as Item), cmd.input.Item as Item);
    return {};
  }
  if (cmd instanceof BatchWriteCommand) {
    for (const reqs of Object.values(cmd.input.RequestItems ?? {})) {
      for (const r of reqs) rows.set(keyOf(r.PutRequest!.Item as Item), r.PutRequest!.Item as Item);
    }
    return {};
  }
  if (cmd instanceof QueryCommand) {
    const oid = (cmd.input.ExpressionAttributeValues as Item)[':oid'];
    return { Items: [...rows.values()].filter((i) => i.orchestration_id === oid) };
  }
  if (cmd instanceof UpdateCommand) {
    applyUpdate(cmd.input as Item);
    return {};
  }
  throw new Error(`fake DDB: unhandled ${String((cmd as object).constructor.name)}`);
});
const ddb = { send } as never;

// createTaskCore stand-in: a task per call, branch named after the task.
let taskSeq = 0;
const createTaskCore = jest.fn(async (..._args: unknown[]) => {
  taskSeq += 1;
  const taskId = `task-${taskSeq}`;
  return {
    statusCode: 201,
    headers: {},
    body: JSON.stringify({ data: { task_id: taskId, branch_name: `bgagent/${taskId}/work` } }),
  };
});

const TABLE = 'OrchestrationTable';
const NOW = '2026-12-09T10:00:00.000Z';
const USER = 'user-1';

function submit(requestKey: string, tasks: Parameters<typeof submitTaskGraph>[0]['tasks'], userId = USER) {
  return submitTaskGraph({
    ddb,
    orchestrationTableName: TABLE,
    userId,
    repo: 'owner/orders-service',
    requestKey,
    tasks,
    createTaskCore: createTaskCore as never,
    now: NOW,
  });
}

const A_THEN_B = [
  { id: 'add-column', task_description: 'Add the discount column to the orders table' },
  { id: 'add-endpoint', task_description: 'Add an API endpoint that uses the discount column', depends_on: ['add-column'] },
];

async function childStatus(orchestrationId: string): Promise<Record<string, string>> {
  const snap = await loadOrchestration(ddb, TABLE, orchestrationId);
  return Object.fromEntries(snap!.children.map((c) => [c.sub_issue_id, c.child_status]));
}

beforeEach(() => {
  rows.clear();
  send.mockClear();
  createTaskCore.mockClear();
  taskSeq = 0;
});

describe('submitTaskGraph', () => {
  test('A then B: only A starts; B waits blocked, and later stacks on A\'s branch', async () => {
    const result = await submit('req-1', A_THEN_B);

    expect(result).toMatchObject({ kind: 'accepted', alreadyExisted: false, releasedIds: ['add-column'] });
    if (result.kind !== 'accepted') return;
    expect(createTaskCore).toHaveBeenCalledTimes(1);
    const [request, context] = createTaskCore.mock.calls[0] as [Item, Item];
    expect(request.repo).toBe('owner/orders-service');
    expect(request.task_description).toBe('Add the discount column to the orders table');
    expect(context).toMatchObject({ userId: USER, channelSource: 'api' });
    expect(await childStatus(result.orchestrationId)).toEqual({ 'add-column': 'released', 'add-endpoint': 'blocked' });

    // A succeeds; release B the way the reconciler does (fresh snapshot, full
    // child set). Nothing here is new code: it proves the seeded rows carry
    // what the existing release path needs to stack B on A.
    applyUpdate({
      Key: { orchestration_id: result.orchestrationId, sub_issue_id: 'add-column' },
      UpdateExpression: 'SET child_status = :s',
      ExpressionAttributeValues: { ':s': 'succeeded' },
    });
    const snap = await loadOrchestration(ddb, TABLE, result.orchestrationId);
    const b = snap!.children.find((c) => c.sub_issue_id === 'add-endpoint')!;
    await releaseReadyChildren(ddb, TABLE, [{ ...b, child_status: 'ready' }], snap!.meta.release_context, createTaskCore as never, NOW, snap!.children);

    expect(createTaskCore).toHaveBeenCalledTimes(2);
    const [, bContext] = createTaskCore.mock.calls[1] as [Item, { channelMetadata: Record<string, string> }];
    expect(bContext.channelMetadata.orchestration_base_branch).toBe('bgagent/task-1/work');
    expect(await childStatus(result.orchestrationId)).toEqual({ 'add-column': 'succeeded', 'add-endpoint': 'released' });
  });

  test('a cycle is rejected before anything is written or started', async () => {
    const result = await submit('req-cycle', [
      { id: 'a', task_description: 'A', depends_on: ['b'] },
      { id: 'b', task_description: 'B', depends_on: ['a'] },
    ]);

    expect(result).toMatchObject({ kind: 'rejected', reason: 'cycle' });
    expect(rows.size).toBe(0);
    expect(createTaskCore).not.toHaveBeenCalled();
    // The only call was the replay lookup; no write of any kind.
    expect(send.mock.calls.every(([cmd]) => cmd instanceof QueryCommand)).toBe(true);
  });

  test('the same request twice is one orchestration and one start', async () => {
    const first = await submit('req-dup', A_THEN_B);
    const rowCount = rows.size;
    const second = await submit('req-dup', A_THEN_B);

    expect(first).toMatchObject({ kind: 'accepted', alreadyExisted: false, releasedIds: ['add-column'] });
    expect(second).toMatchObject({ kind: 'accepted', alreadyExisted: true, releasedIds: [] });
    if (first.kind !== 'accepted' || second.kind !== 'accepted') return;
    expect(second.orchestrationId).toBe(first.orchestrationId);
    expect(first.orchestrationId).toBe(taskGraphOrchestrationId(USER, 'req-dup'));
    expect(rows.size).toBe(rowCount);
    expect(createTaskCore).toHaveBeenCalledTimes(1);
  });

  test('a retry starts a root that the first attempt failed to start', async () => {
    createTaskCore.mockRejectedValueOnce(new Error('Lambda timed out'));
    const first = await submit('req-retry', A_THEN_B);
    expect(first).toMatchObject({ kind: 'accepted', releasedIds: [] });
    if (first.kind !== 'accepted') return;
    expect(await childStatus(first.orchestrationId)).toEqual({ 'add-column': 'ready', 'add-endpoint': 'blocked' });

    const retry = await submit('req-retry', A_THEN_B);
    expect(retry).toMatchObject({ kind: 'accepted', alreadyExisted: true, releasedIds: ['add-column'] });
  });

  test('reusing a request key for a different graph is rejected; other users are not affected', async () => {
    await submit('req-k', A_THEN_B);
    const reused = await submit('req-k', [{ id: 'add-column', task_description: 'Something else' }]);
    expect(reused).toMatchObject({ kind: 'rejected', reason: 'idempotency_key_reused' });

    const otherUser = await submit('req-k', A_THEN_B, 'user-2');
    expect(otherUser).toMatchObject({ kind: 'accepted', alreadyExisted: false });
    expect(createTaskCore).toHaveBeenCalledTimes(2);
  });

  test.each([
    ['empty graph', 'req-e', [], 'empty_graph'],
    ['bad request key', 'req#1', A_THEN_B, 'invalid_request_key'],
    ['id that could clash with the meta row', 'req-m', [{ id: '#meta', task_description: 'x' }], 'invalid_task_id'],
    ['blank description', 'req-d', [{ id: 'a', task_description: '  ' }], 'invalid_task_description'],
    ['dependency outside the request', 'req-o', [{ id: 'a', task_description: 'x', depends_on: ['zzz'] }], 'dangling_edge'],
  ])('rejects %s', async (_name, key, tasks, reason) => {
    const result = await submit(key, tasks);
    expect(result).toMatchObject({ kind: 'rejected', reason });
    expect(createTaskCore).not.toHaveBeenCalled();
  });
});
