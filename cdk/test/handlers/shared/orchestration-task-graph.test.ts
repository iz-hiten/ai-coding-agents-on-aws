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

import { QueryCommand } from '@aws-sdk/lib-dynamodb';
import { releaseReadyChildren } from '../../../src/handlers/shared/orchestration-release';
import { loadOrchestration } from '../../../src/handlers/shared/orchestration-store';
import { submitTaskGraph, taskGraphOrchestrationId } from '../../../src/handlers/shared/orchestration-task-graph';
import { createTaskCore, ddb, resetFakeOrchestrationTable, rows, send, setChildStatus, type Item } from './fake-orchestration-table';

jest.mock('../../../src/handlers/shared/logger', () => ({
  logger: { info: jest.fn(), warn: jest.fn(), error: jest.fn() },
}));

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
  resetFakeOrchestrationTable();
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
    setChildStatus(result.orchestrationId, 'add-column', 'succeeded');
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
