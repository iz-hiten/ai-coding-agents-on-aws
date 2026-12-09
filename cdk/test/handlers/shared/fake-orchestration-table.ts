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
 * Stateful in-memory OrchestrationTable for the task-graph tests.
 *
 * Models what the seed/release path issues: Get/Put/BatchWrite/Query by
 * partition, and Update with a SET/REMOVE list plus the two conditions the
 * release path uses (`child_status IN (:blocked, :ready)` for the claim,
 * `child_status = :releasing` for finalize/rollback). Each `send` is async, so
 * concurrent callers interleave at their awaits, while a conditional Update is
 * checked and applied in one synchronous step, as DynamoDB applies it.
 * Modelling the claim matters: a fake that ignores `:releasing` lets two
 * releasers through and hides the exactly-once guard.
 */

import { BatchWriteCommand, GetCommand, PutCommand, QueryCommand, UpdateCommand } from '@aws-sdk/lib-dynamodb';

export type Item = Record<string, unknown>;

export const rows = new Map<string, Item>();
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

/** Set a child's status directly (what the reconciler persists when its task finishes). */
export function setChildStatus(orchestrationId: string, subIssueId: string, status: string): void {
  applyUpdate({
    Key: { orchestration_id: orchestrationId, sub_issue_id: subIssueId },
    UpdateExpression: 'SET child_status = :s',
    ExpressionAttributeValues: { ':s': status },
  });
}

export const send = jest.fn(async (cmd: unknown) => {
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

export const ddb = { send } as never;

// createTaskCore stand-in: a task per call, branch named after the task.
let taskSeq = 0;
export const createTaskCore = jest.fn(async (..._args: unknown[]) => {
  taskSeq += 1;
  const taskId = `task-${taskSeq}`;
  return {
    statusCode: 201,
    headers: {},
    body: JSON.stringify({ data: { task_id: taskId, branch_name: `bgagent/${taskId}/work` } }),
  };
});

export function resetFakeOrchestrationTable(): void {
  rows.clear();
  send.mockClear();
  createTaskCore.mockClear();
  taskSeq = 0;
}
