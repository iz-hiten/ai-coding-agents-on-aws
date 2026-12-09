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
 * J1: the three tests to ask for before trusting the proposed design
 *
 *   "Add a depends_on list to each task. Run a scheduled function every minute
 *    that scans all tasks and starts any whose dependencies are COMPLETED."
 *
 * Each test runs against two implementations:
 *  - CRON: a literal implementation of that sentence (below), against a task
 *    table whose reads and writes are async, like a real database.
 *  - E1: the real code (submitTaskGraph → OrchestrationTable → releaseChild's
 *    conditional claim; computeReconcilePlan for failure propagation).
 *
 * The CRON rows assert the failure they show, so the suite stays green while
 * recording exactly how that design breaks. If someone fixes the cron design,
 * its row fails and must be flipped to the requirement.
 */

import { computeReconcilePlan, type ReconcileChild } from '../../../src/handlers/shared/orchestration-reconcile';
import { releaseReadyChildren, type ReleaseChildReadyResult } from '../../../src/handlers/shared/orchestration-release';
import { loadOrchestration } from '../../../src/handlers/shared/orchestration-store';
import { submitTaskGraph } from '../../../src/handlers/shared/orchestration-task-graph';
import { createTaskCore, ddb, resetFakeOrchestrationTable, rows, setChildStatus } from './fake-orchestration-table';

jest.mock('../../../src/handlers/shared/logger', () => ({
  logger: { info: jest.fn(), warn: jest.fn(), error: jest.fn() },
}));

// ── The proposed design, implemented as literally as it was described ──
type CronStatus = 'PENDING' | 'SUBMITTED' | 'COMPLETED' | 'FAILED' | 'CANCELLED';
interface CronTask { readonly task_id: string; readonly depends_on: readonly string[]; status: CronStatus }

/** One async hop per database call, so concurrent scans interleave as they would. */
const hop = () => new Promise<void>((resolve) => setImmediate(resolve));

class CronTaskTable {
  private readonly tasks = new Map<string, CronTask>();
  async put(task: CronTask): Promise<void> { await hop(); this.tasks.set(task.task_id, { ...task }); }
  async scanAll(): Promise<CronTask[]> { await hop(); return [...this.tasks.values()].map((t) => ({ ...t })); }
  async setStatus(id: string, status: CronStatus): Promise<void> { await hop(); this.tasks.get(id)!.status = status; }
  statusOf(id: string): CronStatus { return this.tasks.get(id)!.status; }
}

/** "Add a depends_on list to each task": submit stores it, nothing else. */
async function cronSubmit(table: CronTaskTable, tasks: ReadonlyArray<{ id: string; depends_on?: string[] }>): Promise<'accepted'> {
  for (const t of tasks) await table.put({ task_id: t.id, depends_on: t.depends_on ?? [], status: 'PENDING' });
  return 'accepted';
}

/** "Scan all tasks and start any whose dependencies are COMPLETED." */
async function cronScan(table: CronTaskTable, startTask: (id: string) => Promise<void>): Promise<void> {
  const all = await table.scanAll();
  const completed = new Set(all.filter((t) => t.status === 'COMPLETED').map((t) => t.task_id));
  for (const t of all) {
    if (t.status === 'PENDING' && t.depends_on.every((d) => completed.has(d))) {
      await startTask(t.task_id);
      await table.setStatus(t.task_id, 'SUBMITTED');
    }
  }
}

/** Runs the scan once a minute for `minutes` minutes. */
async function runCronFor(table: CronTaskTable, minutes: number, startTask: (id: string) => Promise<void>): Promise<void> {
  for (let i = 0; i < minutes; i++) await cronScan(table, startTask);
}

const TERMINAL_CRON: ReadonlySet<CronStatus> = new Set(['COMPLETED', 'FAILED', 'CANCELLED']);

// ── E1 helpers ────────────────────────────────────────────────────────
const TABLE = 'OrchestrationTable';
const NOW = '2026-12-09T10:00:00.000Z';

function e1Submit(requestKey: string, tasks: Parameters<typeof submitTaskGraph>[0]['tasks']) {
  return submitTaskGraph({
    ddb,
    orchestrationTableName: TABLE,
    userId: 'user-1',
    repo: 'owner/orders-service',
    requestKey,
    tasks,
    createTaskCore: createTaskCore as never,
    now: NOW,
  });
}

const createCallsFor = (subIssueId: string) => createTaskCore.mock.calls.filter(([, ctx]) =>
  (ctx as { channelMetadata: Record<string, string> }).channelMetadata.orchestration_sub_issue_id === subIssueId).length;

beforeEach(() => {
  resetFakeOrchestrationTable();
});

describe('J1 test 1: two scans at the same time start B once', () => {
  test('CRON design fails it: both scans read B as PENDING and both start it', async () => {
    const table = new CronTaskTable();
    await cronSubmit(table, [{ id: 'A' }, { id: 'B', depends_on: ['A'] }]);
    await table.setStatus('A', 'COMPLETED');
    const starts: string[] = [];
    const startTask = async (id: string) => { await hop(); starts.push(id); };

    // A slow scan overlapping the next minute's scan, or two scheduler replicas.
    // eslint-disable-next-line @cdklabs/promiseall-no-unbounded-parallelism -- fixed two scans
    await Promise.all([cronScan(table, startTask), cronScan(table, startTask)]);

    expect(starts.filter((id) => id === 'B')).toHaveLength(2); // requirement: 1
  });

  test('E1 passes it: the conditional claim lets exactly one releaser create B', async () => {
    const submitted = await e1Submit('j1-race', [
      { id: 'A', task_description: 'Add the column' },
      { id: 'B', task_description: 'Add the endpoint', depends_on: ['A'] },
    ]);
    if (submitted.kind !== 'accepted') throw new Error(`setup: ${submitted.kind}`);
    setChildStatus(submitted.orchestrationId, 'A', 'succeeded');
    const snap = await loadOrchestration(ddb, TABLE, submitted.orchestrationId);
    const b = { ...snap!.children.find((c) => c.sub_issue_id === 'B')!, child_status: 'ready' as const };

    // The stream reconciler and the stranded sweep releasing B at the same moment.
    // createTaskCore is a plain mock here (no idempotency-key dedup), so the
    // claim is the only thing standing between B and a second task.
    const release = () => releaseReadyChildren(ddb, TABLE, [b], snap!.meta.release_context, createTaskCore as never, NOW, snap!.children);
    // eslint-disable-next-line @cdklabs/promiseall-no-unbounded-parallelism -- fixed two releasers
    const [first, second] = await Promise.all([release(), release()]);

    expect(createCallsFor('B')).toBe(1);
    expect([...first, ...second].map((r: ReleaseChildReadyResult) => r.kind).sort()).toEqual(['already_released', 'released']);
  });
});

describe('J1 test 2: if A fails or is cancelled, B ends instead of waiting forever', () => {
  test.each(['FAILED', 'CANCELLED'] as const)('CRON design fails it: A %s, B is still PENDING after a day of scans', async (aStatus) => {
    const table = new CronTaskTable();
    await cronSubmit(table, [{ id: 'A' }, { id: 'B', depends_on: ['A'] }]);
    await table.setStatus('A', aStatus);
    const starts: string[] = [];

    await runCronFor(table, 24 * 60, async (id) => { starts.push(id); });

    expect(starts).toEqual([]);
    expect(TERMINAL_CRON.has(table.statusOf('B'))).toBe(false); // requirement: terminal
  });

  test.each(['FAILED', 'CANCELLED', 'TIMED_OUT'] as const)('E1 passes it: A %s marks A failed and B skipped, and the graph is complete', (aStatus) => {
    const children: ReconcileChild[] = [
      { sub_issue_id: 'A', depends_on: [], child_status: 'released' },
      { sub_issue_id: 'B', depends_on: ['A'], child_status: 'blocked' },
      { sub_issue_id: 'C', depends_on: ['B'], child_status: 'blocked' },
    ];

    const plan = computeReconcilePlan({ sub_issue_id: 'A', status: aStatus }, children);

    expect(plan.statusUpdates).toEqual([
      { sub_issue_id: 'A', child_status: 'failed' },
      { sub_issue_id: 'B', child_status: 'skipped' },
      { sub_issue_id: 'C', child_status: 'skipped' },
    ]);
    expect(plan.toRelease).toEqual([]);
    expect(plan.orchestrationComplete).toBe(true);
  });

  test('E1 passes it for "COMPLETED but the build broke" too: B does not stack on broken code', () => {
    const plan = computeReconcilePlan(
      { sub_issue_id: 'A', status: 'COMPLETED', build_passed: false },
      [
        { sub_issue_id: 'A', depends_on: [], child_status: 'released' },
        { sub_issue_id: 'B', depends_on: ['A'], child_status: 'blocked' },
      ],
    );
    expect(plan.statusUpdates).toContainEqual({ sub_issue_id: 'B', child_status: 'skipped' });
    expect(plan.toRelease).toEqual([]);
  });
});

describe('J1 test 3: a cycle is rejected when it is submitted', () => {
  test('CRON design fails it: the cycle is accepted and both tasks wait forever', async () => {
    const table = new CronTaskTable();
    const accepted = await cronSubmit(table, [{ id: 'A', depends_on: ['B'] }, { id: 'B', depends_on: ['A'] }]);
    const starts: string[] = [];

    await runCronFor(table, 60, async (id) => { starts.push(id); });

    expect(accepted).toBe('accepted'); // requirement: rejected at submit
    expect(starts).toEqual([]);
    expect([table.statusOf('A'), table.statusOf('B')]).toEqual(['PENDING', 'PENDING']);
  });

  test('E1 passes it: rejected with reason "cycle", nothing stored, nothing started', async () => {
    const result = await e1Submit('j1-cycle', [
      { id: 'A', task_description: 'A', depends_on: ['B'] },
      { id: 'B', task_description: 'B', depends_on: ['A'] },
    ]);

    expect(result).toMatchObject({ kind: 'rejected', reason: 'cycle' });
    expect(rows.size).toBe(0);
    expect(createTaskCore).not.toHaveBeenCalled();
  });
});
