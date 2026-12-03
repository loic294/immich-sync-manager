import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { api } from '@/api/client';
import { events } from '@/api/events';
import type { BackgroundActivity } from '@/api/generated/BackgroundActivity';
import type { BackgroundActivityPage } from '@/api/generated/BackgroundActivityPage';
import { mount as mountElement } from '@/test/helpers';
import { mockLiveSnapshots } from '@/test/live';
import '@/components/ism-background-activity';

const task: BackgroundActivity = {
  id: 'scan-run',
  task_key: 'share:archive',
  title: 'Share inventory scan',
  resource: 'Archive',
  status: 'running',
  phase: 'Enumerating files',
  done: 41,
  total: null,
  unit: 'files discovered',
  started_at: '2026-01-01T00:00:00Z',
  updated_at: '2026-01-01T00:00:01Z',
  finished_at: null,
  next_at: null,
  error: null,
  operation_id: null,
  page: '/peers',
  count: 1,
  reasons: [],
  examples: [],
};
function snapshot(current: BackgroundActivity[] = [task]): BackgroundActivityPage {
  return { current, history: [], total: 0, observed_at: new Date().toISOString(), warnings: [] };
}

describe('background activity', () => {
  let live: ReturnType<typeof mockLiveSnapshots>;
  beforeEach(() => {
    live = mockLiveSnapshots();
  });
  async function mount(tag: 'ism-background-activity') {
    const page = await mountElement(tag);
    await vi.waitFor(() => expect(page.loading).toBe(false));
    const initial = page.snapshot;
    if (
      initial?.current.some((row) => ['blocked', 'failed', 'interrupted'].includes(row.status)) ||
      initial?.warnings.length
    ) {
      const fake = vi.isFakeTimers();
      if (!fake) vi.useFakeTimers();
      live.push('/operations/background', initial);
      await vi.advanceTimersByTimeAsync(0);
      live.push('/operations/background', initial);
      await vi.advanceTimersByTimeAsync(15_000);
      if (page.current.some((row) => ['blocked', 'failed', 'interrupted'].includes(row.status))) {
        page.filter = 'attention';
        await page.updateComplete;
      }
      if (!fake) vi.useRealTimers();
    }
    return page;
  }
  afterEach(() => {
    vi.restoreAllMocks();
    vi.useRealTimers();
  });

  it('shows indeterminate peer sync progress until a measured total arrives', async () => {
    const syncing = {
      ...task,
      task_key: 'peer:example',
      title: 'Peer synchronization',
      resource: 'Peer B',
      done: 0,
      unit: 'events applied',
    };
    vi.spyOn(api, 'get').mockResolvedValue(snapshot([syncing]));
    const page = await mount('ism-background-activity');
    let progress = page.querySelector('#activity-panel progress');
    expect(progress).not.toBeNull();
    expect(progress?.hasAttribute('value')).toBe(false);
    expect(progress?.getAttribute('aria-label')).toBe(
      'Syncing with another instance: in progress (total unknown)',
    );
    live.push('/operations/background', snapshot([{ ...syncing, done: 2, total: 5 }]));
    await vi.waitFor(() =>
      expect(page.querySelector<HTMLProgressElement>('#activity-panel progress')?.value).toBe(40),
    );
    progress = page.querySelector('#activity-panel progress');
    expect(progress?.getAttribute('aria-label')).toBe('Syncing with another instance: 40%');
    live.push('/operations/background', snapshot([{ ...syncing, done: 3, total: 0 }]));
    await vi.waitFor(() =>
      expect(page.querySelector('#activity-panel progress')?.hasAttribute('value')).toBe(false),
    );
  });

  it.each(['waiting', 'blocked', 'completed'] as const)(
    'does not show an active peer sync progress bar for %s work',
    async (status) => {
      const row = { ...task, title: 'Peer synchronization', status, done: 2, total: 5 };
      vi.spyOn(api, 'get').mockResolvedValue({ ...snapshot([row]), history: [row], total: 1 });
      const page = await mount('ism-background-activity');
      expect(page.querySelector('progress')).toBeNull();
    },
  );

  it.each([
    ['share:archive', 'Share inventory scan', 'Archive', 'Local'],
    ['library:archive', 'Library synchronization', 'Archive', 'Local'],
    ['recovery:operation:waiting', 'Recovery verification', 'operation', 'Local'],
    ['recovery:job', 'Recovery execution', 'operation: example', 'Local'],
    ['peer:example', 'Peer synchronization', 'Peer B', 'Remote'],
    ['transfer:example', 'Peer file transfer', 'Peer B / Archive', 'Remote'],
    ['outgoing:peer:archive:transfer', 'Outgoing peer synchronization', 'Peer B', 'Remote'],
    ['peer-attention:example:waiting', 'Library synchronization', 'Peer B', 'Remote'],
    ['conflict-decisions:share:peer', 'Files with different versions', 'Archive', 'Remote'],
    ['recovery:conflict:waiting', 'Recovery verification', 'conflict', 'Remote'],
    ['recovery:job', 'Recovery execution', 'transfer: example', 'Remote'],
  ])(
    'badges %s (%s) with its resource and operation type',
    async (task_key, title, resource, scope) => {
      const row = { ...task, task_key, title, resource };
      vi.spyOn(api, 'get').mockResolvedValue({ ...snapshot([row]), history: [row], total: 1 });
      const page = await mount('ism-background-activity');
      const summaries = page.querySelectorAll('li > details > summary');
      expect(summaries).toHaveLength(2);
      for (const summary of summaries) {
        expect(summary.querySelector('[aria-label^="Operation type:"]')?.textContent).toBe(scope);
        expect(
          summary
            .querySelector(`[aria-label="Operation type: ${scope}"]`)
            ?.classList.contains(scope === 'Remote' ? 'badge-info' : 'badge-accent'),
        ).toBe(true);
        if (resource !== 'conflict') {
          const destination = summary.querySelector('[aria-label^="Destination:"]');
          expect(destination?.textContent).toBe(resource);
          expect(destination?.classList.contains('badge-primary')).toBe(true);
        }
      }
    },
  );

  it('shows the required action and blocking operation without expanding the row', async () => {
    vi.spyOn(api, 'get').mockResolvedValue(
      snapshot([
        {
          ...task,
          status: 'waiting',
          phase: 'Waiting for the related managed operation to finish',
          operation_id: 'operation-example',
        },
      ]),
    );
    const page = await mount('ism-background-activity');
    await vi.waitFor(() =>
      expect(page.textContent).toContain('Waiting for the related file operation'),
    );
    const summary = page.querySelector('#activity-panel summary');
    expect(summary?.querySelector('[aria-label^="Waiting reason:"]')?.textContent).toBe(
      'Waiting on operation',
    );
    const open = summary?.querySelector<HTMLButtonElement>('button');
    expect(summary?.querySelectorAll('.badge')).toHaveLength(4);
    expect(open?.textContent).toContain('Operation operation-example');
    const listener = vi.fn();
    page.addEventListener('operation-open', listener);
    open?.click();
    expect(listener).toHaveBeenCalledWith(expect.objectContaining({ detail: 'operation-example' }));
    expect(page.querySelector('#activity-panel details')?.hasAttribute('open')).toBe(false);
  });

  it.each([
    ['Waiting for the peer to come online', '/sync', 'Instance offline', '/peers'],
    ['Waiting for the peer connection to be verified', '/sync', 'Connection unverified', '/peers'],
    ['Waiting for allowed file-transfer hours', '/sync', 'Waiting for transfer hours', '/sync'],
    ['Waiting for the Immich maintenance barrier', '/mappings', 'Waiting for Immich', '/servers'],
    [
      'Published file is waiting for Immich import and asset lookup',
      '/operations',
      'Waiting for Immich',
      '/servers',
    ],
    [
      'The mapped root is not mounted or its marker is missing',
      '/sync',
      'Folder unavailable',
      '/mappings',
    ],
    [
      'Peer bookkeeping waits for active managed operations',
      '/peers',
      'Waiting on operations',
      '/operations',
    ],
    [
      'Received inventory awaits safe dependency verification',
      null,
      'Waiting to check the file list from the other instance.',
      '/operations',
    ],
  ])('links waiting reason %s to its blocker information', async (phase, route, reason, href) => {
    vi.spyOn(api, 'get').mockResolvedValue(
      snapshot([
        {
          ...task,
          status: 'waiting',
          phase,
          page: route,
          operation_id: phase.startsWith('Published file') ? 'related-only' : null,
        },
      ]),
    );
    const page = await mount('ism-background-activity');
    await vi.waitFor(() =>
      expect(page.querySelector('#activity-panel summary')?.textContent).toContain(reason),
    );
    const summary = page.querySelector('#activity-panel summary');
    expect(summary?.querySelectorAll('.badge')).toHaveLength(4);
    expect(summary?.querySelector('a.badge')?.getAttribute('href')).toBe(href);
    expect(summary?.querySelector('button')).toBeNull();
  });

  it('keeps waiting blocker links on the reporting instance', async () => {
    vi.spyOn(api, 'get').mockResolvedValue(
      snapshot([
        {
          ...task,
          task_key: 'peer-attention:peer-example:waiting',
          status: 'waiting',
          phase: 'Waiting for allowed file-transfer hours',
          page: 'https://peer.example/ism/sync',
        },
      ]),
    );
    const page = await mount('ism-background-activity');
    await vi.waitFor(() =>
      expect(page.querySelector('#activity-panel summary a.badge')?.getAttribute('href')).toBe(
        'https://peer.example/ism/sync',
      ),
    );
    expect(page.querySelector('#activity-panel summary a.badge')?.getAttribute('rel')).toBe(
      'external',
    );
  });

  it('updates both badges when the waiting blocker changes', async () => {
    vi.spyOn(api, 'get').mockResolvedValue(
      snapshot([
        {
          ...task,
          status: 'waiting',
          phase: 'Waiting for the related managed operation to finish',
          operation_id: 'operation-example',
        },
      ]),
    );
    const page = await mount('ism-background-activity');
    await vi.waitFor(() =>
      expect(page.querySelector('#activity-panel summary button')?.textContent).toContain(
        'operation-example',
      ),
    );
    live.push(
      '/operations/background',
      snapshot([{ ...task, status: 'waiting', phase: 'Waiting for the peer to come online' }]),
    );
    vi.useFakeTimers();
    await vi.advanceTimersByTimeAsync(15_000);
    await vi.waitFor(() =>
      expect(
        page.querySelector('#activity-panel summary [aria-label^="Waiting reason:"]')?.textContent,
      ).toBe('Instance offline'),
    );
    expect(page.querySelector('#activity-panel summary button')).toBeNull();
    expect(page.querySelector('#activity-panel summary a.badge')?.getAttribute('href')).toBe(
      '/peers',
    );
  });

  it.each([
    ['conflict-decisions:share:peer', 'blocked', 'Manual resolution'],
    ['conflict-decisions:share:peer:waiting', 'waiting', 'Choices saved'],
  ] as const)('labels a conflict group %s as %s / %s', async (task_key, status, badge) => {
    vi.spyOn(api, 'get').mockResolvedValue(
      snapshot([{ ...task, task_key, status, page: '/conflicts', count: 222, unit: 'conflicts' }]),
    );
    const page = await mount('ism-background-activity');
    await vi.waitFor(() =>
      expect(
        page.querySelector(
          '#activity-panel summary [aria-label^="Operation status:"], #activity-panel summary [aria-label^="Waiting reason:"]',
        )?.textContent,
      ).toBe(badge),
    );
    expect(page.querySelectorAll('#activity-panel li > details')).toHaveLength(1);
    expect(page.textContent).toContain('222 conflicts');
    expect(page.querySelector('#activity-panel summary a[href="/conflicts"]')).not.toBeNull();
  });

  it('keeps the selected status tab when running work gives way to waiting work', async () => {
    vi.spyOn(api, 'get').mockResolvedValue(snapshot());
    const page = await mount('ism-background-activity');
    await vi.waitFor(() => expect(page.textContent).toContain('41 files discovered'));
    vi.useFakeTimers();
    live.push('/operations/background', snapshot([{ ...task, status: 'waiting' }]));
    await vi.advanceTimersByTimeAsync(15_000);
    await vi.waitFor(() =>
      expect(page.querySelector('#activity-tab-waiting .badge')?.textContent).toBe('1'),
    );
    expect(page.querySelector('[aria-selected=true]')?.textContent).toContain('Running');
  });

  it('keeps a running task in one tab until a wait persists for 15 seconds', async () => {
    vi.spyOn(api, 'get').mockResolvedValue(snapshot());
    const page = await mount('ism-background-activity');
    await vi.waitFor(() => expect(page.current).toHaveLength(1));
    vi.useFakeTimers();
    live.push('/operations/background', snapshot([{ ...task, status: 'waiting' }]));
    await vi.advanceTimersByTimeAsync(14_999);
    expect(page.current).toMatchObject([{ status: 'running' }]);
    await vi.advanceTimersByTimeAsync(1);
    expect(page.current).toMatchObject([{ status: 'waiting' }]);
    expect(page.querySelector('#activity-tab-running .badge')?.textContent).toBe('0');
    expect(page.querySelector('#activity-tab-waiting .badge')?.textContent).toBe('1');
  });

  it('replaces an old failed attempt with the current run of the same task', async () => {
    vi.spyOn(api, 'get').mockResolvedValue(
      snapshot([{ ...task, id: 'old-attempt', status: 'failed' }, task]),
    );
    const page = await mount('ism-background-activity');
    await vi.waitFor(() => expect(page.loading).toBe(false));
    expect(page.current).toMatchObject([{ id: task.id, status: 'running' }]);
    expect(page.current).toHaveLength(1);
  });

  it('does not call progressing work waiting while it reports more progress', async () => {
    vi.spyOn(api, 'get').mockResolvedValue(snapshot());
    const page = await mount('ism-background-activity');
    vi.useFakeTimers();
    live.push('/operations/background', snapshot([{ ...task, status: 'waiting' }]));
    await vi.advanceTimersByTimeAsync(10_000);
    live.push('/operations/background', snapshot([{ ...task, status: 'waiting', done: 42 }]));
    await vi.advanceTimersByTimeAsync(10_000);
    expect(page.current).toMatchObject([{ status: 'running', done: 42 }]);
    await vi.advanceTimersByTimeAsync(5000);
    expect(page.current).toMatchObject([{ status: 'waiting', done: 42 }]);
  });

  it('appends new tasks without sorting existing rows by changing timestamps', async () => {
    vi.spyOn(api, 'get').mockResolvedValue(snapshot());
    const page = await mount('ism-background-activity');
    await vi.waitFor(() => expect(page.current).toHaveLength(1));
    vi.useFakeTimers();
    live.push(
      '/operations/background',
      snapshot([
        { ...task, id: 'new', task_key: 'new', resource: 'New task', started_at: '2025-01-01' },
        task,
      ]),
    );
    await vi.advanceTimersByTimeAsync(15_000);
    const summaries = page.querySelectorAll('#activity-panel summary');
    expect(summaries[0]?.textContent).toContain('Archive');
    expect(summaries[1]?.textContent).toContain('New task');
  });

  it('shows warnings only after three observations and 15 seconds, cancelling transients', async () => {
    const data = snapshot();
    data.warnings = ['Status unavailable'];
    vi.spyOn(api, 'get').mockResolvedValue(data);
    const page = await mountElement('ism-background-activity');
    await vi.waitFor(() => expect(page.loading).toBe(false));
    expect(page.textContent).not.toContain('Status unavailable');
    vi.useFakeTimers();
    live.push('/operations/background', data);
    await vi.advanceTimersByTimeAsync(15_000);
    expect(page.textContent).not.toContain('Status unavailable');
    live.push('/operations/background', data);
    await vi.advanceTimersByTimeAsync(0);
    expect(page.textContent).toContain('Status unavailable');
    live.push('/operations/background', snapshot());
    await vi.advanceTimersByTimeAsync(0);
    expect(page.textContent).not.toContain('Status unavailable');
  });

  it('preserves an expanded task when a different task is inserted before it', async () => {
    vi.spyOn(api, 'get').mockResolvedValue(snapshot());
    const page = await mount('ism-background-activity');
    await vi.waitFor(() => expect(page.textContent).toContain('41 files discovered'));
    const details = page.querySelector<HTMLDetailsElement>('#activity-panel li > details');
    if (!details) throw new Error('Missing activity row');
    details.open = true;
    vi.useFakeTimers();
    live.push(
      '/operations/background',
      snapshot([
        { ...task, id: 'other', task_key: 'other', started_at: '2025-12-31T00:00:00Z' },
        task,
      ]),
    );
    await vi.advanceTimersByTimeAsync(15_000);
    await vi.waitFor(() =>
      expect(page.querySelectorAll('#activity-panel li > details')).toHaveLength(2),
    );
    expect(page.querySelectorAll('#activity-panel li > details')[0]).toBe(details);
    expect(details.open).toBe(true);
  });

  it('retains rows and their settled status through brief absences and failures', async () => {
    vi.spyOn(api, 'get').mockResolvedValue(snapshot());
    const page = await mount('ism-background-activity');
    await vi.waitFor(() => expect(page.textContent).toContain('41 files discovered'));
    vi.useFakeTimers();
    live.push('/operations/background', snapshot([]));
    await vi.advanceTimersByTimeAsync(1000);
    expect(page.querySelectorAll('#activity-panel li > details')).toHaveLength(1);
    live.push('/operations/background', snapshot([{ ...task, id: 'next-step', done: 42 }]));
    await vi.advanceTimersByTimeAsync(500);
    expect(page.textContent).toContain('42 files discovered');
    live.push('/operations/background', snapshot([{ ...task, status: 'waiting' }]));
    await vi.advanceTimersByTimeAsync(0);
    expect(page.querySelector('#activity-tab-running .badge')?.textContent).toBe('1');
    expect(page.querySelector('#activity-tab-waiting .badge')?.textContent).toBe('0');
    live.push('/operations/background', snapshot([task]));
    await vi.advanceTimersByTimeAsync(0);
    live.push('/operations/background', snapshot([{ ...task, status: 'failed' }]));
    await vi.advanceTimersByTimeAsync(0);
    expect(page.querySelector('#activity-tab-attention .badge')?.textContent).toBe('0');
    expect(page.querySelector('#activity-tab-running .badge')?.textContent).toBe('1');
  });

  it('adds tasks only after 15 seconds of stable status, without delaying progress', async () => {
    vi.spyOn(api, 'get').mockResolvedValue(snapshot([]));
    const page = await mount('ism-background-activity');
    await vi.waitFor(() => expect(page.loading).toBe(false));
    vi.useFakeTimers();
    live.push('/operations/background', snapshot());
    await vi.advanceTimersByTimeAsync(14_999);
    expect(page.current).toEqual([]);
    live.push('/operations/background', snapshot([{ ...task, done: 42, phase: 'Checking files' }]));
    await vi.advanceTimersByTimeAsync(1);
    expect(page.current).toMatchObject([{ done: 42, phase: 'Checking files' }]);
    live.push('/operations/background', snapshot([{ ...task, status: 'failed', done: 43 }]));
    await vi.advanceTimersByTimeAsync(0);
    expect(page.current).toMatchObject([{ status: 'running', done: 43 }]);
  });

  it('restarts pending additions on status changes and cancels short-lived tasks', async () => {
    vi.spyOn(api, 'get').mockResolvedValue(snapshot([]));
    const page = await mount('ism-background-activity');
    await vi.waitFor(() => expect(page.loading).toBe(false));
    vi.useFakeTimers();
    live.push('/operations/background', snapshot());
    await vi.advanceTimersByTimeAsync(10_000);
    live.push('/operations/background', snapshot([{ ...task, status: 'waiting' }]));
    await vi.advanceTimersByTimeAsync(14_999);
    expect(page.current).toEqual([]);
    await vi.advanceTimersByTimeAsync(1);
    expect(page.current).toMatchObject([{ status: 'waiting' }]);
    const brief = { ...task, task_key: 'brief', id: 'brief' };
    live.push('/operations/background', snapshot([task, brief]));
    await vi.advanceTimersByTimeAsync(10_000);
    live.push('/operations/background', snapshot([task]));
    await vi.advanceTimersByTimeAsync(15_000);
    expect(page.current).toHaveLength(1);
  });

  it.each(['running', 'waiting', 'failed', 'blocked', 'interrupted', 'completed'] as const)(
    'removes %s rows only after 15 seconds of continuous absence',
    async (status) => {
      vi.spyOn(api, 'get').mockResolvedValue(snapshot([{ ...task, status }]));
      const page = await mount('ism-background-activity');
      await vi.waitFor(() => expect(page.current).toHaveLength(1));
      vi.useFakeTimers();
      live.push('/operations/background', snapshot([]));
      await vi.advanceTimersByTimeAsync(14_999);
      expect(page.current).toHaveLength(1);
      live.push('/operations/background', snapshot([{ ...task, status }]));
      await vi.advanceTimersByTimeAsync(1);
      live.push('/operations/background', snapshot([]));
      await vi.advanceTimersByTimeAsync(14_999);
      expect(page.current).toHaveLength(1);
      await vi.advanceTimersByTimeAsync(1);
      expect(page.current).toEqual([]);
    },
  );

  it('settles each row independently and cancels pending changes when disconnected', async () => {
    vi.spyOn(api, 'get').mockResolvedValue(snapshot());
    const page = await mount('ism-background-activity');
    await vi.waitFor(() => expect(page.current).toHaveLength(1));
    vi.useFakeTimers();
    const added = { ...task, task_key: 'another-task', id: 'another-task' };
    live.push('/operations/background', snapshot([]));
    await vi.advanceTimersByTimeAsync(5000);
    live.push('/operations/background', snapshot([added]));
    await vi.advanceTimersByTimeAsync(10_000);
    expect(page.current).toEqual([]);
    await vi.advanceTimersByTimeAsync(4999);
    expect(page.current).toEqual([]);
    await vi.advanceTimersByTimeAsync(1);
    expect(page.current).toMatchObject([{ id: 'another-task' }]);
    live.push('/operations/background', snapshot([]));
    await vi.advanceTimersByTimeAsync(0);
    page.remove();
    await vi.advanceTimersByTimeAsync(15_000);
    expect(page.current).toMatchObject([{ id: 'another-task' }]);
    expect(vi.getTimerCount()).toBe(0);
  });

  it.each(['running', 'waiting'] as const)(
    'shows completed / all files for a %s batch',
    async (status) => {
      vi.spyOn(api, 'get').mockResolvedValue(
        snapshot([{ ...task, status, done: 2, total: 5, unit: 'files completed' }]),
      );
      const page = await mount('ism-background-activity');
      await vi.waitFor(() => expect(page.textContent).toContain('2 / 5 files completed'));
      expect(page.querySelectorAll('#activity-panel li > details')).toHaveLength(1);
      expect(page.querySelector('#activity-panel progress') !== null).toBe(status === 'running');
    },
  );

  it('shows unknown totals honestly, refreshes measured progress, and keeps tasks across history pagination', async () => {
    const get = vi.spyOn(api, 'get').mockResolvedValue(snapshot());
    const page = await mount('ism-background-activity');
    await vi.waitFor(() => expect(page.textContent).toContain('41 files discovered'));
    expect(page.querySelector('progress')).toBeNull();
    expect(page.textContent).toContain('Elapsed');
    const updated = snapshot([
      { ...task, done: 15, total: 50, unit: 'files checked', phase: 'Reconciling files' },
    ]);
    get.mockResolvedValue(updated);
    const calls = get.mock.calls.length;
    live.push('/operations/background', updated);
    await vi.waitFor(() => expect(page.textContent).toContain('15 / 50 files checked'));
    expect(get).toHaveBeenCalledTimes(calls);
    expect(page.querySelector('progress')?.value).toBe(30);
    expect(page.querySelector('progress')?.getAttribute('aria-label')).toBe(
      'Checking shared files: 30%',
    );
    page
      .querySelector('ism-pagination')
      ?.dispatchEvent(new CustomEvent('page-change', { detail: { limit: 25, offset: 25 } }));
    await vi.waitFor(() =>
      expect(get).toHaveBeenCalledWith('/api/admin/operations/background', {
        query: { limit: 25, offset: 25 },
      }),
    );
    expect(page.textContent).toContain('Checking shared files');
    expect(page.querySelector('a')?.getAttribute('href')).toBe('/peers');
  });

  it.each([
    ['a missing start time', '', null],
    ['an invalid start time', 'not-a-date', null],
    ['an invalid finish time', task.started_at, 'not-a-date'],
  ])('does not invent an elapsed duration with %s', async (_label, started_at, finished_at) => {
    vi.spyOn(api, 'get').mockResolvedValue(
      snapshot([
        {
          ...task,
          status: 'blocked',
          started_at,
          finished_at,
          phase: 'Saved activity could not be read',
        },
      ]),
    );
    const page = await mount('ism-background-activity');
    await vi.waitFor(() => expect(page.textContent).toContain('Saved activity could not be read'));
    expect(page.textContent).toContain('Started');
    expect(page.textContent).not.toContain('Elapsed');
    expect(page.textContent).not.toContain('Duration');
    expect(page.textContent).not.toContain('NaN');
  });

  it('groups bulk blockers into one row with reasons and examples, without a misleading progress bar', async () => {
    vi.spyOn(api, 'get').mockResolvedValue(
      snapshot([
        task,
        {
          ...task,
          id: 'state:outgoing:peer:share:failed',
          task_key: 'outgoing:peer:share:failed',
          title: 'Outgoing peer synchronization',
          resource: 'Peer B / Archive',
          status: 'blocked',
          phase: 'The receiving ISM reported a failure',
          done: 3_000_000,
          total: 3_000_000,
          unit: 'bytes',
          count: 3162,
          reasons: [
            { reason: 'receiver disk full', count: 2000 },
            { reason: '<item> changed on the receiver', count: 1162 },
          ],
          examples: [{ resource: 'Trip/a.example.jpg', detail: 'receiver disk full' }],
        },
      ]),
    );
    const page = await mount('ism-background-activity');
    await vi.waitFor(() => expect(page.textContent).toContain('3,162 files'));
    expect(page.querySelectorAll('#activity-panel li > details')).toHaveLength(1);
    expect(page.querySelector('#activity-panel progress')).toBeNull();
    expect(page.textContent).toContain('The receiving instance has run out of storage');
    expect(page.textContent).toContain('The file changed on the other instance');
    expect(page.textContent).not.toContain('receiver disk full');
    expect(page.textContent).toContain('2,000');
    expect(page.textContent).toContain('Examples (1 of 3,162)');
    expect(page.textContent).toContain('Trip/a.example.jpg');
    [...page.querySelectorAll<HTMLButtonElement>('[role=tab]')]
      .find((b) => b.textContent?.includes('Running'))
      ?.click();
    await page.updateComplete;
    expect(page.textContent).toContain('Checking shared files');
    expect(page.textContent).not.toContain('Peer B / Archive');
  });

  it('links grouped conflict comparisons to Conflicts', async () => {
    vi.spyOn(api, 'get').mockResolvedValue(
      snapshot([
        {
          ...task,
          id: 'state:conflict-evidence:blocked',
          task_key: 'conflict-evidence:blocked',
          title: 'Conflict evidence preparation',
          resource: 'Conflicts',
          status: 'blocked',
          phase: 'The comparison cannot continue automatically',
          unit: 'conflicts',
          count: 3,
          page: '/conflicts',
        },
      ]),
    );
    const page = await mount('ism-background-activity');
    await vi.waitFor(() => expect(page.textContent).toContain('3 conflicts'));
    expect(page.querySelector('a[href="/conflicts"]')?.textContent).toContain('Open conflicts');
  });

  it('links remote blockers to the other instance without routing them locally', async () => {
    vi.spyOn(api, 'get').mockResolvedValue(
      snapshot([
        {
          ...task,
          id: 'state:peer-attention:peer:conflict',
          task_key: 'peer-attention:peer:conflict',
          status: 'blocked',
          page: 'https://peer.example/ism/conflicts',
        },
      ]),
    );
    const page = await mount('ism-background-activity');
    await vi.waitFor(() => {
      const link = page.querySelector('a[href="https://peer.example/ism/conflicts"]');
      expect(link?.textContent).toContain('Open conflicts');
      expect(link?.getAttribute('rel')).toBe('external');
    });
  });

  it('takes version decisions to Conflicts instead of the sync queue', async () => {
    vi.spyOn(api, 'get').mockResolvedValue(
      snapshot([
        {
          ...task,
          task_key: 'recovery:conflict:needs_decision',
          title: 'Recovery verification',
          resource: 'conflict',
          status: 'blocked',
          phase: 'Waiting for an administrator to choose a version',
          page: '/sync',
        },
      ]),
    );
    const page = await mount('ism-background-activity');
    await vi.waitFor(() => expect(page.textContent).toContain('Compare the versions in Conflicts'));
    expect(page.querySelector('a[href="/conflicts"]')?.textContent).toContain('Open conflicts');
    expect(page.querySelector('a[href="/sync?view=attention"]')).toBeNull();
  });

  it('explains newly reported waits and unknown comparison status in plain language', async () => {
    const data = snapshot([
      {
        ...task,
        id: 'state:queue',
        task_key: 'queue',
        title: 'Peer file transfer queue',
        status: 'waiting',
        phase: 'Peer bookkeeping waits for active managed operations',
      },
      {
        ...task,
        id: 'state:inbox',
        task_key: 'inbox',
        title: 'Peer event application',
        status: 'waiting',
        phase: 'Received changes await dependency verification and application',
      },
      {
        ...task,
        id: 'state:comparison',
        task_key: 'comparison',
        title: 'Conflict evidence preparation',
        status: 'waiting',
        phase: 'The saved comparison state or worker could not be verified',
      },
      {
        ...task,
        id: 'state:slots',
        task_key: 'slots',
        title: 'Peer file transfer queue',
        status: 'waiting',
        phase: 'ISM records 2 running transfers (limit 2); queue readiness is not fully known',
      },
    ]);
    data.warnings = ['Some conflict comparison work has no verifiable worker or saved state.'];
    vi.spyOn(api, 'get').mockResolvedValue(data);
    const page = await mount('ism-background-activity');
    await vi.waitFor(() =>
      expect(page.textContent).toContain('Waiting for another file operation to finish'),
    );
    expect(page.textContent).toContain(
      'Waiting to check and apply changes from the other instance',
    );
    expect(page.textContent).toContain('Comparing file versions');
    expect(page.textContent).toContain("ISM can't confirm whether these comparisons are running");
    expect(page.textContent).toContain('2 of 2 transfer slots in use');
    expect(page.textContent).toContain("ISM can't confirm the status of some file comparisons");
    expect(page.textContent).not.toContain('bookkeeping');
    expect(page.textContent).not.toContain('dependency verification');
    expect(page.textContent).not.toContain('queue readiness');
    expect(page.textContent).not.toContain('evidence preparation');
  });

  it('explains dependent work and version conflicts without internal jargon', async () => {
    vi.spyOn(api, 'get').mockResolvedValue(
      snapshot([
        {
          ...task,
          id: 'state:transfer-queue:peer:share',
          title: 'Peer file transfer queue',
          resource: 'Peer B / Archive',
          status: 'blocked',
          phase:
            'Next files in the queue are waiting: peer publication waits for a dependent inbox effect',
          count: 100,
          reasons: [{ reason: 'peer publication waits for a dependent inbox effect', count: 6 }],
          examples: [
            {
              resource: 'trip/photo.example.jpg',
              detail: 'peer publication waits for a dependent inbox effect',
            },
          ],
          page: '/sync',
        },
        {
          ...task,
          id: 'state:inbox:peer:share',
          task_key: 'inbox:peer:share',
          title: 'Peer event application',
          resource: 'Peer B / Archive',
          status: 'blocked',
          phase: 'peer effect waits for conflict resolution',
          page: '/sync',
        },
      ]),
    );
    const page = await mount('ism-background-activity');
    await vi.waitFor(() =>
      expect(page.textContent).toContain('An earlier change to this file must finish first'),
    );
    expect(page.textContent).toContain('Check Sync issues if it needs attention.');
    expect(page.textContent).not.toContain('ISM will continue automatically.');
    expect(page.textContent).toContain('Reasons (6 of 100)');
    expect(page.textContent).toContain('Files have different versions');
    expect(page.textContent).not.toContain('dependent inbox');
    expect(page.textContent).not.toContain('peer publication');
    expect(page.textContent).not.toContain('peer effect');
    expect(page.querySelector('a[href="/sync?view=attention"]')?.textContent).toContain('sync');
    expect(page.querySelector('a[href="/conflicts"]')?.textContent).toContain('Open conflicts');
  });

  it('explains saved transfer failures while preserving unknown details', async () => {
    vi.spyOn(api, 'get').mockResolvedValue(
      snapshot([
        {
          ...task,
          status: 'blocked',
          page: '/sync',
          error: 'downloaded data does not match its checksum',
          reasons: [
            { reason: 'peer file changed during the transfer', count: 1 },
            { reason: 'peer returned unexpected Content-Range (0, 4, 10)', count: 1 },
            { reason: 'peer returned 3 of 10 requested bytes', count: 1 },
            { reason: 'A specific server error', count: 1 },
          ],
        },
      ]),
    );
    const page = await mount('ism-background-activity');
    await vi.waitFor(() =>
      expect(page.textContent).toContain('The downloaded file did not match the original'),
    );
    expect(page.textContent).toContain('The file changed on the other instance during download');
    expect(page.textContent).toContain('The other instance sent an unexpected part of the file');
    expect(page.textContent).toContain('The other instance sent an incomplete file');
    expect(page.textContent).toContain('A specific server error');
    expect(page.textContent).not.toContain('Content-Range');
    expect(page.textContent).not.toContain('checksum');
  });

  it('uses plain language for current activity and older saved runs', async () => {
    const data = snapshot([
      {
        ...task,
        title: 'Peer inventory backfill',
        phase: 'Fetching inventory pages and saving durable receipts',
        unit: 'inventory entries checked',
      },
      {
        ...task,
        id: 'legacy-check',
        task_key: 'legacy-check',
        title: 'Prepare Immich write barrier',
        phase: 'Verifying checksum for trip/photo.example.jpg',
        unit: 'bytes hashed',
        total: 100,
      },
    ]);
    data.history = [
      {
        ...task,
        id: 'legacy-history',
        status: 'completed',
        phase: 'Inventory pagination will continue after trip/photo.example.jpg',
        reasons: [{ reason: '<item> changed on the receiver', count: 1 }],
      },
    ];
    vi.spyOn(api, 'get').mockResolvedValue(data);
    const page = await mount('ism-background-activity');
    await vi.waitFor(() => expect(page.textContent).toContain('Getting the list of files'));
    expect(page.textContent).toContain('Checking the contents of trip/photo.example.jpg');
    expect(page.textContent).toContain('Continuing to check files after trip/photo.example.jpg');
    expect(page.textContent).toContain('The file changed on the other instance');
    expect(page.textContent).toContain('files checked');
    expect(page.textContent).not.toContain('write barrier');
    expect(page.textContent).not.toContain('durable receipts');
    expect(page.textContent).not.toContain('checksum');
    expect(page.textContent).not.toContain('pagination');
    expect(page.textContent).not.toContain('<item>');
  });

  it('explains an Immich safety wait without internal terminology', async () => {
    vi.spyOn(api, 'get').mockResolvedValue(
      snapshot([
        {
          ...task,
          status: 'waiting',
          title: 'Library synchronization',
          phase: 'Immich library queue is paused by a write barrier; waiting for release',
        },
      ]),
    );
    const page = await mount('ism-background-activity');
    await vi.waitFor(() =>
      expect(page.textContent).toContain('Waiting for Immich to finish another file change'),
    );
    expect(page.textContent).not.toContain('write barrier');
    expect(page.textContent).not.toContain('queue');
  });

  it('keeps interrupted work visible until a later outcome is known', async () => {
    vi.spyOn(api, 'get').mockResolvedValue(
      snapshot([
        {
          ...task,
          id: 'restarted',
          task_key: 'transfer:restarted',
          title: 'Peer file transfer',
          status: 'interrupted',
          phase:
            'ISM restarted before this run reported an outcome; queued work is recovered separately',
          finished_at: '2026-01-01T00:01:00Z',
        },
        task,
      ]),
    );
    const page = await mount('ism-background-activity');
    await vi.waitFor(() =>
      expect(page.querySelector('#activity-panel')?.textContent).toContain('File transfer'),
    );
    expect(page.querySelector('[aria-selected="true"]')?.textContent).toContain('Needs attention');
    expect(page.textContent).toContain('ISM restarted before this finished');
    expect(page.textContent).toContain('Duration');
    expect(page.textContent).toContain('1 min');
  });

  it('explains waiting and failed work, and opens related operations without unsupported actions', async () => {
    vi.spyOn(api, 'get').mockResolvedValue(
      snapshot([
        {
          ...task,
          id: 'waiting',
          task_key: 'waiting',
          status: 'waiting',
          phase: 'Waiting for allowed file-transfer hours',
          next_at: '2026-01-02T00:00:00Z',
          done: 0,
        },
        {
          ...task,
          id: 'failed',
          task_key: 'failed',
          status: 'failed',
          phase: 'Needs attention',
          error: 'Unverified file changes',
          operation_id: 'op-example',
        },
      ]),
    );
    const page = await mount('ism-background-activity');
    await vi.waitFor(() => expect(page.textContent).toContain('Unverified file changes'));
    const opened = vi.fn();
    page.addEventListener('operation-open', opened);
    [...page.querySelectorAll('button')]
      .find((b) => b.textContent === 'Open related operation')
      ?.click();
    expect(opened.mock.calls[0]?.[0].detail).toBe('op-example');
    expect(page.textContent).not.toContain('Cancel task');
    [...page.querySelectorAll<HTMLButtonElement>('[role=tab]')]
      .find((b) => b.textContent?.includes('Waiting'))
      ?.click();
    await page.updateComplete;
    expect(page.textContent).toContain('Waiting for the scheduled sync hours');
    expect(page.textContent).toContain('Scheduled for:');
  });

  it('preserves the last snapshot on errors and never presents a failed fetch as idle', async () => {
    const get = vi.spyOn(api, 'get').mockResolvedValue(snapshot());
    const page = await mount('ism-background-activity');
    await vi.waitFor(() => expect(page.textContent).toContain('Enumerating files'));
    await page.reload();
    get.mockRejectedValue(new Error('connection lost'));
    vi.useFakeTimers();
    await page.reload();
    expect(page.textContent).not.toContain("Couldn't refresh");
    await page.reload();
    await page.reload();
    await vi.advanceTimersByTimeAsync(15_000);
    await page.updateComplete;
    expect(page.textContent).toContain("Couldn't refresh");
    expect(page.textContent).toContain('Showing what was known');
    expect(page.textContent).toContain('Enumerating files');
    expect(page.textContent).not.toContain('ISM is idle');
  });

  it('reports unknown activity on failure without polling and recovers from a pushed snapshot', async () => {
    vi.useFakeTimers();
    const get = vi.spyOn(api, 'get').mockRejectedValue(new Error('unavailable'));
    const page = await mount('ism-background-activity');
    await page.reload();
    await page.updateComplete;
    expect(page.textContent).toContain('Current activity is unknown');
    get.mockResolvedValue(snapshot([]));
    const calls = get.mock.calls.length;
    await vi.advanceTimersByTimeAsync(60_000);
    await page.updateComplete;
    expect(page.textContent).toContain('Current activity is unknown');
    expect(get).toHaveBeenCalledTimes(calls);
    events.emit({ type: 'resync' });
    await vi.advanceTimersByTimeAsync(2000);
    expect(get).toHaveBeenCalledTimes(calls);
    live.push('/operations/background', snapshot([]));
    await vi.advanceTimersByTimeAsync(0);
    await page.updateComplete;
    expect(page.textContent).toContain('ISM is idle');
  });
});
