import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { api } from '@/api/client';
import type { AttentionItem } from '@/api/generated/AttentionItem';
import type { AttentionSnapshot } from '@/api/generated/AttentionSnapshot';
import {
  attentionError,
  blockers,
  buildAttention,
  dismissNotification,
  displayedAttentionError,
  displayedBlockers,
  notifications,
  refreshAttention,
  startAttention,
} from '@/stores/attention';
import { mount } from '@/test/helpers';
import { mockLiveSnapshots } from '@/test/live';
import '@/components/ism-attention-bell';

const row: AttentionItem = {
  id: 'peer:beta',
  code: 'peer_offline',
  state: 'waiting',
  attention: 'notice',
  blocks_work: true,
  owner: 'local',
  instance_id: 'alpha',
  instance_name: 'Alpha',
  peer_id: 'beta',
  share_id: 'photos',
  share_name: 'Photos',
  count: 1,
  total_count: 1,
  next_at: null,
  observed_at: '2026-01-01T00:00:00Z',
  title: 'Sync is waiting for Beta',
  message: 'Reconnect the other instance to check its queued transfers.',
  href: '/peers',
  recheck_at: null,
  acknowledged: null,
  operation_id: null,
  unresolved: true,
  completeness: 'complete',
  examples: [],
};
const snapshot: AttentionSnapshot = {
  observed_at: '2026-01-01T00:00:00Z',
  completeness: 'complete',
  warnings: [],
  coverage: [],
  items: [row],
};

afterEach(() => {
  vi.restoreAllMocks();
  vi.useRealTimers();
  localStorage.clear();
});

describe('attention snapshots', () => {
  let live: ReturnType<typeof mockLiveSnapshots>;
  beforeEach(() => {
    live = mockLiveSnapshots();
  });
  it('settles notification additions, content, removals and order without delaying dismissal', async () => {
    vi.useFakeTimers();
    vi.spyOn(api, 'get').mockResolvedValue({ ...snapshot, items: [] });
    const stop = startAttention();
    try {
      await vi.advanceTimersByTimeAsync(0);
      const bell = await mount('ism-attention-bell');
      const second = { ...row, id: 'peer:gamma', title: 'Sync is waiting for Gamma' };
      const pushed = { ...snapshot, items: [row, second] };
      for (let i = 0; i < 3; i++) {
        live.push('/attention', pushed);
        await vi.advanceTimersByTimeAsync(0);
      }
      await vi.advanceTimersByTimeAsync(14_999);
      expect(bell.querySelectorAll('article')).toHaveLength(0);
      await vi.advanceTimersByTimeAsync(1);
      expect(
        [...bell.querySelectorAll('article p.font-medium')].map((node) => node.textContent),
      ).toEqual([row.title, second.title]);
      live.push('/attention', {
        ...snapshot,
        items: [second, { ...row, message: 'A new explanation.' }],
      });
      await vi.advanceTimersByTimeAsync(14_999);
      expect(bell.textContent).toContain(row.message);
      await vi.advanceTimersByTimeAsync(1);
      // Failure detail changes need fresh repeated evidence too.
      expect(bell.textContent).not.toContain('A new explanation.');
      for (let i = 0; i < 2; i++) {
        live.push('/attention', {
          ...snapshot,
          items: [second, { ...row, message: 'A new explanation.' }],
        });
        await vi.advanceTimersByTimeAsync(0);
      }
      expect(
        [...bell.querySelectorAll('article p.font-medium')].map((node) => node.textContent),
      ).toEqual([row.title, second.title]);
      expect(bell.textContent).toContain('A new explanation.');
      live.push('/attention', { ...snapshot, items: [] });
      await vi.advanceTimersByTimeAsync(14_999);
      expect(bell.querySelectorAll('article')).toHaveLength(2);
      live.push('/attention', pushed);
      await vi.advanceTimersByTimeAsync(0);
      expect(bell.querySelectorAll('article')).toHaveLength(2);
      bell.querySelector<HTMLButtonElement>(`[aria-label="Dismiss: ${row.title}"]`)?.click();
      await bell.updateComplete;
      expect(bell.querySelectorAll('article')).toHaveLength(1);
      [...bell.querySelectorAll('button')]
        .find((button) => button.textContent?.includes('Dismiss all'))
        ?.click();
      await bell.updateComplete;
      await vi.advanceTimersByTimeAsync(15_000);
      expect(bell.querySelectorAll('article')).toHaveLength(0);
      expect(displayedBlockers.value).toHaveLength(2);
    } finally {
      stop();
    }
    expect(vi.getTimerCount()).toBe(0);
  });

  it('settles notification recovery but dismisses a notice even while its removal is pending', async () => {
    vi.useFakeTimers();
    const decision = { ...row, code: 'recovery_decision' as const };
    vi.spyOn(api, 'get').mockResolvedValue({ ...snapshot, items: [decision] });
    const stop = startAttention();
    try {
      await vi.advanceTimersByTimeAsync(15_000);
      const bell = await mount('ism-attention-bell');
      expect(bell.querySelectorAll('article')).toHaveLength(1);
      live.push('/attention', { ...snapshot, items: [] });
      await vi.advanceTimersByTimeAsync(14_999);
      expect(bell.querySelectorAll('article')).toHaveLength(1);
      await vi.advanceTimersByTimeAsync(1);
      expect(bell.querySelectorAll('article')).toHaveLength(0);
      live.push('/attention', { ...snapshot, items: [decision] });
      await vi.advanceTimersByTimeAsync(15_000);
      expect(bell.querySelectorAll('article')).toHaveLength(1);
      live.push('/attention', { ...snapshot, items: [] });
      await vi.advanceTimersByTimeAsync(0);
      bell.querySelector<HTMLButtonElement>(`[aria-label="Dismiss: ${row.title}"]`)?.click();
      await bell.updateComplete;
      expect(bell.querySelectorAll('article')).toHaveLength(0);
      await vi.advanceTimersByTimeAsync(15_000);
      expect(bell.querySelectorAll('article')).toHaveLength(0);
    } finally {
      stop();
    }
  });

  it('never shows transient notices or warnings supported by only one observation', async () => {
    vi.useFakeTimers();
    vi.spyOn(api, 'get').mockResolvedValue({ ...snapshot, items: [] });
    const stop = startAttention();
    try {
      await vi.advanceTimersByTimeAsync(0);
      const bell = await mount('ism-attention-bell');
      live.push('/attention', snapshot);
      await vi.advanceTimersByTimeAsync(30_000);
      expect(bell.querySelectorAll('article')).toHaveLength(0);
      live.push('/attention', { ...snapshot, items: [] });
      await vi.advanceTimersByTimeAsync(0);
      for (let i = 0; i < 3; i++) {
        live.push('/attention', snapshot);
        await vi.advanceTimersByTimeAsync(0);
      }
      await vi.advanceTimersByTimeAsync(10_000);
      live.push('/attention', { ...snapshot, items: [] });
      await vi.advanceTimersByTimeAsync(15_000);
      expect(bell.querySelectorAll('article')).toHaveLength(0);
    } finally {
      stop();
    }
  });

  it('settles status cards and requires repeated unavailable observations before warning', async () => {
    vi.useFakeTimers();
    vi.spyOn(api, 'get').mockResolvedValue({ ...snapshot, items: [] });
    const stop = startAttention();
    try {
      await vi.advanceTimersByTimeAsync(0);
      live.push('/attention', snapshot);
      await vi.advanceTimersByTimeAsync(0);
      live.push('/attention', snapshot);
      await vi.advanceTimersByTimeAsync(0);
      live.push('/attention', snapshot);
      await vi.advanceTimersByTimeAsync(14_999);
      expect(displayedBlockers.value).toEqual([]);
      await vi.advanceTimersByTimeAsync(1);
      expect(displayedBlockers.value).toMatchObject([{ id: row.id }]);
      const unavailable = { ...snapshot, warnings: ['Status unavailable'] };
      live.push('/attention', unavailable);
      await vi.advanceTimersByTimeAsync(15_000);
      expect(attentionError.value).toBe(true);
      expect(displayedAttentionError.value).toBe(false);
      live.push('/attention', unavailable);
      await vi.advanceTimersByTimeAsync(0);
      live.push('/attention', unavailable);
      await vi.advanceTimersByTimeAsync(0);
      expect(displayedAttentionError.value).toBe(true);
      live.push('/attention', snapshot);
      await vi.advanceTimersByTimeAsync(0);
      expect(displayedAttentionError.value).toBe(false);
      live.push('/attention', { ...snapshot, items: [] });
      await vi.advanceTimersByTimeAsync(14_999);
      expect(displayedBlockers.value).toHaveLength(1);
      await vi.advanceTimersByTimeAsync(1);
      expect(displayedBlockers.value).toEqual([]);
    } finally {
      stop();
    }
    expect(vi.getTimerCount()).toBe(0);
  });

  it('does not display a transient shared-folder verification card', async () => {
    vi.useFakeTimers();
    vi.spyOn(api, 'get').mockResolvedValue({ ...snapshot, items: [] });
    const stop = startAttention();
    try {
      await vi.advanceTimersByTimeAsync(0);
      live.push('/attention', snapshot);
      await vi.advanceTimersByTimeAsync(10_000);
      live.push('/attention', { ...snapshot, items: [] });
      await vi.advanceTimersByTimeAsync(15_000);
      expect(displayedBlockers.value).toEqual([]);
    } finally {
      stop();
    }
  });

  it('shows a confirmed decision after 15 seconds even without further live traffic', async () => {
    vi.useFakeTimers();
    vi.spyOn(api, 'get').mockResolvedValue({
      ...snapshot,
      items: [{ ...row, code: 'recovery_decision', attention: 'action_required' }],
    });
    const stop = startAttention();
    try {
      await vi.advanceTimersByTimeAsync(14_999);
      expect(displayedBlockers.value).toEqual([]);
      await vi.advanceTimersByTimeAsync(1);
      expect(displayedBlockers.value).toMatchObject([{ code: 'recovery_decision' }]);
    } finally {
      stop();
    }
  });
  it('links an operation gate wait to its operation list', () => {
    const [item] = buildAttention({
      ...snapshot,
      items: [{ ...row, code: 'operation_gate_wait', href: '/operations' }],
    });
    expect(item).toMatchObject({ blocking: true, action: 'View operations', href: '/operations' });
  });

  it('rechecks a quiet gate wait when it becomes a blocker', async () => {
    vi.useFakeTimers();
    const wait: AttentionItem = {
      ...row,
      id: 'operation-gate-wait:example',
      code: 'operation_gate_wait',
      attention: 'none',
      blocks_work: false,
      href: '/operations',
      recheck_at: new Date(Date.now() + 2000).toISOString(),
    };
    const get = vi.spyOn(api, 'get').mockResolvedValue({ ...snapshot, items: [wait] });
    const stop = startAttention();
    try {
      await vi.advanceTimersByTimeAsync(0);
      expect(blockers.value).toEqual([]);
      live.push('/attention', {
        ...snapshot,
        items: [{ ...wait, attention: 'notice', blocks_work: true, recheck_at: null }],
      });
      await vi.advanceTimersByTimeAsync(2100);
      expect(blockers.value).toMatchObject([{ id: wait.id, action: 'View operations' }]);
      expect(get).toHaveBeenCalledOnce();
    } finally {
      stop();
    }
  });

  it('uses confirmed blocker and notification classifications independently', () => {
    const items = buildAttention({
      ...snapshot,
      items: [
        row,
        { ...row, id: 'ready', attention: 'none', blocks_work: false },
        { ...row, id: 'routine-wait', attention: 'none', blocks_work: true },
        { ...row, id: 'failure', attention: 'action_required', blocks_work: false },
        { ...row, id: 'acknowledged', attention: 'action_required', acknowledged: true },
      ],
    });
    expect(items.map((entry) => entry.id)).toEqual(['peer:beta', 'failure', 'acknowledged']);
    expect(items[0]).toMatchObject({ blocking: true, notifiable: true, action: 'Open peers' });
    expect(items[1]).toMatchObject({ blocking: false, notifiable: true });
    expect(items[2]).toMatchObject({ blocking: true, notifiable: false });
  });

  it('marks peer links as external while retaining their action labels', () => {
    const [item] = buildAttention({
      ...snapshot,
      items: [{ ...row, owner: 'receiver', href: 'https://receiver.example/conflicts' }],
    });
    expect(item).toMatchObject({ external: true, action: 'Open conflicts' });
  });

  it('preserves confirmed blockers and dismissed notices when evidence is partial', async () => {
    const get = vi.spyOn(api, 'get').mockResolvedValue(snapshot);
    const stop = startAttention();
    try {
      await refreshAttention();
      dismissNotification('peer:beta');
      get.mockResolvedValue({
        ...snapshot,
        completeness: 'partial',
        warnings: ['Peer status could not be verified.'],
        items: [],
      });
      await refreshAttention();
      expect(attentionError.value).toBe(true);
      expect(blockers.value[0]).toMatchObject({ id: 'peer:beta', stale: true });
      get.mockResolvedValue({
        ...snapshot,
        completeness: 'partial',
        items: [{ ...row, completeness: 'unavailable', attention: 'none', blocks_work: false }],
      });
      await refreshAttention();
      expect(blockers.value[0]).toMatchObject({ id: 'peer:beta', stale: true });
      get.mockResolvedValue({ ...snapshot, completeness: 'partial' });
      await refreshAttention();
      expect(blockers.value).toHaveLength(1);
      expect(notifications.value).toEqual([]);
      get.mockResolvedValue({ ...snapshot, items: [] });
      await refreshAttention();
      get.mockResolvedValue(snapshot);
      await refreshAttention();
      expect(notifications.value).toHaveLength(1);
    } finally {
      stop();
    }
  });

  it('does not advertise Retry for partial remote scope or clear unsupported blockers and dismissals', async () => {
    const healthy: AttentionSnapshot = {
      ...snapshot,
      completeness: 'partial',
      items: [],
      coverage: [
        { code: 'worker_stopped', owner: 'receiver', peer_id: 'beta', completeness: 'partial' },
        {
          code: 'mapping_unavailable',
          owner: 'receiver',
          peer_id: 'beta',
          completeness: 'complete',
        },
      ],
    };
    const worker: AttentionItem = {
      ...row,
      id: 'receiver-worker:beta',
      code: 'worker_stopped',
      owner: 'receiver',
    };
    const get = vi.spyOn(api, 'get').mockResolvedValue(healthy);
    let stop = startAttention();
    try {
      await refreshAttention();
      expect(attentionError.value).toBe(false);
      expect(blockers.value).toEqual([]);
      expect(notifications.value).toEqual([]);
      get.mockResolvedValue({ ...healthy, items: [worker] });
      await refreshAttention();
      dismissNotification(worker.id);
      get.mockResolvedValue(healthy);
      await refreshAttention();
      expect(attentionError.value).toBe(false);
      expect(blockers.value).toMatchObject([{ id: worker.id, stale: true }]);
      expect(notifications.value).toEqual([]);
      get.mockResolvedValue({
        ...healthy,
        warnings: ['Peer status could not be verified.'],
        coverage: healthy.coverage.map((entry) => ({ ...entry, completeness: 'unavailable' })),
      });
      await refreshAttention();
      expect(attentionError.value).toBe(true);
      expect(blockers.value).toMatchObject([{ id: worker.id, stale: true }]);
      stop();
      get.mockResolvedValue(healthy);
      stop = startAttention();
      await refreshAttention();
      get.mockResolvedValue({ ...healthy, items: [worker] });
      await refreshAttention();
      expect(attentionError.value).toBe(false);
      expect(notifications.value).toEqual([]);
      get.mockResolvedValue({
        ...healthy,
        coverage: healthy.coverage.map((entry) => ({ ...entry, completeness: 'complete' })),
      });
      await refreshAttention();
      expect(blockers.value).toEqual([]);
      get.mockResolvedValue({ ...healthy, items: [worker] });
      await refreshAttention();
      expect(notifications.value).toMatchObject([{ id: worker.id }]);
    } finally {
      stop();
    }
  });

  it('rechecks at a server-provided transition without polling', async () => {
    vi.useFakeTimers();
    const get = vi.spyOn(api, 'get').mockResolvedValue({
      ...snapshot,
      items: [{ ...row, next_at: new Date(Date.now() + 2000).toISOString() }],
    });

    const stop = startAttention();
    try {
      await vi.advanceTimersByTimeAsync(0);
      expect(get).toHaveBeenCalledTimes(1);
      live.push('/attention', { ...snapshot, items: [] });
      await vi.advanceTimersByTimeAsync(2100);
      expect(get).toHaveBeenCalledOnce();
      expect(blockers.value).toEqual([]);
      await vi.advanceTimersByTimeAsync(60_000);
      expect(get).toHaveBeenCalledOnce();
    } finally {
      stop();
    }
  });

  it('clears absent covered sources and their persisted dismissals without clearing unknown sources', async () => {
    const remote = { ...row, id: 'receiver:beta', owner: 'receiver' as const };
    const get = vi.spyOn(api, 'get').mockResolvedValue({
      ...snapshot,
      items: [row, remote],
    });
    let stop = startAttention();
    try {
      await refreshAttention();
      dismissNotification(row.id);
      stop();
      get.mockResolvedValue({
        ...snapshot,
        completeness: 'partial',
        warnings: ['Remote status is unavailable.'],
        coverage: [{ code: row.code, owner: 'local', peer_id: null, completeness: 'complete' }],
        items: [],
      });
      stop = startAttention();
      await refreshAttention();
      get.mockResolvedValue({ ...snapshot, completeness: 'partial', items: [row, remote] });
      await refreshAttention();
      expect(notifications.value.map((entry) => entry.id)).toEqual([row.id, remote.id]);
      get.mockResolvedValue({
        ...snapshot,
        completeness: 'partial',
        coverage: [{ code: row.code, owner: 'local', peer_id: null, completeness: 'complete' }],
        items: [],
      });
      await refreshAttention();
      expect(blockers.value).toMatchObject([{ id: remote.id, stale: true }]);
    } finally {
      stop();
    }
  });

  it('keeps same-ID unavailable evidence and dismissals despite covered source absence', async () => {
    const get = vi.spyOn(api, 'get').mockResolvedValue(snapshot);
    const stop = startAttention();
    try {
      await refreshAttention();
      dismissNotification(row.id);
      get.mockResolvedValue({
        ...snapshot,
        completeness: 'partial',
        coverage: [{ code: row.code, owner: row.owner, peer_id: null, completeness: 'complete' }],
        items: [{ ...row, attention: 'none', completeness: 'unavailable', blocks_work: false }],
      });
      await refreshAttention();
      expect(blockers.value).toMatchObject([{ id: row.id, stale: true }]);
      get.mockResolvedValue({ ...snapshot, completeness: 'partial' });
      await refreshAttention();
      expect(notifications.value).toEqual([]);
      get.mockResolvedValue({
        ...snapshot,
        completeness: 'partial',
        items: [{ ...row, attention: 'none', completeness: 'complete', blocks_work: false }],
      });
      await refreshAttention();
      expect(blockers.value).toEqual([]);
      get.mockResolvedValue({ ...snapshot, completeness: 'partial' });
      await refreshAttention();
      expect(notifications.value).toHaveLength(1);
    } finally {
      stop();
    }
  });

  it('rechecks partial snapshots at the authoritative transition before the retry interval', async () => {
    vi.useFakeTimers();
    const get = vi.spyOn(api, 'get').mockResolvedValue({
      ...snapshot,
      completeness: 'partial',
      warnings: ['Some readiness is unknown.'],
      items: [
        {
          ...row,
          recheck_at: new Date(Date.now() + 2000).toISOString(),
          next_at: new Date(Date.now() + 3_600_000).toISOString(),
        },
      ],
    });
    const stop = startAttention();
    try {
      await vi.advanceTimersByTimeAsync(0);
      expect(attentionError.value).toBe(true);
      expect(blockers.value).toHaveLength(1);
      live.push('/attention', { ...snapshot, items: [] });
      await vi.advanceTimersByTimeAsync(2100);
      expect(get).toHaveBeenCalledOnce();
      expect(attentionError.value).toBe(false);
      expect(blockers.value).toEqual([]);
    } finally {
      stop();
    }
  });

  it('clears only the receiver peer covered by an authoritative response', async () => {
    const beta = { ...row, id: 'receiver:beta', owner: 'receiver' as const, peer_id: 'beta' };
    const gamma = { ...beta, id: 'receiver:gamma', peer_id: 'gamma' };
    const get = vi.spyOn(api, 'get').mockResolvedValue({
      ...snapshot,
      completeness: 'partial',
      items: [beta, gamma],
    });
    const coverage = [
      {
        code: row.code,
        owner: 'receiver' as const,
        peer_id: 'beta',
        completeness: 'complete' as const,
      },
      {
        code: row.code,
        owner: 'receiver' as const,
        peer_id: 'gamma',
        completeness: 'unavailable' as const,
      },
    ];
    let stop = startAttention();
    try {
      await refreshAttention();
      dismissNotification(beta.id);
      dismissNotification(gamma.id);
      get.mockResolvedValue({ ...snapshot, completeness: 'partial', coverage, items: [] });
      await refreshAttention();
      expect(blockers.value).toMatchObject([{ id: gamma.id, stale: true }]);
      stop();
      stop = startAttention();
      await refreshAttention();
      expect(attentionError.value).toBe(true);
      get.mockResolvedValue({
        ...snapshot,
        completeness: 'partial',
        coverage,
        items: [beta, gamma],
      });
      await refreshAttention();
      expect(notifications.value.map((entry) => entry.id)).toEqual([beta.id]);
    } finally {
      stop();
    }
  });

  it('reports uncertainty after a browser restart with unavailable peer evidence', async () => {
    vi.spyOn(api, 'get').mockResolvedValue({
      ...snapshot,
      completeness: 'partial',
      warnings: ['Peer attention is unavailable.'],
      items: [],
    });
    const stop = startAttention();
    try {
      await refreshAttention();
      expect(attentionError.value).toBe(true);
      expect(blockers.value).toEqual([]);
    } finally {
      stop();
    }
  });

  it('retains stale blockers when live refresh fails without polling and recovers on a push', async () => {
    vi.useFakeTimers();
    vi.spyOn(console, 'error').mockImplementation(() => undefined);
    const get = vi.spyOn(api, 'get').mockResolvedValue(snapshot);
    const stop = startAttention();
    try {
      await vi.advanceTimersByTimeAsync(0);
      get.mockRejectedValueOnce(new Error('offline'));
      await refreshAttention();
      expect(attentionError.value).toBe(true);
      expect(blockers.value[0]).toMatchObject({ id: 'peer:beta', stale: true });
      const calls = get.mock.calls.length;
      await vi.advanceTimersByTimeAsync(60_000);
      expect(get).toHaveBeenCalledTimes(calls);
      expect(attentionError.value).toBe(true);
      live.push('/attention', snapshot);
      await vi.advanceTimersByTimeAsync(0);
      expect(attentionError.value).toBe(false);
      expect(blockers.value[0]).not.toHaveProperty('stale');
    } finally {
      stop();
    }
  });

  it('ignores a snapshot that arrives after sign out', async () => {
    let resolve!: (value: typeof snapshot) => void;
    vi.spyOn(api, 'get').mockReturnValue(
      new Promise((done) => {
        resolve = done;
      }),
    );
    const stop = startAttention();
    stop();
    resolve(snapshot);
    await new Promise((done) => setTimeout(done, 0));
    expect(blockers.value).toEqual([]);
    expect(notifications.value).toEqual([]);
  });
});
