import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { admin } from '@/api/admin';
import { api } from '@/api/client';
import { events } from '@/api/events';
import type { ConflictView } from '@/api/generated/ConflictView';
import type { RecoveryTarget } from '@/api/generated/RecoveryTarget';
import { confirmAction } from '@/components/confirm';
import { toast } from '@/components/toast';
import { mount } from '@/test/helpers';
import { mockLiveSnapshots } from '@/test/live';
import '@/pages/ism-conflicts-page';

vi.mock('@/components/confirm', () => ({
  confirmAction: vi.fn(async () => true),
}));

const conflict: ConflictView = {
  id: 'conflict-1',
  share_name: 'Photos',
  location: { root_id: 'photos', path: 'a.jpg' },
  kind: 'changed_on_both',
  detail: 'The file changed on both instances.',
  local: {
    instance: 'Alpha',
    sha256: null,
    size: 10,
    modified_at: null,
    deleted: false,
  },
  remote: {
    instance: 'Beta',
    sha256: null,
    size: 20,
    modified_at: null,
    deleted: false,
  },
  peer_id: 'peer-1',
  status: 'open',
  created_at: '2024-01-01T00:00:00Z',
  moved_from: null,
};

const versions = {
  share: 'Photos',
  revision: 'a'.repeat(64),
  receiving: [
    {
      instance: 'Alpha',
      path: 'a.jpg',
      state: 'file',
      files: [
        {
          path: 'a.jpg',
          role: 'file',
          sha256: 'b'.repeat(64),
          size: 10,
          modified_at: '2024-01-01T00:00:00Z',
        },
      ],
      directories: ['.'],
    },
  ],
  source: {
    instance: 'Beta',
    path: 'a.jpg',
    state: 'file',
    files: [
      {
        path: 'a.jpg',
        role: 'file',
        sha256: 'c'.repeat(64),
        size: 20,
        modified_at: '2024-01-02T00:00:00Z',
      },
    ],
    directories: ['.'],
  },
};

async function enableSelection(page: HTMLElementTagNameMap['ism-conflicts-page']) {
  const toggle = [...page.querySelectorAll<HTMLButtonElement>('button')].find(
    (button) => button.textContent?.trim() === 'Select multiple',
  );
  expect(toggle).toBeDefined();
  toggle?.click();
  await page.updateComplete;
}

describe('ism-conflicts-page', () => {
  let live: ReturnType<typeof mockLiveSnapshots>;
  function pushVersions(current: typeof versions) {
    live.push('/recovery/versions/batch', (body: object) => ({
      items: (body as { targets: RecoveryTarget[] }).targets.map((target) => ({
        state: 'ready',
        target,
        versions: current,
      })),
    }));
  }
  beforeEach(() => {
    live = mockLiveSnapshots();
    vi.spyOn(globalThis, 'fetch').mockImplementation(
      async () => new Response(new Blob(['synthetic preview'], { type: 'image/png' })),
    );
    vi.spyOn(admin, 'recoveryVersionsBatch').mockImplementation(async (targets) => ({
      items: await Promise.all(
        targets.map(async (target) => {
          try {
            return {
              state: 'ready' as const,
              target,
              versions: await admin.recoveryVersions(target),
            };
          } catch (error) {
            return {
              state: 'unavailable' as const,
              target,
              code: 'peer_busy',
              message: error instanceof Error ? error.message : String(error),
            };
          }
        }),
      ),
    }));
  });
  afterEach(() => vi.restoreAllMocks());

  it('explains an ineligible page and lets selection continue on files needing review', async () => {
    const get = vi.spyOn(api, 'get').mockImplementation(async (path, options) => {
      if (path.endsWith('/versions')) return versions as never;
      const needsReview = options?.query?.status === 'needs_decision';
      return {
        rows: [
          {
            owner: 'local',
            conflict: needsReview
              ? conflict
              : {
                  ...conflict,
                  status: 'resolving',
                  recovery: {
                    target: { kind: 'conflict', id: conflict.id, peer_id: null },
                    title: 'Example waiting file',
                    state: 'waiting',
                    code: 'awaiting_completion',
                    detail: null,
                    can_fix: false,
                    can_dismiss: false,
                    replacement_operation_id: null,
                  },
                },
          },
        ],
        total: 101,
        filters: [],
      } as never;
    });
    const page = await mount('ism-conflicts-page');
    await vi.waitFor(() => expect(page.textContent).toContain('Waiting to continue'));
    page.share = 'Photos';
    page.folder = 'Trips';
    page.offset = 50;
    await enableSelection(page);
    expect(page.querySelector('[aria-label="Batch conflict decisions"]')?.textContent).toContain(
      'Only files needing review',
    );
    expect(page.querySelectorAll('input[aria-label^="Select photos:"]')).toHaveLength(0);
    const showReview = [...page.querySelectorAll<HTMLButtonElement>('button')].find(
      (button) => button.textContent?.trim() === 'Show files needing review',
    );
    expect(showReview).toBeDefined();
    showReview?.click();
    await vi.waitFor(() =>
      expect(get).toHaveBeenCalledWith('/api/admin/conflicts/page', {
        query: {
          resolved_only: false,
          limit: 50,
          offset: 0,
          share: 'Photos',
          folder: 'Trips',
          status: 'needs_decision',
        },
      }),
    );
    await vi.waitFor(() =>
      expect(page.querySelectorAll('input[aria-label^="Select photos:"]')).toHaveLength(1),
    );
    expect(page.selecting).toBe(true);
    expect(page.filtersOpen).toBe(true);
    page.querySelector<HTMLInputElement>('[aria-label="Select photos:a.jpg"]')?.click();
    await vi.waitFor(() => expect(page.textContent).toContain('1 of 1 ready'));
    expect(page.selected.size).toBe(1);
  });

  it('keeps bulk readiness through preparation notifications but rechecks genuinely changed revisions', async () => {
    const rows = Array.from({ length: 51 }, (_, index) => ({
      owner: 'local',
      conflict: {
        ...conflict,
        id: `bulk-${index}`,
        location: { root_id: 'photos', path: `bulk-${index}.jpg` },
      },
    }));
    let releaseLast!: () => void;
    const last = new Promise<void>((resolve) => {
      releaseLast = resolve;
    });
    vi.spyOn(api, 'get').mockImplementation(async (path, options) => {
      if (!path.endsWith('/versions')) return { rows, total: 51, filters: [] } as never;
      if (options?.query?.id === 'bulk-50') await last;
      return versions as never;
    });
    const page = await mount('ism-conflicts-page');
    await vi.waitFor(() => expect(page.textContent).toContain('Select multiple'));
    await enableSelection(page);
    for (const checkbox of page.querySelectorAll<HTMLInputElement>(
      'input[aria-label^="Select photos:"]',
    ))
      checkbox.click();
    await vi.waitFor(() => expect(page.textContent).toContain('50 of 51 ready'));
    for (let index = 0; index < 4; index++) {
      events.emit({ type: 'sync_changed' });
      await page.updateComplete;
      expect(page.textContent).toContain('50 of 51 ready');
    }
    releaseLast();
    await vi.waitFor(() => expect(page.textContent).toContain('51 of 51 ready'));
    events.emit({ type: 'conflicts_changed' });
    pushVersions({ ...versions, revision: 'd'.repeat(64) });
    await vi.waitFor(() => expect(page.textContent).toContain('51 of 51 ready'));
    await vi.waitFor(() =>
      expect(page.querySelector('ism-recovery-versions')?.versions?.revision).toBe('d'.repeat(64)),
    );
  });

  it('filters by status across pages, clears selections, and resets status for resolved mode', async () => {
    const get = vi.spyOn(api, 'get').mockImplementation(async (path, options) => {
      if (path.endsWith('/versions')) return versions as never;
      if (options?.query?.status) return { rows: [], total: 0, filters: [] } as never;
      return { rows: [{ owner: 'local', conflict }], total: 501, filters: [] } as never;
    });
    const page = await mount('ism-conflicts-page');
    await vi.waitFor(() => expect(page.textContent).toContain('Review queue'));
    [...page.querySelectorAll<HTMLButtonElement>('button')]
      .find((button) => button.textContent?.trim() === 'Filters')
      ?.click();
    await enableSelection(page);
    page.querySelector<HTMLInputElement>('[aria-label="Select photos:a.jpg"]')?.click();
    page.querySelector<HTMLButtonElement>('[aria-label="Next page"]')?.click();
    await vi.waitFor(() => expect(page.offset).toBe(50));
    const status = page.querySelector<HTMLSelectElement>('[aria-label="Filter by status"]');
    if (!status) throw new Error('Status filter is missing');
    expect([...status.options].map((option) => option.textContent)).toEqual([
      'All statuses',
      'Needs review',
      'Waiting',
      'Decision queued',
      'Applying decision',
      'Checking completion',
      'Needs attention',
    ]);
    status.value = 'waiting';
    status.dispatchEvent(new Event('change'));
    await vi.waitFor(() =>
      expect(get).toHaveBeenCalledWith('/api/admin/conflicts/page', {
        query: {
          resolved_only: false,
          limit: 50,
          offset: 0,
          share: '',
          folder: '',
          status: 'waiting',
        },
      }),
    );
    await vi.waitFor(() => expect(page.textContent).toContain('No conflicts match these filters'));
    expect(page.selected.size).toBe(0);
    expect(page.offset).toBe(0);
    [...page.querySelectorAll<HTMLButtonElement>('button')]
      .find((button) => button.textContent?.trim() === 'Clear filters')
      ?.click();
    await vi.waitFor(() => expect(page.status).toBe(''));
    await page.updateComplete;
    status.value = 'needs_decision';
    status.dispatchEvent(new Event('change'));
    page.querySelector<HTMLInputElement>('.toggle')?.click();
    await vi.waitFor(() =>
      expect(get).toHaveBeenCalledWith('/api/admin/conflicts/page', {
        query: { resolved_only: true, limit: 50, offset: 0, share: '', folder: '' },
      }),
    );
    await page.updateComplete;
    expect(page.status).toBe('');
    expect(status.disabled).toBe(true);
    expect(status.options[0].textContent).toBe('Resolved');
  });

  it('filters across pages by share and folder and resets pagination and selections', async () => {
    const filters = [
      { share_name: 'Photos', folders: ['Trips', 'Trips/Coast'] },
      { share_name: 'Scans', folders: ['Archive'] },
    ];
    const get = vi.spyOn(api, 'get').mockImplementation(async (path) =>
      path.endsWith('/versions')
        ? (versions as never)
        : ({
            rows: [{ owner: 'local', conflict }],
            total: 501,
            filters,
          } as never),
    );
    const page = await mount('ism-conflicts-page');
    await vi.waitFor(() => expect(page.textContent).toContain('Review queue'));
    const buttons = [...page.querySelectorAll<HTMLButtonElement>('button')];
    const filterButton = buttons.find((button) => button.textContent?.trim() === 'Filters');
    expect(buttons.indexOf(filterButton as HTMLButtonElement)).toBeLessThan(
      buttons.findIndex((button) => button.textContent?.trim() === 'Select multiple'),
    );
    filterButton?.click();
    await page.updateComplete;
    expect(
      page.querySelector<HTMLSelectElement>('[aria-label="Filter by subfolder"]')?.disabled,
    ).toBe(true);
    await enableSelection(page);
    page.querySelector<HTMLInputElement>('[aria-label="Select photos:a.jpg"]')?.click();
    page.querySelector<HTMLButtonElement>('[aria-label="Next page"]')?.click();
    await vi.waitFor(() => expect(page.offset).toBe(50));

    const share = page.querySelector<HTMLSelectElement>('[aria-label="Filter by share"]');
    if (!share) throw new Error('Share filter is missing');
    expect([...share.options].map((option) => option.textContent)).toEqual([
      'All shares',
      'Photos',
      'Scans',
    ]);
    share.value = 'Photos';
    share.dispatchEvent(new Event('change'));
    await vi.waitFor(() =>
      expect(get).toHaveBeenCalledWith('/api/admin/conflicts/page', {
        query: { resolved_only: false, limit: 50, offset: 0, share: 'Photos', folder: '' },
      }),
    );
    expect(page.selected.size).toBe(0);
    await page.updateComplete;
    const folder = page.querySelector<HTMLSelectElement>('[aria-label="Filter by subfolder"]');
    if (!folder) throw new Error('Folder filter is missing');
    expect([...folder.options].map((option) => option.textContent)).toEqual([
      'All folders',
      'Trips',
      'Trips/Coast',
    ]);
    folder.value = 'Trips/Coast';
    folder.dispatchEvent(new Event('change'));
    await vi.waitFor(() =>
      expect(get).toHaveBeenCalledWith('/api/admin/conflicts/page', {
        query: {
          resolved_only: false,
          limit: 50,
          offset: 0,
          share: 'Photos',
          folder: 'Trips/Coast',
        },
      }),
    );
    await page.updateComplete;
    share.value = 'Scans';
    share.dispatchEvent(new Event('change'));
    await vi.waitFor(() => expect(page.folder).toBe(''));
    await page.updateComplete;
    expect([...folder.options].map((option) => option.textContent)).toEqual([
      'All folders',
      'Archive',
    ]);
  });

  it('shows only resolved results without fetching their version evidence', async () => {
    const get = vi.spyOn(api, 'get').mockImplementation(async (path, options) => {
      if (path.endsWith('/versions')) return versions as never;
      const resolved = options?.query?.resolved_only === true;
      return {
        rows: [
          {
            owner: 'local',
            conflict: resolved
              ? {
                  ...conflict,
                  id: 'resolved',
                  status: 'resolved',
                  location: { root_id: 'photos', path: 'resolved.jpg' },
                }
              : conflict,
          },
        ],
        total: 1,
        filters: [],
      } as never;
    });
    const page = await mount('ism-conflicts-page');
    await vi.waitFor(() => expect(page.querySelector('ism-recovery-versions')).not.toBeNull());
    get.mockClear();
    page.querySelector<HTMLInputElement>('.toggle')?.click();
    await vi.waitFor(() =>
      expect(get).toHaveBeenCalledWith('/api/admin/conflicts/page', {
        query: { resolved_only: true, limit: 50, offset: 0, share: '', folder: '' },
      }),
    );
    await vi.waitFor(() => expect(page.textContent).toContain('This conflict has been resolved.'));
    expect(page.textContent).toContain('resolved.jpg');
    expect(page.textContent).not.toContain('photos:a.jpg');
    expect(page.querySelector('ism-recovery-versions')).toBeNull();
    expect(get.mock.calls.some(([path]) => path.endsWith('/versions'))).toBe(false);
    await enableSelection(page);
    expect(page.querySelector('[aria-label="Batch conflict decisions"]')?.textContent).toContain(
      'Resolved files cannot receive another version decision',
    );
    expect(
      [...page.querySelectorAll('button')].some(
        (button) => button.textContent?.trim() === 'Show files needing review',
      ),
    ).toBe(false);
    expect(page.querySelectorAll('input[aria-label^="Select photos:"]')).toHaveLength(0);
  });

  it('discards stale results when filters change during a request', async () => {
    let release: ((value: unknown) => void) | undefined;
    vi.spyOn(api, 'get').mockImplementation(async (path, options) => {
      if (path.endsWith('/versions')) return versions as never;
      if (options?.query?.share === 'Photos')
        return {
          rows: [],
          total: 0,
          filters: [{ share_name: 'Photos', folders: [] }],
        } as never;
      return (await new Promise<unknown>((resolve) => {
        release = resolve;
      })) as never;
    });
    const page = await mount('ism-conflicts-page');
    page.share = 'Photos';
    void page.reload();
    release?.({ rows: [{ owner: 'local', conflict }], total: 501, filters: [] });
    await vi.waitFor(() => expect(page.loading).toBe(false));
    expect(page.total).toBe(0);
    expect(page.conflicts).toEqual([]);
    expect(page.textContent).toContain('No conflicts match these filters');
  });

  it('loads cached previews automatically and keeps the queue paginated', async () => {
    const get = vi
      .spyOn(api, 'get')
      .mockImplementation(async (path) =>
        path.endsWith('/versions')
          ? (versions as never)
          : ({ rows: [{ owner: 'local', conflict }], total: 501 } as never),
      );
    const page = await mount('ism-conflicts-page');

    await vi.waitFor(() => expect(page.querySelectorAll('ism-recovery-versions')).toHaveLength(1));
    expect(page.textContent).toContain('Review queue');
    expect(page.textContent).toContain('1–50 of 501');
    expect(page.querySelector('[data-preview]')?.getAttribute('data-preview')).toContain(
      '/recovery/preview',
    );
    const review = page.querySelector('ism-recovery-versions');
    expect(review?.querySelectorAll('button')[0]?.textContent?.trim()).toBe('Keep Alpha');
    expect(review?.querySelectorAll('button')[1]?.textContent?.trim()).toBe('Keep Beta');
    expect(review?.textContent).not.toContain('Keep both');
    expect(page.textContent).not.toContain('Compare versions');
    expect(page.textContent).not.toContain('Technical details');
    expect(get.mock.calls.some(([path]) => path.endsWith('/versions'))).toBe(true);
  });

  it('queues the chosen version using the automatically reviewed revision', async () => {
    vi.spyOn(api, 'get').mockImplementation(async (path) =>
      path.endsWith('/versions')
        ? (versions as never)
        : ({ rows: [{ owner: 'local', conflict }], total: 1 } as never),
    );
    const post = vi.spyOn(api, 'post').mockResolvedValue({
      items: [
        {
          target: { kind: 'conflict', id: conflict.id, peer_id: null },
          state: 'queued',
        },
      ],
    } as never);
    const page = await mount('ism-conflicts-page');
    await vi.waitFor(() => expect(page.querySelector('ism-recovery-versions')).not.toBeNull());

    [...page.querySelectorAll<HTMLButtonElement>('button')]
      .find((button) => button.textContent?.trim() === 'Keep Beta')
      ?.click();

    await vi.waitFor(() =>
      expect(post).toHaveBeenCalledWith('/api/admin/recovery/decisions', {
        body: {
          decisions: [
            {
              target: { kind: 'conflict', id: conflict.id, peer_id: null },
              revision: versions.revision,
            },
          ],
          resolution: 'keep_remote',
        },
      }),
    );
  });

  it('hides bulk controls by default and preserves selections when leaving and returning', async () => {
    vi.spyOn(api, 'get').mockImplementation(async (path) =>
      path.endsWith('/versions')
        ? (versions as never)
        : ({ rows: [{ owner: 'local', conflict }], total: 1 } as never),
    );
    const page = await mount('ism-conflicts-page');
    await vi.waitFor(() => expect(page.textContent).toContain('Select multiple'));
    expect(page.querySelector('[aria-label="Select photos:a.jpg"]')).toBeNull();
    expect(page.querySelector('[aria-label="Batch conflict decisions"]')).toBeNull();
    await enableSelection(page);
    page.querySelector<HTMLInputElement>('[aria-label="Select photos:a.jpg"]')?.click();
    await page.updateComplete;
    [...page.querySelectorAll<HTMLButtonElement>('button')]
      .find((button) => button.textContent?.trim() === 'Done selecting')
      ?.click();
    await page.updateComplete;
    expect(page.querySelector('[aria-label="Select photos:a.jpg"]')).toBeNull();
    expect(page.querySelector('[aria-label="Batch conflict decisions"]')).toBeNull();
    expect(page.textContent).toContain('1 selected');
    await enableSelection(page);
    expect(
      page.querySelector<HTMLInputElement>('[aria-label="Select photos:a.jpg"]')?.checked,
    ).toBe(true);
  });

  it('preserves selected conflicts when moving through pages', async () => {
    const second = {
      ...conflict,
      id: 'conflict-2',
      location: { root_id: 'photos', path: 'b.jpg' },
    };
    const get = vi.spyOn(api, 'get').mockImplementation(async (path, options) => {
      if (path.endsWith('/versions')) return versions as never;
      const offset = Number(options?.query?.offset ?? 0);
      return {
        rows: [{ owner: 'local', conflict: offset === 0 ? conflict : second }],
        total: 501,
      } as never;
    });
    const page = await mount('ism-conflicts-page');
    await vi.waitFor(() => expect(page.querySelector('ism-recovery-versions')).not.toBeNull());
    await enableSelection(page);
    page.querySelector<HTMLInputElement>('[aria-label="Select photos:a.jpg"]')?.click();
    await page.updateComplete;

    page.querySelector<HTMLButtonElement>('[aria-label="Next page"]')?.click();
    await vi.waitFor(() => expect(page.textContent).toContain('b.jpg'));
    await vi.waitFor(() => expect(page.querySelector('ism-recovery-versions')).not.toBeNull());

    expect(get.mock.calls.some(([, options]) => options?.query?.offset === 50)).toBe(true);
    expect(page.textContent).toContain('1 total selected');
  });

  it('applies a batch choice to reviewed selections from multiple pages', async () => {
    const second = {
      ...conflict,
      id: 'conflict-2',
      location: { root_id: 'photos', path: 'b.jpg' },
    };
    vi.spyOn(api, 'get').mockImplementation(async (path, options) => {
      if (path.endsWith('/versions')) return versions as never;
      const offset = Number(options?.query?.offset ?? 0);
      return {
        rows: [{ owner: 'local', conflict: offset === 0 ? conflict : second }],
        total: 501,
      } as never;
    });
    const post = vi.spyOn(api, 'post').mockResolvedValue({
      items: [conflict, second].map((item) => ({
        target: { kind: 'conflict', id: item.id, peer_id: null },
        state: 'queued',
      })),
    } as never);
    const page = await mount('ism-conflicts-page');
    await vi.waitFor(() => expect(page.querySelector('ism-recovery-versions')).not.toBeNull());
    await enableSelection(page);
    page.querySelector<HTMLInputElement>('[aria-label="Select photos:a.jpg"]')?.click();
    page.querySelector<HTMLButtonElement>('[aria-label="Next page"]')?.click();
    await vi.waitFor(() => expect(page.textContent).toContain('b.jpg'));
    await vi.waitFor(() => expect(page.querySelector('ism-recovery-versions')).not.toBeNull());
    page.querySelector<HTMLInputElement>('[aria-label="Select photos:b.jpg"]')?.click();
    await page.updateComplete;

    [...page.querySelectorAll<HTMLButtonElement>('[aria-label="Batch conflict decisions"] button')]
      .find((button) => button.textContent?.trim() === 'Keep Beta')
      ?.click();

    await vi.waitFor(() =>
      expect(post).toHaveBeenCalledWith('/api/admin/recovery/decisions', {
        body: {
          decisions: [conflict, second].map((item) => ({
            target: { kind: 'conflict', id: item.id, peer_id: null },
            revision: versions.revision,
          })),
          resolution: 'keep_remote',
        },
      }),
    );
  });

  it('refreshes evidence for selected conflicts on other pages after a change', async () => {
    let revision = versions.revision;
    vi.spyOn(api, 'get').mockImplementation(async (path, options) => {
      if (path.endsWith('/versions')) return { ...versions, revision } as never;
      const offset = Number(options?.query?.offset ?? 0);
      return {
        rows: [
          {
            owner: 'local',
            conflict:
              offset === 0
                ? conflict
                : { ...conflict, id: 'conflict-2', location: { root_id: 'photos', path: 'b.jpg' } },
          },
        ],
        total: 51,
      } as never;
    });
    const post = vi.spyOn(api, 'post').mockResolvedValue({
      items: [{ target: { kind: 'conflict', id: conflict.id, peer_id: null }, state: 'queued' }],
    } as never);
    const page = await mount('ism-conflicts-page');
    await vi.waitFor(() => expect(page.querySelector('ism-recovery-versions')).not.toBeNull());
    await enableSelection(page);
    page.querySelector<HTMLInputElement>('[aria-label="Select photos:a.jpg"]')?.click();
    page.querySelector<HTMLButtonElement>('[aria-label="Next page"]')?.click();
    await vi.waitFor(() => expect(page.textContent).toContain('b.jpg'));
    revision = 'd'.repeat(64);
    pushVersions({ ...versions, revision });
    await page.updateComplete;
    await vi.waitFor(() => expect(page.textContent).toContain('1 of 1 ready'));
    [...page.querySelectorAll<HTMLButtonElement>('[aria-label="Batch conflict decisions"] button')]
      .find((button) => button.textContent?.trim() === 'Keep both')
      ?.click();
    await vi.waitFor(() =>
      expect(post).toHaveBeenCalledWith('/api/admin/recovery/decisions', {
        body: {
          decisions: [{ target: { kind: 'conflict', id: conflict.id, peer_id: null }, revision }],
          resolution: 'keep_both',
        },
      }),
    );
  });

  it('keeps previews mounted but blocks decisions while the live evidence is unavailable', async () => {
    vi.spyOn(api, 'get').mockImplementation(async (path) => {
      if (!path.endsWith('/versions'))
        return { rows: [{ owner: 'local', conflict }], total: 1 } as never;
      return versions as never;
    });
    const page = await mount('ism-conflicts-page');
    await vi.waitFor(() => expect(page.querySelector('ism-recovery-versions')).not.toBeNull());
    const preview = page.querySelector('ism-recovery-versions');
    live.fail('/recovery/versions/batch', 'Live evidence unavailable');
    await vi.waitFor(() => expect(page.textContent).toContain('Live evidence unavailable'));
    await page.updateComplete;
    expect(page.querySelector('ism-recovery-versions')).toBe(preview);
    expect(
      [...page.querySelectorAll<HTMLButtonElement>('button')].find(
        (button) => button.textContent?.trim() === 'Keep both',
      )?.disabled,
    ).toBe(true);
    pushVersions(versions);
    await vi.waitFor(() =>
      expect(
        [...page.querySelectorAll<HTMLButtonElement>('button')].find(
          (button) => button.textContent?.trim() === 'Keep both',
        )?.disabled,
      ).toBe(false),
    );
    expect(page.querySelector('ism-recovery-versions')).toBe(preview);
  });

  it('refreshes every selected off-page target without requiring a return to its page', async () => {
    vi.spyOn(api, 'post').mockResolvedValue({ items: [] } as never);
    const get = vi.spyOn(api, 'get').mockImplementation(async (path, options) => {
      if (path.endsWith('/versions')) return versions as never;
      const offset = Number(options?.query?.offset ?? 0);
      return {
        rows: Array.from({ length: Math.min(50, 101 - offset) }, (_, index) => ({
          owner: 'local',
          conflict: {
            ...conflict,
            id: `conflict-${offset + index}`,
            location: { root_id: 'photos', path: `${offset + index}.jpg` },
          },
        })),
        total: 101,
      } as never;
    });
    const page = await mount('ism-conflicts-page');
    await vi.waitFor(() => expect(page.textContent).toContain('Select multiple'));
    await enableSelection(page);
    await vi.waitFor(() =>
      expect(page.querySelectorAll('[aria-label^="Select photos:"]')).toHaveLength(50),
    );
    page.querySelector<HTMLInputElement>('[aria-label="Select all open conflicts"]')?.click();
    await vi.waitFor(() => expect(page.textContent).toContain('50 of 50 ready'));
    page.querySelector<HTMLButtonElement>('[aria-label="Next page"]')?.click();
    await vi.waitFor(() => expect(page.textContent).toContain('photos:50.jpg'));
    page.querySelector<HTMLInputElement>('[aria-label="Select all open conflicts"]')?.click();
    await vi.waitFor(() => expect(page.textContent).toContain('100 of 100 ready'));
    page.querySelector<HTMLButtonElement>('[aria-label="Next page"]')?.click();
    await vi.waitFor(() => expect(page.textContent).toContain('photos:100.jpg'));
    await vi.waitFor(() =>
      expect(get.mock.calls.filter(([path]) => path.endsWith('/versions'))).toHaveLength(101),
    );
    events.emit({ type: 'conflicts_changed' });
    pushVersions(versions);
    expect(
      [...live.handlers.keys()].filter((url) => url.startsWith('/recovery/versions')),
    ).toHaveLength(3);
    expect(get.mock.calls.filter(([path]) => path.endsWith('/versions'))).toHaveLength(101);
    await vi.waitFor(() => expect(page.textContent).not.toContain('Comparing versions…'));
    await vi.waitFor(() => expect(page.textContent).toContain('100 of 100 ready'));
    expect(page.textContent).not.toContain('Revisit other pages to refresh remaining selections');
    expect(page.textContent).toContain('100 total selected');
    [...page.querySelectorAll<HTMLButtonElement>('[aria-label="Batch conflict decisions"] button')]
      .find((button) => button.textContent?.trim() === 'Keep both')
      ?.click();
    await vi.waitFor(() =>
      expect(vi.mocked(confirmAction)).toHaveBeenLastCalledWith(
        expect.objectContaining({
          message: expect.not.stringContaining('selected conflicts are not ready'),
        }),
      ),
    );
  });

  it.each([
    ['Alpha', false],
    ['Alpha', true],
    ['Beta', false],
  ] as const)(
    'keeps %s across reversed owners and preserves unqueued selections (failure: %s)',
    async (instance, failSecond) => {
      const error = vi.spyOn(toast, 'error');
      const peerTarget: RecoveryTarget = {
        kind: 'conflict',
        id: conflict.id,
        peer_id: 'receiver-1',
      };
      const reversed = {
        ...versions,
        revision: 'd'.repeat(64),
        receiving: [versions.source],
        source: versions.receiving[0],
      };
      vi.spyOn(admin, 'recoveryVersions').mockImplementation(async (target) =>
        target.peer_id ? reversed : versions,
      );
      vi.spyOn(api, 'get').mockResolvedValue({
        rows: [
          { owner: 'local', conflict },
          {
            owner: 'peer',
            conflict: {
              target: peerTarget,
              title: 'peer-photo.jpg',
              state: 'needs_decision',
              code: 'choose_version',
              can_fix: false,
              can_dismiss: false,
              detail: null,
              replacement_operation_id: null,
              local_instance: 'Beta',
              peer_instance: 'Alpha',
            },
          },
        ],
        total: 2,
      } as never);
      const post = vi.spyOn(api, 'post');
      post.mockResolvedValueOnce({
        items: [{ target: { kind: 'conflict', id: conflict.id, peer_id: null }, state: 'queued' }],
      } as never);
      if (failSecond) post.mockRejectedValueOnce(new Error('Second decision unavailable'));
      else
        post.mockResolvedValueOnce({ items: [{ target: peerTarget, state: 'queued' }] } as never);
      const page = await mount('ism-conflicts-page');
      await vi.waitFor(() => expect(page.textContent).toContain('Select multiple'));
      await enableSelection(page);
      await vi.waitFor(() =>
        expect(page.querySelectorAll('[aria-label^="Select "]')).toHaveLength(3),
      );
      page.querySelector<HTMLInputElement>('[aria-label="Select all open conflicts"]')?.click();
      await vi.waitFor(() => expect(page.textContent).toContain('2 of 2 ready'));
      const buttons = [
        ...page.querySelectorAll<HTMLButtonElement>(
          '[aria-label="Batch conflict decisions"] button',
        ),
      ];
      expect(buttons.map((button) => button.textContent?.trim())).toEqual([
        'Keep Alpha',
        'Keep Beta',
        'Keep both',
      ]);
      buttons.find((button) => button.textContent?.trim() === `Keep ${instance}`)?.click();
      await vi.waitFor(() => expect(post).toHaveBeenCalledTimes(2));
      expect(post).toHaveBeenNthCalledWith(1, '/api/admin/recovery/decisions', {
        body: {
          decisions: [
            {
              target: { kind: 'conflict', id: conflict.id, peer_id: null },
              revision: versions.revision,
            },
          ],
          resolution: instance === 'Alpha' ? 'keep_local' : 'keep_remote',
        },
      });
      expect(post).toHaveBeenNthCalledWith(2, '/api/admin/recovery/decisions', {
        body: {
          decisions: [{ target: peerTarget, revision: reversed.revision }],
          resolution: instance === 'Alpha' ? 'keep_remote' : 'keep_local',
        },
      });
      await vi.waitFor(() => expect(page.selected.size).toBe(failSecond ? 1 : 0));
      if (failSecond) {
        expect([...page.selected.values()][0].owner).toBe('peer');
        expect(error).toHaveBeenCalledWith('Second decision unavailable');
      }
      expect(vi.mocked(confirmAction)).toHaveBeenLastCalledWith(
        expect.objectContaining({
          title: `Keep ${instance} for 2 conflicts`,
          confirmLabel: `Keep ${instance}`,
        }),
      );
    },
  );
  it('reviews peer-owned conflicts and keeps distinct targets across pages', async () => {
    const peerTarget = { kind: 'conflict', id: conflict.id, peer_id: 'receiver-1' };
    const peer = {
      target: peerTarget,
      title: 'peer-photo.jpg',
      state: 'needs_decision',
      code: 'choose_version',
      detail: null,
      can_fix: false,
      can_dismiss: false,
      replacement_operation_id: null,
      local_instance: 'Beta',
      peer_instance: 'Alpha',
    };
    const get = vi.spyOn(api, 'get').mockImplementation(async (path, options) => {
      if (path.endsWith('/versions')) return versions as never;
      const offset = Number(options?.query?.offset ?? 0);
      return {
        rows: [offset === 0 ? { owner: 'local', conflict } : { owner: 'peer', conflict: peer }],
        total: 51,
      } as never;
    });
    const post = vi.spyOn(api, 'post').mockResolvedValue({
      items: [
        { target: { kind: 'conflict', id: conflict.id, peer_id: null }, state: 'queued' },
        { target: peerTarget, state: 'queued' },
      ],
    } as never);
    const page = await mount('ism-conflicts-page');
    await vi.waitFor(() => expect(page.querySelector('ism-recovery-versions')).not.toBeNull());
    await enableSelection(page);
    page.querySelector<HTMLInputElement>('[aria-label="Select photos:a.jpg"]')?.click();
    page.querySelector<HTMLButtonElement>('[aria-label="Next page"]')?.click();
    await vi.waitFor(() => expect(page.textContent).toContain('peer-photo.jpg'));
    await vi.waitFor(() => expect(page.querySelector('ism-recovery-versions')).not.toBeNull());
    page.querySelector<HTMLInputElement>('[aria-label="Select peer-photo.jpg"]')?.click();
    await page.updateComplete;
    expect(page.textContent).toContain('2 total selected');
    expect(get).toHaveBeenCalledWith('/api/admin/recovery/versions', {
      query: { kind: 'conflict', id: conflict.id, peer_id: 'receiver-1' },
    });
    [...page.querySelectorAll<HTMLButtonElement>('[aria-label="Batch conflict decisions"] button')]
      .find((button) => button.textContent?.trim() === 'Keep both')
      ?.click();
    await vi.waitFor(() =>
      expect(post).toHaveBeenCalledWith('/api/admin/recovery/decisions', {
        body: {
          decisions: [
            {
              target: { kind: 'conflict', id: conflict.id, peer_id: null },
              revision: versions.revision,
            },
            { target: peerTarget, revision: versions.revision },
          ],
          resolution: 'keep_both',
        },
      }),
    );
  });

  it('does not prepare or decide a peer conflict while its evidence is unavailable', async () => {
    const peer = {
      target: { kind: 'conflict', id: 'peer-conflict', peer_id: 'receiver-1' },
      title: 'peer-photo.jpg',
      state: 'waiting',
      code: 'peer_evidence_unavailable',
      detail: 'Peer unavailable',
      can_fix: true,
      can_dismiss: false,
      replacement_operation_id: null,
    };
    const get = vi.spyOn(api, 'get').mockResolvedValue({
      rows: [{ owner: 'peer', conflict: peer }],
      total: 1,
    } as never);
    const post = vi.spyOn(api, 'post');
    const page = await mount('ism-conflicts-page');
    await vi.waitFor(() => expect(page.textContent).toContain('Waiting for the other instance'));
    expect(get.mock.calls.some(([path]) => path.endsWith('/versions'))).toBe(false);
    expect(page.textContent).not.toContain('Choose what to keep');
    expect(post).not.toHaveBeenCalled();
  });

  it('keeps peer review counts and selections stable while gating stale evidence', async () => {
    const peer = {
      target: { kind: 'conflict', id: 'peer-conflict', peer_id: 'receiver-1' },
      title: 'peer-photo.jpg',
      state: 'needs_decision',
      code: 'choose_version',
      detail: null,
      can_fix: false,
      can_dismiss: false,
      replacement_operation_id: null,
    };
    const snapshot = (current: typeof peer) => ({
      rows: [{ owner: 'peer', conflict: current }],
      total: 1,
      filters: [],
    });
    vi.spyOn(api, 'get').mockImplementation(
      async (path) => (path.endsWith('/versions') ? versions : snapshot(peer)) as never,
    );
    const post = vi.spyOn(api, 'post');
    const page = await mount('ism-conflicts-page');
    await vi.waitFor(() => expect(page.querySelector('ism-recovery-versions')).not.toBeNull());
    await enableSelection(page);
    page.querySelector<HTMLInputElement>('[aria-label="Select peer-photo.jpg"]')?.click();
    await vi.waitFor(() => expect(page.textContent).toContain('1 of 1 ready'));
    live.push('/conflicts/page', snapshot({ ...peer, code: 'peer_recovery_unavailable' }));
    await vi.waitFor(() => expect(page.textContent).toContain('0 of 1 ready'));
    expect(page.textContent).toContain('1 of 1 selected');
    expect(page.selected.size).toBe(1);
    expect(page.textContent).toContain('Waiting for fresh evidence from the other instance');
    for (const button of page.querySelectorAll<HTMLButtonElement>(
      '[aria-label="Batch conflict decisions"] button',
    )) {
      expect(button.disabled).toBe(true);
      button.click();
    }
    expect(post).not.toHaveBeenCalled();
    live.push('/conflicts/page', snapshot(peer));
    await vi.waitFor(() => expect(page.textContent).toContain('1 of 1 ready'));
    expect(page.textContent).toContain('1 of 1 selected');
  });

  it('shows a failed automatic comparison and offers a retry', async () => {
    let fail = true;
    vi.spyOn(api, 'get').mockImplementation(async (path) => {
      if (!path.endsWith('/versions'))
        return { rows: [{ owner: 'local', conflict }], total: 1 } as never;
      if (fail) throw new Error('The peer could not provide its version');
      return versions as never;
    });
    const page = await mount('ism-conflicts-page');
    await vi.waitFor(() =>
      expect(page.textContent).toContain('The peer could not provide its version'),
    );
    expect(page.textContent).toContain('Try again');

    await enableSelection(page);
    page.querySelector<HTMLInputElement>('[aria-label="Select all open conflicts"]')?.click();
    await page.updateComplete;
    const buttons = [
      ...page.querySelectorAll<HTMLButtonElement>('[aria-label="Batch conflict decisions"] button'),
    ];
    expect(buttons.map((button) => button.textContent?.trim())).toEqual([
      'Keep Alpha',
      'Keep Beta',
      'Keep both',
    ]);
    expect(buttons.every((button) => button.disabled)).toBe(true);

    fail = false;
    [...page.querySelectorAll<HTMLButtonElement>('button')]
      .find((button) => button.textContent?.trim() === 'Try again')
      ?.click();
    await vi.waitFor(() => expect(page.querySelector('ism-recovery-versions')).not.toBeNull());
  });

  it('recovers a failed comparison after reconnecting and missing its notification', async () => {
    let fail = true;
    vi.spyOn(api, 'get').mockImplementation(async (path) => {
      if (!path.endsWith('/versions'))
        return { rows: [{ owner: 'local', conflict }], total: 1 } as never;
      if (fail) throw new Error('Temporary peer failure');
      return versions as never;
    });
    const page = await mount('ism-conflicts-page');
    await vi.waitFor(() => expect(page.textContent).toContain('Temporary peer failure'));
    fail = false;
    pushVersions(versions);
    await vi.waitFor(() => expect(page.querySelector('ism-recovery-versions')).not.toBeNull());
  });

  it('retries unavailable evidence when peer recovery changes', async () => {
    let ready = false;
    vi.spyOn(api, 'get').mockImplementation(async (path) => {
      if (!path.endsWith('/versions'))
        return { rows: [{ owner: 'local', conflict }], total: 1 } as never;
      if (!ready) throw new Error('Evidence is being prepared');
      return versions as never;
    });
    const page = await mount('ism-conflicts-page');
    await vi.waitFor(() => expect(page.textContent).toContain('Evidence is being prepared'));
    ready = true;
    pushVersions(versions);
    await vi.waitFor(() => expect(page.querySelector('ism-recovery-versions')).not.toBeNull());
  });
});
