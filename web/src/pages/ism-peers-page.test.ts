import { afterEach, describe, expect, it, vi } from 'vitest';
import { api } from '@/api/client';
import type { ShareView } from '@/api/generated/ShareView';
import { mount } from '@/test/helpers';
import '@/pages/ism-peers-page';

describe('ism-peers-page', () => {
  afterEach(() => vi.restoreAllMocks());

  it('shows local and per-peer file counts without treating unavailable inventories as empty', async () => {
    const peers = ['Alpha', 'Beta', 'Gamma'].map((name) => ({
      id: name.toLowerCase(),
      name,
      url: `https://${name.toLowerCase()}.example`,
      status: 'online',
      last_seen_at: null,
      last_error: null,
      events_applied: 0,
    }));
    const share: ShareView = {
      id: 'share-1',
      name: 'Photos',
      location: { root_id: 'photos', path: 'shared' },
      peer_ids: peers.map((p) => p.id),
      enabled: true,
      last_scan_at: null,
      file_count: 1234,
      peer_file_counts: [
        { peer_id: 'alpha', file_count: 1230, observed_at: '2026-01-01T12:00:00Z' },
        { peer_id: 'beta', file_count: 0, observed_at: '2026-01-01T12:00:00Z' },
        { peer_id: 'gamma', file_count: null, observed_at: null },
      ],
    };
    vi.spyOn(api, 'get').mockImplementation(async (path) => {
      if (path === '/api/admin/peers') return peers as never;
      if (path === '/api/admin/shares') return [share] as never;
      return [] as never;
    });
    const page = await mount('ism-peers-page');
    await vi.waitFor(() => expect(page.textContent).toContain(`Local: ${(1234).toLocaleString()}`));
    const row = [...page.querySelectorAll('tr')].find((r) => r.textContent?.includes('Local:'));
    const cells = row?.querySelectorAll('td');
    const counts = cells?.[3];
    expect(counts?.textContent).toContain(`Alpha: ${(1230).toLocaleString()}`);
    expect(counts?.textContent).toContain('Beta: 0');
    expect(counts?.textContent).toContain('Gamma: Unavailable');
    expect(counts?.querySelector('[title^="Last reported:"]')).not.toBeNull();
    expect(cells).toHaveLength(6);
  });

  it('spans the empty shares row across all columns', async () => {
    vi.spyOn(api, 'get').mockResolvedValue([] as never);
    const page = await mount('ism-peers-page');
    await vi.waitFor(() => expect(page.textContent).toContain('No share yet.'));
    const table = page.querySelectorAll('table')[1];
    expect(table?.querySelectorAll('th')).toHaveLength(6);
    expect(table?.querySelector('td')?.colSpan).toBe(6);
  });

  it('lets an administrator retry a peer showing an error', async () => {
    vi.spyOn(api, 'get').mockImplementation(async (path) => {
      if (path === '/api/admin/peers') {
        return [
          {
            id: 'peer-1',
            name: 'Example',
            url: 'https://peer.example',
            status: 'online',
            last_seen_at: null,
            last_error: 'peer folder operation needs attention',
            events_applied: 0,
          },
        ] as never;
      }
      return [] as never;
    });
    const post = vi.spyOn(api, 'post').mockResolvedValue(undefined as never);
    const page = await mount('ism-peers-page');
    await vi.waitFor(() => expect(page.textContent).toContain('peer folder operation'));
    const retry = [...page.querySelectorAll('button')].find(
      (button) => button.textContent?.trim() === 'Retry',
    );
    expect(retry).toBeDefined();
    retry?.click();
    await vi.waitFor(() => expect(post).toHaveBeenCalledWith('/api/admin/peers/peer-1/retry'));
  });
});
