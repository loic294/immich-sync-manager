import { describe, expect, it } from 'vitest';
import type { SyncActivity } from '@/api/generated/SyncActivity';
import { mount } from '@/test/helpers';
import '@/components/ism-sync-thumbnail';

const transfer: SyncActivity = {
  id: 'transfer1',
  outgoing: false,
  peer_id: 'peer1',
  share_name: 'Photos',
  relative_path: 'Trip/a.jpg',
  location: { root_id: 'photos', path: 'Trip/a.jpg' },
  source: 'ISM: Remote',
  destination: 'ISM: Local',
  destination_path: '/library/photos/Trip/a.jpg',
  status: 'running',
  size: 100,
  bytes_done: 50,
  error: null,
  queued_at: '2026-01-01T00:00:00Z',
  finished_at: null,
  operation_id: null,
};

describe('sync thumbnails', () => {
  it('falls back from a completed destination to the peer source, then shows an unavailable placeholder', async () => {
    const outgoing = false;
    const thumbnail = await mount('ism-sync-thumbnail', {
      transfer: { ...transfer, outgoing, status: 'completed' },
    });
    const local = thumbnail.querySelector('img');
    expect(local?.getAttribute('src')).not.toContain('peer_id');
    local?.dispatchEvent(new Event('error'));
    await thumbnail.updateComplete;
    const source = thumbnail.querySelector('img');
    expect(source?.getAttribute('src')).toContain('peer_id=peer1');
    source?.dispatchEvent(new Event('error'));
    await thumbnail.updateComplete;
    expect(thumbnail.querySelector('img')).toBeNull();

    thumbnail.transfer = { ...transfer, outgoing, status: 'completed', bytes_done: 100 };
    await thumbnail.updateComplete;
    expect(thumbnail.querySelector('img')).toBeNull();
    expect(thumbnail.textContent).toContain('JPG');
  });

  it('previews incoming source content before publication and the destination after completion', async () => {
    const thumbnail = await mount('ism-sync-thumbnail', { transfer });
    expect(thumbnail.querySelector('img')?.getAttribute('src')).toContain('peer_id=peer1');
    await thumbnail.updateComplete;
    expect(thumbnail.querySelector('img')?.getAttribute('src')).toContain('peer_id=peer1');

    thumbnail.transfer = { ...transfer, bytes_done: 75 };
    await thumbnail.updateComplete;
    expect(thumbnail.querySelector('img')?.getAttribute('src')).toContain('peer_id=peer1');

    thumbnail.transfer = { ...transfer, status: 'completed' };
    await thumbnail.updateComplete;
    const image = thumbnail.querySelector('img');
    expect(image).not.toBeNull();
    expect(image?.getAttribute('src')).not.toContain('peer_id');
  });

  it('uses the original source path for renamed copies, including receiver-local preservation', async () => {
    const thumbnail = await mount('ism-sync-thumbnail', {
      transfer: { ...transfer, relative_path: 'Trip/a (conflict).jpg', source_path: 'Trip/a.jpg' },
    });
    expect(thumbnail.querySelector('img')?.getAttribute('src')).toBe(
      '/api/admin/sync/thumbnail?share=Photos&path=Trip%2Fa.jpg&peer_id=peer1',
    );
    thumbnail.transfer = { ...thumbnail.transfer, outgoing: true };
    await thumbnail.updateComplete;
    expect(thumbnail.querySelector('img')?.getAttribute('src')).not.toContain('peer_id');
    thumbnail.transfer = { ...thumbnail.transfer, source_local: true };
    await thumbnail.updateComplete;
    expect(thumbnail.querySelector('img')?.getAttribute('src')).toContain('peer_id=peer1');
  });

  it.each([undefined, 'Trip/original.jpg'])(
    'does not retry the same failed local preview (source: %s)',
    async (source_path) => {
      const thumbnail = await mount('ism-sync-thumbnail', {
        transfer: { ...transfer, source_local: true, source_path, status: 'completed' },
      });
      thumbnail.querySelector('img')?.dispatchEvent(new Event('error'));
      await thumbnail.updateComplete;
      if (source_path) {
        expect(thumbnail.querySelector('img')?.getAttribute('src')).toContain(
          'Trip%2Foriginal.jpg',
        );
        thumbnail.querySelector('img')?.dispatchEvent(new Event('error'));
        await thumbnail.updateComplete;
      }
      expect(thumbnail.querySelector('img')).toBeNull();
      expect(thumbnail.textContent).toContain('JPG');
    },
  );
});
