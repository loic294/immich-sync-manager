import { afterEach, describe, expect, it, vi } from 'vitest';
import { api } from '@/api/client';
import { toast } from '@/components/toast';
import { mount } from '@/test/helpers';
import '@/pages/ism-servers-page';

describe('ism-servers-page', () => {
  afterEach(() => {
    toast.clear();
    vi.restoreAllMocks();
  });

  it('creates an API-only server without database credentials or access modes', async () => {
    vi.spyOn(api, 'get').mockResolvedValue([]);
    const post = vi.spyOn(api, 'post').mockResolvedValue({});
    const page = await mount('ism-servers-page');
    await vi.waitFor(() => expect(page.loading).toBe(false));
    const form = page.querySelector<HTMLFormElement>('dialog form');
    expect(form).not.toBeNull();
    expect(form?.querySelector('[name="database_url"]')).toBeNull();
    expect(form?.querySelector('[name="direct_writes_enabled"]')).toBeNull();
    expect(form?.querySelector('[name="external_library_move_mode"]')).toBeNull();
    const name = form?.querySelector<HTMLInputElement>('[name="name"]');
    const url = form?.querySelector<HTMLInputElement>('[name="url"]');
    if (!name || !url || !form) throw new Error('Server form missing');
    name.value = 'Synthetic library';
    url.value = 'https://immich.example';
    form.dispatchEvent(new Event('submit', { bubbles: true, cancelable: true }));
    await vi.waitFor(() =>
      expect(post).toHaveBeenCalledWith('/api/admin/servers', {
        body: {
          name: 'Synthetic library',
          url: 'https://immich.example',
        },
      }),
    );
  });
});
