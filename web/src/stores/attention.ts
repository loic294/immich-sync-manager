import { signal } from '@preact/signals-core';
import { createAdmin } from '@/api/admin';
import { isAbortError } from '@/api/errors';
import type { AttentionCode } from '@/api/generated/AttentionCode';
import type { AttentionOwner } from '@/api/generated/AttentionOwner';
import type { AttentionSnapshot } from '@/api/generated/AttentionSnapshot';
import { LiveScope } from '@/api/live';
import { SettledItems, WARNING_OBSERVATIONS } from '@/util/settled-items';

const DISMISSED_KEY = 'ism.dismissed-attention.v2';
const LEGACY_DISMISSED_KEY = 'ism.dismissed-attention.v1';

export interface AttentionItem {
  id: string;
  code: AttentionCode;
  owner: AttentionOwner;
  peerId: string | null;
  title: string;
  detail: string;
  href: string;
  action: string;
  external: boolean;
  blocking: boolean;
  notifiable: boolean;
  stale?: boolean;
}

const ACTIONS: Record<string, string> = {
  '/overview': 'Open overview',
  '/operations': 'Open operations',
  '/sync': 'Open Sync',
  '/servers': 'Open servers',
  '/mappings': 'Open folder mappings',
  '/conflicts': 'Open conflicts',
  '/peers': 'Open peers',
};

export const blockers = signal<AttentionItem[]>([]);
export const notifications = signal<AttentionItem[]>([]);
export const attentionError = signal(false);
export const displayedBlockers = signal<AttentionItem[]>([]);
export const displayedNotifications = signal<AttentionItem[]>([]);
export const displayedAttentionError = signal(false);
const attentionSignature = (item: AttentionItem) =>
  `${item.title}\0${item.detail}\0${item.href}\0${item.action}\0${Boolean(item.stale)}`;
const attentionObservations = (item: AttentionItem) =>
  /(_failed|_unavailable)$/.test(item.code) ||
  item.code === 'peer_offline' ||
  item.code === 'worker_stalled'
    ? WARNING_OBSERVATIONS
    : 1;
const blockerPresentation = new SettledItems<AttentionItem>(
  (item) => item.id,
  attentionSignature,
  (items) => {
    displayedBlockers.value = items;
  },
  false,
  attentionObservations,
);
const notificationPresentation = new SettledItems<AttentionItem>(
  (item) => item.id,
  attentionSignature,
  (items) => {
    displayedNotifications.value = items;
  },
  false,
  attentionObservations,
);
const errorPresentation = new SettledItems<string>(
  (error) => error,
  (error) => error,
  (errors) => {
    displayedAttentionError.value = errors.length > 0;
  },
  true,
);

function presentAttention() {
  blockerPresentation.observe(blockers.value);
  notificationPresentation.observe(notifications.value);
  errorPresentation.observe(attentionError.value ? ['unavailable'] : []);
}

type Source = { code: string; owner: string; peerId?: string | null };
let dismissed = new Map<string, Source | null>();
let scope: LiveScope | undefined;
let pending: Promise<void> | undefined;
let refreshAgain = false;
let generation = 0;
let running = false;

function readDismissed(): Map<string, Source | null> {
  try {
    const stored: unknown = JSON.parse(
      localStorage.getItem(DISMISSED_KEY) ?? localStorage.getItem(LEGACY_DISMISSED_KEY) ?? '[]',
    );
    const result = new Map<string, Source | null>();
    if (!Array.isArray(stored)) return result;
    for (const entry of stored) {
      if (typeof entry === 'string') result.set(entry, null);
      else if (entry && typeof entry === 'object' && typeof entry.id === 'string') {
        const source =
          typeof entry.code === 'string' && typeof entry.owner === 'string'
            ? {
                code: entry.code,
                owner: entry.owner,
                ...(typeof entry.peerId === 'string' || entry.peerId === null
                  ? { peerId: entry.peerId }
                  : {}),
              }
            : null;
        result.set(entry.id, source);
      }
    }
    return result;
  } catch (error) {
    console.warn('[attention] could not read dismissed notifications', error);
    return new Map();
  }
}

function saveDismissed() {
  try {
    localStorage.setItem(
      DISMISSED_KEY,
      JSON.stringify([...dismissed].map(([id, source]) => ({ id, ...source }))),
    );
  } catch (error) {
    console.warn('[attention] could not save dismissed notifications', error);
  }
}

export function buildAttention(snapshot: AttentionSnapshot): AttentionItem[] {
  return snapshot.items
    .filter((entry) => entry.attention !== 'none')
    .map((entry) => {
      const url = new URL(entry.href, window.location.href);
      return {
        id: entry.id,
        code: entry.code,
        owner: entry.owner,
        peerId: entry.peer_id,
        title: entry.title,
        detail: entry.message,
        href: entry.href,
        action:
          entry.code === 'operation_gate_wait'
            ? 'View operations'
            : (ACTIONS[url.pathname] ?? 'Open details'),
        external: url.origin !== window.location.origin,
        blocking: entry.blocks_work,
        notifiable: entry.attention !== 'none' && entry.acknowledged !== true,
      };
    });
}

async function loadAttention(epoch: number) {
  if (!scope) return;
  const snapshot = await createAdmin(scope).attention();
  if (!running || epoch !== generation) return;
  const items = buildAttention(snapshot);
  const complete = snapshot.completeness === 'complete' && snapshot.warnings.length === 0;
  const observed = new Map(snapshot.items.map((entry) => [entry.id, entry]));
  const coverage = snapshot.coverage;
  const cleared = (id: string, source: Source | null) => {
    const current = observed.get(id);
    if (current) return current.completeness === 'complete' && current.attention === 'none';
    return (
      complete ||
      (source !== null &&
        coverage.some(
          (entry) =>
            entry.completeness === 'complete' &&
            entry.code === source.code &&
            entry.owner === source.owner &&
            (entry.peer_id == null || entry.peer_id === source.peerId),
        ))
    );
  };
  for (const [id, source] of dismissed) {
    if (cleared(id, source)) dismissed.delete(id);
    else {
      const current = observed.get(id);
      if (current && current.attention !== 'none')
        dismissed.set(id, { code: current.code, owner: current.owner, peerId: current.peer_id });
    }
  }
  saveDismissed();
  const seen = new Set(items.map((entry) => entry.id));
  const retain = (entries: AttentionItem[]) =>
    entries
      .filter((entry) => !seen.has(entry.id) && !cleared(entry.id, entry))
      .map((entry) => ({ ...entry, stale: true }));
  blockers.value = [...items.filter((entry) => entry.blocking), ...retain(blockers.value)];
  notifications.value = [
    ...items.filter((entry) => entry.notifiable && !dismissed.has(entry.id)),
    ...retain(notifications.value).filter((entry) => !dismissed.has(entry.id)),
  ];
  attentionError.value =
    snapshot.warnings.length > 0 ||
    snapshot.completeness === 'unavailable' ||
    coverage.some((entry) => entry.completeness === 'unavailable');
  presentAttention();
}

export function refreshAttention(pushed = false): Promise<void> {
  if (!running) return Promise.resolve();
  if (!pushed) scope?.dispose();
  if (pending) {
    refreshAgain = true;
    return pending;
  }
  const epoch = generation;
  pending = (async () => {
    do {
      refreshAgain = false;
      try {
        await loadAttention(epoch);
      } catch (error) {
        if (isAbortError(error)) continue;
        if (epoch === generation && running) {
          attentionError.value = true;
          blockers.value = blockers.value.map((entry) => ({ ...entry, stale: true }));
          notifications.value = notifications.value.map((entry) => ({ ...entry, stale: true }));
          console.error('[attention] could not refresh attention state', error);
          presentAttention();
        }
      }
    } while (refreshAgain && epoch === generation && running);
  })().finally(() => {
    pending = undefined;
    if (running && epoch !== generation) void refreshAttention(true);
  });
  return pending;
}

export function startAttention(): () => void {
  running = true;
  generation++;
  dismissed = readDismissed();
  scope?.dispose();
  const current = new LiveScope(() => void refreshAttention(true));
  scope = current;
  void refreshAttention(true);
  return () => {
    running = false;
    generation++;
    current.dispose();
    if (scope === current) scope = undefined;
    blockers.value = [];
    notifications.value = [];
    attentionError.value = false;
    blockerPresentation.clear();
    notificationPresentation.clear();
    errorPresentation.clear();
  };
}

export function dismissNotification(id: string) {
  const entry =
    displayedNotifications.value.find((item) => item.id === id) ??
    notifications.value.find((item) => item.id === id);
  if (!entry) return;
  dismissed.set(id, { code: entry.code, owner: entry.owner, peerId: entry.peerId });
  saveDismissed();
  notifications.value = notifications.value.filter((entry) => entry.id !== id);
  notificationPresentation.remove(id);
}

export function dismissAllNotifications() {
  for (const entry of [...displayedNotifications.value, ...notifications.value])
    dismissed.set(entry.id, { code: entry.code, owner: entry.owner, peerId: entry.peerId });
  saveDismissed();
  notifications.value = [];
  notificationPresentation.clear();
}
