import { html, nothing } from 'lit';
import { createRef, ref } from 'lit/directives/ref.js';
import { admin } from '@/api/admin';
import type { ConflictResolution } from '@/api/generated/ConflictResolution';
import type { SyncActivity } from '@/api/generated/SyncActivity';
import type { SyncFileDetails } from '@/api/generated/SyncFileDetails';
import { IsmPage } from '@/base/ism-page';
import { confirmAction } from '@/components/confirm';
import type { IsmOperationDetail } from '@/components/ism-operation-detail';
import { formatBytes, formatDate, humanize, percent } from '@/util/format';
import { statusBadge } from '@/util/status';
import '@/components/ism-operation-detail';

export class IsmSyncDetail extends IsmPage {
  static override properties = {
    ...IsmPage.properties,
    transfer: { state: true },
    files: { state: true },
    fileError: { state: true },
  };
  declare transfer: SyncActivity | undefined;
  declare files: SyncFileDetails | undefined;
  declare fileError: string | undefined;
  private dialog = createRef<HTMLDialogElement>();
  private operation = createRef<IsmOperationDetail>();
  private selectedId: string | undefined;
  private selectedPeer: string | undefined;
  async show(transfer: SyncActivity) {
    const peer = transfer.outgoing ? transfer.peer_id : undefined;
    this.selectedId = transfer.id;
    this.selectedPeer = peer;
    this.transfer = transfer;
    this.files = undefined;
    this.fileError = undefined;
    this.loadError = undefined;
    await this.updateComplete;
    this.dialog.value?.showModal();
    void this.reload();
    try {
      const sourceLocal = transfer.outgoing ? !transfer.source_local : !!transfer.source_local;
      const files = await admin.syncFiles(
        transfer.share_name,
        transfer.source_path ?? transfer.relative_path,
        sourceLocal ? undefined : transfer.peer_id,
      );
      if (this.selectedId === transfer.id && this.selectedPeer === peer) this.files = files;
    } catch (error) {
      if (this.selectedId === transfer.id && this.selectedPeer === peer)
        this.fileError = error instanceof Error ? error.message : String(error);
    }
  }
  protected override async load() {
    const id = this.selectedId;
    if (!id) return;
    const peer = this.selectedPeer;
    const page = await this.data.syncTransfer(id, peer);
    if (id !== this.selectedId || peer !== this.selectedPeer) return;
    const transfer = page.rows[0];
    if (!transfer)
      throw new Error(
        'This transfer is no longer available. It may have been superseded by a newer version.',
      );
    this.transfer = transfer;
  }
  private async decide(resolution: ConflictResolution, label: string) {
    const transfer = this.transfer;
    if (transfer?.status !== 'decision') return;
    if (
      await confirmAction({
        title: label,
        message: `Apply this decision to ${transfer.share_name}/${transfer.relative_path}? The receiver revalidates the files before changing them. Peer changes may include a deletion; removed files go to ISM trash.`,
        confirmLabel: label,
        danger: resolution === 'keep_remote',
      })
    ) {
      await this.act(
        'decide',
        () => admin.decideSyncWork(transfer.id, resolution),
        'Decision recorded for verification.',
      );
    }
  }
  protected override render() {
    const t = this.transfer;
    return html`<dialog class="modal" aria-labelledby="sync-detail-title" ${ref(this.dialog)}
      @close=${() => {
        this.selectedId = undefined;
        this.selectedPeer = undefined;
        void this.reload();
      }}>
      <div class="modal-box max-w-4xl">
        <div class="flex items-start justify-between gap-3">
          <h2 id="sync-detail-title" class="break-all text-lg font-semibold">${t?.relative_path.split('/').at(-1) ?? 'Sync details'}</h2>
          <form method="dialog"><button class="btn btn-ghost btn-sm btn-square" aria-label="Close sync details"><ism-icon name="x"></ism-icon></button></form>
        </div>
        ${this.loadError ? html`<p role="alert" class="alert alert-error alert-soft">${this.loadError}</p>` : nothing}
        ${
          t
            ? html`
          <p class="my-3">${t.source} → ${t.destination}</p>
          <div class="my-2 flex flex-wrap items-center gap-2"><span class=${statusBadge(t.status)}>${humanize(t.status)}</span>
            <span class="text-sm">${formatBytes(t.bytes_done)} / ${formatBytes(t.size)}</span></div>
          <progress class="progress progress-primary w-full" aria-label="Transfer progress" value=${percent(t.bytes_done, t.size)} max="100"></progress>
          <dl class="my-4 grid grid-cols-1 gap-2 text-sm sm:grid-cols-[auto_1fr]">
            <dt class="font-medium">Source folder</dt><dd class="break-all">${this.files?.folder ?? `Share ${t.share_name}/${(t.source_path ?? t.relative_path).split('/').slice(0, -1).join('/')}`}</dd>
            <dt class="font-medium">Destination folder</dt><dd class="break-all">${t.destination_path.split('/').slice(0, -1).join('/')}</dd>
            <dt class="font-medium">Destination file</dt><dd class="break-all">${t.destination_path}</dd>
            <dt class="font-medium">Queued</dt><dd>${formatDate(t.queued_at)}</dd>
            ${t.phase ? html`<dt class="font-medium">Current step</dt><dd>${t.phase}</dd>` : nothing}
            ${t.updated_at ? html`<dt class="font-medium">Last update</dt><dd>${formatDate(t.updated_at)}</dd>` : nothing}
            <dt class="font-medium">Finished</dt><dd>${formatDate(t.finished_at)}</dd>
          </dl>
          ${t.error ? html`<details class="my-3 text-xs"><summary class="cursor-pointer">Technical details</summary><p class="mt-1 break-all">${t.error}</p></details>` : nothing}
          <h3 class="font-semibold">Source file & related sidecars</h3>
          ${this.files ? html`<p class="break-all text-xs">${this.files.folder}</p>` : nothing}
          <p class="text-xs text-base-content/70">Current files at the source. These may differ from the queued revision if the source has changed.</p>
          ${this.fileError ? html`<details class="my-2 text-xs text-base-content/70"><summary class="cursor-pointer">Preview unavailable</summary><p class="mt-1 break-all">${this.fileError}</p></details>` : nothing}
          ${
            this.files
              ? html`<ul class="my-2 space-y-2">${this.files.files.map(
                  (file) => html`<li class="break-all text-sm">
            <span class="badge badge-ghost badge-sm">${humanize(file.role)}</span> ${file.path}
          </li>`,
                )}</ul><p class="text-xs text-base-content/70">Related files are shown for context. Each queued file is transferred separately.</p>`
              : !this.fileError
                ? html`<div class="skeleton my-3 h-16 w-full" aria-label="Loading related files"></div>`
                : nothing
          }
          <div class="modal-action flex-wrap">
            ${!t.outgoing && t.operation_id ? html`<button class="btn btn-sm" @click=${() => this.operation.value?.show(t.operation_id ?? '')}>View operation</button>` : nothing}
            ${
              !t.outgoing && t.status === 'waiting'
                ? html`<button class="btn btn-primary btn-sm" ?disabled=${!!this.busy}
              @click=${() => {
                void this.act(
                  'retry',
                  () => admin.retrySyncWork(t.id),
                  'Retry requested; work is revalidated before execution.',
                );
              }}>${this.spin('retry')}Retry waiting work</button>`
                : nothing
            }
            ${
              !t.outgoing && t.status === 'decision'
                ? html`<div class="w-full text-sm">Choose explicitly for this item. Ambiguous changes remain blocked if the receiver cannot safely apply your choice.</div>
                <button class="btn btn-sm" ?disabled=${!!this.busy} @click=${() => this.decide('keep_local', 'Keep local version')}>Keep local version</button>
                <button class="btn btn-sm" ?disabled=${!!this.busy} @click=${() => this.decide('keep_remote', 'Use peer version')}>Use peer version</button>
                <button class="btn btn-sm" ?disabled=${!!this.busy} @click=${() => this.decide('keep_both', 'Preserve both versions')}>Preserve both versions</button>`
                : nothing
            }
          </div>
        `
            : nothing
        }
      </div>
      <form method="dialog" class="modal-backdrop"><button>Close</button></form>
    </dialog><ism-operation-detail ${ref(this.operation)}></ism-operation-detail>`;
  }
}
customElements.define('ism-sync-detail', IsmSyncDetail);
declare global {
  interface HTMLElementTagNameMap {
    'ism-sync-detail': IsmSyncDetail;
  }
}
