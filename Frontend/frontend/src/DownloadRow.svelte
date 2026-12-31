<script lang="ts">
  import { Check, CircleAlert, File, FileArchive, FileAudio, FileImage, FileText, FileVideo, Pause, Play, RotateCw, Trash2, X } from '@lucide/svelte'
  import type { Action, Row } from './downloads.svelte'
  import { bytes, remaining } from './format'

  let { row, act }: { row: Row; act: (action: Action) => void } = $props()

  const icons = {
    pdf: FileText, txt: FileText, doc: FileText, docx: FileText,
    zip: FileArchive, gz: FileArchive, rar: FileArchive, '7z': FileArchive,
    png: FileImage, jpeg: FileImage, jpg: FileImage, webp: FileImage, gif: FileImage,
    mp4: FileVideo, mov: FileVideo, mkv: FileVideo, mp3: FileAudio, wav: FileAudio, flac: FileAudio,
  }
  const labels: Record<string, string> = {
    queued: 'Queued', downloading: 'Downloading', retry_wait: 'Waiting to retry',
    pausing: 'Pausing', paused: 'Paused', failed: 'Failed', canceled: 'Canceled', completed: 'Completed',
  }

  let job = $derived(row.job)
  let status = $derived(job.status)
  let FileIcon = $derived(icons[job.destination.split('.').pop()?.toLowerCase() as keyof typeof icons] ?? File)
  let transferred = $derived(row.progress?.downloadedBytes ?? job.downloadedBytes)
  let total = $derived(row.progress ? row.progress.totalBytes : job.totalBytes)
  let percent = $derived(total && total > 0 ? Math.min(100, transferred / total * 100) : null)
  let speed = $derived(row.progress?.bytesPerSecond)
  let eta = $derived(row.progress?.etaSeconds)
  let details = $derived(row.group !== 'History')
  let label = $derived(status === 'downloading' && (percent === 100 || total === 0) ? 'Finishing' : labels[status])
</script>

{#snippet control(action: Action, name: string, Icon: typeof Pause)}
  <button class={action === 'Delete' ? 'remove' : 'icon-button'} disabled={row.pending} title={name}
    aria-label={name + ' ' + job.destination} onclick={() => act(action)}>
    <Icon size={18} />
    {#if action === 'Delete'}{name}{/if}
  </button>
{/snippet}

<article class={{ finished: !details, paused: status === 'paused' }}>
  <span class="file"><FileIcon size={23} strokeWidth={1.7} /></span>
  <div class="info">
    <div class="name" title={job.destination}>{job.destination}</div>
    <div class="details">
      <span class={["status", { failed: status === 'failed', complete: status === 'completed' }]}>
        {#if status === 'completed'}<Check size={15} strokeWidth={2.5} />
        {:else if status === 'failed'}<CircleAlert size={14} />{/if}
        {label}
      </span>
      {#if details}
        <span>{bytes(transferred)}{total !== null ? ' of ' + bytes(total) : ''}</span>
        {#if speed != null && speed >= 0}<span>{bytes(speed)}/s</span>{/if}
        {#if eta != null && eta > 0}<span>{remaining(eta)} left</span>{/if}
      {:else if status === 'completed' || transferred > 0}
        <span>{bytes(transferred)}</span>
      {/if}
    </div>
    {#if details && status !== 'queued' && total !== 0}
      <div class="progress">
        <div class="track" role="progressbar" aria-label={'Progress for ' + job.destination}
          aria-valuenow={percent ?? undefined}>
          <div class={['fill', { indeterminate: percent === null && status === 'downloading' }]}
            style:transform={percent === null ? undefined : 'scaleX(' + percent / 100 + ')'}></div>
        </div>
        {#if percent !== null}<span>{Math.floor(percent)}%</span>{/if}
      </div>
    {/if}
    {#if row.error}<div role="alert" class="error">{row.error}</div>{/if}
  </div>
  <div class="actions">
    {#if status === 'downloading' || status === 'retry_wait'}
      {@render control('Pause', 'Pause', Pause)}
    {:else if status === 'paused'}
      {@render control('Resume', 'Resume', Play)}
    {:else if status === 'failed'}
      {@render control('Retry', 'Retry', RotateCw)}
    {/if}
    {#if !details}
      {@render control('Delete', 'Remove from history', Trash2)}
    {:else if status !== 'pausing'}
      {@render control('Cancel', 'Cancel', X)}
    {/if}
  </div>
</article>

<style>
  article {
    display: flex;
    align-items: center;
    gap: 16px;
    padding: 19px 8px;
    border-bottom: 1px solid var(--line);
    animation: appear .28s var(--ease);
    transition: border-color .24s;
  }
  .file {
    display: grid;
    place-items: center;
    width: 44px;
    height: 46px;
    border-radius: 13px;
    color: var(--accent);
    background: var(--tint);
    transition: color .24s, background-color .24s;
  }
  .finished .file, .paused .file { background: var(--soft); color: var(--muted); }
  .info { flex: 1; min-width: 0; }
  .name { font-size: 15px; font-weight: 650; text-overflow: ellipsis; white-space: nowrap; overflow: hidden; }
  .details, .progress, .actions, .status { display: flex; align-items: center; }
  .details, .progress { color: var(--muted); gap: 10px; font-size: 13px; font-variant-numeric: tabular-nums; }
  .details { flex-wrap: wrap; margin-top: 5px; }
  .details span + span::before { content: '·'; margin-right: 10px; color: var(--quiet); }
  .status { gap: 5px; font-weight: 550; transition: color .24s; }
  .complete { color: var(--accent); }
  .failed { color: var(--red); }
  .progress { margin-top: 9px; font-size: 12px; }
  .track { flex: 1; height: 6px; border-radius: 8px; background: var(--soft); overflow: hidden; }
  .fill {
    height: 100%;
    transform-origin: left;
    transform: scaleX(0);
    background: var(--accent);
    transition: transform .32s linear, background-color .24s;
  }
  .paused .fill { background: var(--quiet); }
  .indeterminate { width: 32%; border-radius: 8px; transform: none; animation: moving 1.5s ease-in-out infinite alternate; }
  @keyframes moving { to { transform: translateX(213%); } }
  .progress span { min-width: 4ch; text-align: right; }
  .actions { gap: 4px; min-width: 76px; justify-content: end; }
  .remove { color: var(--muted); height: 36px; font-size: 13px; padding: 0 10px; }
  .remove:enabled:hover { color: var(--red); }
</style>
