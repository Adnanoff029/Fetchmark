<script lang="ts">
  import { onMount, tick } from 'svelte'
  import { ArrowDownToLine, Check, Download, FolderOpen, Hash, Link2, LoaderCircle, Search, X } from '@lucide/svelte'
  import { Downloads } from '../bindings/github.com/Adnanoff029/Downloader/desktop'
  import DownloadRow from './DownloadRow.svelte'
  import { DownloadList, message } from './downloads.svelte'
  import { bytes } from './format'
  import './style.css'

  const list = new DownloadList()
  const filters = ['All', 'Active', 'Paused', 'History']
  let filter = $state('All')
  let query = $state('')
  let url = $state('')
  let filename = $state('')
  let checksum = $state('')
  let showChecksum = $state(false)
  let submitting = $state(false)
  let formError = $state('')
  let folderError = $state('')
  let urlInput: HTMLInputElement
  let checksumInput = $state<HTMLInputElement>()
  let searchInput: HTMLInputElement

  let visible = $derived(list.rows.filter(row =>
    (filter === 'All' || row.group === filter) &&
    row.job.destination.toLowerCase().includes(query.trim().toLowerCase())
  ))
  let active = $derived(list.rows.filter(row => row.group === 'Active'))
  let speed = $derived(active.reduce((sum, row) => sum + Math.max(0, row.progress?.bytesPerSecond ?? 0), 0))

  onMount(() => list.connect())

  function changeURL(value: string) {
    url = value
    formError = ''
    filename = ''
  }

  function reset() {
    url = filename = checksum = formError = ''
    showChecksum = false
    urlInput.focus()
  }

  async function submit(event: SubmitEvent) {
    event.preventDefault()
    if (submitting || !url.trim()) return
    submitting = true
    formError = ''
    try {
      await list.add(url.trim(), filename, checksum.trim() || null)
      filter = 'All'
      query = ''
      submitting = false
      await tick()
      reset()
    } catch (error) {
      formError = message(error)
    } finally {
      submitting = false
    }
  }

  async function openFolder() {
    folderError = ''
    try {
      await Downloads.OpenFolder()
    } catch (error) {
      folderError = message(error)
    }
  }

  function shortcut(event: KeyboardEvent) {
    if (!event.metaKey && !event.ctrlKey) return
    if (event.key === 'l' || event.key === 'f') {
      event.preventDefault()
      const field = event.key === 'l' ? urlInput : searchInput
      field.select()
    }
  }
</script>

<svelte:window onkeydown={shortcut} />

<header>
  <h1><span class="logo"><Download size={21} strokeWidth={2.4} /></span>Downloader</h1>
  <button class="folder" onclick={openFolder} title="Open Downloads/Downloader">
    <FolderOpen size={18} /> Open folder
  </button>
</header>

<main>
  <form onsubmit={submit}>
    <div class="entry">
      <label class="field">
        <Link2 size={20} />
        <input bind:this={urlInput} type="url" placeholder="Paste a download URL" aria-label="Download URL"
          spellcheck="false" autocomplete="off" required disabled={submitting || !!list.error}
          value={url} oninput={event => changeURL(event.currentTarget.value)} />
        {#if url}
          <button type="button" class="icon-button" aria-label="Clear URL" disabled={submitting} onclick={reset}>
            <X size={16} />
          </button>
        {/if}
      </label>
      <button class="primary" type="submit" disabled={submitting || list.loading || !!list.error || !url.trim()}>
        {#if submitting}<LoaderCircle class="spin" size={18} />{:else}<ArrowDownToLine size={18} />{/if}
        Download
      </button>
    </div>
    {#if url.trim()}
      <div class="options">
        <label class="field">
          <span>Save as</span>
          <input bind:value={filename} placeholder="Automatic from the download link"
            spellcheck="false" autocomplete="off" disabled={submitting} />
        </label>
        <button type="button" class="checksum" aria-expanded={showChecksum} disabled={submitting}
          onclick={async () => {
            showChecksum = !showChecksum
            if (showChecksum) {
              await tick()
              checksumInput?.focus()
            } else checksum = ''
          }}>
          <Hash size={16} /> {showChecksum ? 'Remove checksum' : 'Add SHA-256'}
        </button>
      </div>
      {#if showChecksum}
        <label class="field digest">
          <span>SHA-256</span>
          <input bind:this={checksumInput} bind:value={checksum} spellcheck="false" autocomplete="off"
            placeholder="64 hexadecimal characters" disabled={submitting} />
        </label>
      {/if}
    {/if}
    {#if formError || folderError}
      <div class="error" role="alert">{formError || folderError}</div>
    {/if}
  </form>

  <div class="toolbar">
    <nav aria-label="Filter downloads">
      {#each filters as name}
        <button class={{ selected: filter === name }} aria-pressed={filter === name} onclick={() => filter = name}>
          {name}
          {#if name === 'Active' && active.length}<span class="count">{active.length}</span>{/if}
        </button>
      {/each}
    </nav>
    <label class="search">
      <Search size={17} />
      <input bind:this={searchInput} bind:value={query} type="search" aria-label="Search downloads" placeholder="Search files" />
    </label>
  </div>

  <section aria-label="Downloads" class="list">
    {#if list.error}
      <div class="empty" role="alert">
        <h2>Couldn’t open downloads</h2>
        <p>{list.error}</p>
      </div>
    {:else if list.loading}
      <div class="empty" role="status"><LoaderCircle class="spin" size={24} /></div>
    {:else if visible.length}
      {#each visible as row (row.job.id)}
        <DownloadRow {row} act={action => list.act(row, action)} />
      {/each}
    {:else}
      <div class="empty">
        {#if query.trim()}
          <Search size={34} />
          <h2>No matching files</h2>
          <button class="checksum" onclick={() => query = ''}>Clear search</button>
        {:else if filter === 'All'}
          <img src="/inbox.webp" alt="" width="192" height="128" />
          <h2>No downloads yet</h2>
          <p>Paste a URL above to start your first download.</p>
        {:else}
          <Check size={32} />
          <h2>{filter === 'History' ? 'No download history' : 'No ' + filter.toLowerCase() + ' downloads'}</h2>
        {/if}
      </div>
    {/if}
  </section>
</main>

<footer>
  <span><FolderOpen size={16} /> Downloads / Downloader</span>
  <span>{active.length} active {#if speed > 0}<span class="speed"><ArrowDownToLine size={15} /> {bytes(speed)}/s</span>{/if}</span>
</footer>
