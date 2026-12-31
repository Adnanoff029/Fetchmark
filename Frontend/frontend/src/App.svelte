<script lang="ts">
  import { onMount, tick } from 'svelte'
  import { Clipboard } from '@wailsio/runtime'
  import { ArrowDownToLine, Check, Files, FolderOpen, Hash, Link2, LoaderCircle, Moon, Search, Sun, X } from '@lucide/svelte'
  import { cubicOut } from 'svelte/easing'
  import { prefersReducedMotion } from 'svelte/motion'
  import { slide } from 'svelte/transition'
  import logo from '../../build/linux/icons/128x128.png'
  import { Downloads } from '../bindings/github.com/Adnanoff029/Downloader/desktop'
  import DownloadRow from './DownloadRow.svelte'
  import { DownloadList, message } from './downloads.svelte'
  import { bytes } from './format'
  import './style.css'

  const list = new DownloadList()
  const filters = ['All', 'Active', 'Paused', 'History']
  const systemTheme = window.matchMedia('(prefers-color-scheme: dark)')
  let theme = $state<string | null>(null)
  let systemDark = $state(systemTheme.matches)
  let dark = $derived(theme ? theme === 'dark' : systemDark)
  let themeLabel = $derived(dark ? 'Switch to light theme' : 'Switch to dark theme')
  let expand = $derived({ duration: prefersReducedMotion.current ? 0 : 230, easing: cubicOut })
  let filter = $state('All')
  let query = $state('')
  let url = $state('')
  let filename = $state('')
  let checksum = $state('')
  let showChecksum = $state(false)
  let submitting = $state(false)
  let pasting = $state(false)
  let formError = $state('')
  let folderError = $state('')
  let alert = $derived(formError && formError !== list.error ? formError : folderError)
  let urlInput: HTMLInputElement
  let checksumInput = $state<HTMLInputElement>()
  let searchInput: HTMLInputElement

  let visible = $derived(list.rows.filter(row =>
    (filter === 'All' || row.group === filter) &&
    row.job.destination.toLowerCase().includes(query.trim().toLowerCase())
  ))
  let active = $derived(list.rows.filter(row => row.group === 'Active'))
  let speed = $derived(active.reduce((sum, row) => sum + Math.max(0, row.progress?.bytesPerSecond ?? 0), 0))

  onMount(() => {
    urlInput.focus()
    try {
      const saved = localStorage.getItem('fetchmark.theme')
      if (saved === 'light' || saved === 'dark') theme = saved
    } catch {
      // The system theme still works when the webview blocks storage.
    }
    const updateTheme = () => systemDark = systemTheme.matches
    systemTheme.addEventListener('change', updateTheme)
    const disconnect = list.connect()
    return () => {
      systemTheme.removeEventListener('change', updateTheme)
      disconnect()
    }
  })

  function toggleTheme() {
    theme = dark ? 'light' : 'dark'
    try {
      localStorage.setItem('fetchmark.theme', theme)
    } catch {
      // Keep the selection for this session.
    }
  }

  $effect(() => {
    document.documentElement.dataset.theme = dark ? 'dark' : 'light'
  })

  function changeURL(value: string) {
    url = value
    formError = ''
    filename = ''
  }

  function pasteURL(text: string) {
    urlInput.focus()
    const value = text.trim()
    if (value) changeURL(value)
    else formError = 'Copy a download URL first.'
  }

  async function pasteFromClipboard() {
    pasting = true
    try {
      const text = await Clipboard.Text()
      if (!url && !submitting) pasteURL(text)
    } catch {
      formError = 'Couldn’t read the clipboard. Paste directly into the URL field.'
      urlInput.focus()
    } finally {
      pasting = false
    }
  }

  function handlePaste(event: ClipboardEvent) {
    // Let editable fields handle their own selection and insertion.
    if (event.target instanceof HTMLInputElement || submitting || url || !event.clipboardData) return
    event.preventDefault()
    pasteURL(event.clipboardData.getData('text/plain'))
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

<svelte:window onkeydown={shortcut} onpaste={handlePaste} />

<header>
  <h1><img src={logo} alt="" width="40" height="40" />Fetchmark</h1>
  <div class="tools">
    <button class="icon-button theme" onclick={toggleTheme} title={themeLabel} aria-label={themeLabel}>
      {#key dark}
        <span>{#if dark}<Sun size={19} />{:else}<Moon size={19} />{/if}</span>
      {/key}
    </button>
    <button class="folder" onclick={openFolder} title="Open download folder">
      <FolderOpen size={18} /> Open folder
    </button>
  </div>
</header>

<main>
  <form onsubmit={submit} novalidate>
    <div class={['entry', { filled: url.trim() }]}>
      <label class="field">
        <Link2 size={20} />
        <input bind:this={urlInput} type="url" placeholder="Paste a download URL" aria-label="Download URL"
          spellcheck="false" autocomplete="off" required disabled={submitting}
          value={url} oninput={event => changeURL(event.currentTarget.value)} />
        {#if url}
          <button type="button" class="icon-button" aria-label="Clear URL" disabled={submitting} onclick={reset}>
            <X size={16} />
          </button>
        {/if}
      </label>
      {#if !url}
        <button type="button" class="paste" disabled={pasting || submitting} onclick={pasteFromClipboard}>
          Paste
        </button>
      {/if}
      <button class="primary" type="submit" disabled={submitting || !url.trim()}>
        {#if submitting}<LoaderCircle class="spin" size={18} />{:else}<ArrowDownToLine size={18} />{/if}
        Download
      </button>
    </div>
    {#if url.trim()}
      <div class="options" transition:slide={expand}>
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
        <label class="field digest" transition:slide={expand}>
          <span>SHA-256</span>
          <input bind:this={checksumInput} bind:value={checksum} spellcheck="false" autocomplete="off"
            placeholder="64 hexadecimal characters" disabled={submitting} />
        </label>
      {/if}
    {/if}
    {#if alert}
      <div class="error" role="alert">{alert}</div>
    {/if}
  </form>

  <div class="toolbar">
    <nav aria-label="Filter downloads" style:--selected={filters.indexOf(filter)}>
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
    {#if list.loading}
      <div class="empty" role="status"><LoaderCircle class="spin" size={24} /></div>
    {:else if list.error}
      <div class="empty" role="alert">
        <h2>Couldn’t open downloads</h2>
        <p>{list.error}</p>
        <button class="checksum" disabled={submitting} onclick={() => {
          formError = ''
          void list.load()
        }}>Try again</button>
      </div>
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
          <img src="/inbox.webp" alt="" width="216" height="144" />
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
  <span><Files size={16} /> {visible.length} {visible.length === 1 ? 'file' : 'files'}</span>
  <span>
    <i class={{ busy: active.length > 0 }}></i>{active.length} active
    {#if speed > 0}<span class="speed"><ArrowDownToLine size={15} /> {bytes(speed)}/s</span>{/if}
  </span>
</footer>
