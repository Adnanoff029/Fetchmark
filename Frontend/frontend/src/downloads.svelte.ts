import { Events } from '@wailsio/runtime'
import { JobDeleted, JobProgress, JobStatus, JobsRefresh } from '../bindings/events'
import { Downloads, type Job, type Progress } from '../bindings/github.com/Adnanoff029/Downloader/desktop'

export type Action = 'Pause' | 'Resume' | 'Cancel' | 'Retry' | 'Delete'
export type Change = Job | Progress | string

export function message(error: unknown) {
  return error instanceof Error ? error.message : String(error)
}

export class Row {
  job = $state.raw<Job>()!
  progress = $state.raw<Progress | null>(null)
  pending = $state(false)
  error = $state('')
  group = $derived(
    this.job.status === 'paused' ? 'Paused' :
    ['completed', 'canceled', 'failed'].includes(this.job.status) ? 'History' : 'Active'
  )

  constructor(job: Job) {
    this.job = job
  }

  update(job: Job) {
    this.job = job
    if (job.status !== 'downloading') this.progress = null
  }
}

export class DownloadList {
  rows = $state.raw<Row[]>([])
  loading = $state(true)
  error = $state('')
  private buffered: Change[] = []
  private snapshot = 0
  private reads = new Map<string, number>()
  private counter = 0

  connect() {
    const listeners = [
      Events.On(JobStatus, event => this.receive(event.data)),
      Events.On(JobProgress, event => this.receive(event.data)),
      Events.On(JobDeleted, event => this.receive(event.data)),
      Events.On(JobsRefresh, () => this.load()),
    ]
    void this.load()
    return () => {
      listeners.forEach(off => off())
      this.snapshot++
      this.reads.clear()
    }
  }

  async load() {
    const request = ++this.snapshot
    this.loading = true
    this.reads.clear()
    this.buffered = []
    try {
      if (this.error) await Downloads.RetryStartup()
      const jobs = await Downloads.List()
      if (request !== this.snapshot) return
      this.rows = (jobs ?? []).map(job => new Row(job))
      this.error = ''
    } catch (error) {
      if (request === this.snapshot) this.error = message(error)
    } finally {
      if (request === this.snapshot) {
        this.loading = false
        const affected = new Set<string>()
        for (const change of this.buffered) {
          this.apply(change)
          if (typeof change === 'string') affected.delete(change)
          else affected.add(change.id)
        }
        this.buffered = []
        for (const id of affected) void this.refresh(id)
      }
    }
  }

  private receive(change: Change) {
    if (this.loading) this.buffered.push(change)
    else this.apply(change)
  }

  private apply(change: Change) {
    if (typeof change === 'string') {
      this.reads.delete(change)
      this.rows = this.rows.filter(row => row.job.id !== change)
      return
    }
    const row = this.rows.find(row => row.job.id === change.id)
    if ('destination' in change) {
      this.reads.delete(change.id)
      if (row) row.update(change)
      else this.rows = [new Row(change), ...this.rows]
    } else if (row?.job.status === 'downloading') {
      this.reads.delete(change.id)
      row.progress = change
    }
  }

  private async refresh(id: string) {
    const request = ++this.counter
    this.reads.set(id, request)
    try {
      const job = await Downloads.Get(id)
      if (this.reads.get(id) === request) this.receive(job)
    } catch {
      if (this.reads.get(id) === request) await this.load()
    } finally {
      if (this.reads.get(id) === request) this.reads.delete(id)
    }
  }

  async add(url: string, destination: string, digest: string | null) {
    if (this.error) {
      await this.load()
      if (this.error) throw new Error(this.error)
    }
    const job = await Downloads.Add(url, destination, digest)
    // The status event can arrive before the Add response.
    if (!this.rows.some(row => row.job.id === job.id)) await this.refresh(job.id)
  }

  async act(row: Row, action: Action) {
    if (row.pending) return
    row.pending = true
    row.error = ''
    try {
      await Downloads[action](row.job.id)
      if (action === 'Delete') this.receive(row.job.id)
    } catch (error) {
      row.error = message(error)
    } finally {
      if (action !== 'Delete' || row.error) await this.refresh(row.job.id)
      row.pending = false
    }
  }
}
