'use strict'

const $ = selector => document.querySelector(selector)
const labels = { all: 'All jobs', queued: 'Queued', running: 'Running', succeeded: 'Succeeded', dead: 'Dead letter' }
const eventLabels = {
  enqueued: 'Enqueued', claimed: 'Lease claimed', expired: 'Lease expired',
  failed: 'Attempt failed', succeeded: 'Succeeded', dead: 'Dead-lettered', replayed: 'Replayed',
}
const svgNS = 'http://www.w3.org/2000/svg'
const mobile = matchMedia('(max-width: 960px)')
const pageLimit = 200
const refreshMs = 2000
const tenants = new Set()
const view = {
  jobs: [], counts: null, tenant: '', status: 'all', query: '', selected: null,
  pinned: false, live: true, offline: false, lastRead: null,
}

function el(tag, className, text) {
  const node = document.createElement(tag)
  if (className) node.className = className
  if (text !== undefined) node.textContent = text
  return node
}

function icon(name) {
  const svg = document.createElementNS(svgNS, 'svg')
  const use = document.createElementNS(svgNS, 'use')
  svg.setAttribute('aria-hidden', 'true')
  use.setAttribute('href', '#' + name)
  svg.append(use)
  return svg
}

function write(node, value) {
  if (node.textContent !== String(value)) node.textContent = value
}

function message(node, text) {
  node.hidden = !text
  write(node, text)
}

let noticeTimer
function notify(text) {
  clearTimeout(noticeTimer)
  const holder = $('#new-dialog').open ? $('#new-dialog') : $('#mobile-detail').open ? $('#mobile-detail') : document.body
  holder.append($('#notice'))
  message($('#notice'), text)
  noticeTimer = setTimeout(() => { $('#notice').hidden = true }, 3800)
}

const clock = new Intl.DateTimeFormat('en-GB', {
  hour: '2-digit', minute: '2-digit', second: '2-digit', timeZone: 'UTC',
})
const formatNumber = new Intl.NumberFormat('en-US')
const utc = date => clock.format(new Date(date))
const fullTime = date => new Date(date).toISOString().replace('T', ' ').replace('Z', ' UTC')
function relative(date) {
  const seconds = Math.max(0, Math.floor((Date.now() - new Date(date)) / 1000))
  if (seconds < 60) return seconds + 's ago'
  if (seconds < 3600) return Math.floor(seconds / 60) + 'm ago'
  if (seconds < 86400) return Math.floor(seconds / 3600) + 'h ago'
  return Math.floor(seconds / 86400) + 'd ago'
}

function jobName(job) {
  return typeof job.payload?.label === 'string' && job.payload.label.trim()
    ? job.payload.label : job.key
}

// All actions use the same origin. An interrupted POST may already have committed,
// so the form and sample runner keep the original idempotency key on errors.
async function request(path, { body, signal } = {}) {
  const controller = new AbortController()
  const cancel = () => controller.abort()
  const timer = setTimeout(cancel, 8000)
  signal?.addEventListener('abort', cancel, { once: true })
  try {
    const options = { signal: controller.signal, cache: 'no-store' }
    if (body !== undefined) {
      options.method = 'POST'
      options.headers = { 'Content-Type': 'application/json' }
      options.body = JSON.stringify(body)
    }
    const response = await fetch(path, options)
    const data = await response.json().catch(() => null)
    if (!response.ok) {
      const problem = new Error(data?.error || `Request failed (HTTP ${response.status})`)
      problem.status = response.status
      throw problem
    }
    if (data === null) throw new Error('The API returned an empty response.')
    return { data, status: response.status }
  } catch (error) {
    if (controller.signal.aborted && !signal?.aborted) throw new Error('The request timed out.')
    if (error instanceof TypeError) throw new Error('Cannot connect to the API.')
    throw error
  } finally {
    signal?.removeEventListener('abort', cancel)
    clearTimeout(timer)
  }
}

const read = async (path, signal) => (await request(path, { signal })).data
const jobPath = id => '/api/jobs/' + encodeURIComponent(id)

// Global counts always cover every tenant. Filters affect only the list.
for (const [state, label] of Object.entries(labels)) {
  const button = el('button', 'total')
  button.dataset.state = state
  button.title = `Filter recent jobs · ${label}`
  const heading = el('span')
  heading.append(icon(state), label)
  button.append(heading, el('strong', '', '—'))
  button.addEventListener('click', () => {
    view.status = state === view.status ? 'all' : state
    view.pinned = false
    renderTotals()
    renderList()
  })
  $('#totals').append(button)
}

function renderTotals() {
  const total = Object.values(view.counts || {}).reduce((a, b) => a + b, 0)
  const segments = []
  let left = 0
  for (const button of $('#totals').children) {
    const state = button.dataset.state
    button.setAttribute('aria-pressed', state === view.status)
    if (!view.counts) continue
    const count = state === 'all' ? total : (view.counts[state] || 0)
    write(button.querySelector('strong'), formatNumber.format(count))
    if (state === 'all' || !count) continue
    const width = 1000 * count / total
    const segment = document.createElementNS(svgNS, 'rect')
    segment.dataset.state = state
    segment.setAttribute('x', left)
    segment.setAttribute('width', width)
    segment.setAttribute('height', '5')
    segments.push(segment)
    left += width
  }
  $('#distribution').replaceChildren(...segments)
}

function rememberTenants(names) {
  const size = tenants.size
  names.forEach(name => tenants.add(name))
  if (size === tenants.size) return
  const options = [...tenants].sort()
  $('#tenants').replaceChildren(...options.map(name => new Option(name, name)))
  $('#tenant').replaceChildren(
    new Option('All tenants', ''),
    ...options.map(name => new Option(name, name)),
    new Option('Enter tenant…', '*'),
  )
  $('#tenant').value = view.tenant
}

function badge(node, job) {
  const retry = job.state === 'queued' && job.attempt > 0
  const label = retry ? 'Retrying' : labels[job.state]
  if (node.dataset.state === job.state && node.textContent === label) return
  node.className = 'badge'
  node.dataset.state = job.state
  node.replaceChildren(icon(job.state), label)
}

function createRow(job) {
  const row = el('tr')
  row.dataset.id = job.id
  const first = row.insertCell()
  const button = el('button', 'select-job')
  button.append(el('strong'), el('small'))
  first.append(button)
  row.insertCell().append(el('span', 'badge'))
  const attempts = row.insertCell()
  attempts.append(el('span', 'counter'), el('span', 'attempt-meter'))
  row.insertCell().append(el('time'))
  row.insertCell().append(icon('arrow'))
  return row
}

function updateRow(row, job) {
  const button = row.querySelector('button')
  const active = job.id === view.selected?.id
  row.classList.toggle('selected', active)
  button.setAttribute('aria-pressed', active)
  button.title = jobName(job)
  write(button.querySelector('strong'), jobName(job))
  write(button.querySelector('small'), `${job.tenant} · ${job.id.slice(0, 8)}`)
  badge(row.querySelector('.badge'), job)
  const count = `${job.attempt} / ${job.max_attempts}`
  if (row.querySelector('.counter').textContent !== count || row.dataset.state !== job.state) {
    row.dataset.state = job.state
    write(row.querySelector('.counter'), count)
    const bars = []
    for (let i = 0; i < job.max_attempts; i++) {
      bars.push(el('i', i >= job.attempt ? '' : i + 1 === job.attempt ? 'latest' : 'previous'))
    }
    row.querySelector('.attempt-meter').replaceChildren(...bars)
  }
  const time = row.querySelector('time')
  time.dateTime = job.created_at
  time.title = fullTime(job.created_at)
  write(time, relative(job.created_at))
}

function matches(job) {
  if (view.status !== 'all' && job.state !== view.status) return false
  if (!view.query) return true
  return [jobName(job), job.tenant, job.worker, job.id, job.key]
    .some(value => value?.toLowerCase().includes(view.query))
}

function renderList() {
  const visible = view.jobs.filter(matches)
  const current = view.selected && visible.find(job => job.id === view.selected.id)
  if (current) {
    view.selected = current
    renderDetails(current)
  } else if (!view.pinned && !$('#mobile-detail').open) {
    select(visible[0] || null)
  }
  const filtering = view.tenant || view.query || view.status !== 'all'
  $('#active-filters').hidden = !filtering
  const filters = [view.tenant, view.status !== 'all' && labels[view.status], view.query && `“${view.query}”`]
  write($('#filter-description'), filters.filter(Boolean).join(' · '))
  write($('#row-count'), view.counts ? visible.length : '—')
  $('#table-wrap').hidden = !visible.length
  const empty = $('#list-empty')
  empty.hidden = !!visible.length
  if (!visible.length) {
    const noData = !view.counts
    const title = noData ? (view.offline ? 'Waiting for ShiftQueue' : 'Loading jobs…')
      : filtering ? 'No matching jobs' : 'The queue is empty'
    const hint = noData ? (view.offline ? 'Check that the API is running, then refresh.' : '')
      : filtering ? 'Try another tenant, state or search term. Filters apply to the latest 200 jobs.'
        : 'Enqueue your first job or run a sample with nine simulated tasks across three tenants.'
    write(empty.querySelector('h3'), title)
    write(empty.querySelector('p'), hint)
  }
  message($('#scope'), view.jobs.length === pageLimit ? 'Showing matches within the newest 200 jobs. Select a tenant to narrow the source.' : '')

  // Reuse existing rows so polling preserves the keyboard cursor and scroll.
  const body = $('#job-rows')
  const old = new Map([...body.children].map(row => [row.dataset.id, row]))
  visible.forEach((job, index) => {
    const row = old.get(job.id) ?? createRow(job)
    old.delete(job.id)
    updateRow(row, job)
    if (body.children[index] !== row) body.insertBefore(row, body.children[index] || null)
  })
  for (const row of old.values()) row.remove()
}

let eventRequest
let lastEvents = ''
let detailRevision = 0

function select(job) {
  if (job?.id === view.selected?.id) return
  eventRequest?.abort()
  detailRevision++
  view.selected = job
  lastEvents = ''
  $('#events').replaceChildren()
  message($('#event-placeholder'), 'Loading events…')
  $('#data').open = false
  $('#inspector').scrollTop = 0
  $('#detail-empty').hidden = !!job
  $('#selected-job').hidden = !job
  message($('#detail-error'), '')
  if (job) {
    renderDetails(job)
    loadEvents(job.id)
  }
}

function inspect(job) {
  view.pinned = false
  select(job)
  renderList()
  if (mobile.matches && !$('#mobile-detail').open) $('#mobile-detail').showModal()
}

function renderDetails(job) {
  write($('#detail-label'), jobName(job))
  badge($('#detail-state'), job)
  write($('#detail-id'), job.id)
  write($('#detail-worker'), job.worker || '—')
  write($('#detail-tenant'), job.tenant)
  write($('#detail-fence'), job.fence)
  write($('#detail-attempt'), `${job.attempt} / ${job.max_attempts}`)
  const schedule = $('#schedule')
  schedule.hidden = !['queued', 'running'].includes(job.state)
  let eta = 'Ready for a worker'
  if (job.state === 'running' && job.lease_until) eta = 'Lease until ' + utc(job.lease_until) + ' UTC'
  else if (new Date(job.available_at) > new Date()) eta = 'Available at ' + utc(job.available_at) + ' UTC'
  write(schedule.querySelector('span'), eta)
  $('#last-error').hidden = !job.last_error
  write($('#last-error p'), job.last_error || '')
  $('#dead-actions').hidden = job.state !== 'dead'
  $('#repeat-failure').hidden = !(job.payload?.fail_until >= job.max_attempts)
  write($('#job-key'), job.key)
  write($('#payload'), JSON.stringify(job.payload, null, 2))
  write($('#result'), job.result == null ? 'No result recorded' : JSON.stringify(job.result, null, 2))
}

function renderEvent(event) {
  const li = el('li', 'event')
  li.dataset.kind = event.kind
  const main = el('div', 'event-info')
  const timestamp = el('time', '', utc(event.at))
  timestamp.dateTime = event.at
  timestamp.title = fullTime(event.at)
  main.append(el('strong', '', eventLabels[event.kind] || event.kind), timestamp)
  const metadata = el('div', 'event-meta')
  if (event.worker) metadata.append(el('span', '', event.worker))
  metadata.append(el('span', '', 'Fence ' + event.fence))
  li.append(main, metadata)
  if (event.detail) li.append(el('p', '', event.detail))
  return li
}

async function loadEvents(id) {
  eventRequest?.abort()
  const controller = new AbortController()
  eventRequest = controller
  try {
    const result = await read(jobPath(id) + '/events', controller.signal)
    if (controller.signal.aborted || id !== view.selected?.id) return
    const events = result.events || []
    const fingerprint = JSON.stringify(events)
    if (fingerprint !== lastEvents) {
      $('#events').replaceChildren(...events.reverse().map(renderEvent))
      lastEvents = fingerprint
    }
    message($('#event-placeholder'), events.length ? '' : 'No events recorded yet.')
  } catch (error) {
    if (!controller.signal.aborted) message($('#event-placeholder'), 'History unavailable. ' + error.message)
  } finally {
    if (eventRequest === controller) eventRequest = null
  }
}

let refreshTimer
let listRequest

function renderConnection() {
  const status = view.offline ? 'Offline' : !view.live ? 'Paused' : view.counts ? 'Live' : 'Connecting'
  $('#connection').dataset.status = status
  write($('#sync-text'), status)
  const label = view.live ? 'Pause live updates' : 'Resume live updates'
  const pause = $('#pause-poll')
  pause.title = label
  pause.setAttribute('aria-label', label)
  pause.querySelector('use').setAttribute('href', view.live ? '#pause' : '#play')
  if (view.lastRead) write($('#last-update'), 'Updated ' + utc(view.lastRead) + ' UTC')
}

function scheduleRefresh() {
  clearTimeout(refreshTimer)
  if (view.live && !document.hidden) refreshTimer = setTimeout(refresh, refreshMs)
}

async function refresh() {
  clearTimeout(refreshTimer)
  listRequest?.abort()
  const controller = new AbortController()
  listRequest = controller
  $('#refresh').classList.add('busy')
  const params = new URLSearchParams({ limit: pageLimit, tenant: view.tenant })
  try {
    const [counts, result] = await Promise.all([
      read('/api/counts', controller.signal),
      read('/api/jobs?' + params, controller.signal),
    ])
    if (controller.signal.aborted) return
    view.counts = counts
    view.jobs = result.jobs || []
    view.lastRead = new Date()
    view.offline = false
    message($('#sync-error'), '')
    rememberTenants(view.jobs.map(job => job.tenant))
    renderTotals()
    renderList()
    const selected = view.selected
    if (selected && !view.jobs.some(job => job.id === selected.id)) {
      // A duplicate enqueue or a replay can select a job older than the list window.
      const fresh = await read(jobPath(selected.id), controller.signal)
      if (!controller.signal.aborted && view.selected?.id === fresh.id) {
        view.selected = fresh
        renderDetails(fresh)
      }
    }
    if (view.selected && !eventRequest && !controller.signal.aborted) loadEvents(view.selected.id)
  } catch (error) {
    if (controller.signal.aborted) return
    view.offline = true
    message($('#sync-error'), error.message + (view.lastRead ? ' Displaying the last available snapshot.' : ''))
    if (!view.counts) renderList()
  } finally {
    if (controller === listRequest) {
      listRequest = null
      $('#refresh').classList.remove('busy')
      renderConnection()
      scheduleRefresh()
    }
  }
}

function setTenant(value) {
  if (value) rememberTenants([value])
  view.tenant = value
  $('#tenant').value = value
  view.pinned = false
  view.jobs = []
  renderList()
  refresh()
}

function resetFilters() {
  view.query = ''
  view.status = 'all'
  view.pinned = false
  $('#query').value = ''
  renderTotals()
  if (view.tenant) setTenant('')
  else renderList()
}

function showSubmitted(job, allTenants = false) {
  view.status = 'all'
  view.query = ''
  $('#query').value = ''
  if (allTenants || (view.tenant && view.tenant !== job.tenant)) {
    view.tenant = ''
    $('#tenant').value = ''
  }
  view.pinned = true
  select(job)
  view.selected = job
  renderDetails(job)
  if (!allTenants && mobile.matches && !$('#mobile-detail').open) $('#mobile-detail').showModal()
  refresh()
}

function makeKey() {
  const bytes = crypto.getRandomValues(new Uint8Array(12))
  return 'job-' + [...bytes].map(value => value.toString(16).padStart(2, '0')).join('')
}

const newDialog = $('#new-dialog')
const form = $('#new-form')
const field = name => form.elements.namedItem(name)

function explainAttempts() {
  const attempts = field('max_attempts').valueAsNumber
  const failures = field('fail_until').valueAsNumber
  const exhausted = failures >= attempts
  const hint = $('#attempt-note')
  hint.classList.toggle('caution', exhausted)
  write(hint, exhausted
    ? 'This job will run out of attempts and enter the dead-letter queue.'
    : 'Fail first simulates a failure on the first N attempts. Set it to 0 for a successful run.')
}

function openForm(template) {
  const payload = template?.payload
  field('label').value = typeof payload?.label === 'string' ? payload.label : ''
  field('label').setCustomValidity('')
  field('tenant').value = template?.tenant || view.tenant || 'atlas'
  field('key').value = makeKey()
  field('duration_ms').value = payload?.duration_ms ?? 1200
  field('max_attempts').value = template?.max_attempts ?? 3
  field('fail_until').value = payload?.fail_until ?? 0
  message(form.querySelector('.error'), '')
  explainAttempts()
  newDialog.showModal()
  field('label').focus()
}

form.addEventListener('input', () => {
  field('label').setCustomValidity('')
  explainAttempts()
})

form.addEventListener('submit', async event => {
  event.preventDefault()
  const label = field('label').value.trim()
  if (!label) {
    field('label').setCustomValidity('Enter a job label.')
    field('label').reportValidity()
    return
  }
  if (form.getAttribute('aria-busy') === 'true') return
  const body = {
    tenant: field('tenant').value,
    key: field('key').value,
    payload: {
      label,
      duration_ms: field('duration_ms').valueAsNumber,
      fail_until: field('fail_until').valueAsNumber,
    },
    max_attempts: field('max_attempts').valueAsNumber,
  }
  const submit = form.querySelector('[type=submit]')
  form.setAttribute('aria-busy', 'true')
  for (const element of form.elements) element.disabled = true
  write(submit, 'Enqueuing…')
  message(form.querySelector('.error'), '')
  try {
    const { data, status } = await request('/api/jobs', { body })
    newDialog.close()
    message($('#action-error'), '')
    showSubmitted(data)
    notify(status === 200 ? 'Existing job retrieved. No duplicate was created.' : 'Job enqueued.')
  } catch (error) {
    const reason = error.status === 409 ? 'This key belongs to a different job. Choose a new key.' : error.message
    message(form.querySelector('.error'), reason)
  } finally {
    for (const element of form.elements) element.disabled = false
    write(submit, 'Enqueue job')
    form.removeAttribute('aria-busy')
  }
})

newDialog.addEventListener('cancel', event => {
  if (form.getAttribute('aria-busy') === 'true') event.preventDefault()
})

// These are actual enqueue requests, initiated only by an explicit user action.
// One task deliberately runs out of attempts so replay can be explored.
function exampleInputs() {
  const batch = [
    ['atlas', 'Generate invoice', 2100, 0, 3],
    ['beacon', 'Resize product photos', 3500, 0, 3],
    ['cobalt', 'Build weekly digest', 1800, 1, 3],
    ['atlas', 'Refresh search index', 4200, 1, 3],
    ['beacon', 'Reconcile stock', 1950, 0, 3],
    ['cobalt', 'Sync catalog', 2300, 2, 3],
    ['atlas', 'Prepare payout report', 3100, 0, 3],
    ['cobalt', 'Archive receipts', 1700, 0, 3],
    ['beacon', 'Deliver webhook', 1600, 2, 2],
  ]
  return batch.map(([tenant, label, duration_ms, fail_until, max_attempts]) => ({
    tenant, key: makeKey(), payload: { label, duration_ms, fail_until }, max_attempts,
  }))
}

let pendingSample = []
$('#sample').addEventListener('click', async () => {
  const sample = $('#sample')
  if (sample.disabled) return
  sample.disabled = true
  message($('#action-error'), '')
  if (!pendingSample.length) pendingSample = exampleInputs()
  let job
  try {
    while (pendingSample.length) {
      write(sample.querySelector('span'), `Sending ${pendingSample.length}…`)
      const response = await request('/api/jobs', { body: pendingSample[0] })
      job = response.data
      pendingSample.shift()
    }
    showSubmitted(job, true)
    notify('Sample submitted · 9 jobs across 3 tenants.')
  } catch (error) {
    message($('#action-error'), `${error.message} Resume the sample to retry ${pendingSample.length} unconfirmed jobs with their original keys.`)
    refresh()
  } finally {
    sample.disabled = false
    write(sample.querySelector('span'), pendingSample.length ? 'Resume sample' : 'Run sample')
  }
})

$('#replay-job').addEventListener('click', async event => {
  const button = event.currentTarget
  const job = view.selected
  if (!job || job.state !== 'dead' || button.disabled) return
  const revision = detailRevision
  button.disabled = true
  message($('#detail-error'), '')
  try {
    const { data } = await request(jobPath(job.id) + '/replay', { body: {} })
    if (revision === detailRevision) showSubmitted(data)
    else refresh()
    notify('Replay accepted. Attempts reset and fence retained.')
  } catch (error) {
    const reason = error.status === 409 ? 'This job is no longer in the dead-letter queue.' : error.message
    message(revision === detailRevision ? $('#detail-error') : $('#action-error'), reason)
    refresh()
  } finally {
    button.disabled = false
  }
})

$('#copy-id').addEventListener('click', async () => {
  const id = view.selected?.id
  if (!id) return
  try {
    await navigator.clipboard.writeText(id)
    notify('Job ID copied.')
  } catch {
    const range = document.createRange()
    range.selectNodeContents($('#detail-id'))
    const selection = getSelection()
    selection.removeAllRanges()
    selection.addRange(range)
    notify('Job ID selected. Use your copy shortcut.')
  }
})

function moveInspector() {
  const dialog = $('#mobile-detail')
  if (!mobile.matches && dialog.open) dialog.close()
  const target = mobile.matches ? dialog : $('#dock')
  target.prepend($('#inspector'))
}
mobile.addEventListener('change', moveInspector)
moveInspector()

for (const button of document.querySelectorAll('.dismiss, .close-details')) {
  button.addEventListener('click', () => button.closest('dialog')?.close())
}
$('#mobile-detail').addEventListener('close', renderList)
$('#new-job').addEventListener('click', () => openForm())
$('#use-template').addEventListener('click', () => openForm(view.selected))
$('#refresh').addEventListener('click', () => refresh())
$('#pause-poll').addEventListener('click', () => {
  view.live = !view.live
  renderConnection()
  if (view.live) refresh()
  else clearTimeout(refreshTimer)
})
$('#query').addEventListener('input', event => {
  view.query = event.target.value.trim().toLowerCase()
  view.pinned = false
  renderList()
})
$('#tenant').addEventListener('change', event => {
  if (event.target.value !== '*') {
    setTenant(event.target.value)
    return
  }
  event.target.value = view.tenant
  const input = $('#tenant-form input')
  input.value = view.tenant
  $('#tenant-dialog').showModal()
  input.focus()
})
$('#tenant-form').addEventListener('submit', event => {
  event.preventDefault()
  setTenant($('#tenant-form input').value)
  $('#tenant-dialog').close()
})
$('#reset').addEventListener('click', resetFilters)
$('#job-rows').addEventListener('click', event => {
  const id = event.target.closest('tr')?.dataset.id
  const job = view.jobs.find(item => item.id === id)
  if (job) inspect(job)
})
$('#job-rows').addEventListener('keydown', event => {
  if (!['ArrowUp', 'ArrowDown'].includes(event.key)) return
  const row = event.target.closest('tr')
  const next = event.key === 'ArrowDown' ? row.nextElementSibling : row.previousElementSibling
  event.preventDefault()
  next?.querySelector('button').focus()
})
document.addEventListener('keydown', event => {
  if (event.key !== '/' || event.ctrlKey || event.altKey || event.metaKey) return
  if (document.querySelector('dialog[open]') || event.target.matches('input, select, textarea')) return
  event.preventDefault()
  $('#query').focus()
})
document.addEventListener('visibilitychange', () => {
  clearTimeout(refreshTimer)
  if (!document.hidden && view.live) refresh()
})

renderTotals()
refresh()
