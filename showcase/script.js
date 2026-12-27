'use strict'

// Captured from the local ShiftQueue API after a controlled SIGKILL.
// Keep the original PostgreSQL precision for the 3.476 ms handoff.
const capture = {
  "job": {
    "id": "575f0e52-dfb9-481d-b8a8-c8e2fae5a43c",
    "tenant": "warehouse",
    "key": "probe-1",
    "payload": {
      "label": "Summarize dispatch latency",
      "duration_ms": 8500,
      "measurements_ms": [
        9,
        13,
        21,
        18,
        305
      ]
    },
    "state": "succeeded",
    "attempt": 2,
    "max_attempts": 3,
    "fence": 2,
    "worker": "",
    "lease_until": null,
    "available_at": "2026-12-27T23:30:50.961858Z",
    "created_at": "2026-12-27T23:30:44.816215Z",
    "updated_at": "2026-12-27T23:30:59.618757Z",
    "last_error": "",
    "result": {
      "label": "Summarize dispatch latency",
      "attempt": 2,
      "summary": {
        "count": 5,
        "max_ms": 305,
        "min_ms": 9,
        "p95_ms": 305
      }
    }
  },
  "events": [
    {
      "id": 1,
      "job_id": "575f0e52-dfb9-481d-b8a8-c8e2fae5a43c",
      "kind": "enqueued",
      "at": "2026-12-27T23:30:44.818221Z",
      "worker": "",
      "fence": 0,
      "detail": ""
    },
    {
      "id": 2,
      "job_id": "575f0e52-dfb9-481d-b8a8-c8e2fae5a43c",
      "kind": "claimed",
      "at": "2026-12-27T23:30:44.963655Z",
      "worker": "worker-b",
      "fence": 1,
      "detail": ""
    },
    {
      "id": 3,
      "job_id": "575f0e52-dfb9-481d-b8a8-c8e2fae5a43c",
      "kind": "expired",
      "at": "2026-12-27T23:30:51.110597Z",
      "worker": "worker-b",
      "fence": 1,
      "detail": "lease expired"
    },
    {
      "id": 4,
      "job_id": "575f0e52-dfb9-481d-b8a8-c8e2fae5a43c",
      "kind": "claimed",
      "at": "2026-12-27T23:30:51.114073Z",
      "worker": "worker-a",
      "fence": 2,
      "detail": ""
    },
    {
      "id": 5,
      "job_id": "575f0e52-dfb9-481d-b8a8-c8e2fae5a43c",
      "kind": "succeeded",
      "at": "2026-12-27T23:30:59.619042Z",
      "worker": "worker-a",
      "fence": 2,
      "detail": ""
    }
  ]
}

const { job, events } = capture
const $ = selector => document.querySelector(selector)

// Epoch microseconds for this capture are within JavaScript's safe integer range.
function micros(timestamp) {
  const fraction = timestamp.split('.')[1]?.replace('Z', '') || ''
  return Date.parse(timestamp) * 1000 + Number(fraction.padEnd(6, '0').slice(3, 6))
}

const offsets = events.map(event => micros(event.at) - micros(events[0].at))
const seconds = microseconds => (microseconds / 1_000_000).toFixed(3)
const handoffMs = ((offsets[3] - offsets[2]) / 1000).toFixed(3)
const final = events.length - 1
const scale = Math.ceil(offsets[final] / 1_000_000)
const x = index => 100 * offsets[index] / (scale * 1_000_000)
const steps = [
  {
    name: 'Enqueued', short: 'Queue', state: 'Queued', tone: 'waiting',
    title: 'One job enters the queue',
    text: `Tenant ${job.tenant} submitted ${job.payload.measurements_ms.length} latency samples. The test worker simulates ${job.payload.duration_ms / 1000} seconds of processing per attempt. The job allows up to ${job.max_attempts} attempts.`,
  },
  {
    name: 'Claimed', short: 'Claim', state: 'Running', tone: 'b',
    title: 'Worker B claims the first lease',
    text: `The first claim arrives ${(offsets[1]/1000).toFixed(3)} ms after enqueue. PostgreSQL records worker-b as the owner and increments the fence to 1. The operator then kills this process. No timestamp marks that command in the journal.`,
  },
  {
    name: 'Expired', short: 'Expiry', state: 'Lease expired', tone: 'error',
    title: 'The queue finds an expired lease',
    text: `A poll records the expiry ${seconds(offsets[2]-offsets[1])} seconds after the first claim. That interval includes time after the process stopped. The job still has attempts available, so another worker can claim it.`,
  },
  {
    name: 'Reclaimed', short: 'Reclaim', state: 'Running', tone: 'a',
    title: 'Worker A takes over with fence 2',
    text: `The next claim follows the expiry entry by ${handoffMs} ms. The new owner starts attempt 2 under the same job ID. A completion carrying fence 1 would now fail the ownership check. This run contains no such write.`,
  },
  {
    name: 'Succeeded', short: 'Done', state: 'Succeeded', tone: 'a',
    title: 'The second attempt commits the result',
    text: `The second worker finishes ${seconds(offsets[4]-offsets[3])} seconds after its claim. The stored result reports a p95 of ${job.result.summary.p95_ms} ms across ${job.result.summary.count} sample dispatches. From enqueue to success the journal spans ${seconds(offsets[4])} seconds.`,
  },
]

$('#identity').textContent = `${job.tenant} / ${job.id.slice(0, 8)}`
$('#identity').title = job.id
$('#record-date').textContent = new Date(events[0].at).toLocaleDateString('en-GB', {
  day: 'numeric', month: 'short', year: 'numeric', timeZone: 'UTC',
})
$('#json').textContent = JSON.stringify(capture, null, 2)

for (let i = 0; i <= scale; i++) {
  const tick = document.createElement('span')
  tick.style.left = `${100 * i / scale}%`
  if (i % 3 === 0) tick.textContent = i + 's'
  $('.ruler').append(tick)
}

for (const lane of document.querySelectorAll('.lane')) {
  const bar = lane.querySelector('.bar')
  const index = Number(bar.dataset.index)
  lane.style.setProperty('--begin', x(index) + '%')
  lane.style.setProperty('--end', x(index + 1) + '%')
  const label = document.createElement('b')
  label.textContent = 'Fence ' + events[index].fence
  const duration = document.createElement('span')
  duration.textContent = seconds(offsets[index + 1] - offsets[index]) + ' s'
  bar.append(label, duration)
  bar.title = `${events[index].worker} · ${label.textContent} · ${duration.textContent} between recorded events`
}
$('#handoff').style.left = x(2) + '%'

steps.forEach((step, index) => {
  const button = document.createElement('button')
  button.className = 'step ' + step.tone
  button.dataset.index = index
  button.setAttribute('aria-label', `Event ${index + 1}, ${step.name}, ${seconds(offsets[index])} seconds`)
  const n = document.createElement('span')
  n.className = 'number'
  n.textContent = '0' + (index + 1)
  const name = document.createElement('b')
  name.textContent = step.name
  const shortName = document.createElement('b')
  shortName.className = 'short-name'
  shortName.textContent = step.short
  const time = document.createElement('time')
  time.dateTime = events[index].at
  time.title = events[index].at
  time.textContent = '+' + seconds(offsets[index]) + ' s'
  button.append(n, name, shortName, time)
  $('#steps').append(button)
})

let index = final
let timer = null

function render() {
  const event = events[index]
  const step = steps[index]
  $('#status').className = step.tone
  $('#status').textContent = step.state
  $('#elapsed').textContent = '+' + seconds(offsets[index]) + ' s'
  $('#cursor').style.left = x(index) + '%'
  $('#cursor').className = step.tone
  $('#handoff').classList.toggle('future', index < 3)
  $('#event-title').textContent = step.title
  $('#explanation').textContent = step.text
  $('#stamp').textContent = event.at.slice(11, -1)
  $('#owner').textContent = event.worker || 'Unassigned'
  $('#fence').textContent = event.fence
  $('#step').textContent = `${index + 1} / ${events.length}`
  $('#previous').disabled = index === 0
  $('#next').disabled = index === final
  $('#play span').textContent = timer !== null ? 'Pause' : index === final ? 'Replay' : 'Play'
  $('#play-icon').toggleAttribute('hidden', timer !== null)
  $('#pause-icon').toggleAttribute('hidden', timer === null)
  for (const button of document.querySelectorAll('[data-index]')) {
    const value = Number(button.dataset.index)
    button.classList.toggle('future', value > index)
    button.classList.toggle('playing', timer !== null && value === index)
    if (value === index) button.setAttribute('aria-current', 'step')
    else button.removeAttribute('aria-current')
  }
  $('.end-label').classList.toggle('future', index < 2)
}

function stop() {
  clearInterval(timer)
  timer = null
}

function choose(next) {
  stop()
  index = Math.max(0, Math.min(final, next))
  render()
}

// Hold each journal entry equally long. A wall-clock replay would hide the
// expiry and subsequent claim within a single display frame.
function play() {
  if (timer !== null) stop()
  else {
    if (index === final) index = 0
    timer = setInterval(() => {
      index++
      if (index === final) stop()
      render()
    }, 4000)
  }
  render()
}

$('#play').addEventListener('click', play)
$('#previous').addEventListener('click', () => choose(index - 1))
$('#next').addEventListener('click', () => choose(index + 1))
document.querySelectorAll('[data-index]').forEach(button => {
  button.addEventListener('click', () => choose(Number(button.dataset.index)))
})
document.addEventListener('keydown', event => {
  if (event.metaKey || event.ctrlKey || event.altKey || event.target.closest('details')) return
  if (!['ArrowLeft', 'ArrowRight'].includes(event.key)) return
  event.preventDefault()
  choose(index + (event.key === 'ArrowLeft' ? -1 : 1))
  if (event.target.matches('.step')) $('#steps').children[index].focus()
})
document.addEventListener('visibilitychange', () => {
  if (document.hidden && timer !== null) choose(index)
})
render()
