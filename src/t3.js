import { DatabaseSync, backup } from 'node:sqlite'
import { existsSync, mkdtempSync } from 'node:fs'
import { basename, join } from 'node:path'
import { randomUUID } from 'node:crypto'
import { targetStatus } from './activity.js'
import { canonical, locateProjects } from './projects.js'
import { reportSkipped } from './source.js'

const MIN_SCHEMA = 133 // T3 Code 0.1.15
const MAX_SCHEMA = 190 // T3 Code 0.1.18-nightly (migration 190); the 0.1.17 release is at 164
// The defaults of the T3 Code 0.1.15 to 0.1.17 releases, for sessions whose source names no
// model. T3 Code gives a thread without a selection its Codex default, so Codex needs no entry.
const DEFAULT_MODELS = { antigravity: 'antigravity-default', claudeAgent: 'claude-opus-5-5' }
const iso = time => new Date(time).toISOString()

function tzDateParts(timeZone, ms) {
  const fmt = new Intl.DateTimeFormat('en-US', {
    timeZone, hourCycle: 'h23',
    year: 'numeric', month: '2-digit', day: '2-digit',
    hour: '2-digit', minute: '2-digit', second: '2-digit',
    weekday: 'short'
  })
  const parts = Object.fromEntries(fmt.formatToParts(new Date(ms)).map(p => [p.type, p.value]))
  const weekDays = { Sun: 0, Mon: 1, Tue: 2, Wed: 3, Thu: 4, Fri: 5, Sat: 6 }
  return {
    year: Number(parts.year), month: Number(parts.month), day: Number(parts.day),
    hour: Number(parts.hour) % 24, minute: Number(parts.minute), second: Number(parts.second),
    weekDay: weekDays[parts.weekday]
  }
}

function tzOffsetMs(timeZone, ms) {
  const p = tzDateParts(timeZone, ms)
  const asUtc = Date.UTC(p.year, p.month - 1, p.day, p.hour, p.minute, p.second)
  return asUtc - Math.floor(ms / 1000) * 1000
}

function zonedWallTimeToUtc(timeZone, year, month, day, hour, minute) {
  const targetWall = Date.UTC(year, month - 1, day, hour, minute, 0)
  // Sample offsets 36h before and after so DST transitions stay cleanly bracketed across all timezones.
  const candBefore = targetWall - tzOffsetMs(timeZone, targetWall - 36 * 3600000)
  const candAfter = targetWall - tzOffsetMs(timeZone, targetWall + 36 * 3600000)
  const matches = ms => {
    const p = tzDateParts(timeZone, ms)
    return p.year === year && p.month === month && p.day === day && p.hour === hour && p.minute === minute
  }
  const beforeOk = matches(candBefore)
  const afterOk = matches(candAfter)
  if (beforeOk && afterOk) return Math.min(candBefore, candAfter)
  if (beforeOk) return candBefore
  if (afterOk) return candAfter
  // Non-existent DST spring-forward wall time: shift forward past the gap, matching JS Date.
  return candBefore
}

export function computeNextRunAt(schedule, nowMs, timeZone) {
  if (!schedule || typeof schedule !== 'object') return null
  if (schedule.type === 'interval') {
    return Number.isSafeInteger(schedule.everyMs) && schedule.everyMs >= 60000
      ? iso(nowMs + schedule.everyMs)
      : null
  }
  if (schedule.type !== 'fixed_time' || typeof schedule.timeOfDay !== 'string') return null
  const m = schedule.timeOfDay.match(/^([01]?\d|2[0-3]):([0-5]\d)$/)
  if (!m) return null
  const hour = Number(m[1]), minute = Number(m[2])
  const days = Array.isArray(schedule.weekdays) && schedule.weekdays.length ? new Set(schedule.weekdays) : null
  let best = null
  if (timeZone) {
    const base = tzDateParts(timeZone, nowMs)
    for (let offset = -1; offset <= 8; offset++) {
      const ref = new Date(Date.UTC(base.year, base.month - 1, base.day + offset))
      const candidate = zonedWallTimeToUtc(
        timeZone, ref.getUTCFullYear(), ref.getUTCMonth() + 1, ref.getUTCDate(), hour, minute
      )
      if (candidate <= nowMs) continue
      const candParts = tzDateParts(timeZone, candidate)
      if (days && !days.has(candParts.weekDay)) continue
      if (best == null || candidate < best) best = candidate
    }
  } else {
    const base = new Date(nowMs)
    for (let offset = -1; offset <= 8; offset++) {
      const d = new Date(base.getFullYear(), base.getMonth(), base.getDate() + offset, hour, minute, 0, 0)
      const candidate = d.getTime()
      if (candidate <= nowMs) continue
      if (days && !days.has(d.getDay())) continue
      if (best == null || candidate < best) best = candidate
    }
  }
  return best == null ? null : iso(best)
}

function createProject(db, root, now) {
  const projectId = randomUUID()
  const title = basename(root) || root
  const payload = {
    projectId, title, workspaceRoot: root, defaultModelSelection: null, faviconPath: null,
    projectIcon: null, scripts: [], trackedFolders: [], createdAt: now, updatedAt: now
  }
  db.prepare(`INSERT INTO orchestration_events
    (event_id, aggregate_kind, stream_id, stream_version, event_type, occurred_at,
     actor_kind, payload_json, metadata_json, application_event_version)
    VALUES (?, 'project', ?, 0, 'project.created', ?, 'client', ?, '{}', 2)`)
    .run(randomUUID(), projectId, now, JSON.stringify(payload))
  db.prepare(`INSERT INTO projection_projects
    (project_id, title, workspace_root, scripts_json, created_at, updated_at)
    VALUES (?, ?, ?, '[]', ?, ?)`).run(projectId, title, root, now, now)
  return projectId
}

function writeThread(db, project, s, messages) {
  const title = (s.title || messages[0].text).trim().replace(/\s+/g, ' ').slice(0, 150)
  const model = s.model || DEFAULT_MODELS[s.provider]
  const selection = model ? JSON.stringify({ instanceId: s.provider, model }) : null
  let previous = 0
  let lastUserTime = null
  const rows = messages.map((m, i) => {
    previous = Math.max(previous, Number.isFinite(m.time) && m.time ? m.time : s.created)
    if (m.role === 'user') lastUserTime = previous
    return { id: s.id + ':' + String(i).padStart(9, '0'), role: m.role, text: m.text, time: iso(previous) }
  })
  db.prepare(`INSERT INTO projection_threads
    (thread_id, project_id, title, branch, worktree_path, created_at, updated_at, archived_at,
     settled_override, settled_at, runtime_mode, model_selection_json, latest_user_message_at)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'approval-required', ?, ?)`)
    .run(s.id, project, title, s.branch || null, s.worktree || null,
      iso(s.created), iso(s.updated), s.archived == null ? null : iso(s.archived),
      s.settled == null ? null : 'settled', s.settled == null ? null : iso(s.settled),
      selection, lastUserTime == null ? null : iso(lastUserTime))
  const insert = db.prepare(`INSERT INTO projection_thread_messages
    (thread_id, message_id, role, text, is_streaming, created_at, updated_at)
    VALUES (?, ?, ?, ?, 0, ?, ?)`)
  for (const row of rows) {
    insert.run(s.id, row.id, row.role, row.text, row.time, row.time)
  }
}

function unresolvedMessage(s) {
  const key = s.cwd ?? s.mapKey
  if (!key) return `Unresolved workspace: none recorded (session ${s.id})`
  return `Unresolved workspace: ${s.cwd ? '' : 'project '}${key} (session ${s.id}). To import it, add --map "${key}=PATH"`
}

function unresolvedTaskMessage(task) {
  const key = task.cwd ?? task.mapKey ?? task.sidecarId ?? task.id
  if (task.cwd) return `Unresolved scheduled task workspace: ${key}. To import it, add --map "${key}=PATH"`
  return `Unresolved scheduled task workspace: ${key}. To import it, add --map "${key}=PATH" or --map "automations=PATH"`
}

const SCHEDULED_TASK_COLUMNS = [
  'task_id', 'title', 'prompt', 'enabled', 'schedule_json', 'project_id', 'thread_id', 'thread_mode',
  'workspace_strategy_json', 'model_selection_json', 'runtime_mode', 'interaction_mode',
  'created_by', 'creation_source', 'created_at', 'updated_at', 'next_run_at',
  'last_run_at', 'last_run_status', 'last_run_error', 'run_count'
]

function validateScheduledTasksTable(db) {
  if (!db.prepare("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'scheduled_tasks'").get()) {
    throw Error('Missing scheduled_tasks table in T3 database')
  }
  const info = db.prepare('PRAGMA table_info(scheduled_tasks)').all()
  const present = new Set(info.map(c => c.name))
  const inserted = new Set(SCHEDULED_TASK_COLUMNS)
  for (const col of SCHEDULED_TASK_COLUMNS) {
    if (!present.has(col)) throw Error('Unsupported scheduled_tasks schema in T3 database: missing column ' + col)
  }
  for (const col of info) {
    if (!inserted.has(col.name) && col.notnull === 1 && col.dflt_value === null && col.pk === 0) {
      throw Error('Unsupported scheduled_tasks schema in T3 database: required column ' + col.name)
    }
  }
}

function writeScheduledTask(db, project, task, now, options) {
  const title = (task.title || task.sidecarId || task.id).trim().replace(/\s+/g, ' ').slice(0, 150)
  const enabled = Boolean(options.enableTasks && task.enabled)
  const nextRunAt = enabled ? computeNextRunAt(task.schedule, now, options.timeZone) : null
  const created = iso(Number.isFinite(task.created) ? task.created : now)
  const updated = iso(Number.isFinite(task.updated) ? task.updated : now)
  const model = task.model || DEFAULT_MODELS[task.provider]
  const selection = JSON.stringify({ instanceId: task.provider, model })
  const strategy = JSON.stringify({ type: 'root' })
  db.prepare(`INSERT INTO scheduled_tasks
    (task_id, title, prompt, enabled, schedule_json, project_id, thread_id, thread_mode,
     workspace_strategy_json, model_selection_json, runtime_mode, interaction_mode,
     created_by, creation_source, created_at, updated_at, next_run_at,
     last_run_at, last_run_status, last_run_error, run_count)
    VALUES (?, ?, ?, ?, ?, ?, NULL, ?, ?, ?, 'auto', 'default', 'user', 'web', ?, ?, ?, NULL, 'never', NULL, 0)`)
    .run(task.id, title, task.prompt, enabled ? 1 : 0, JSON.stringify(task.schedule), project,
      task.threadMode || 'new_thread', strategy, selection, created, updated, nextRunAt)
}

function checkClosed(dir) {
  if (existsSync(join(dir, 'server-runtime.json'))) throw Error('Stop T3 Code before importing')
}

export async function migrate(source, options, scheduledTasks = []) {
  const dir = join(options.home, 'userdata')
  const path = join(dir, 'statev2.sqlite')
  if (!existsSync(path)) throw Error('Missing ' + path + '. Start T3 Code once first.')
  if (options.apply) checkClosed(dir)
  const db = new DatabaseSync(path, { readOnly: !options.apply })
  try {
    const revision = db.prepare('PRAGMA data_version')
    const initialVersion = revision.get().data_version
    const migration = db.prepare('SELECT max(migration_id) AS version FROM effect_sql_migrations').get()
    if (!Number.isInteger(migration?.version) || migration.version < MIN_SCHEMA || migration.version > MAX_SCHEMA) {
      throw Error(`Expected T3 schema ${MIN_SCHEMA}..${MAX_SCHEMA}, found ${migration?.version}`)
    }
    const projects = new Map()
    for (const p of db.prepare('SELECT * FROM projection_projects WHERE deleted_at IS NULL').iterate()) {
      projects.set(canonical(p.workspace_root), p.project_id)
    }
    source = Array.from(source)
    const tasks = Array.from(scheduledTasks)
    locateProjects([...source, ...tasks], projects.keys(), options.maps, options.repos)
    const activeTasks = options.project ? tasks.filter(t => t.root === options.project) : tasks
    if (activeTasks.length) validateScheduledTasksTable(db)
    const totals = {
      imported: 0, settled: 0, archived: 0, unarchived: 0, messages: 0,
      existing: 0, empty: 0, skipped: 0, unresolved: 0, newProjects: 0,
      tasks: 0, existingTasks: 0, unresolvedTasks: 0
    }
    const counts = new Map()
    const taskCounts = new Map()
    let snapshot
    const known = db.prepare(`SELECT 1 FROM projection_threads WHERE thread_id = ?
      UNION ALL SELECT 1 FROM orchestration_v2_projection_threads WHERE thread_id = ?
      UNION ALL SELECT 1 FROM orchestration_events WHERE aggregate_kind='thread' AND stream_id=? LIMIT 1`)
    const pending = []
    const pendingTasks = []
    const now = Date.now()
    for (const s of source) {
      if (s.exec && (options.exec ?? 'skip') === 'skip') continue
      if (s.archived != null && s.archived < options.cutoff) continue
      if (options.project && s.root !== options.project) continue
      if (!s.root) {
        totals.unresolved++
        console.error(unresolvedMessage(s))
        continue
      }
      if (known.get(s.id, s.id, s.id)) { totals.existing++; continue }
      let messages
      try { messages = await s.messages() }
      catch (error) { reportSkipped(s.id, error); totals.skipped++; continue }
      if (!messages.length) { totals.empty++; console.error('No messages:', s.id); continue }
      // The Antigravity reader may learn the archive date only from the transcript.
      if (s.archived != null && s.archived < options.cutoff) continue
      const status = targetStatus(s, options, now, messages)
      if (status.settled != null) totals.settled++
      else if (status.archived != null) totals.archived++
      else if (s.archived != null) totals.unarchived++
      pending.push({ s: { ...s, ...status }, messages })
      counts.set(s.root, (counts.get(s.root) ?? 0) + 1)
      totals.imported++
      totals.messages += messages.length
    }
    if (activeTasks.length) {
      const knownTask = db.prepare('SELECT 1 FROM scheduled_tasks WHERE task_id = ? LIMIT 1')
      const seenTasks = new Set()
      for (const task of activeTasks) {
        if (!task.root) {
          totals.unresolvedTasks++
          console.error(unresolvedTaskMessage(task))
          continue
        }
        if (seenTasks.has(task.id) || knownTask.get(task.id)) { totals.existingTasks++; continue }
        seenTasks.add(task.id)
        pendingTasks.push(task)
        taskCounts.set(task.root, (taskCounts.get(task.root) ?? 0) + 1)
        totals.tasks++
      }
    }
    totals.newProjects = [...new Set([...counts.keys(), ...taskCounts.keys()])].filter(p => !projects.has(p)).length
    if (options.apply && (pending.length || pendingTasks.length)) {
      checkClosed(dir)
      snapshot = join(mkdtempSync(join(dir, 'before-import-')), 'statev2.sqlite')
      await backup(db, snapshot)
      console.error('Backup:', snapshot)
      checkClosed(dir)
      db.exec('BEGIN IMMEDIATE')
      try {
        if (revision.get().data_version !== initialVersion) {
          throw Error('T3 database changed while preparing the import. Retry with T3 stopped.')
        }
        for (const { s, messages } of pending) {
          if (!projects.has(s.root)) projects.set(s.root, createProject(db, s.root, iso(Date.now())))
          writeThread(db, projects.get(s.root), s, messages)
        }
        const writeNow = Date.now()
        for (const task of pendingTasks) {
          if (!projects.has(task.root)) projects.set(task.root, createProject(db, task.root, iso(writeNow)))
          writeScheduledTask(db, projects.get(task.root), task, writeNow, options)
        }
        db.exec('COMMIT')
      } catch (error) {
        db.exec('ROLLBACK')
        throw error
      }
    }
    return { totals, counts, taskCounts, snapshot }
  } finally { db.close() }
}
