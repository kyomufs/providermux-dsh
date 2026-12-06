// Communication with the providermux daemon.
//
// Everything the plugin knows about the gateway is collected here: the address,
// the token, the headers, the list of providers, models, and their capacities.
// The rest of the plugin's code works with already resolved values and knows
// nothing about the transport.

// The gateway address and token are settings, not constants.
//
// WHY NOT MODULE CONSTANTS. In server mode the gateway lives on another host,
// and the operator points the plugin at it from the settings panel. Values read
// once at require time would make that field inert until the whole harness is
// restarted, which reads as a broken setting.
import { createRequire } from 'node:module'
import z from '@deepseek-ai/schemastery'

const require = createRequire(import.meta.url)

const DEFAULT_BASE = 'http://127.0.0.1:8787'

const Config = z.object({
  base: z.string()
    .default(process.env.PROVIDERMUX_BASE || process.env.FREE_AI_ROUTER_BASE || DEFAULT_BASE)
    .volatile()
    .description('providermux gateway base URL, for example http://203.0.113.10:8787'),
  token: z.string()
    .role('secret')
    .default(process.env.PROVIDERMUX_TOKEN || process.env.FREE_AI_ROUTER_TOKEN || '')
    .volatile()
    .description('Bearer token for server mode; leave empty for a loopback gateway'),
})

// The config fields are volatile: the Host publishes editable fields to the
// settings panel only when they carry that marker, and keeps the same schema
// reference alive while the operator edits them. Reading through the reference
// on every call is therefore the difference between a field that works and one
// that is accepted by the panel and then ignored until a restart.
let configRef = {}

const FALLBACK_BASE = process.env.PROVIDERMUX_BASE || process.env.FREE_AI_ROUTER_BASE || DEFAULT_BASE
const FALLBACK_TOKEN = process.env.PROVIDERMUX_TOKEN || process.env.FREE_AI_ROUTER_TOKEN || ''

// configure binds the row config. The fields may be plain values (ordinary
// schema) or Volatile references (live schema), so both are accepted.
function configure(config = {}) {
  configRef = config
  return configRef
}

function field(name, fallback) {
  const value = configRef[name]
  if (value && typeof value.get === 'function') {
    const current = value.get()
    return current === undefined ? fallback : current
  }
  return value === undefined ? fallback : value
}

function baseURL() {
  const value = field('base', FALLBACK_BASE)
  if (typeof value !== 'string' || value.trim() === '') return FALLBACK_BASE
  return value.trim().replace(/\/+$/, '')
}

function token() {
  const value = field('token', FALLBACK_TOKEN)
  return typeof value === 'string' ? value.trim() : FALLBACK_TOKEN
}

// Catalog read timeout. The catalog is needed to register routes, but its
// absence must not delay startup: the plugin will register what it already
// knows.
//
// THE BUDGET IS TWO-SIDED, and the number is not a taste. A cold gateway has no
// catalog yet and fetches one from the provider while the request is open:
// measured against the live service that first answer takes about three
// seconds, and the second one is instant. A short timeout therefore fails
// exactly once per daemon start — on the call the selector makes, so the route
// appears with no models and the operator sees a plugin that "does not work"
// while everything behind it is healthy. A budget with no limit at all is the
// other failure: a harness boot that never finishes.
const CATALOG_TIMEOUT_MS = 15000

// SELF_AGENT — who this plugin is, taken from its own package metadata.
//
// The version is read from package.json instead of being written into the
// source: a number copied by hand is wrong from the first release onwards.
const SELF_AGENT = (() => {
  try {
    const pkg = require('../package.json')
    if (pkg && typeof pkg.name === 'string' && typeof pkg.version === 'string') {
      return `${pkg.name}/${pkg.version}`
    }
  } catch {
    // A missing package.json is not worth failing over: the name alone still
    // identifies the caller.
  }
  return 'providermux-dsh'
})()

// attributionHeaders — the headers that name the caller of the request.
//
// The harness package is the authority here: its attributionHeaders() renders
// the harness identity, and a copy of that string would silently drift from the
// harness on its next release. The package is declared as a peer dependency; it
// is resolvable in installations that expose the harness packages on the module
// path and absent in installations that keep them inside the harness bundle,
// which is what a profile tree looks like. So the import is attempted and its
// absence is an ordinary outcome, not an error.
//
// The fallback is not an invented identity either: the request to the gateway
// really is made by this plugin, and the plugin's own name and version describe
// the caller truthfully. Attribution is never suppressed — exactly one of the
// two paths always yields a user-agent.
function attributionHeaders() {
  try {
    const mod = require('@deepseek-ai/dsh-llm')
    if (mod && typeof mod.attributionHeaders === 'function') {
      const rendered = mod.attributionHeaders()
      if (rendered && typeof rendered === 'object') return rendered
    }
  } catch {
    // The harness package is not reachable from this tree: use the plugin's
    // own identity below.
  }
  return { 'user-agent': SELF_AGENT }
}

// headers assembles the request headers for the gateway.
//
// The token is sent when reading the catalog too: without it the gateway in
// server mode answers with a refusal, and a remote deployment ends up
// "connectable but not working".
function headers(json) {
  const out = {}
  if (json) out['content-type'] = 'application/json'
  const secret = token()
  if (secret) out.authorization = `Bearer ${secret}`
  Object.assign(out, attributionHeaders())
  return out
}

// The catalog cache: "provider/model" → the metadata the gateway reported.
//
// The cache exists because one HTTP answer describes every model at once and
// three different callers need it: the route list, the model selector, and the
// per-call metadata lookup. Without the cache each of them would fetch the same
// document, and the metadata lookup runs on every request.
const catalog = new Map()

// rememberCatalog stores one catalog answer and groups the identifiers by
// provider.
//
// The model identifier is composite: "provider/model". The split happens at the
// FIRST slash, because model identifiers themselves contain slashes (for
// example "poolside/laguna-s-2.1:free").
function rememberCatalog(body) {
  const data = Array.isArray(body?.data) ? body.data : []
  const byProvider = new Map()
  for (const item of data) {
    if (!item || typeof item.id !== 'string') continue
    const slash = item.id.indexOf('/')
    if (slash <= 0) continue

    const provider = item.id.slice(0, slash)
    const model = item.id.slice(slash + 1)
    catalog.set(item.id, { ...item, provider, model })

    if (!byProvider.has(provider)) byProvider.set(provider, [])
    byProvider.get(provider).push(model)
  }
  return byProvider
}

// modelMeta returns the gateway's metadata for one model.
//
// An empty object means the model is not in the cache yet — before the first
// successful catalog read, or for a model the gateway only just announced. The
// caller treats that as "nothing was declared", never as "declared as zero".
function modelMeta(provider, model) {
  return catalog.get(`${provider}/${model}`) || {}
}

// listProviders asks the gateway for the model catalog and refreshes the cache.
//
// Returns a "provider → models" map. An empty map means the gateway is
// unreachable: that is NOT a startup error but a normal state when the daemon
// is not up yet.
async function listProviders() {
  const response = await fetch(`${baseURL()}/v1/models`, {
    headers: headers(false),
    signal: AbortSignal.timeout(CATALOG_TIMEOUT_MS),
  })
  if (!response.ok) throw new Error(`GET /v1/models → HTTP ${response.status}`)

  return rememberCatalog(await response.json())
}

// ping checks whether the gateway is reachable.
async function ping() {
  try {
    const response = await fetch(`${baseURL()}/_control/status`, {
      headers: headers(false),
      signal: AbortSignal.timeout(1500),
    })
    return response.ok
  } catch {
    return false
  }
}

export {
  Config,
  configure,
  baseURL,
  token,
  CATALOG_TIMEOUT_MS,
  SELF_AGENT,
  attributionHeaders,
  headers,
  listProviders,
  modelMeta,
  ping,
  rememberCatalog,
}
