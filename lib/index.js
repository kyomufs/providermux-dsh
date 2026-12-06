'use strict'

// providermux-dsh — access to free AI providers through the local
// providermux gateway.
//
// WHAT CHANGED COMPARED TO THE PREVIOUS PLUGIN. Before, the plugin knew a
// single provider and registered a single route. Now it asks the daemon for the
// list and registers EVERY provider as a separate route: all of them appear in
// the model selector, and switching between them requires no code changes.
//
// The catalog answer is kept, not dropped: it is the only place that knows a
// model's context window, output ceiling, modalities and reasoning ladder, and
// the per-call metadata lookup reads them from there instead of guessing.
//
// WHAT THE PLUGIN DOES NOT DO. It does not spoof the request shape, does not
// store keys, and does not decide which transport to use. All of that is the
// daemon's work. The plugin translates a harness call into a request to the
// gateway and translates the response back. That separation means a new
// provider appears without releasing the plugin: a section in the daemon
// configuration is enough.

const { listProviders, ping, baseURL, headers, configure, Config } = require('./daemon.cjs')
const { createAdapter } = require('./adapter.cjs')

const name = 'providermux-dsh'
const inject = ['llm']

// DEFAULT_PROVIDERS — the routes available before the gateway has answered.
//
// The plugin must register at least something at startup: the daemon may not be
// up yet, and routes in the selector are needed immediately. These routes keep
// working afterwards too — as ordinary ones.
const DEFAULT_PROVIDERS = ['opencode', 'antigravity']
const DEFAULT_PROVIDER = DEFAULT_PROVIDERS[0]

// apply registers routes and starts the background list refresh.
function apply(ctx, config = {}) {
  configure(config)
  const registered = new Set()

  const register = (provider) => {
    if (registered.has(provider)) return
    registered.add(provider)
    ctx.llm.registerAdapter([provider], createAdapter(ctx, provider))
  }

  // The default routes are registered immediately, without waiting for the gateway:
  // otherwise, with the daemon unreachable, the model selector would be empty
  // and the operator would not understand what exactly is wrong.
  for (const provider of DEFAULT_PROVIDERS) {
    register(provider)
  }

  // The rest are pulled from the gateway. This is a background task: its
  // failure must not interfere with harness startup.
  refresh(ctx, register).catch((error) => {
    ctx.logger.warn(
      '%s: failed to fetch the provider list from %s (%s); only %s registered',
      name, baseURL(), String(error?.message ?? error), DEFAULT_PROVIDERS.join(', '),
    )
  })

  // If the gateway appears later, the list refreshes by itself: there is no
  // need to hold up the harness over startup ordering.
  ctx.effect(() => {
    const timer = setInterval(() => {
      refresh(ctx, register).catch(() => {})
    }, 30000)
    return () => clearInterval(timer)
  }, 'providermux-dsh:refresh')
}

// refresh asks for the catalog and registers the providers found.
async function refresh(ctx, register) {
  const byProvider = await listProviders()
  for (const provider of byProvider.keys()) {
    register(provider)
  }
  ctx.logger.info('%s: providers available — %d (%s)',
    name, byProvider.size, [...byProvider.keys()].join(', ') || 'none')
}

module.exports = { apply, inject, name, Config, DEFAULT_PROVIDER, DEFAULT_PROVIDERS, ping, headers, get BASE() { return baseURL() } }
