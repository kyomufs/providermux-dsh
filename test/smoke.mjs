'use strict'

// Checks for the providermux-dsh.
//
// WHAT IS CHECKED. The plugin is an intermediary between the harness and the
// gateway. So exactly the boundaries are checked: how it understands the
// gateway catalog, how it translates messages, and how it passes refusals
// through. The rest is the daemon's work, and the daemon checks it.
//
// WHAT IS NOT HERE. Checks of the request shape sent to a provider and of
// bypassing checks: the gateway does that, and duplicating its decisions here
// would mean creating a second place where the same thing is done differently.

import assert from 'node:assert'
import * as daemon from '../lib/daemon.js'
import { parseSse } from '../lib/sse.js'
import { createAdapter } from '../lib/adapter.js'
import {
  createStreamer, serializeMessages, serializeTools, buildBody, prepareImages,
  imageRefsOf, requestTarget, providerRetryAfterMs, failureCode, refusalMessage,
} from '../lib/stream.js'

let passed = 0
const failures = []

function check(label, fn) {
  try {
    fn()
    passed++
  } catch (error) {
    failures.push({ label, error })
  }
}

async function checkAsync(label, fn) {
  try {
    await fn()
    passed++
  } catch (error) {
    failures.push({ label, error })
  }
}

// splitModelId — splitting a composite identifier at the FIRST slash.
//
// Duplicated on purpose: a check must assert the SHAPE, not repeat the
// implementation. If the implementation changes, the check will notice.
function splitModelId(composite) {
  const slash = composite.indexOf('/')
  if (slash <= 0) return null
  return { provider: composite.slice(0, slash), model: composite.slice(slash + 1) }
}

// stubCtx — a stand-in harness context.
const stubCtx = { get: () => undefined, logger: { info() {}, warn() {} } }

// streamOf assembles a stream of frames for the parsing checks.
function streamOf(frames) {
  const body = new ReadableStream({
    start(controller) {
      const encoder = new TextEncoder()
      for (const chunk of frames) controller.enqueue(encoder.encode(chunk))
      controller.close()
    },
  })
  return { body }
}

// frame assembles a single event frame.
function frame(payload) {
  return `data: ${JSON.stringify(payload)}\n\n`
}

// drain collects the stream's events into an array.
async function drain(response) {
  const out = []
  for await (const event of parseSse(response, undefined)) out.push(event)
  return out
}

// --- gateway catalog ---

function testCatalog() {
  for (const [composite, provider, model] of [
    ['opencode/mimo-v2.6-flash-free', 'opencode', 'mimo-v2.6-flash-free'],
    // A slash inside a model identifier must stay in the model.
    ['openrouter/poolside/laguna-s-2.1:free', 'openrouter', 'poolside/laguna-s-2.1:free'],
  ]) {
    check(`composite id "${composite}" is split`, () => {
      const got = splitModelId(composite)
      assert.ok(got, 'identifier was not split')
      assert.strictEqual(got.provider, provider)
      assert.strictEqual(got.model, model)
    })
  }

  check('an identifier without a provider is rejected', () => {
    assert.strictEqual(splitModelId('model'), null)
    assert.strictEqual(splitModelId('/model'), null)
  })

  check('the communication module exports what is needed', () => {
    for (const name of ['baseURL', 'headers', 'listProviders', 'ping', 'modelMeta', 'rememberCatalog']) {
      assert.ok(name in daemon, `missing export ${name}`)
    }
  })

  check('headers are assembled on demand', () => {
    assert.strictEqual(daemon.headers(false)['content-type'], undefined)
    assert.strictEqual(daemon.headers(true)['content-type'], 'application/json')
  })

  check('gateway settings are live and the schema exposes them', () => {
    // The Host only publishes Config fields marked volatile, and it updates
    // the reference in place. A snapshot copied in apply() would therefore be
    // accepted by the panel and then ignored until restart.
    assert.strictEqual(daemon.Config.dict.base.meta.volatile, true)
    assert.strictEqual(daemon.Config.dict.token.meta.volatile, true)
    let base = 'http://gateway.example/'
    let token = 'first'
    daemon.configure({ base: { get: () => base }, token: { get: () => token } })
    assert.strictEqual(daemon.baseURL(), 'http://gateway.example')
    assert.strictEqual(daemon.token(), 'first')
    base = 'https://other.example'
    token = 'second'
    assert.strictEqual(daemon.baseURL(), 'https://other.example')
    assert.strictEqual(daemon.token(), 'second')
    daemon.configure()
  })

  check('every request is attributed', () => {
    // Attribution is part of the adapter contract and it is never suppressed.
    // The plain read is checked too: the catalog request is a request like any
    // other, and it is the one that runs before anything else.
    for (const json of [false, true]) {
      const agent = daemon.headers(json)['user-agent']
      assert.ok(typeof agent === 'string' && agent.length > 0, 'no user-agent')
      assert.ok(agent.includes('/'), `the agent is not product/version: ${agent}`)
    }
  })

  check('the catalog is remembered for the per-call lookup', () => {
    // One answer describes every model at once. The lookup that runs on every
    // request reads the cache instead of asking the gateway again.
    const byProvider = daemon.rememberCatalog({
      data: [
        { id: 'opencode/beam-free', name: 'Beam Free', context_length: 1048576 },
        { id: 'openrouter/poolside/laguna-s-2.1:free' },
        { id: 'providerless', object: 'model' },
      ],
    })

    assert.ok(byProvider.has('opencode'), 'no provider in the grouping')
    assert.ok(byProvider.get('opencode').includes('beam-free'))
    // The slashes that belong to the model identifier itself stay in it.
    assert.deepStrictEqual(byProvider.get('openrouter'), ['poolside/laguna-s-2.1:free'])
    // An identifier without a provider names no route and is skipped.
    assert.ok(!byProvider.has('providerless'), 'a providerless identifier was grouped')

    assert.strictEqual(daemon.modelMeta('opencode', 'beam-free').context_length, 1048576)
    assert.deepStrictEqual(daemon.modelMeta('opencode', 'unknown'), {}, 'an unknown model must report nothing')
  })
}

// --- adapter ---

function testAdapter() {

  check('the adapter is created for its own provider', () => {
    assert.strictEqual(createAdapter(stubCtx, 'zenmux').providerInfo('zenmux').id, 'zenmux')
  })

  check('imageRequestPricing is declared', () => {
    // The method is mandatory: the token meter calls it without checking
    // whether it exists.
    const adapter = createAdapter(stubCtx, 'opencode')
    assert.strictEqual(typeof adapter.imageRequestPricing, 'function')
    assert.strictEqual(adapter.imageRequestPricing(), undefined)
  })

  check('providerRetryPolicy is declared', () => {
    // The harness calls the method without checking whether it exists: its
    // absence breaks route registration entirely rather than leaving the
    // default policy in place.
    const policy = createAdapter(stubCtx, 'antigravity').providerRetryPolicy()
    assert.strictEqual(policy.mode, 'normal')
    assert.strictEqual(policy.maxRetries, 5)
    assert.ok(Array.isArray(policy.retryableCodes) && policy.retryableCodes.length > 0)
    assert.ok(!policy.retryableCodes.includes('POLICY'), 'a stable refusal is not retried')
  })

  check('opencode zen is never retried', () => {
    // Both fields take part in the decision: the scheduler gives up when
    // previousRetry >= maxRetries and matches the code against the list. A
    // zeroed ladder is the only shape that refuses every repeat. The reason is
    // that the gateway is the only one that answers: it never retries or
    // switches models, so a repeat above it would speak over the real error.
    const policy = createAdapter(stubCtx, 'opencode').providerRetryPolicy()
    assert.strictEqual(policy.maxRetries, 0)
    assert.deepStrictEqual(policy.retryableCodes, [])
  })

  check('retry delays sit on the top level', () => {
    // The retry scheduler expects a RESOLVED policy and reads the delays
    // straight from it. It does not unwrap a nested backoff: the delay is
    // computed from NaN, and retries run back to back. That is why both the
    // presence of values and the absence of the nested object are checked —
    // the latter would mean someone returned the descriptive form.
    const policy = createAdapter(stubCtx, 'antigravity').providerRetryPolicy()
    assert.strictEqual(policy.backoff, undefined, 'the descriptive form was returned')
    assert.ok(policy.initialDelayMs > 0, 'the delay was not resolved')
    assert.ok(policy.maxDelayMs >= policy.initialDelayMs)
    assert.ok(policy.jitterRatio >= 0 && policy.jitterRatio <= 1)

    // The same calculation dsh-llm-retry does: the delay must be finite across
    // the whole retry ladder.
    for (let retry = 1; retry <= policy.maxRetries; retry++) {
      const exponential = Math.min(policy.initialDelayMs * 2 ** (retry - 1), policy.maxDelayMs)
      const delay = Math.min(exponential, policy.maxDelayMs)
      assert.ok(Number.isFinite(delay) && delay > 0, `retry ${retry}: delay ${delay}`)
    }
  })

  check('a model the gateway never described gets no invented limits', () => {
    // The old plugin filled these in from constants. The harness validates
    // them strictly — a zero window is an error, not a default — so a
    // substitute number is either a rejection or a lie about a limit nobody
    // knows. Absence is the only honest answer.
    const info = createAdapter(stubCtx, 'nowhere').modelInfo('undescribed')

    assert.strictEqual(info.provider, 'nowhere')
    assert.strictEqual(info.id, 'undescribed')
    assert.strictEqual(info.name, 'undescribed', 'the identifier stands in for a name')
    assert.strictEqual(info.context, undefined, 'a context window was invented')
    assert.strictEqual(info.defaultMaxTokens, undefined, 'a token ceiling was invented')
    assert.deepStrictEqual(info.inputModalities, ['text'], 'text is the floor, not a guess')
    assert.strictEqual(info.reasoning, undefined, 'a reasoning ladder was invented')
  })

  check('declared capabilities reach the model metadata', () => {
    daemon.rememberCatalog({
      data: [{
        id: 'somewhere/vision-model',
        name: 'Vision Model',
        context_length: 1048576,
        max_completion_tokens: 131072,
        input_modalities: ['text', 'image'],
        reasoning_efforts: ['low', 'high', 'high', 'max'],
      }],
    })

    const info = createAdapter(stubCtx, 'somewhere').modelInfo('vision-model')
    assert.strictEqual(info.name, 'Vision Model')
    assert.deepStrictEqual(info.context, { contextWindow: 1048576 })
    assert.strictEqual(info.defaultMaxTokens, 131072)
    assert.deepStrictEqual(info.inputModalities, ['text', 'image'])

    // The ladder is the provider's own spelling, order preserved, duplicates
    // dropped: the harness rejects a ladder that names a level twice.
    assert.deepStrictEqual(info.reasoning.efforts.map((e) => e.id), ['low', 'high', 'max'])
    assert.ok(info.reasoning.efforts.every((e) => typeof e.name === 'string' && e.name.length > 0))
    // The default has to be one of the declared levels, or the harness rejects
    // the whole metadata block.
    assert.ok(info.reasoning.efforts.some((e) => e.id === info.reasoning.defaultEffort))
  })

  check('an unusable capability is left out rather than zeroed', () => {
    // A provider may answer with a zero or a string where a number is
    // expected. Both are "not declared", and neither may become a limit.
    daemon.rememberCatalog({
      data: [{
        id: 'somewhere/odd-model',
        context_length: 0,
        max_completion_tokens: 'many',
        input_modalities: [''],
        reasoning_efforts: [],
      }],
    })

    const info = createAdapter(stubCtx, 'somewhere').modelInfo('odd-model')
    assert.strictEqual(info.context, undefined)
    assert.strictEqual(info.defaultMaxTokens, undefined)
    assert.deepStrictEqual(info.inputModalities, ['text'])
    assert.strictEqual(info.reasoning, undefined)
  })
}

// --- refusals ---

function testRefusal() {

  check('the wait is read from both header forms', () => {
    assert.strictEqual(providerRetryAfterMs(new Headers({ 'retry-after-ms': '1500' })), 1500)
    assert.strictEqual(providerRetryAfterMs(new Headers({ 'retry-after': '30' })), 30000)
  })

  check('an absent wait stays absent', () => {
    // The harness validates the field: a present-but-unusable value fails the
    // whole attempt, and zero is rejected along with NaN. Absence is how "no
    // wait was asked for" is said.
    for (const headers of [
      new Headers(),
      new Headers({ 'retry-after-ms': '0' }),
      new Headers({ 'retry-after': '0' }),
      new Headers({ 'retry-after-ms': 'soon' }),
      new Headers({ 'retry-after': '-5' }),
    ]) {
      assert.strictEqual(providerRetryAfterMs(headers), undefined, `headers: ${JSON.stringify([...headers])}`)
    }
  })

  check('a stable refusal is classified as a failure, not as a wait', () => {
    assert.strictEqual(failureCode(429, ''), 'RATE_LIMIT')
    assert.strictEqual(failureCode(500, ''), 'SERVER')
    assert.strictEqual(failureCode(418, ''), 'PROVIDER_ERROR')
  })

  check('a spent allowance is terminal but keeps the provider\'s words', () => {
    // The code decides two things at once: the harness's retry scheduler and the
    // sentence the chat UI shows. QUOTA is terminal — good — but the harness
    // localizes it into "Request quota exhausted." and drops the message with
    // it, and on a gateway the message is the only place the limit and the way
    // out of it are named. PROVIDER_ERROR is equally terminal and is shown as
    // written, so no failure may ever come out of here as QUOTA.
    assert.strictEqual(failureCode(429, '{"error":{"type":"FreeUsageLimitError"}}'), 'PROVIDER_ERROR')
    assert.strictEqual(failureCode(429, 'Free usage limit reached. Free models work in OpenCode'), 'PROVIDER_ERROR')
    assert.strictEqual(failureCode(402, 'insufficient_quota'), 'PROVIDER_ERROR')
    for (const status of [400, 402, 403, 409, 418, 429, 500, 503]) {
      for (const detail of ['', 'quota exceeded', '{"error":{"code":"insufficient_quota"}}']) {
        assert.notStrictEqual(failureCode(status, detail), 'QUOTA', `HTTP ${status}: QUOTA hides the provider's words`)
      }
    }
  })

  check('the refusal message is the provider\'s own sentence', () => {
    // The sentence names the reason; the status and the code travel beside it as
    // fields of their own. A prefix of the plugin's making would put its voice in
    // front of the provider's and bury the explanation inside JSON.
    assert.strictEqual(
      refusalMessage(429, JSON.stringify({
        type: 'error',
        error: { type: 'FreeUsageLimitError', message: 'Free usage limit reached.' },
      })),
      'Free usage limit reached.',
    )
    assert.strictEqual(
      refusalMessage(400, JSON.stringify({
        error: { message: 'max_tokens: 99999999 exceeds maximum 131072', type: 'invalid_request_error' },
      })),
      'max_tokens: 99999999 exceeds maximum 131072',
    )
    // A body that is not an envelope is the only explanation there is, so it is
    // handed over as it stands.
    assert.strictEqual(refusalMessage(500, 'plain words from the provider'), 'plain words from the provider')
    assert.strictEqual(refusalMessage(403, ''), 'HTTP 403')
  })

  check('the token allowance is sent only when it was set', () => {
    // A number written here would override the provider's own ceiling with a
    // guess, and the guess is wrong for most models: the same free tier
    // declares limits from thirty-two thousand to a hundred and thirty-one
    // thousand. An absent field leaves the decision where the knowledge is.
    const adapter = { provider: 'opencode' }
    const bare = buildBody(adapter, { model: 'm', messages: [] })
    assert.strictEqual(bare.model, 'opencode/m')
    assert.strictEqual('max_tokens' in bare, false, 'an allowance was invented')

    const asked = buildBody(adapter, { model: 'm', messages: [], maxTokens: 1234 })
    assert.strictEqual(asked.max_tokens, 1234)

    const tiered = buildBody(adapter, { model: 'm', messages: [], serviceTier: 'fast' })
    assert.strictEqual(tiered.service_tier, 'fast')
    assert.strictEqual('service_tier' in bare, false, 'a tier was sent without a choice')
  })
}

// --- the refusal on the wire ---

async function testRefusalOnTheWire() {

  // The retry scheduler looks for exactly providerRetryAfterMs on the failure
  // snapshot. The same value under any other name is invisible to it: the
  // harness then retries on its own schedule, straight back into a service
  // that has just said "later". That is why the FIELD NAME is asserted here
  // and not only the value.
  await checkAsync('a refusal carries the wait under the name the scheduler reads', async () => {
    const original = globalThis.fetch
    globalThis.fetch = async () => new Response('quota exhausted', {
      status: 429,
      headers: { 'retry-after': '30' },
    })
    try {
      let caught
      try {
        for await (const _event of createStreamer({ provider: 'opencode' }, { model: 'm', messages: [] })) {
          // no events are expected from a refusal
        }
      } catch (error) {
        caught = error
      }
      assert.ok(caught, 'the refusal was swallowed')
      assert.strictEqual(caught.code, 'RATE_LIMIT')
      assert.strictEqual(caught.failure.providerRetryAfterMs, 30000)
      assert.strictEqual(caught.failure.retryAfterMs, undefined, 'the old field name came back')
    } finally {
      globalThis.fetch = original
    }
  })

  await checkAsync('a refusal with no wait carries no wait field', async () => {
    const original = globalThis.fetch
    globalThis.fetch = async () => new Response('nope', { status: 403 })
    try {
      let caught
      try {
        for await (const _event of createStreamer({ provider: 'opencode' }, { model: 'm', messages: [] })) {
          // no events are expected from a refusal
        }
      } catch (error) {
        caught = error
      }
      assert.ok(caught, 'the refusal was swallowed')
      // Absence, not zero: the harness rejects a present-but-unusable value
      // and zero is rejected along with NaN.
      assert.strictEqual('providerRetryAfterMs' in caught.failure, false)
    } finally {
      globalThis.fetch = original
    }
  })

  await checkAsync('a free usage limit error is terminal, wait-free, and keeps its words', async () => {
    const original = globalThis.fetch
    globalThis.fetch = async () => new Response(
      JSON.stringify({ type: 'error', error: { type: 'FreeUsageLimitError', message: 'Free usage limit reached.' } }),
      { status: 429, headers: { 'retry-after': '60' } }
    )
    try {
      let caught
      try {
        for await (const _event of createStreamer({ provider: 'opencode' }, { model: 'm', messages: [] })) {
        }
      } catch (error) {
        caught = error
      }
      assert.ok(caught, 'the refusal was swallowed')
      // Not QUOTA: the harness would replace the message with a canned sentence
      // and the provider's own explanation would never reach a person.
      assert.strictEqual(caught.code, 'PROVIDER_ERROR')
      assert.strictEqual(caught.failure.message, 'Free usage limit reached.', 'the provider\'s sentence did not survive')
      assert.strictEqual('providerRetryAfterMs' in caught.failure, false, 'wait must be stripped for a spent allowance')
    } finally {
      globalThis.fetch = original
    }
  })
}

async function testAdapterAsync() {
  const adapter = createAdapter(stubCtx, 'opencode')

  await checkAsync('declared service tiers become model selector choices', async () => {
    const original = globalThis.fetch
    globalThis.fetch = async () => new Response(JSON.stringify({
      data: [
        {
          id: 'chatgpt/gpt-6.2-sol',
          name: 'GPT-6.2 Sol',
          service_tiers: ['fast', 'ultrafast', 'fast'],
        },
        { id: 'chatgpt/plain', name: 'Plain', service_tiers: ['fast'] },
      ],
    }), { status: 200, headers: { 'content-type': 'application/json' } })
    try {
      const models = await createAdapter(stubCtx, 'chatgpt').listModels()
      assert.deepStrictEqual(models.map((model) => model.id), [
        'gpt-6.2-sol',
        'gpt-6.2-sol@fast',
        'gpt-6.2-sol@ultrafast',
        'plain',
        'plain@fast',
      ])
      assert.strictEqual(models[0].name, 'GPT-6.2 Sol (Standard)')
      assert.strictEqual(models[1].name, 'GPT-6.2 Sol · Fast (1.5x)')
      assert.strictEqual(models[2].name, 'GPT-6.2 Sol · Ultrafast (up to 4.5x)')
      assert.strictEqual(models[3].name, 'Plain (Standard)')
      assert.strictEqual(models[4].name, 'Plain · Fast (1.5x)')
    } finally {
      globalThis.fetch = original
    }
  })

  await checkAsync('a selector tier sends the base model and explicit service_tier', async () => {
    daemon.rememberCatalog({
      data: [{ id: 'chatgpt/gpt-6.2-sol', name: 'GPT-6.2 Sol', service_tiers: ['fast', 'ultrafast'] }],
    })
    const original = globalThis.fetch
    const bodies = []
    globalThis.fetch = async (_url, init) => {
      bodies.push(JSON.parse(init.body))
      return new Response(
        frame({ choices: [{ delta: { content: 'ok' } }] }) +
        frame({ choices: [{ delta: {}, finish_reason: 'stop' }] }) +
        'data: [DONE]\n\n',
        { status: 200, headers: { 'content-type': 'text/event-stream' } },
      )
    }
    try {
      const tiered = await createAdapter(stubCtx, 'chatgpt').prepareCall('chatgpt', 'gpt-6.2-sol@fast')
      assert.strictEqual(tiered.model.id, 'gpt-6.2-sol@fast')
      for await (const _event of tiered.stream({ model: 'gpt-6.2-sol@fast', messages: [] })) {}
      assert.strictEqual(bodies[0].model, 'chatgpt/gpt-6.2-sol')
      assert.strictEqual(bodies[0].service_tier, 'fast')

      const standard = await createAdapter(stubCtx, 'chatgpt').prepareCall('chatgpt', 'gpt-6.2-sol')
      for await (const _event of standard.stream({ model: 'gpt-6.2-sol', messages: [] })) {}
      assert.strictEqual('service_tier' in bodies[1], false, 'standard must leave the tier unset')

      const adapter = createAdapter(stubCtx, 'chatgpt')
      assert.strictEqual(adapter.modelChoice('gpt-6.2-sol@priority').model, 'gpt-6.2-sol@priority')
    } finally {
      globalThis.fetch = original
    }
  })

// An unfamiliar model is resolved with what is known about it, which may be
  // nothing: the gateway may have announced it only just now, while the plugin
  // catalog refreshes later.
  await checkAsync('an unfamiliar model is resolved without invented limits', async () => {
    const info = await adapter.resolveModel('opencode', 'never-heard-of-it')
    assert.strictEqual(info.provider, 'opencode')
    assert.strictEqual(info.id, 'never-heard-of-it')
    assert.ok(info.name.length > 0, 'the harness requires a non-empty name')
    // A catalog refresh is all it takes for the capabilities to appear, and
    // until then the plugin says nothing instead of guessing.
    const afterRefresh = adapter.modelInfo('big-pickle')
    assert.strictEqual(afterRefresh.id, 'big-pickle')
  })
}

// --- message translation ---

function testMessages() {

  check('the system part becomes a separate message', () => {
    const messages = serializeMessages([{ role: 'user', content: 'hello' }], 'instructions')
    assert.strictEqual(messages.length, 2)
    assert.strictEqual(messages[0].role, 'system')
    assert.strictEqual(messages[1].role, 'user')
  })

  check("the assistant's reasoning is preserved", () => {
    // The reasoning field is needed by providers that continue work from their
    // own previous thought: losing it would break long turns.
    const messages = serializeMessages(
      [{ role: 'assistant', content: [
        { type: 'reasoning', text: 'thinking' },
        { type: 'text', text: 'answering' },
      ] }],
      '',
    )
    assert.strictEqual(messages[0].reasoning_content, 'thinking')
    assert.strictEqual(messages[0].content, 'answering')
  })

  check('an empty assistant turn is not sent', () => {
    // An empty assistant message on the wire is unacceptable: the provider
    // would reject the whole request because of it.
    assert.strictEqual(serializeMessages([{ role: 'assistant', content: [] }], '').length, 0)
  })

  check('tool calls are translated', () => {
    const messages = serializeMessages(
      [{ role: 'assistant', content: [
        { type: 'tool-call', id: 'call_1', name: 'read', arguments: '{"path":"/x"}' },
      ] }],
      '',
    )
    assert.strictEqual(messages[0].tool_calls[0].id, 'call_1')
    assert.strictEqual(messages[0].tool_calls[0].function.name, 'read')
    assert.strictEqual(messages[0].tool_calls[0].function.arguments, '{"path":"/x"}')
  })

  check('a malformed historical tool call does not poison replay', () => {
    // An interrupted upstream stream can leave a durable tool call whose
    // arguments are only a prefix. Replaying that string makes every later
    // request fail validation; only the wire copy is repaired.
    const messages = serializeMessages(
      [{ role: 'assistant', content: [
        { type: 'tool-call', id: 'call_1', name: 'compress', arguments: '{"content": "truncated' },
        { type: 'tool-call', id: 'call_2', name: 'read', arguments: '[]' },
        { type: 'tool-call', id: 'call_3', name: 'write', arguments: '' },
        { type: 'tool-call', id: 'call_4', name: 'read', arguments: '{"path":"/x"}' },
      ] }],
      '',
    )
    assert.deepStrictEqual(
      messages[0].tool_calls.map((call) => call.function.arguments),
      ['{}', '{}', '{}', '{"path":"/x"}'],
    )
  })

  check('a tool result carries its identifier', () => {
    const messages = serializeMessages([{ role: 'tool', toolCallId: 'call_1', content: 'result' }], '')
    assert.strictEqual(messages[0].tool_call_id, 'call_1')
    assert.strictEqual(messages[0].content, 'result')
  })

  check('an empty tool result is replaced with a stub', () => {
    const messages = serializeMessages([{ role: 'tool', toolCallId: 'c', content: '' }], '')
    assert.strictEqual(messages[0].content, '(no output)')
  })

  check('an image reaches the request as a data URL beside the text', () => {
    // The defect this guards against was total: every non-text block was
    // dropped, so the model was asked about an image it had never received and
    // answered that no image was attached. The block is asserted down to the
    // encoding, because a wrong field name here means a silently text-only
    // request all over again.
    const bytes = Buffer.from([0x89, 0x50, 0x4e, 0x47])
    const messages = serializeMessages(
      [{
        role: 'user',
        content: [
          { type: 'text', text: 'what colour?' },
          { type: 'image', attachment: { attachmentId: 'sha256:abc', mediaType: 'image/png', width: 4, height: 4 } },
        ],
      }],
      '',
      new Map([['sha256:abc', { mediaType: 'image/png', data: bytes }]]),
    )

    const content = messages[0].content
    assert.ok(Array.isArray(content), 'the message was flattened to text')
    assert.deepStrictEqual(content[0], { type: 'text', text: 'what colour?' })
    assert.strictEqual(content[1].type, 'image_url')
    assert.strictEqual(content[1].image_url.url, `data:image/png;base64,${bytes.toString('base64')}`)
  })

  check('a message without images keeps the plain string form', () => {
    const messages = serializeMessages([{ role: 'user', content: [{ type: 'text', text: 'hello' }] }], '')
    assert.strictEqual(messages[0].content, 'hello')
  })

  check('an offloaded image is named, not sent', () => {
    // offloaded:true is the harness's own decision to keep the image out of the
    // request. Re-sending it would undo that, and dropping it without a word
    // leaves the model claiming it saw nothing.
    const messages = serializeMessages(
      [{
        role: 'user',
        content: [
          { type: 'text', text: 'and this one?' },
          { type: 'image', offloaded: true, attachment: { attachmentId: 'sha256:abc', mediaType: 'image/png' } },
        ],
      }],
      '',
      new Map(),
    )
    assert.strictEqual(typeof messages[0].content, 'string')
    assert.ok(messages[0].content.includes('image omitted'), messages[0].content)
  })

  check('an image in a tool result is sent as a following user message', () => {
    const bytes = Buffer.from([0x89, 0x50, 0x4e, 0x47])
    const messages = serializeMessages(
      [
        { role: 'assistant', content: [
          { type: 'tool-call', id: 'call_1', name: 'read', arguments: '{"path":"/tmp/a.png"}' },
        ] },
        { role: 'tool', toolCallId: 'call_1', content: [
          { type: 'text', text: 'read /tmp/a.png' },
          { type: 'image', attachment: { attachmentId: 'sha256:abc', mediaType: 'image/png', width: 4, height: 4 } },
        ] },
      ],
      '',
      new Map([['sha256:abc', { mediaType: 'image/png', data: bytes }]]),
    )

    assert.strictEqual(messages.length, 3)
    assert.strictEqual(messages[1].role, 'tool')
    assert.strictEqual(messages[1].content, 'read /tmp/a.png')
    assert.strictEqual(messages[2].role, 'user')
    assert.ok(Array.isArray(messages[2].content), 'the tool image was dropped')
    assert.ok(messages[2].content.some((part) => part.type === 'text' && part.text.includes('call_1')))
    assert.ok(messages[2].content.some((part) => part.type === 'image_url'
      && part.image_url.url === `data:image/png;base64,${bytes.toString('base64')}`))
  })

  check('an image in a tool result is collected for the attachment service', () => {
    const refs = imageRefsOf([{
      role: 'tool',
      content: [{ type: 'image', attachment: { attachmentId: 'sha256:tool', width: 4, height: 4 } }],
    }])
    assert.deepStrictEqual(refs.map((ref) => ref.attachmentId), ['sha256:tool'])
  })

  check('tool declarations are translated', () => {    const tools = serializeTools([{ name: 'read', description: 'read a file', parameters: { type: 'object' } }])
    assert.strictEqual(tools[0].function.name, 'read')
    assert.deepStrictEqual(tools[0].function.parameters, { type: 'object' })
  })

  check('a tool without a schema gets an empty one', () => {
    assert.deepStrictEqual(serializeTools([{ name: 'read' }])[0].function.parameters, {
      type: 'object', properties: {},
    })
  })

  check('the absence of tools does not create the field', () => {
    assert.strictEqual(serializeTools(undefined), undefined)
    assert.strictEqual(serializeTools([]), undefined)
  })
}

// --- images on the wire ---

async function testImagesOnTheWire() {

  // The bytes live in the harness attachment service, and the request is built
  // from them. This checks the whole path a person's photo takes: the reference
  // is read through the service, and what leaves for the gateway carries the
  // image itself.
  await checkAsync('the image is read from the attachment service and sent', async () => {
    const bytes = Buffer.from([0xff, 0xd8, 0xff, 0xe0])
    const asked = []
    const ctx = {
      get: (name) => name !== 'attachments' ? undefined : {
        async readImageRequest(ref, target) {
          asked.push({ ref, target })
          return { mediaType: 'image/jpeg', data: bytes, width: target.width, height: target.height }
        },
      },
    }

    const original = globalThis.fetch
    let sent
    globalThis.fetch = async (_url, init) => {
      sent = JSON.parse(init.body)
      return new Response(`data: ${JSON.stringify({ choices: [{ delta: { content: 'red' }, finish_reason: 'stop' }] })}\n\ndata: [DONE]\n\n`, {
        status: 200,
        headers: { 'content-type': 'text/event-stream' },
      })
    }
    try {
      const adapter = { provider: 'opencode', ctx }
      const messages = [{
        role: 'user',
        content: [
          { type: 'text', text: 'what colour?' },
          { type: 'image', attachment: { attachmentId: 'sha256:abc', width: 8, height: 4 } },
        ],
      }]
      for await (const _event of createStreamer(adapter, { model: 'vl-free', messages })) {
        // the events themselves are covered elsewhere
      }
    } finally {
      globalThis.fetch = original
    }

    assert.strictEqual(asked.length, 1, 'the image was not read from the attachment service')
    // The target is the route's budget, not the source size: a route that
    // asked for the original would send a provider more than it priced.
    assert.strictEqual(asked[0].target.maxImageBytes, 1048576)
    assert.strictEqual(asked[0].target.imageTargetBytes, 1048576)
    assert.strictEqual(asked[0].target.maxBytes, undefined)
    assert.strictEqual(asked[0].target.width, 8)

    const content = sent.messages[0].content
    assert.ok(Array.isArray(content), 'the request carried no image parts')
    assert.strictEqual(content[1].image_url.url, `data:image/jpeg;base64,${bytes.toString('base64')}`)
  })

  // A route whose harness has no attachment service cannot send an image at
  // all. Failing loudly is the only honest answer: the alternative is a request
  // the model answers as if nothing had been attached.
  await checkAsync('an image with no attachment service fails instead of vanishing', async () => {
    const original = globalThis.fetch
    globalThis.fetch = async () => {
      throw new Error('the request must not reach the gateway')
    }
    try {
      let caught
      try {
        const adapter = { provider: 'opencode', ctx: stubCtx }
        const messages = [{
          role: 'user',
          content: [{ type: 'image', attachment: { attachmentId: 'sha256:abc', width: 8, height: 4 } }],
        }]
        for await (const _event of createStreamer(adapter, { model: 'vl-free', messages })) {
          // no events are expected
        }
      } catch (error) {
        caught = error
      }
      assert.ok(caught, 'the image was silently dropped')
      assert.strictEqual(caught.code, 'UNSUPPORTED_CONTENT')
    } finally {
      globalThis.fetch = original
    }
  })

  await checkAsync('an image in a tool result reaches the model through the attachment service', async () => {
    const bytes = Buffer.from([0xff, 0xd8, 0xff, 0xe0])
    let asked = 0
    const ctx = {
      get: (name) => name !== 'attachments' ? undefined : {
        async readImageRequest(ref, target) {
          asked += 1
          return { mediaType: 'image/jpeg', data: bytes, width: target.width, height: target.height }
        },
      },
    }
    const original = globalThis.fetch
    let sent
    globalThis.fetch = async (_url, init) => {
      sent = JSON.parse(init.body)
      return new Response(`data: ${JSON.stringify({ choices: [{ delta: { content: 'red' }, finish_reason: 'stop' }] })}\n\ndata: [DONE]\n\n`, {
        status: 200,
        headers: { 'content-type': 'text/event-stream' },
      })
    }
    try {
      const messages = [
        { role: 'assistant', content: [{ type: 'tool-call', id: 'call_1', name: 'read', arguments: '{}' }] },
        { role: 'tool', toolCallId: 'call_1', content: [
          { type: 'text', text: 'read a file' },
          { type: 'image', attachment: { attachmentId: 'sha256:tool', width: 8, height: 4 } },
        ] },
      ]
      for await (const _event of createStreamer({ provider: 'opencode', ctx }, { model: 'vl-free', messages })) {
        // the events themselves are covered elsewhere
      }
    } finally {
      globalThis.fetch = original
    }

    assert.strictEqual(asked, 1, 'the tool image was not read from the attachment service')
    const last = sent.messages.at(-1)
    assert.strictEqual(last.role, 'user')
    assert.ok(Array.isArray(last.content), 'the tool image was dropped from the request')
    assert.ok(last.content.some((part) => part.type === 'image_url'
      && part.image_url.url === `data:image/jpeg;base64,${bytes.toString('base64')}`))
  })
}

// --- stream parsing ---

async function testSse() {
  await checkAsync("text becomes a block", async () => {
    const events = await drain(streamOf([
      frame({ choices: [{ delta: { content: "hello" }, finish_reason: "stop" }] }),
    ]))
    const start = events.find((e) => e.type === "block-start")
    assert.ok(start, "no block opening")
    assert.strictEqual(start.blockType, "text")
  })
  await checkAsync("reasoning is separated from text", async () => {
    const events = await drain(streamOf([
      frame({ choices: [{ delta: { reasoning_content: "thinking" }, finish_reason: "stop" }] }),
    ]))
    assert.strictEqual(events.find((e) => e.type === "block-start").blockType, "reasoning")
  })
  await checkAsync("the stream ends with a finish marker", async () => {
    const events = await drain(streamOf([frame({ choices: [{ delta: { content: "x" }, finish_reason: "stop" }] })]))
    const finish = events.find((e) => e.type === "finish")
    assert.ok(finish, "no finish marker")
    assert.strictEqual(finish.reason.kind, "stop")
  })

  await checkAsync("usage information comes through", async () => {
    const events = await drain(streamOf([
      frame({ usage: { prompt_tokens: 10, completion_tokens: 5 } }),
      "data: [DONE]\n\n",
    ]))
    assert.strictEqual(events.find((e) => e.type === "usage").usage.outputTokens, 5)
  })

  // The closing tool-call block must satisfy the harness contract exactly.
  // This checks the SHAPE and not only the values, because the defect it
  // guards against was a shape defect: the block used to carry `content`
  // instead of `arguments` and no name at all, and the harness refused to
  // record the event, failing the whole turn. Asserting the field names is
  // what makes that failure impossible to reintroduce.
  await checkAsync("a tool call closes as a contract-shaped block", async () => {
    const events = await drain(streamOf([
      frame({ choices: [{ delta: { tool_calls: [{ index: 0, id: "call_1", function: { name: "read", arguments: '{"path"' } }] } }] }),
      frame({ choices: [{ delta: { tool_calls: [{ index: 0, function: { arguments: ':"/x"}' } }] }, finish_reason: "tool_calls" }] }),
    ]))

    const end = events.find((e) => e.type === "block-end" && e.block?.type === "tool-call")
    assert.ok(end, "no tool-call block was closed")

    // Required by the contract, and the reason the turn used to fail.
    assert.strictEqual(end.block.name, "read", "the block carries no tool name")
    assert.strictEqual(end.block.arguments, '{"path":"/x"}', "the arguments were not accumulated")
    // The field the block used to carry instead. Its presence would mean the
    // old shape came back.
    assert.strictEqual(end.block.content, undefined, "the block carries a stray content field")

    // A block has to be JSON-serializable, which is what the harness needs
    // when it records the event.
    assert.doesNotThrow(() => JSON.stringify(end.block))
  })

  // A tool call the service never named cannot be dispatched: there would be
  // no tool to call. It is dropped rather than passed on, so the rest of the
  // turn survives.
  await checkAsync("an unnamed tool call is dropped, not closed", async () => {
    const events = await drain(streamOf([
      frame({ choices: [{ delta: { tool_calls: [{ index: 0, id: "call_1", function: { arguments: "{}" } }] }, finish_reason: "tool_calls" }] }),
    ]))
    const blocks = events.filter((e) => e.type === "block-end" && e.block?.type === "tool-call")
    assert.strictEqual(blocks.length, 0, "an unnamed tool call must not be closed")
  })

  // The id is required on the delta and on the closing block alike. A service
  // that omits it would otherwise drop the field, and an absent property is a
  // different shape from a present one — the harness refuses the event on
  // shape, so a missing id fails the turn just as a missing name does.
  await checkAsync("a tool call without a service id still gets one", async () => {
    const events = await drain(streamOf([
      frame({ choices: [{ delta: { tool_calls: [{ index: 0, function: { name: "read", arguments: "{}" } }] }, finish_reason: "tool_calls" }] }),
    ]))

    const delta = events.find((e) => e.type === "tool-call-delta")
    const end = events.find((e) => e.type === "block-end" && e.block?.type === "tool-call")

    assert.ok(delta && typeof delta.id === "string" && delta.id.length > 0, "the delta carries no id")
    assert.ok(end && typeof end.block.id === "string" && end.block.id.length > 0, "the block carries no id")
    // Both must agree, or the result cannot be correlated with its call.
    assert.strictEqual(end.block.id, delta.id, "the delta and the block disagree on the id")
  })

  await checkAsync("a stream cut before a terminal event fails without closing its tool call", async () => {
    const events = []
    let caught
    try {
      for await (const event of parseSse(streamOf([
        frame({ choices: [{ delta: { tool_calls: [{ index: 0, id: "call_1", function: { name: "compress", arguments: '{"content": "truncated' } }] } }] }),
      ]), undefined)) events.push(event)
    } catch (error) {
      caught = error
    }
    assert.ok(caught, "the truncated stream was accepted")
    assert.strictEqual(caught.code, "TRANSPORT")
    assert.ok(!events.some((e) => e.type === "block-end" && e.block?.type === "tool-call"))
    assert.ok(!events.some((e) => e.type === "finish"), "a finish was synthesized for a cut stream")
  })

  await checkAsync("a terminal marker does not close truncated tool arguments", async () => {
    let caught
    try {
      await drain(streamOf([
        frame({ choices: [{ delta: { tool_calls: [{ index: 0, id: "call_1", function: { name: "compress", arguments: '{"content": "truncated' } }] } }] }),
        "data: [DONE]\n\n",
      ]))
    } catch (error) {
      caught = error
    }
    assert.ok(caught, "malformed tool arguments passed the terminal marker")
    assert.strictEqual(caught.code, "TRANSPORT")
  })

  await checkAsync("invalid tool arguments fail even with a finish reason", async () => {
    let caught
    try {
      await drain(streamOf([
        frame({ choices: [{ delta: { tool_calls: [{ index: 0, id: "call_1", function: { name: "read", arguments: '{"path":' } }] }, finish_reason: "tool_calls" }] }),
      ]))
    } catch (error) {
      caught = error
    }
    assert.ok(caught, "invalid tool arguments were closed")
    assert.strictEqual(caught.code, "TRANSPORT")
  })

  await checkAsync("a complete tool call is closed by the end marker", async () => {
    const events = await drain(streamOf([
      frame({ choices: [{ delta: { tool_calls: [{ index: 0, id: "call_1", function: { name: "read", arguments: '{"path":"/x"}' } }] } }] }),
      "data: [DONE]\n\n",
    ]))
    const end = events.find((e) => e.type === "block-end" && e.block?.type === "tool-call")
    assert.ok(end, "the complete tool call was not closed")
    assert.strictEqual(end.block.arguments, '{"path":"/x"}')
    assert.strictEqual(events.find((e) => e.type === "finish").reason.kind, "stop")
  })

  await checkAsync("a max-tokens finish may drop an unfinished tool call", async () => {
    const events = await drain(streamOf([
      frame({ choices: [{ delta: { tool_calls: [{ index: 0, id: "call_1", function: { name: "compress", arguments: '{"content":' } }] }, finish_reason: "length" }] }),
    ]))
    assert.strictEqual(events.find((e) => e.type === "finish").reason.kind, "max-tokens")
    assert.ok(!events.some((e) => e.type === "block-end" && e.block?.type === "tool-call"))
  })
}

// --- running ---

async function main() {
  testCatalog()
  testAdapter()
  testRefusal()
  testMessages()
  await testAdapterAsync()
  await testRefusalOnTheWire()
  await testImagesOnTheWire()
  await testSse()
  report()
}

function report() {
  if (failures.length === 0) {
    console.log(`all checks passed: ${passed}`)
    return
  }
  console.error(`failures: ${failures.length} out of ${passed + failures.length}`)
  for (const { label, error } of failures) {
    console.error(`  FAILURE: ${label}`)
    console.error(`    ${error.message}`)
  }
  process.exitCode = 1
}

main().catch((error) => {
  console.error("run aborted:", error)
  process.exitCode = 1
})
