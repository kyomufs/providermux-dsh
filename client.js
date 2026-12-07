// The settings surfaces of providermux-dsh in the DSH Web client.
//
// The host half exposes a Config section named after this package. This module
// mounts an editor for that section as its own Settings page. The values are
// read and written with the client's ConfigForms service, so the host keeps
// ownership of validation and the profile file.
window.__ModuleLoader__.load({
  id: 'providermux-dsh',
  factory(require) {
    const React = require('react')
    const h = React.createElement
    const PKG = 'providermux-dsh'

    const colors = {
      label: 'var(--dsw-alias-label-primary, inherit)',
      secondary: 'var(--dsw-alias-label-secondary, #6b7280)',
      tertiary: 'var(--dsw-alias-label-tertiary, #6b7280)',
      border: 'var(--dsw-alias-border-l2, #d1d5db)',
      layer: 'var(--dsw-alias-bg-layer-1, transparent)',
      card: 'var(--dsw-alias-settings-card-fill, transparent)',
      cardBorder: 'var(--dsw-alias-settings-card-stroke, #e5e7eb)',
      error: 'var(--dsw-alias-state-error-primary, #dc2626)',
    }

    const styles = {
      root: { display: 'flex', flexDirection: 'column', gap: '12px', maxWidth: '720px', paddingTop: '4px' },
      title: { margin: 0, fontSize: '16px', lineHeight: '24px', fontWeight: 500, color: colors.label },
      intro: { margin: 0, fontSize: '14px', lineHeight: '22px', color: colors.tertiary },
      card: {
        display: 'flex', flexDirection: 'column', gap: '16px', marginTop: '4px',
        padding: '16px', border: `0.5px solid ${colors.cardBorder}`,
        background: colors.card, borderRadius: 'var(--dsw-radius-xl, 20px)',
      },
      heading: { margin: 0, fontSize: '16px', fontWeight: 600, color: colors.label },
      hint: { margin: 0, fontSize: '13px', lineHeight: 1.5, color: colors.secondary },
      field: { display: 'flex', flexDirection: 'column', gap: '6px' },
      label: { fontSize: '13px', fontWeight: 500, color: colors.label },
      input: {
        boxSizing: 'border-box', width: '100%', padding: '8px 10px',
        font: 'inherit', fontSize: '14px', color: colors.label,
        background: colors.layer, border: `1px solid ${colors.border}`,
        borderRadius: '6px', outline: 'none',
      },
      row: { display: 'flex', gap: '8px', alignItems: 'center', flexWrap: 'wrap' },
      button: {
        padding: '7px 14px', font: 'inherit', fontSize: '13px', fontWeight: 500,
        color: colors.label, background: colors.layer,
        border: `1px solid ${colors.border}`, borderRadius: '6px', cursor: 'pointer',
      },
      primary: {
        padding: '7px 14px', font: 'inherit', fontSize: '13px', fontWeight: 600,
        color: '#fff', background: '#2563eb', border: '1px solid #2563eb',
        borderRadius: '6px', cursor: 'pointer',
      },
      error: { margin: 0, fontSize: '13px', color: colors.error },
      status: { margin: 0, fontSize: '13px', color: colors.secondary },
    }

    function draftOf(value) {
      return {
        base: typeof value?.base === 'string' ? value.base : '',
        token: typeof value?.token === 'string' ? value.token : '',
      }
    }

    function ProvidermuxConfig(props) {
      const form = props.form
      const subscribe = React.useCallback((notify) => form.subscribe(notify), [form])
      const read = React.useCallback(() => form.getSnapshot(), [form])
      const snapshot = React.useSyncExternalStore(subscribe, read, read)
      const [draft, setDraft] = React.useState(() => draftOf(snapshot.value))
      const [saving, setSaving] = React.useState(false)
      const [error, setError] = React.useState('')
      const [saved, setSaved] = React.useState(false)

      React.useEffect(() => {
        if (snapshot.status === 'ready') setDraft(draftOf(snapshot.value))
      }, [snapshot.status, snapshot.revision])

      if (snapshot.status === 'unavailable') {
        return h('p', { style: styles.error },
          'This profile does not expose the providermux-dsh configuration section.')
      }
      if (snapshot.status === 'loading') {
        return h('p', { style: styles.status }, 'Loading the gateway configuration…')
      }

      const change = (field) => (event) => {
        const value = event.target.value
        setSaved(false)
        setError('')
        setDraft((current) => ({ ...current, [field]: value }))
      }

      const save = async () => {
        if (saving || !snapshot.writable) return
        setSaving(true)
        setError('')
        setSaved(false)
        try {
          const base = draft.base.trim()
          const token = draft.token.trim()
          const acceptedBase = await form.set('base', base)
          if (!acceptedBase) {
            setError('The gateway URL was rejected. Check that it is an http:// or https:// URL.')
            return
          }
          const acceptedToken = token === '' ? await form.unset('token') : await form.set('token', token)
          if (!acceptedToken) {
            setError('The token was rejected by the host.')
            return
          }
          setSaved(true)
        } catch (failure) {
          setError(String(failure?.message ?? failure))
        } finally {
          setSaving(false)
        }
      }

      const reset = () => {
        setDraft(draftOf(snapshot.value))
        setError('')
        setSaved(false)
      }

      const disabled = saving || !snapshot.writable

      return h('section', { style: styles.root, 'aria-label': 'ProviderMux gateway settings' },
        h('h2', { style: styles.title }, 'ProviderMux'),
        h('p', { style: styles.intro },
          'One gateway, every provider it serves. Each provider becomes its own route in the model selector.'),
        h('div', { style: styles.card },
          h('h3', { style: styles.heading }, 'Gateway'),
          h('p', { style: styles.hint },
            'Point the plugin at the daemon, and put the daemon token here when it runs in server mode.'),
          h('label', { style: styles.field },
            h('span', { style: styles.label }, 'Base URL'),
            h('input', {
              style: styles.input, type: 'url', name: 'base', spellCheck: false,
              value: draft.base, onChange: change('base'), disabled,
              placeholder: 'http://127.0.0.1:8787', 'aria-label': 'providermux base URL',
            }),
            h('span', { style: styles.hint },
              'For a remote daemon use its public origin, for example https://gateway.example.com.')),
          h('label', { style: styles.field },
            h('span', { style: styles.label }, 'Token'),
            h('input', {
              style: styles.input, type: 'password', name: 'token', autoComplete: 'off',
              value: draft.token, onChange: change('token'), disabled,
              placeholder: 'empty for a local daemon', 'aria-label': 'providermux token',
            }),
            h('span', { style: styles.hint },
              'Required when the daemon runs in server mode. Stored in the profile configuration.')),
          h('div', { style: styles.row },
            h('button', {
              style: disabled ? { ...styles.primary, opacity: 0.6, cursor: 'default' } : styles.primary,
              type: 'button', onClick: save, disabled,
            }, saving ? 'Saving…' : 'Save'),
            h('button', { style: styles.button, type: 'button', onClick: reset, disabled },
              'Reset'),
            saved ? h('span', { style: styles.status }, 'Saved. The plugin reconnects with the new values.') : null),
          snapshot.writable ? null : h('p', { style: styles.status },
            'This profile is read-only, so the configuration cannot be changed here.'),
          error === '' ? null : h('p', { style: styles.error, role: 'alert' }, error)))
    }

    // Navigation glyph for the Settings page: one gateway node feeding routes.
    function ProvidermuxIcon(props) {
      const size = props.size ?? 16
      return h('svg', {
        width: size, height: size, viewBox: '0 0 16 16', fill: 'none',
        'aria-hidden': true, focusable: false,
      },
      h('circle', { cx: 8, cy: 8, r: 2.6, stroke: 'currentColor', strokeWidth: 1.4 }),
      h('path', {
        d: 'M6.2 6.2 3.2 3.2M9.8 6.2l3-3M8 10.6v3.2',
        stroke: 'currentColor', strokeWidth: 1.4, strokeLinecap: 'round',
      }),
      h('circle', { cx: 3, cy: 3, r: 1.3, fill: 'currentColor' }),
      h('circle', { cx: 13, cy: 3, r: 1.3, fill: 'currentColor' }),
      h('circle', { cx: 8, cy: 14, r: 1.3, fill: 'currentColor' }))
    }

    return {
      inject: ['slots', 'configForms'],
      apply(ctx) {
        ctx.effect(() => ctx.configForms.whileServed([PKG], () => {
          const disposeSection = ctx.slots.inject('settings.section', () => ctx.slots.register({
            name: 'settings.section',
            id: 'providermux',
            order: 12,
            label: 'ProviderMux',
            inject: () => ({ form: ctx.configForms.get(PKG) }),
          }, ProvidermuxConfig))
          const disposeIcon = ctx.slots.inject('settings.section.icon', () => ctx.slots.register({
            name: 'settings.section.icon',
            id: 'providermux',
            order: 12,
            label: 'ProviderMux',
          }, ProvidermuxIcon))
          return () => {
            disposeIcon()
            disposeSection()
          }
        }), 'providermux-dsh:settings')
      },
    }
  },
})
