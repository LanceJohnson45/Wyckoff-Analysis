import { describe, expect, it, vi } from 'vitest'
import { handleScheduledWorkflows, resolveScheduledWorkflows } from './workflow-scheduler'

describe('resolveScheduledWorkflows (deploy branch)', () => {
  it('maps weekday CN/US/premarket and Sunday DB maintenance UTC slots accurately', () => {
    expect(resolveScheduledWorkflows(Date.parse('2026-12-07T00:20:00Z'))).toEqual([
      { workflow: 'premarket_risk.yml', inputs: { backstop: 'true' } },
    ])
    expect(resolveScheduledWorkflows(Date.parse('2026-12-07T10:00:00Z'))).toEqual([
      { workflow: 'wyckoff_funnel.yml' },
    ])
    expect(resolveScheduledWorkflows(Date.parse('2026-12-07T21:35:00Z'))).toEqual([
      { workflow: 'wyckoff_funnel_us.yml' },
    ])
    expect(resolveScheduledWorkflows(Date.parse('2026-12-06T19:00:00Z'))).toEqual([
      { workflow: 'db_maintenance.yml' },
    ])
    // HK & unused slots are disabled
    expect(resolveScheduledWorkflows(Date.parse('2026-12-07T08:35:00Z'))).toEqual([])
    expect(resolveScheduledWorkflows(Date.parse('2026-12-05T10:00:00Z'))).toEqual([])
  })
})

describe('handleScheduledWorkflows', () => {
  it('posts workflow_dispatch to LanceJohnson45/Wyckoff-Analysis deploy branch', async () => {
    const fetchMock = vi.fn().mockResolvedValue(new Response(null, { status: 204 }))
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
    const outcomes = await handleScheduledWorkflows(
      { cron: '0 10 * * MON-FRI', scheduledTime: Date.parse('2026-12-07T10:00:00Z') },
      { GH_ACTIONS_DISPATCH_TOKEN: 'ghp_test_token' },
      fetchMock as unknown as typeof fetch,
    )

    expect(outcomes).toEqual([{ workflow: 'wyckoff_funnel.yml', status: 204, ok: true }])
    expect(fetchMock).toHaveBeenCalledTimes(1)
    const [url, init] = fetchMock.mock.calls[0]!
    expect(url).toBe('https://api.github.com/repos/LanceJohnson45/Wyckoff-Analysis/actions/workflows/wyckoff_funnel.yml/dispatches')
    expect(JSON.parse(String(init?.body))).toEqual({ ref: 'deploy' })
    warn.mockRestore()
  })

  it('skips cleanly and calls noRetry when GH_ACTIONS_DISPATCH_TOKEN is absent', async () => {
    const noRetry = vi.fn()
    const fetchMock = vi.fn()
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
    const outcomes = await handleScheduledWorkflows(
      { cron: '0 10 * * MON-FRI', scheduledTime: Date.parse('2026-12-07T10:00:00Z'), noRetry },
      {},
      fetchMock as unknown as typeof fetch,
    )

    expect(outcomes).toEqual([])
    expect(noRetry).toHaveBeenCalledTimes(1)
    expect(fetchMock).not.toHaveBeenCalled()
    warn.mockRestore()
  })

  it('marks 403 permanent failures as noRetry and throws', async () => {
    const noRetry = vi.fn()
    const fetchMock = vi.fn().mockResolvedValue(new Response('forbidden', { status: 403 }))
    const err = vi.spyOn(console, 'error').mockImplementation(() => {})
    await expect(
      handleScheduledWorkflows(
        { cron: '20 0 * * MON-FRI', scheduledTime: Date.parse('2026-12-07T00:20:00Z'), noRetry },
        { GH_ACTIONS_DISPATCH_TOKEN: 'ghp_test_token' },
        fetchMock as unknown as typeof fetch,
      ),
    ).rejects.toThrow('premarket_risk.yml:403')
    expect(noRetry).toHaveBeenCalledTimes(1)
    err.mockRestore()
  })
})
