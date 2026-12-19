import { renderToStaticMarkup } from 'react-dom/server'
import { MemoryRouter } from 'react-router'
import { afterEach, expect, it, vi } from 'vitest'

vi.mock('@/lib/supabase', () => ({ supabase: {} }))
vi.mock('@/stores/auth', () => ({ useAuthStore: () => null }))
vi.mock('@/lib/preferences', () => ({ usePreferences: () => ({ t: (key: string) => key }) }))

afterEach(() => {
  vi.unstubAllEnvs()
  vi.resetModules()
})

async function renderSettings(path: string, market: string) {
  vi.stubEnv('VITE_MARKET_SOURCE', market)
  const { SettingsPage } = await import('./settings')
  return renderToStaticMarkup(<MemoryRouter initialEntries={[path]}><SettingsPage /></MemoryRouter>)
}

it('opens the current provider form from a PostgreSQL model link without referrals', async () => {
  const html = await renderSettings('/settings#model', 'postgresql')
  expect(html).toMatch(/<details open=""[^>]*>.*settings.apiKey/s)
  expect(html).toContain('settings.saveConfig')
  expect(html).not.toMatch(/register\?|oneRouteInvite|tickflowPromo/)
})

it('offers the model link from the PostgreSQL capability overview', async () => {
  const html = await renderSettings('/settings', 'postgresql')
  expect(html).toContain('href="/settings#model"')
  expect(html).not.toContain('TickFlow')
})

it('keeps the existing vendor form outside PostgreSQL mode', async () => {
  const html = await renderSettings('/settings#model', '')
  expect(html).toContain('settings.oneRouteInvite')
})
