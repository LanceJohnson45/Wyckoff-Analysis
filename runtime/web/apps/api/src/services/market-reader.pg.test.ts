import { afterAll, beforeAll, describe, expect, it } from 'vitest'
import postgres from 'postgres'
import { createMarketReader } from './market-reader'

const dsn = process.env.MASSIVE_TEST_DATABASE_URL
if (!dsn) throw new Error('MASSIVE_TEST_DATABASE_URL must point to an isolated test database')
const testDsn: string = dsn

describe('market reader with isolated PostgreSQL', () => {
  const seed = postgres(testDsn)
  beforeAll(async () => {
    await seed`CREATE TABLE IF NOT EXISTS public.stock_hist_cache (
      symbol text, adjust text, date date, open float, high float, low float, close float, volume float)`
    await seed`CREATE TABLE IF NOT EXISTS public.us_daily_bars (
      symbol text, date date, open float, high float, low float, close float, volume float)`
    await seed`TRUNCATE public.stock_hist_cache, public.us_daily_bars`
    await seed`INSERT INTO public.stock_hist_cache VALUES
      ('000001','qfq',current_date-1,10,12,9,11,100),
      ('US:AAPL','qfq',current_date-1,999,999,999,999,1)`
    await seed`INSERT INTO public.us_daily_bars
      SELECT s, current_date-i, 10,12,9,11,100.25
      FROM unnest(ARRAY['AAPL','BRK.B','SPY']) s, generate_series(1,2) i`
  })
  afterAll(async () => { await seed.end() })

  it('uses the US table, retains CN bars and resolves class shares and SPY', async () => {
    const read = createMarketReader(testDsn)
    const rows = await read(['AAPL.US', 'BRK.B.US', '000001.SZ'], 2)
    expect(rows['AAPL.US']).toHaveLength(2)
    expect(rows['AAPL.US']?.[1]?.close).toBe(11)
    expect(rows['AAPL.US']?.[1]?.volume).toBe(100.25)
    expect(rows['BRK.B.US']).toHaveLength(2)
    expect(rows['000001.SZ']).toHaveLength(1)
    expect((await read(['SPY.US'], 1, true))['SPY.US']).toHaveLength(1)
    expect(await read(['ABSENT.US'], 1)).toEqual({ 'ABSENT.US': [] })
  })
})
