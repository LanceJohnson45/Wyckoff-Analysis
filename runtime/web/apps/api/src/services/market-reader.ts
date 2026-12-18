import type { DailyMarketReader, KlineRow, MarketBreadth } from '@wyckoff/shared'
import postgres from 'postgres'

export function marketKey(raw: string, index = false): string {
  const code = raw.trim().toUpperCase()
  if (/^\d{6}(\.(SH|SZ|BJ))?$/.test(code)) {
    const isIndex = index || /^000\d{3}\.SH$|^399\d{3}\.SZ$/.test(code)
    return `${isIndex ? 'INDEX:CN:' : ''}${code.slice(0, 6)}`
  }
  if (/^\d{1,5}\.HK$/.test(code)) return `HK:${Number(code.slice(0, -3)).toString().padStart(4, '0')}.HK`
  const ticker = code.replace(/\.US$/, '')
  if (!/^[A-Z][A-Z0-9]{0,15}([.-][A-Z0-9]{1,6})?$/.test(ticker)) throw new Error('行情代码无效')
  return `${index ? 'INDEX:' : ''}US:${ticker.replace('.', '-')}`
}

export function createMarketReader(dsn: string): DailyMarketReader {
  const sql = postgres(dsn, {
    max: 3, connect_timeout: 6, idle_timeout: 15,
    connection: { default_transaction_read_only: true, statement_timeout: 15000 },
    onnotice: () => {},
  })
  const reader: DailyMarketReader = async (symbols, count, index = false) => {
    const requested = [...new Set(symbols)]
    if (!requested.length) return {}
    if (requested.length > 100 || !Number.isInteger(count) || count < 1 || count > 1000) throw new Error('日线范围无效')
    const keys = requested.map(s => marketKey(s, index))
    const us = keys.filter(k => k.startsWith('US:') || k.startsWith('INDEX:US:'))
    const other = keys.filter(k => !us.includes(k))
    const rows = (await Promise.all([
      us.length ? sql<(KlineRow & { symbol: string })[]>`
      SELECT u.symbol, to_char(b.date, 'YYYY-MM-DD') AS date, b.open, b.high, b.low, b.close, b.volume
      FROM unnest(string_to_array(${[...new Set(us)].join(',')}::text, ',')) AS u(symbol)
      CROSS JOIN LATERAL (
        SELECT date, open, high, low, close, volume FROM public.us_daily_bars
        WHERE symbol = replace(regexp_replace(u.symbol, '^(INDEX:)?US:', ''), '-', '.')
          AND date <= current_date
        ORDER BY date DESC LIMIT ${count}
      ) b ORDER BY u.symbol, b.date` : [],
      other.length ? sql<(KlineRow & { symbol: string })[]>`
      SELECT u.symbol, to_char(b.date, 'YYYY-MM-DD') AS date, b.open, b.high, b.low, b.close, b.volume
      FROM unnest(string_to_array(${[...new Set(other)].join(',')}::text, ',')) AS u(symbol)
      CROSS JOIN LATERAL (
        SELECT date, open, high, low, close, volume FROM public.stock_hist_cache
        WHERE symbol = u.symbol AND adjust = 'qfq' AND date <= current_date
        ORDER BY date DESC LIMIT ${count}
      ) b ORDER BY u.symbol, b.date` : [],
    ])).flat()
    const grouped = new Map<string, KlineRow[]>()
    for (const { symbol, ...bar } of rows) {
      const history = grouped.get(symbol) ?? []
      const { open, high, low, close, volume } = bar
      if ([open, high, low, close, volume].every(Number.isFinite) && low > 0 && volume >= 0
        && low <= Math.min(open, close) && high >= Math.max(open, close)) history.push(bar)
      else history.length = 0
      grouped.set(symbol, history)
    }
    return Object.fromEntries(requested.map((s, i) => [s, grouped.get(keys[i]!) ?? []]))
  }
  let cached: { at: number; value: MarketBreadth } | null = null
  reader.breadth = async () => {
    if (cached && Date.now() - cached.at < 5 * 60_000) return cached.value
    // 以沪深300最新交易日为锚点，避免对全表 max(date) 扫描；A股个股缓存按该日聚合涨跌家数。
    const [anchor] = await sql<{ date: string }[]>`
      SELECT to_char(max(date), 'YYYY-MM-DD') AS date FROM public.stock_hist_cache
      WHERE symbol = 'INDEX:CN:000300' AND adjust = 'qfq' AND date <= current_date`
    if (!anchor?.date) return null
    const [row] = await sql<{ total: number; up: number; down: number; flat: number; up5: number; down5: number }[]>`
      SELECT count(*)::int AS total,
        count(*) FILTER (WHERE pct_chg > 0)::int AS up,
        count(*) FILTER (WHERE pct_chg < 0)::int AS down,
        count(*) FILTER (WHERE pct_chg = 0)::int AS flat,
        count(*) FILTER (WHERE pct_chg >= 5)::int AS up5,
        count(*) FILTER (WHERE pct_chg <= -5)::int AS down5
      FROM public.stock_hist_cache
      WHERE date = ${anchor.date}::date AND adjust = 'qfq' AND symbol ~ '^[0-9]{6}$' AND pct_chg IS NOT NULL`
    if (!row || row.total < 1000) return null // 覆盖不足时不输出，防止拿残缺样本当全市场广度
    const value: MarketBreadth = { date: anchor.date, ...row }
    cached = { at: Date.now(), value }
    return value
  }
  return reader
}
