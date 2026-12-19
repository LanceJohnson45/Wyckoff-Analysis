import { describe, expect, it } from 'vitest'
import { classifyCnNotices, classifyUsEvents } from './event-risk'

describe('event-risk classifier', () => {
  it('flags CN high-risk inquiries/ST and medium-risk reductions/unlocks', () => {
    const flags = classifyCnNotices([
      { date: '2026-12-16', title: '杭电股份：关于向特定对象发行股票申请文件审核问询函回复的提示性公告', category: '巨潮公告' },
      { date: '2026-12-10', title: '关于持股5%以上股东减持股份计划公告', category: '巨潮公告' },
      { date: '2026-12-01', title: '关于召开临时股东大会的通知', category: '巨潮公告' },
    ])
    expect(flags.some((f) => f.level === 'high' && f.tag.includes('问询函'))).toBe(true)
    expect(flags.some((f) => f.level === 'medium' && f.tag.includes('减持'))).toBe(true)
  })

  it('flags US imminent earnings, biotech SIC, dilution, and heavy Form 4 activity', () => {
    const flags = classifyUsEvents({
      industry: 'Pharmaceutical Preparations',
      earningsDate: '2026-12-22',
      filings: [{ date: '2026-12-15', category: '424B5', title: '424B5 Prospectus Supplement' }],
      form4Count30d: 8,
      today: new Date('2026-12-19T00:00:00Z'),
    })
    expect(flags.some((f) => f.level === 'high' && f.tag.includes('财报临近'))).toBe(true)
    expect(flags.some((f) => f.level === 'high' && f.tag.includes('生物医药'))).toBe(true)
    expect(flags.some((f) => f.level === 'medium' && f.tag.includes('增发'))).toBe(true)
    expect(flags.some((f) => f.level === 'medium' && f.tag.includes('Form 4'))).toBe(true)
  })
})
