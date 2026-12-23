import {
  Activity,
  BarChart3,
  BookOpenCheck,
  ClipboardList,
  Gauge,
  LineChart,
  ListChecks,
  WalletCards,
  Zap,
  type LucideIcon,
} from 'lucide-react'
import type { TranslationKey } from '@/lib/preferences'

export type DeskMarket = 'cn' | 'us'

export interface DeskScenario {
  id: string
  title: string
  eyebrow: string
  description: string
  prompt: string
  Icon: LucideIcon
  toneClass: string
}

export interface DeskShortcut {
  title: string
  description: string
  prompt: string
  Icon: LucideIcon
  metric: string
}

export const SCENARIOS: DeskScenario[] = [
  {
    id: 'premarket',
    title: '盘前',
    eyebrow: '市场先验',
    description: '水温、持仓、候选池先排队。',
    prompt: '做一次 A 股盘前读盘（仅分析 A 股，不看美股）：先调用 market_overview(market="cn") 看市场水温和风险状态，再调用 view_portfolio(market="cn") 查看 A 股账户持仓，结合最新 A 股收盘候选池（screen_stocks market="cn"）和 A 股威科夫形态复盘（query_recommendations market="cn"），给出今天只需要盯的 3 件事。',
    Icon: Gauge,
    toneClass: 'border-sky-200 bg-sky-50/75 text-sky-900 dark:border-sky-500/30 dark:bg-sky-500/10 dark:text-sky-100',
  },
  {
    id: 'intraday',
    title: '盘中',
    eyebrow: '临场判断',
    description: '先判断该进攻、等待还是防守。',
    prompt: '做一次 A 股盘中读盘（仅分析 A 股，不看美股）：先调用 market_overview(market="cn") 读取实时市场水温与广度，再判断当前更适合进攻、等待还是防守；如果需要我补 A 股代码，请直接问我。',
    Icon: Activity,
    toneClass: 'border-emerald-200 bg-emerald-50/75 text-emerald-900 dark:border-emerald-500/30 dark:bg-emerald-500/10 dark:text-emerald-100',
  },
  {
    id: 'tail',
    title: '尾盘',
    eyebrow: '明日线索',
    description: '结合 A 股收盘漏斗和趋势观察池找明日线索。',
    prompt: '做一次 A 股尾盘/收盘机会筛选（仅分析 A 股，不要读取美股）：调用 screen_stocks(market="cn") 读取最新 A 股收盘漏斗选股（买点确认候选与趋势观察池），按威科夫量价证据强弱列出明天值得观察的 A 股标的，并给出触发条件、参考支撑和失效条件。',
    Icon: Zap,
    toneClass: 'border-amber-200 bg-amber-50/80 text-amber-900 dark:border-amber-500/30 dark:bg-amber-500/10 dark:text-amber-100',
  },
  {
    id: 'review',
    title: '复盘',
    eyebrow: '收盘复盘',
    description: '回看大盘广度、形态复盘与持仓。',
    prompt: '做一次 A 股收盘复盘（仅分析 A 股，不要读取美股）：先调用 market_overview(market="cn") 读取市场水温（主要指数与全市场涨跌家数广度），再结合最新 A 股收盘漏斗候选（screen_stocks market="cn"）、近期 A 股威科夫形态复盘（query_recommendations market="cn"）以及 view_portfolio(market="cn") 的 A 股账户持仓，总结今天市场强弱、哪些触发信号近期表现更稳、哪些需要回避，以及明天最需要盯的 3 件事。',
    Icon: BookOpenCheck,
    toneClass: 'border-rose-200 bg-rose-50/75 text-rose-900 dark:border-rose-500/30 dark:bg-rose-500/10 dark:text-rose-100',
  },
]

export const SHORTCUTS: DeskShortcut[] = [
  {
    title: '市场水温',
    description: '主要指数、量比与全市场涨跌家数。',
    prompt: '先调用 market_overview(market="cn") 读取 A 股市场水温（实时指数、涨跌广度与日线量比，不看美股），告诉我今天的 A 股市场环境、风险级别和仓位倾向。',
    Icon: BarChart3,
    metric: '先验',
  },
  {
    title: '持仓风险',
    description: '把我的持仓按处理优先级排序。',
    prompt: '调用 view_portfolio(market="cn") 查看我的 A 股账户持仓（不看美股），并按“需要处理、继续观察、暂不操作”分组，给出每只票的风险点和下一步。',
    Icon: WalletCards,
    metric: '持仓',
  },
  {
    title: '候选漏斗',
    description: '高分候选先给交易条件。',
    prompt: '调用 screen_stocks(market="cn") 读取 A 股漏斗选股（仅分析 A 股，不要读取美股），把结果按质量、形态阶段和证据强弱排序，并告诉我最值得盯的前 5 只 A 股（含触发条件与参考支撑位）。',
    Icon: ListChecks,
    metric: '候选',
  },
  {
    title: '形态复盘',
    description: '回看近期入选标的 T+N 表现。',
    prompt: '调用 query_recommendations(market="cn") 读取最近 A 股威科夫形态复盘（仅分析 A 股，不看美股），查看近期入选候选在 T+1 到 T+5 的真实表现，挑出表现最稳和走弱的典型标的做对比分析。',
    Icon: LineChart,
    metric: '复盘',
  },
  {
    title: '信号归因',
    description: '按触发形态统计近期胜率与涨跌。',
    prompt: '调用 query_attribution(market="cn") 与 query_recommendations(market="cn") 读取 A 股信号归因与形态复盘（仅分析 A 股，不看美股），按不同威科夫触发形态（如 Spring、Effort vs Result、LPS、SOS）汇总近期入选数量和 T+N 平均涨跌，用通俗易懂的语言解释哪些信号近期更有效、当前该重点关注还是控制仓位。',
    Icon: ClipboardList,
    metric: '归因',
  },
]

export function getScenariosForMarket(market: DeskMarket): DeskScenario[] {
  if (market === 'cn') return SCENARIOS
  return [
    {
      ...SCENARIOS[0]!,
      description: '美股大盘(SPY/QQQ/IWM)、持仓与美股候选池。',
      prompt: '做一次美股盘前读盘：先看美股大盘（SPY.US / QQQ.US / IWM.US）近期量价水温，再调用 view_portfolio(market="us") 查看美股美元账户持仓、最新美股收盘漏斗候选池（screen_stocks market=us）和威科夫形态复盘，给出今晚只需要盯的 3 件事。',
    },
    {
      ...SCENARIOS[1]!,
      description: '判断美股当前更适合进攻、等待还是防守。',
      prompt: '做一次美股盘中读盘：先看美股三大指数（SPY.US / QQQ.US / IWM.US）结构，再判断今晚美股更适合进攻、等待还是防守；如果需要我补美股代码，请直接问我。',
    },
    {
      ...SCENARIOS[2]!,
      description: '结合美股收盘漏斗和趋势观察池找明日线索。',
      prompt: '做一次美股收盘机会筛选（仅分析美股，不要读取 A 股）：调用 screen_stocks(market="us") 读取最新美股收盘漏斗选股（含买点确认候选与趋势观察池），按威科夫量价证据强弱列出下一交易日值得观察的美股标的，并给出触发条件、参考支撑和失效条件。',
    },
    {
      ...SCENARIOS[3]!,
      description: '回看美股大盘、美股形态复盘与持仓。',
      prompt: '做一次美股收盘复盘：先看美股三大指数（SPY.US / QQQ.US / IWM.US）表现，再结合最新美股收盘漏斗候选、近期美股威科夫形态复盘（各触发信号的 T+N 表现）以及 view_portfolio(market="us") 的美股美元账户持仓，总结美股强弱和下一交易日最需要盯的 3 件事。',
    },
  ]
}

export function getShortcutsForMarket(market: DeskMarket): DeskShortcut[] {
  if (market === 'cn') return SHORTCUTS
  return [
    {
      ...SHORTCUTS[0]!,
      description: 'SPY / QQQ / IWM 量价结构与美股风险。',
      prompt: '查看美股大盘水温（SPY.US、QQQ.US、IWM.US 近期量价与相对强弱），告诉我当前美股市场环境、风险级别和仓位倾向。',
    },
    {
      ...SHORTCUTS[1]!,
      prompt: '调用 view_portfolio(market="us") 查看我的美股美元账户持仓（不看 A 股），按“需要处理、继续观察、暂不操作”分组，给出每只票的风险点和下一步。',
    },
    {
      ...SHORTCUTS[2]!,
      prompt: '运行美股漏斗选股（screen_stocks market=us），把结果按分数、形态阶段和证据强弱排序，并告诉我最值得盯的前 5 只美股（含触发条件与参考支撑位）。',
    },
    {
      ...SHORTCUTS[3]!,
      prompt: '读取最近美股威科夫形态复盘，查看近期入选美股候选在 T+1 到 T+5 的真实表现，挑出表现最稳和走弱的典型标的做对比分析。',
    },
    {
      ...SHORTCUTS[4]!,
      prompt: '读取美股信号归因与形态复盘，按不同威科夫触发形态（Spring、Effort vs Result、LPS、SOS）汇总近期美股入选数量和 T+N 平均涨跌，用通俗易懂的语言解释哪些信号近期更有效。',
    },
  ]
}

export function chatPromptSuggestions(t: (key: TranslationKey) => string): string[] {
  return [
    t('chat.prompt.portfolio'),
    t('chat.prompt.market'),
    t('chat.prompt.recent'),
    t('chat.prompt.search'),
    t('chat.prompt.screen'),
    t('chat.prompt.strategy'),
  ]
}
