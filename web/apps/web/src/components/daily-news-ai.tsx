import { useEffect, useRef, useState } from 'react'
import { Sparkles, Square, RotateCcw } from 'lucide-react'
import { useAuthStore } from '@/stores/auth'
import { loadLLMConfigCandidates } from '@/lib/chat-agent'
import { streamLLMResponseWithFallback } from '@/lib/llm-stream'
import { MarkdownContent } from '@/components/markdown'

interface DailyNewsSection {
  heading: string
  lines: string[]
}

interface DailyNewsArticle {
  id: string
  title: string
  publishedAt: string
  url: string
  sections: DailyNewsSection[]
}

const EXCLUDED_HEADING = /公告|个股|停复牌|停牌|复牌|增减持|减持|回购|解禁|质押|龙虎榜|异动|风险提示|业绩预告|业绩快报|中签|新股|申购/

const SYSTEM_PROMPT = `你是资深 A 股宏观政策与资金博弈分析师。请基于用户提供的「每日资讯」内容（聚焦宏观、行业、政策与产业新闻，严格忽略任何个股公告、增减持、停复牌、回购、业绩快报等单公司事项）进行结构化研判。

要求：
- 客观克制，区分“实质性增量政策/落地动作”与“常规表态/旧闻炒冷饭/情绪吹风”，不要强行编造利好。
- 严格按以下五个维度输出 Markdown：
  1. **战略与政策意图**：这些新闻反映了什么国家战略、产业方向或监管/政策意图？是边际转向、加码落地还是例行表态？
  2. **与股市板块的联系**：直接与间接影响哪些 A 股板块/题材主线，传导逻辑链条是什么（上游/中游/下游/情绪映射）？
  3. **主力资金视角与运作思路**：主力资金会如何解读？可能借题发挥运作哪些方向，更偏向借势启动/扩散轮动，还是借利好兑现派发？
  4. **当前盘面反应评估**：按消息新鲜度与市场常见预期差判断，哪些板块大概率已经提前抢跑或有所反映，哪些仍具预期差？（提示需结合盘面涨停板块、封单与成交量交叉验证，不要把推测当成实时事实）
  5. **后续进展与验证锚点**：接下来有哪些关键事件节点、政策细则、数据发布或盘面承接/证伪信号需要跟踪？
- 最后给出一段不超过 3 行的「总结与风险提示」。`

const resultCache = new Map<string, string>()

function buildPayload(article: DailyNewsArticle): { text: string; skipped: number } {
  const kept = article.sections.filter((s) => !EXCLUDED_HEADING.test(s.heading))
  const skipped = article.sections.length - kept.length
  const target = kept.length > 0 ? kept : article.sections
  const body = target
    .map((s) => `【${s.heading}】\n${s.lines.join('\n')}`)
    .join('\n\n')
    .slice(0, 12_000)
  return {
    text: `标题：${article.title}\n时间：${article.publishedAt || '未知'}\n\n${body}`,
    skipped,
  }
}

export function DailyNewsAiPanel({ article }: { article: DailyNewsArticle }) {
  const user = useAuthStore((s) => s.user)
  const [report, setReport] = useState(() => resultCache.get(article.id) ?? '')
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState('')
  const [skippedCount, setSkippedCount] = useState(0)
  const abortRef = useRef<AbortController | null>(null)
  const bufRef = useRef('')

  useEffect(() => {
    abortRef.current?.abort()
    setLoading(false)
    setError('')
    setReport(resultCache.get(article.id) ?? '')
    setSkippedCount(buildPayload(article).skipped)
    return () => { abortRef.current?.abort() }
  }, [article])

  async function runAnalysis() {
    const userId = user?.id
    if (!userId) { setError('请先登录后再使用 AI 解读。'); return }
    abortRef.current?.abort()
    const abort = new AbortController()
    abortRef.current = abort
    setError('')
    setReport('')
    setLoading(true)
    bufRef.current = ''

    try {
      const configs = await loadLLMConfigCandidates(userId, 'analysis')
      if (!configs.length) throw new Error('未配置分析模型，请先在「设置」中配置 LLM。')
      const payload = buildPayload(article)
      setSkippedCount(payload.skipped)
      const full = await streamLLMResponseWithFallback(
        configs,
        [
          { role: 'system', content: SYSTEM_PROMPT },
          { role: 'user', content: payload.text },
        ],
        {
          signal: abort.signal,
          maxTokens: 3500,
          onDelta: (chunk) => {
            bufRef.current += chunk
            setReport(bufRef.current)
          },
        },
      )
      if (abort.signal.aborted) return
      const finalText = full || bufRef.current
      setReport(finalText)
      resultCache.set(article.id, finalText)
    } catch (err) {
      if (abort.signal.aborted) return
      setError(err instanceof Error ? err.message : 'AI 分析失败，请稍后重试。')
    } finally {
      if (!abort.signal.aborted) setLoading(false)
    }
  }

  return (
    <section className="rounded-xl border border-primary/25 bg-primary/5 p-4 space-y-3">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex flex-wrap items-center gap-2">
          <span className="inline-flex items-center gap-1.5 text-sm font-semibold text-primary">
            <Sparkles size={15} /> AI 每日新闻解读
          </span>
          <span className="text-[11px] text-muted-foreground">
            聚焦政策意图 · 板块传导 · 主力思路 · 盘面反应 · 后续进展
            {skippedCount > 0 ? `（已自动忽略 ${skippedCount} 个个股/公告章节）` : ''}
          </span>
        </div>
        <div className="flex items-center gap-2">
          {loading ? (
            <button
              type="button"
              onClick={() => { abortRef.current?.abort(); setLoading(false) }}
              className="inline-flex items-center gap-1 rounded-lg border border-border bg-background px-2.5 py-1 text-xs hover:bg-muted"
            >
              <Square size={11} /> 停止
            </button>
          ) : (
            <button
              type="button"
              onClick={() => void runAnalysis()}
              className="inline-flex items-center gap-1.5 rounded-lg bg-primary px-3 py-1 text-xs font-medium text-primary-foreground hover:opacity-90"
            >
              {report ? <RotateCcw size={12} /> : <Sparkles size={12} />}
              {report ? '重新分析' : 'AI 分析每日新闻'}
            </button>
          )}
        </div>
      </div>

      {error && <p className="text-xs text-destructive">{error}</p>}
      {!report && !loading && !error && (
        <p className="text-xs text-muted-foreground">
          点击「AI 分析每日新闻」，模型将自动过滤个股公告类章节，仅从宏观战略、政策意图、板块联动、主力运作与后续验证锚点五个维度给出解读。
        </p>
      )}
      {(report || loading) && (
        <div className="rounded-lg border border-border/60 bg-background/80 p-4 text-sm">
          <MarkdownContent content={report || '正在读取新闻并生成解读...'} streaming={loading} />
        </div>
      )}
    </section>
  )
}
