import type { Env } from './app'
import { handleScheduledWorkflows } from './services/workflow-scheduler'

/**
 * 精简版 Cloudflare Worker（免费版兼容）：仅负责定时触发 deploy 分支 GitHub Actions。
 * 业务 API 全量运行在自有 VPS 的 wyckoff-api.service（Node 进程）。
 */
export default {
  fetch: () => new Response(JSON.stringify({ ok: true, role: 'wyckoff-deploy-scheduler' }), {
    headers: { 'content-type': 'application/json' },
  }),
  scheduled: async (controller: ScheduledController, env: Env) => {
    await handleScheduledWorkflows(controller, env)
  },
}
