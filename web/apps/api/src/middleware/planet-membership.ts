import { createMiddleware } from 'hono/factory'
import type { Env } from '../app'
import { createUserSupabase, type AuthContext } from './auth'

/** 个人自部署分支：取消星球会员拦截，所有已登录用户直接放行。 */
export const planetMemberMiddleware = createMiddleware<{
  Bindings: Env
  Variables: { auth: AuthContext }
}>(async (_c, next) => {
  await next()
})

export async function isActivePlanetMember(
  _supabase: ReturnType<typeof createUserSupabase>,
  _userId: string,
): Promise<boolean> {
  return true
}
