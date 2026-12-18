import { useQuery } from '@tanstack/react-query'
import { useAuthStore } from '@/stores/auth'

export function useMarketReport<T>(path: string, parse: (value: unknown) => T) {
  const session = useAuthStore(state => state.session)
  return useQuery({
    queryKey: ['market-report', session?.user.id, path],
    enabled: Boolean(session), staleTime: 60_000, retry: false,
    queryFn: async ({ signal }) => {
      const res = await fetch(`/api/market/${path}`, {
        signal, headers: { Authorization: `Bearer ${session?.access_token}` },
      })
      if (!res.ok) throw new Error(`Market report unavailable (${res.status})`)
      return parse(await res.json())
    },
  })
}
