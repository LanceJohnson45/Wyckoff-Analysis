import type { ReactNode } from 'react'
import { useQuery, type UseQueryResult } from '@tanstack/react-query'
import { getPlanetMembership, type PlanetMembership } from '@/lib/planet-membership'

export function usePlanetMembership(userId: string | undefined) {
  return useQuery({
    queryKey: ['planet-membership', userId],
    queryFn: () => getPlanetMembership(userId || ''),
    enabled: !!userId,
  })
}

export function planetMembershipGateView(
  _membership: UseQueryResult<PlanetMembership>,
  _loadingView: ReactNode,
  _lockedView: ReactNode,
): ReactNode | null {
  return null
}
