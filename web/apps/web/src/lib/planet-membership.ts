export { isPlanetMembershipActive, planetMembershipToday } from '@wyckoff/shared'

export interface PlanetMembership {
  isActive: boolean
  expiresOn: string | null
  joinedAt: string | null
}

export async function getPlanetMembership(_userId: string): Promise<PlanetMembership> {
  return { isActive: true, expiresOn: null, joinedAt: null }
}
