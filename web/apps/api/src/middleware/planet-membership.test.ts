import { describe, expect, it } from 'vitest'
import { isActivePlanetMember } from './planet-membership'

describe('planet membership middleware (self-hosted deploy)', () => {
  it('always authorizes authenticated users without querying planet_members', async () => {
    await expect(isActivePlanetMember({} as never, 'user-1')).resolves.toBe(true)
  })
})
