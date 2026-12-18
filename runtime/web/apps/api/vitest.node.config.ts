import { defineConfig } from 'vitest/config'

export default defineConfig({
  test: { environment: 'node', include: ['src/services/**/*.pg.test.ts'], restoreMocks: true },
})
