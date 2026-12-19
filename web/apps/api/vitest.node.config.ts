import { defineConfig } from 'vitest/config'

export default defineConfig({
  test: { environment: 'node', include: ['src/services/**/*.{pg,node}.test.ts'], restoreMocks: true },
})
