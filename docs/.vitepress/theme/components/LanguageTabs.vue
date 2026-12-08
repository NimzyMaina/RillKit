<script setup lang="ts">
import { computed } from 'vue'
import { useData, useRoute, withBase } from 'vitepress'

const route = useRoute()
const { site } = useData()

const PY_TO_TS: Record<string, string> = {
  '/guide/getting-started': '/typescript/guide/getting-started',
  '/guide/concepts': '/typescript/guide/concepts',
  '/guide/publishing': '/typescript/guide/publishing',
  '/guide/consuming': '/typescript/guide/consuming',
  '/guide/ack-policies': '/typescript/guide/ack-policies',
  '/guide/retries-and-dlq': '/typescript/guide/retries-and-dlq',
  '/guide/middleware': '/typescript/guide/middleware',
  '/guide/pydantic': '/typescript/guide/schema',
  '/guide/configuration': '/typescript/guide/configuration',
  '/guide/keys': '/typescript/guide/keys',
  '/guide/cluster': '/typescript/guide/cluster',
  '/guide/lifecycle': '/typescript/guide/lifecycle',
  '/guide/operations': '/typescript/guide/operations',
  '/guide/performance': '/typescript/guide/performance',
  '/guide/testing': '/typescript/guide/testing',
  '/guide/control-plane': '/typescript/guide/control-plane',
  '/guide/upgrading': '/typescript/guide/upgrading',
  '/guide/server': '/typescript/guide/server',
  '/guide/dashboard': '/typescript/guide/dashboard',
  '/reference/broker': '/typescript/reference/broker',
  '/reference/stream': '/typescript/reference/stream',
  '/reference/message': '/typescript/reference/message',
  '/reference/ack-policy': '/typescript/reference/ack-policy',
  '/reference/middleware': '/typescript/reference/middleware',
  '/reference/settings': '/typescript/reference/settings',
  '/reference/control': '/typescript/reference/control',
  '/reference/keys': '/typescript/reference/keys',
  '/reference/exceptions': '/typescript/reference/exceptions',
  '/examples/': '/typescript/examples/',
  '/examples/basic-worker': '/typescript/examples/basic-worker',
  '/examples/fastapi-publisher': '/typescript/examples/express-publisher',
  '/examples/graceful-shutdown': '/typescript/examples/graceful-shutdown',
  '/examples/manual-ack': '/typescript/examples/manual-ack',
  '/examples/middleware-timing-and-idempotency': '/typescript/examples/middleware-timing-and-idempotency',
  '/examples/migrating-from-raw-redis-py': '/typescript/examples/migrating-from-raw-node-redis',
  '/examples/multiple-workers': '/typescript/examples/multiple-workers',
  '/examples/pipeline': '/typescript/examples/pipeline',
  '/examples/pydantic-models': '/typescript/examples/schema-models',
  '/examples/reject-vs-nack': '/typescript/examples/reject-vs-nack',
  '/examples/retries-and-dlq': '/typescript/examples/retries-and-dlq',
}

const TS_TO_PY = Object.fromEntries(Object.entries(PY_TO_TS).map(([py, ts]) => [ts, py]))

const path = computed(() => {
  const base = site.value.base.replace(/\/$/, '')
  return route.path.startsWith(base) ? route.path.slice(base.length) || '/' : route.path
})
const isTs = computed(() => path.value.startsWith('/typescript/'))
const visible = computed(() => path.value.startsWith('/guide/') || path.value.startsWith('/reference/') || path.value.startsWith('/examples/') || isTs.value)
const tsTarget = computed(() => (isTs.value ? path.value : (PY_TO_TS[path.value] ?? '/typescript/')))
const pyTarget = computed(() => (isTs.value ? (TS_TO_PY[path.value] ?? '/guide/getting-started') : path.value))
</script>

<template>
  <nav v-if="visible" class="rk-lang-tabs" aria-label="Documentation language">
    <a :href="withBase(pyTarget)" :class="{ 'is-active': !isTs }" :aria-current="!isTs ? 'page' : undefined">Python</a>
    <a :href="withBase(tsTarget)" :class="{ 'is-active': isTs }" :aria-current="isTs ? 'page' : undefined">TypeScript</a>
  </nav>
</template>
