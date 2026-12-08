<script setup lang="ts">
import { onMounted } from 'vue'
import { language, restoreLanguage } from '../language'
import { track } from '../analytics'

withDefaults(defineProps<{ label?: string }>(), { label: 'Examples language' })

onMounted(restoreLanguage)

function choose(value: 'python' | 'typescript') {
  if (language.value === value) return
  language.value = value
  track('docs_language_switch', { language: value })
}
</script>

<template>
  <div class="rk-lang-switch" role="group" :aria-label="label">
    <button type="button" :class="{ 'is-active': language === 'python' }" :aria-pressed="language === 'python'" @click="choose('python')">Python</button>
    <button type="button" :class="{ 'is-active': language === 'typescript' }" :aria-pressed="language === 'typescript'" @click="choose('typescript')">TypeScript</button>
  </div>
</template>
