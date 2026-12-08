import { computed, ref, watch } from 'vue'

export type DocsLanguage = 'python' | 'typescript'

const KEY = 'rillkit-docs-language'

// Start in Python so server-rendered HTML and the first client render agree. LanguageSwitch
// restores the saved choice after hydration.
export const language = ref<DocsLanguage>('python')
export const isTypeScript = computed(() => language.value === 'typescript')

export function restoreLanguage(): void {
  if (typeof window === 'undefined') return
  if (window.localStorage.getItem(KEY) === 'typescript') language.value = 'typescript'
}

if (typeof window !== 'undefined') {
  watch(language, (value) => window.localStorage.setItem(KEY, value))
}
