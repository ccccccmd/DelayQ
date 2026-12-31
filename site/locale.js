// Both HTML pages are readable on their own. Bind their text once so a language
// change doesn't reset the sand animation, code selection or order flow.
(() => {
  const root = document.documentElement
  const entry = root.lang
  const strings = window.DelayStrings
  const link = document.querySelector('[data-lang-link]')
  const guide = document.querySelector('[data-doc]')
  const canonical = document.querySelector('link[rel=canonical]')
  const base = new URL(entry === 'en' ? './' : '../', location.href)
  const pages = { en: 'index.html', 'zh-CN': 'zh-CN/index.html' }
  const docs = { en: 'README.md', 'zh-CN': 'docs/guide.zh-CN.md' }
  const repo = guide.href.split('/blob/main/')[0]
  const t = key => strings[root.lang][key]
  function setSection(hash) {
    if (location.protocol === 'file:' || location.hash === hash) return
    history.replaceState(null, '', hash)
    refreshLinks()
  }
  window.DelayLocale = { T: t, setSection }

  // Resolve lazy images before replaceState changes the base directory.
  for (const image of document.images) image.src = image.src
  const keys = new Map(Object.entries(strings[entry]).map(([key, text]) => [text.trim(), key]))
  const bindings = []
  const walker = document.createTreeWalker(root, NodeFilter.SHOW_TEXT)
  while (walker.nextNode()) {
    const node = walker.currentNode
    if (node.parentElement.closest('script,style,pre,[data-lang-link]')) continue
    const key = keys.get(node.data.trim())
    if (!key) continue
    const left = key === 'registerQueues' ? '' : node.data.match(/^\s*/)[0]
    const right = node.data.match(/\s*$/)[0]
    bindings.push(() => { node.data = left + t(key) + right })
  }
  for (const el of document.querySelectorAll('[title],[aria-label],meta[content]')) {
    for (const attr of ['title', 'aria-label', 'content']) {
      const key = keys.get(el.getAttribute(attr))
      if (key) bindings.push(() => el.setAttribute(attr, t(key)))
    }
  }

  function target(lang) {
    const url = new URL(pages[lang], base)
    if (location.protocol !== 'file:') url.pathname = url.pathname.replace(/index\.html$/, '')
    url.search = location.search
    url.searchParams.delete('lang')
    url.hash = location.hash
    return url
  }

  function refreshLinks() {
    const next = root.lang === 'en' ? 'zh-CN' : 'en'
    link.lang = link.hreflang = next
    link.querySelector('span').textContent = next === 'en' ? 'English' : '简体中文'
    link.href = target(next)
    guide.href = repo + '/blob/main/' + docs[root.lang]
    canonical.href = document.querySelector('link[hreflang="' + root.lang + '"]').href
    document.querySelector('meta[property="og:url"]').content = canonical.href
  }

  link.addEventListener('click', event => {
    if (event.ctrlKey || event.metaKey || event.shiftKey || event.altKey || event.button) return
    event.preventDefault()
    // Keep the visible editor in place when the translated heading above it reflows.
    const sections = document.querySelectorAll('main>section,footer.closing')
    const region = [document.getElementById('demo'), ...sections].find(el => {
      const r = el.getBoundingClientRect()
      return r.top <= innerHeight * .38 && r.bottom > innerHeight * .38
    })
    const top = region?.getBoundingClientRect().top
    root.lang = link.hreflang
    // Local file previews can switch in place even when history changes are blocked.
    if (location.protocol !== 'file:') history.replaceState(null, '', target(root.lang))
    bindings.forEach(update => update())
    refreshLinks()
    document.dispatchEvent(new CustomEvent('delay-language'))
    if (region && !region.classList.contains('hero')) {
      const delta = region.getBoundingClientRect().top - top
      if (Math.abs(delta) > 2) scrollBy({ top: delta, behavior: 'instant' })
    }
  })
  window.addEventListener('hashchange', refreshLinks)
  refreshLinks()
})()
