// A server receives the path only. The browser can resolve the old fragment
// once it has the route table for the manual mounted at this base.
export function movedBookmark(href, base, routes) {
  const url = new URL(href)
  if (!url.pathname.startsWith(base)) return
  const path = ('/' + url.pathname.slice(base.length))
    .replace(/\/index\.html$/, '/')
    .replace(/\.html$/, '')
  const target = routes[path + url.hash] ?? routes[path]
  if (!target) return
  const next = new URL(base + target.slice(1), url.origin)
  next.search = url.search
  if (!next.hash) next.hash = url.hash
  if (next.href !== url.href) return next.href
}

export function readMovedBookmarks(ledger) {
  const routes = Object.create(null)
  for (const row of ledger.split('\n')) {
    if (!row || row.startsWith('#')) continue
    const [old, company] = row.split('\t')
    const destination = company.replace(/^\/swath\//, '/')
    if (old !== destination) routes[old] = destination
  }
  return routes
}
