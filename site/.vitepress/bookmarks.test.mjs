import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { test } from 'node:test'
import { movedBookmark, readMovedBookmarks } from './bookmarks.mjs'

const ledger = readFileSync(new URL('../../docs/testdata/legacy-routes.tsv', import.meta.url), 'utf8')
const routes = readMovedBookmarks(ledger)

for (const [origin, base] of [['https://swath.varve.io', '/'], ['https://varve.io', '/swath/']]) {
  test(`clean and HTML bookmarks on ${origin}${base}`, () => {
    for (const row of ledger.trimEnd().split('\n')) {
      if (row.startsWith('#')) continue
      const [old, company] = row.split('\t')
      if (!old.startsWith('/docs/')) continue
      const [path, hash = ''] = old.split('#')
      const destination = new URL(base + company.slice('/swath/'.length), origin)
      destination.search = '?from=bookmark'
      for (const name of [path, path + (path.endsWith('/') ? 'index.html' : '.html')]) {
        const url = new URL(base + name.slice(1), origin)
        url.search = destination.search
        url.hash = hash
        const result = movedBookmark(url.href, base, routes)
        if (company === '/swath' + old) assert.equal(result, undefined, old)
        else assert.equal(result, destination.href, old)
        assert.equal(movedBookmark(destination.href, base, routes), undefined, 'redirect chain from ' + old)
      }
    }
  })
}
test('the company manual keeps its own /docs/ bookmarks', () => {
  assert.equal(movedBookmark('https://varve.io/docs/library#vercel-blob', '/swath/', routes), undefined)
})
