import { defineConfig, type Plugin } from 'vite';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
// @ts-expect-error plain ESM helper without types
import { fragments } from './scripts/fragments.mjs';

const dataFile = fileURLToPath(new URL('./public/data/site.json', import.meta.url));

const esc = (s: string) => s.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');

// Fills {{key}} (plain value), {{#key}} (value linked to its source file at the commit),
// {{meta.x}} and {{frag:name}} (build-time SVG or table) from public/data/site.json.
// An unknown key fails the build, so no number can be typed into the page by hand.
function numbers(): Plugin {
  return {
    name: 'numbers-from-results',
    transformIndexHtml: {
      order: 'pre',
      handler(html) {
        const site = JSON.parse(readFileSync(dataFile, 'utf8'));
        return html.replace(/\{\{\s*([#]?)([\w.:]+)\s*\}\}/g, (_m, hash: string, key: string) => {
          if (key.startsWith('frag:')) {
            const f = fragments[key.slice(5)];
            if (!f) throw new Error(`unknown fragment ${key}`);
            return f(site);
          }
          if (key.startsWith('meta.')) {
            const v = site.meta[key.slice(5)];
            if (v === undefined) throw new Error(`unknown meta ${key}`);
            return esc(String(v));
          }
          const v = site.values[key];
          if (!v) throw new Error(`unknown value {{${hash}${key}}}`);
          if (hash) return `<a class="num" href="${esc(v.href)}" title="Source: ${esc(v.src)}">${esc(v.v)}</a>`;
          return esc(v.v);
        });
      },
    },
  };
}

export default defineConfig({
  base: '/meterline/',
  plugins: [numbers()],
  build: { target: 'es2020', assetsInlineLimit: 0 },
});
