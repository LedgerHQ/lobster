/*
 * SPDX-FileCopyrightText: 2026 Ledger SAS
 *
 * SPDX-License-Identifier: Apache-2.0
 */

// Temporary general visibility observer for Mermaid diagrams inside hidden containers
// (.pd-tabs, <details>, filtered sections) until LedgerHQ/polaris#531 lands in a release.
(() => {
  const sources = new WeakMap();
  const rendered = new WeakSet();

  document.querySelectorAll('pre.mermaid').forEach((el) => {
    if (!el.querySelector('svg')) {
      sources.set(el, el.textContent || '');
    }
    if (el.offsetParent !== null) {
      rendered.add(el);
    }
  });

  if (typeof IntersectionObserver !== 'function') return;

  let mermaidPromise = null;
  function getMermaid() {
    if (!mermaidPromise) {
      mermaidPromise = import('https://cdn.jsdelivr.net/npm/mermaid@11.4.1/dist/mermaid.esm.min.mjs')
        .then(({ default: mermaid }) => {
          mermaid.initialize({ startOnLoad: false, securityLevel: 'strict', theme: 'neutral' });
          return mermaid;
        });
    }
    return mermaidPromise;
  }

  const io = new IntersectionObserver((entries) => {
    const todo = entries
      .filter((e) => e.isIntersecting)
      .map((e) => e.target)
      .filter((el) => {
        if (!rendered.has(el)) return true;
        const svg = el.querySelector('svg');
        if (!svg) return true;
        const rect = svg.getBoundingClientRect();
        return rect.width < 40 || rect.height < 20;
      });
    if (!todo.length) return;
    todo.forEach((el) => {
      const src = sources.get(el);
      if (src) {
        el.removeAttribute('data-processed');
        el.textContent = src;
      }
      rendered.add(el);
      io.unobserve(el);
    });
    getMermaid()
      .then((mermaid) => mermaid.run({ nodes: todo }))
      .catch(() => {});
  });

  document.querySelectorAll('pre.mermaid').forEach((el) => {
    if (!rendered.has(el)) io.observe(el);
  });
})();
