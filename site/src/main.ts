import './style.css';

// The replay is the only interactive. Load its code and data when it scrolls into view.
const host = document.getElementById('replay');
if (host) {
  const start = () => {
    import('./replay').then((m) => m.mount(host)).catch(() => {
      host.innerHTML = '<p class="replay-loading">The replay could not load. The per-seed totals are in the table under the chart at the top of the page.</p>';
    });
  };
  if ('IntersectionObserver' in window) {
    const io = new IntersectionObserver((entries) => {
      if (entries.some((e) => e.isIntersecting)) { io.disconnect(); start(); }
    }, { rootMargin: '300px 0px' });
    io.observe(host);
  } else start();
}
