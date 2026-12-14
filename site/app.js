(() => {
  'use strict';

  const deck = document.getElementById('deck');
  const slides = Array.from(deck.querySelectorAll('.slide'));
  const total = slides.length;
  const pageNow = document.getElementById('pageNow');
  const pageTotal = document.getElementById('pageTotal');
  const progressBar = document.getElementById('progressBar');
  const ticksEl = document.getElementById('ticks');
  const btnPrev = document.getElementById('btnPrev');
  const btnNext = document.getElementById('btnNext');
  const btnOverview = document.getElementById('btnOverview');
  const btnOverviewClose = document.getElementById('btnOverviewClose');
  const btnFullscreen = document.getElementById('btnFullscreen');
  const btnCopyRepo = document.getElementById('btnCopyRepo');
  const overview = document.getElementById('overview');
  const overviewGrid = document.getElementById('overviewGrid');
  const toastEl = document.getElementById('toast');

  const REPO_URL = 'https://github.com/zhukovaskychina/xmysql-server';
  const BASE_TITLE = 'XMySQL Server';

  let index = 0;
  let overviewOpen = false;
  let overviewTimer = 0;
  let toastTimer = 0;
  let wheelAcc = 0;
  let lastWheelNav = 0;
  let touchStart = null;

  pageTotal.textContent = String(total).padStart(2, '0');

  /* ---------- build ticks + overview ---------- */

  const ticks = slides.map((slide, i) => {
    const title = slide.dataset.title || `幻灯片 ${i + 1}`;
    const btn = document.createElement('button');
    btn.type = 'button';
    btn.className = 'tick';
    btn.setAttribute('role', 'tab');
    btn.setAttribute('aria-label', `${i + 1} ${title}`);
    btn.title = `${String(i + 1).padStart(2, '0')} ${title}`;
    btn.addEventListener('click', () => go(i));
    ticksEl.appendChild(btn);

    const li = document.createElement('li');
    const item = document.createElement('button');
    item.type = 'button';
    item.className = 'overview__item';
    const num = document.createElement('span');
    num.textContent = String(i + 1).padStart(2, '0');
    item.append(num, document.createTextNode(title));
    item.addEventListener('click', () => {
      closeOverview();
      go(i);
    });
    li.appendChild(item);
    overviewGrid.appendChild(li);

    return btn;
  });

  const overviewItems = Array.from(overviewGrid.querySelectorAll('.overview__item'));

  /* ---------- render ---------- */

  function render() {
    slides.forEach((slide, i) => {
      const active = i === index;
      slide.classList.toggle('is-active', active);
      slide.classList.toggle('is-before', i < index);
      slide.classList.toggle('is-after', i > index);
      slide.toggleAttribute('inert', !active);
      slide.setAttribute('aria-hidden', active ? 'false' : 'true');
      if (active) slide.scrollTop = 0;
    });

    document.body.dataset.theme = slides[index].dataset.theme === 'dark' ? 'dark' : 'light';
    pageNow.textContent = String(index + 1).padStart(2, '0');
    progressBar.style.width = `${((index + 1) / total) * 100}%`;

    ticks.forEach((tick, i) => {
      tick.classList.toggle('is-active', i === index);
      tick.setAttribute('aria-selected', i === index ? 'true' : 'false');
    });
    overviewItems.forEach((item, i) => {
      item.setAttribute('aria-current', i === index ? 'true' : 'false');
    });

    btnPrev.disabled = index === 0;
    btnNext.disabled = index === total - 1;

    const title = slides[index].dataset.title;
    document.title = title ? `${String(index + 1).padStart(2, '0')} ${title} · ${BASE_TITLE}` : BASE_TITLE;

    try {
      history.replaceState(null, '', `#${index + 1}`);
    } catch (_) {
      /* file:// or restricted contexts */
    }
  }

  function go(next) {
    const clamped = Math.max(0, Math.min(total - 1, next));
    if (clamped === index) return;
    index = clamped;
    render();
  }

  /* ---------- initial position from hash ---------- */

  function indexFromHash() {
    const match = location.hash.match(/^#(\d+)$/);
    if (!match) return 0;
    const n = Number(match[1]);
    return Number.isFinite(n) && n >= 1 && n <= total ? n - 1 : 0;
  }

  index = indexFromHash();
  render();

  window.addEventListener('hashchange', () => {
    const target = indexFromHash();
    if (target !== index) {
      index = target;
      render();
    }
  });

  /* ---------- navigation controls ---------- */

  btnPrev.addEventListener('click', () => go(index - 1));
  btnNext.addEventListener('click', () => go(index + 1));

  window.addEventListener('keydown', (event) => {
    if (event.metaKey || event.ctrlKey || event.altKey) return;

    const key = event.key;

    if (overviewOpen) {
      if (key === 'Escape' || key === 'o' || key === 'O') {
        event.preventDefault();
        closeOverview();
      }
      return;
    }

    const inField = event.target && event.target.closest
      ? event.target.closest('a, button, input, textarea, select')
      : null;

    switch (key) {
      case 'ArrowRight':
      case 'ArrowDown':
      case 'PageDown':
        event.preventDefault();
        go(index + 1);
        break;
      case 'ArrowLeft':
      case 'ArrowUp':
      case 'PageUp':
        event.preventDefault();
        go(index - 1);
        break;
      case ' ':
      case 'Spacebar':
        if (inField) return;
        event.preventDefault();
        go(index + (event.shiftKey ? -1 : 1));
        break;
      case 'Home':
        event.preventDefault();
        go(0);
        break;
      case 'End':
        event.preventDefault();
        go(total - 1);
        break;
      case 'o':
      case 'O':
        openOverview();
        break;
      case 'f':
      case 'F':
        toggleFullscreen();
        break;
      case 'Escape':
        closeOverview();
        break;
      default:
        break;
    }
  });

  /* ---------- wheel ---------- */

  function wheelNavigationEnabled() {
    return window.innerWidth > 960 && window.matchMedia('(hover: hover) and (pointer: fine)').matches;
  }

  deck.addEventListener('wheel', (event) => {
    if (overviewOpen || !wheelNavigationEnabled()) return;
    const slide = slides[index];
    const canScroll = slide.scrollHeight > slide.clientHeight + 2;

    if (canScroll) {
      const atTop = slide.scrollTop <= 0;
      const atBottom = slide.scrollTop + slide.clientHeight >= slide.scrollHeight - 2;
      if ((event.deltaY > 0 && !atBottom) || (event.deltaY < 0 && !atTop)) return;
    }

    event.preventDefault();

    const now = performance.now();
    if (now - lastWheelNav < 750) {
      wheelAcc = 0;
      return;
    }

    wheelAcc += event.deltaY;
    if (Math.abs(wheelAcc) > 50) {
      go(index + (wheelAcc > 0 ? 1 : -1));
      wheelAcc = 0;
      lastWheelNav = now;
    }
  }, { passive: false });

  /* ---------- touch ---------- */

  deck.addEventListener('touchstart', (event) => {
    if (event.touches.length !== 1 || overviewOpen) return;
    touchStart = {
      x: event.touches[0].clientX,
      y: event.touches[0].clientY
    };
  }, { passive: true });

  deck.addEventListener('touchend', (event) => {
    if (!touchStart) return;
    const touch = event.changedTouches[0];
    const dx = touch.clientX - touchStart.x;
    const dy = touch.clientY - touchStart.y;
    touchStart = null;

    const ax = Math.abs(dx);
    const ay = Math.abs(dy);
    if (Math.max(ax, ay) < 48) return;

    if (ax > ay) {
      go(index + (dx < 0 ? 1 : -1));
      return;
    }

    const slide = slides[index];
    const canScroll = slide.scrollHeight > slide.clientHeight + 2;
    if (canScroll) {
      const atTop = slide.scrollTop <= 0;
      const atBottom = slide.scrollTop + slide.clientHeight >= slide.scrollHeight - 2;
      if ((dy < 0 && !atBottom) || (dy > 0 && !atTop)) return;
    }
    go(index + (dy < 0 ? 1 : -1));
  }, { passive: true });

  /* ---------- overview ---------- */

  function openOverview() {
    if (overviewOpen) return;
    overviewOpen = true;
    window.clearTimeout(overviewTimer);
    overview.hidden = false;
    requestAnimationFrame(() => overview.classList.add('is-open'));
    const current = overviewItems[index] || overviewItems[0];
    if (current) current.focus({ preventScroll: true });
  }

  function closeOverview() {
    if (!overviewOpen) return;
    overviewOpen = false;
    overview.classList.remove('is-open');
    overviewTimer = window.setTimeout(() => {
      if (!overviewOpen) overview.hidden = true;
    }, 220);
    btnOverview.focus({ preventScroll: true });
  }

  btnOverview.addEventListener('click', openOverview);
  btnOverviewClose.addEventListener('click', closeOverview);
  overview.addEventListener('click', (event) => {
    if (event.target === overview) closeOverview();
  });

  /* ---------- fullscreen ---------- */

  function toggleFullscreen() {
    if (document.fullscreenElement) {
      document.exitFullscreen().catch(() => {});
    } else if (document.documentElement.requestFullscreen) {
      document.documentElement.requestFullscreen().catch(() => {});
    }
  }

  btnFullscreen.addEventListener('click', toggleFullscreen);

  /* ---------- toast + copy ---------- */

  function showToast(message) {
    toastEl.textContent = message;
    toastEl.classList.add('is-visible');
    window.clearTimeout(toastTimer);
    toastTimer = window.setTimeout(() => toastEl.classList.remove('is-visible'), 2200);
  }

  function fallbackCopy(text) {
    const area = document.createElement('textarea');
    area.value = text;
    area.setAttribute('readonly', '');
    area.style.position = 'fixed';
    area.style.top = '-1000px';
    area.style.opacity = '0';
    document.body.appendChild(area);
    area.select();
    let ok = false;
    try {
      ok = document.execCommand('copy');
    } catch (_) {
      ok = false;
    }
    document.body.removeChild(area);
    return ok;
  }

  if (btnCopyRepo) {
    btnCopyRepo.addEventListener('click', async () => {
      let copied = false;
      try {
        if (navigator.clipboard && window.isSecureContext) {
          await navigator.clipboard.writeText(REPO_URL);
          copied = true;
        }
      } catch (_) {
        copied = false;
      }
      if (!copied) copied = fallbackCopy(REPO_URL);
      showToast(copied ? '已复制仓库地址' : '复制失败，请手动复制地址栏链接');
    });
  }

  /* ---------- pause CSS animations when tab hidden ---------- */

  document.addEventListener('visibilitychange', () => {
    document.body.classList.toggle('is-hidden-tab', document.hidden);
  });
})();
