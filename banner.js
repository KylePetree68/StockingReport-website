/*
 * Seasonal banners for stockingreport.com
 * ---------------------------------------
 * Shows a dismissible bar at the top of every page, but ONLY when the current
 * date falls inside one of the entries in BANNERS below. Outside those windows
 * it renders nothing. Nothing needs to be redeployed to take a banner down.
 *
 * Dates use local time with d(year, month, day) where month is 1-12.
 * `start` is inclusive (00:00), `end` is exclusive (00:00 the day after the
 * last day you want the banner shown).
 *
 * To add another banner, add an entry to BANNERS with a unique `id`.
 * To kill one immediately, set its `enabled: false`.
 *
 * Preview overrides:
 *   ?banner=preview          -> shows the active banner, or the next upcoming one
 *   ?banner=christmas-2026   -> shows the entry with that exact id
 *   ?banner=july4-2027       -> etc.
 *
 * Styling is inline on purpose. tailwind.config.js only scans *.html,
 * scraper.py and public/waters/*.html, so Tailwind classes used in this
 * file would be purged out of tailwind.css and silently do nothing.
 */
(function () {
  'use strict';

  function d(year, month, day) {
    return new Date(year, month - 1, day, 0, 0, 0);
  }

  var BANNERS = [
    {
      // Tue Dec 22 – Sat Dec 26, 2026 (Christmas: Fri Dec 25)
      id: 'christmas-2026',
      enabled: true,
      start: d(2026, 12, 22),
      end:   d(2026, 12, 27),
      emoji: '🎄',
      headline: 'Merry Christmas',
      message: 'Tight lines and warm wishes.',
      background: 'linear-gradient(90deg, #14532d 0%, #166534 55%, #7f1d1d 100%)',
      textColor: '#fefce8'
    },
    {
      // Wed Dec 30, 2026 – Sat Jan 2, 2027 (New Year's: Fri Jan 1)
      id: 'new-years-2027',
      enabled: true,
      start: d(2026, 12, 30),
      end:   d(2027, 1, 3),
      emoji: '🎉',
      headline: 'Happy New Year',
      message: "Here's to tight lines and great fishing in 2027.",
      background: 'linear-gradient(90deg, #0f172a 0%, #1e3a8a 50%, #334155 100%)',
      textColor: '#fef9c3'
    },
    {
      // Sat Jan 16 – Mon Jan 18, 2027 (MLK Jr. Day: Mon Jan 18)
      id: 'mlk-2027',
      enabled: true,
      start: d(2027, 1, 16),
      end:   d(2027, 1, 19),
      emoji: '🕊️',
      headline: 'Martin Luther King Jr. Day',
      message: "Honoring Dr. King's legacy of service.",
      background: 'linear-gradient(90deg, #1f2937 0%, #334155 55%, #1e3a5f 100%)',
      textColor: '#f8fafc'
    },
    {
      // Sat Feb 13 – Mon Feb 15, 2027 (Presidents' Day: Mon Feb 15)
      id: 'presidents-2027',
      enabled: true,
      start: d(2027, 2, 13),
      end:   d(2027, 2, 16),
      emoji: '🇺🇸',
      headline: "Presidents' Day",
      message: 'Enjoy the long weekend and tight lines.',
      background: 'linear-gradient(90deg, #1e3a8a 0%, #1e40af 55%, #7f1d1d 100%)',
      textColor: '#f8fafc'
    },
    {
      // Sat Mar 27 – Sun Mar 28, 2027 (Easter: Sun Mar 28)
      id: 'easter-2027',
      enabled: true,
      start: d(2027, 3, 27),
      end:   d(2027, 3, 29),
      emoji: '🌷',
      headline: 'Happy Easter',
      message: 'Enjoy the spring weather and time on the water.',
      background: 'linear-gradient(90deg, #4c1d95 0%, #3b5998 55%, #0f766e 100%)',
      textColor: '#fefce8'
    },
    {
      // Fri May 28 – Mon May 31, 2027 (Memorial Day: Mon May 31)
      id: 'memorial-2027',
      enabled: true,
      start: d(2027, 5, 28),
      end:   d(2027, 6, 1),
      emoji: '🇺🇸',
      headline: 'Memorial Day',
      message: 'Remembering those who served and gave all.',
      background: 'linear-gradient(90deg, #0f172a 0%, #1e3a8a 55%, #475569 100%)',
      textColor: '#f8fafc'
    },
    {
      // Fri Jun 18 – Sat Jun 19, 2027 (Juneteenth: Sat Jun 19, observed Fri Jun 18)
      id: 'juneteenth-2027',
      enabled: true,
      start: d(2027, 6, 18),
      end:   d(2027, 6, 20),
      emoji: '✊',
      headline: 'Happy Juneteenth',
      message: 'Celebrating freedom and community.',
      background: 'linear-gradient(90deg, #7f1d1d 0%, #14532d 55%, #1c1917 100%)',
      textColor: '#fef9c3'
    },
    {
      // Fri Jul 2 – Mon Jul 5, 2027 (Independence Day: Sun Jul 4, observed Mon Jul 5)
      id: 'july4-2027',
      enabled: true,
      start: d(2027, 7, 2),
      end:   d(2027, 7, 6),
      emoji: '🎆',
      headline: 'Happy 4th of July',
      message: 'Safe boating, tight lines, and a great holiday weekend.',
      background: 'linear-gradient(90deg, #172554 0%, #1d4ed8 48%, #991b1b 100%)',
      textColor: '#f8fafc'
    },
    {
      // Fri Sep 3 – Mon Sep 6, 2027 (Labor Day: Mon Sep 6)
      id: 'labor-2027',
      enabled: true,
      start: d(2027, 9, 3),
      end:   d(2027, 9, 7),
      emoji: '🎣',
      headline: 'Happy Labor Day',
      message: 'Enjoy the long weekend out on the water.',
      background: 'linear-gradient(90deg, #0f766e 0%, #0e7490 50%, #1e3a8a 100%)',
      textColor: '#f0fdfa'
    },
    {
      // Thu Nov 11, 2027 (Veterans Day)
      id: 'veterans-2027',
      enabled: true,
      start: d(2027, 11, 11),
      end:   d(2027, 11, 12),
      emoji: '🇺🇸',
      headline: 'Veterans Day',
      message: 'Thank you to all who have served.',
      background: 'linear-gradient(90deg, #1e293b 0%, #1e3a8a 55%, #3f3f46 100%)',
      textColor: '#f8fafc'
    },
    {
      // Wed Nov 24 – Sun Nov 28, 2027 (Thanksgiving: Thu Nov 25)
      id: 'thanksgiving-2027',
      enabled: true,
      start: d(2027, 11, 24),
      end:   d(2027, 11, 29),
      emoji: '🦃',
      headline: 'Happy Thanksgiving',
      message: 'Tight lines and safe travels.',
      background: 'linear-gradient(90deg, #7c2d12 0%, #9a3412 45%, #b45309 100%)',
      textColor: '#fff7ed'
    },
    {
      // Wed Dec 22 – Sun Dec 26, 2027 (Christmas: Sat Dec 25)
      id: 'christmas-2027',
      enabled: true,
      start: d(2027, 12, 22),
      end:   d(2027, 12, 27),
      emoji: '🎄',
      headline: 'Merry Christmas',
      message: 'Tight lines and warm wishes.',
      background: 'linear-gradient(90deg, #14532d 0%, #166534 55%, #7f1d1d 100%)',
      textColor: '#fefce8'
    },
    {
      // Thu Dec 30, 2027 – Sun Jan 2, 2028 (New Year's: Sat Jan 1)
      id: 'new-years-2028',
      enabled: true,
      start: d(2027, 12, 30),
      end:   d(2028, 1, 3),
      emoji: '🎉',
      headline: 'Happy New Year',
      message: "Here's to tight lines and great fishing in 2028.",
      background: 'linear-gradient(90deg, #0f172a 0%, #1e3a8a 50%, #334155 100%)',
      textColor: '#fef9c3'
    }
  ];

  function getPreviewParam() {
    try {
      var m = window.location.search.match(/[?&]banner=([^&]+)/);
      return m ? decodeURIComponent(m[1]) : null;
    } catch (e) {
      return null;
    }
  }

  function findActiveBanner() {
    var preview = getPreviewParam();
    var i;

    if (preview === 'preview' || window.SR_BANNER_PREVIEW === true) {
      var nowPreview = new Date();
      for (i = 0; i < BANNERS.length; i++) {
        if (BANNERS[i].enabled && nowPreview < BANNERS[i].end) return BANNERS[i];
      }
      return BANNERS[0] || null;
    }

    if (preview) {
      for (i = 0; i < BANNERS.length; i++) {
        if (BANNERS[i].id === preview) return BANNERS[i];
      }
    }

    var now = new Date();
    var dismissed = null;
    try {
      dismissed = window.localStorage.getItem('srBannerDismissed');
    } catch (e) {
      // Private mode or blocked storage: show the banner rather than fail.
    }

    for (i = 0; i < BANNERS.length; i++) {
      var b = BANNERS[i];
      if (!b.enabled) continue;
      if (now < b.start || now >= b.end) continue;
      if (dismissed === b.id) continue;
      return b;
    }

    return null;
  }

  function dismiss(el, banner) {
    var reduceMotion = window.matchMedia &&
      window.matchMedia('(prefers-reduced-motion: reduce)').matches;

    try {
      window.localStorage.setItem('srBannerDismissed', banner.id);
    } catch (e) {
      // Nothing to do; the banner will reappear next load.
    }

    if (reduceMotion) {
      el.remove();
      return;
    }

    el.style.transition = 'opacity .25s ease, max-height .25s ease';
    el.style.overflow = 'hidden';
    el.style.maxHeight = el.offsetHeight + 'px';
    // Force reflow so the collapse animates from the measured height.
    void el.offsetHeight;
    el.style.opacity = '0';
    el.style.maxHeight = '0px';
    window.setTimeout(function () { el.remove(); }, 260);
  }

  function render() {
    var banner = findActiveBanner();
    if (!banner) return;
    if (document.getElementById('sr-seasonal-banner')) return;

    var bar = document.createElement('div');
    bar.id = 'sr-seasonal-banner';
    bar.setAttribute('role', 'region');
    bar.setAttribute('aria-label', 'Holiday message');
    bar.style.cssText = [
      'background:' + banner.background,
      'color:' + banner.textColor,
      'font-family:inherit',
      'padding:10px 44px 10px 16px',
      'position:relative',
      'text-align:center',
      'line-height:1.45',
      'box-shadow:0 1px 4px rgba(0,0,0,.25)'
    ].join(';');

    var inner = document.createElement('div');
    inner.style.cssText = 'max-width:64rem;margin:0 auto;font-size:.9rem;';

    var strong = document.createElement('strong');
    strong.style.cssText = 'font-weight:700;letter-spacing:.01em;';
    strong.textContent = banner.emoji + '\u00a0' + banner.headline;

    var rest = document.createElement('span');
    rest.style.cssText = 'opacity:.95;';
    rest.textContent = '\u00a0—\u00a0' + banner.message;

    inner.appendChild(strong);
    inner.appendChild(rest);
    bar.appendChild(inner);

    var close = document.createElement('button');
    close.type = 'button';
    close.setAttribute('aria-label', 'Dismiss holiday message');
    close.textContent = '×';
    close.style.cssText = [
      'position:absolute',
      'top:50%',
      'right:10px',
      'transform:translateY(-50%)',
      'background:transparent',
      'border:0',
      'color:' + banner.textColor,
      'font-size:1.5rem',
      'line-height:1',
      'width:32px',
      'height:32px',
      'cursor:pointer',
      'opacity:.75',
      'border-radius:6px'
    ].join(';');
    close.addEventListener('mouseenter', function () { close.style.opacity = '1'; });
    close.addEventListener('mouseleave', function () { close.style.opacity = '.75'; });
    close.addEventListener('focus', function () {
      close.style.opacity = '1';
      close.style.outline = '2px solid ' + banner.textColor;
      close.style.outlineOffset = '1px';
    });
    close.addEventListener('blur', function () {
      close.style.opacity = '.75';
      close.style.outline = 'none';
    });
    close.addEventListener('click', function () { dismiss(bar, banner); });
    bar.appendChild(close);

    document.body.insertBefore(bar, document.body.firstChild);
  }

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', render);
  } else {
    render();
  }
})();
