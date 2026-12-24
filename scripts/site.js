// Room-to-room transition: dots grow from the click until they fill the screen
// with the next room's colour, then shrink away once that room has loaded.
(() => {
    const ROOMS = {
        'index.html': '#f2f0e6',
        'about.html': '#c0c0c0',
        'projects.html': '#f2f0e6',
        'fly-gambit.html': '#f2f0e6',
        'other.html': '#afbec8',
        'cinema.html': '#090908',
        'swag.html': '#282e41'
    };
    const KEY = 'room-transition';
    const reduced = window.matchMedia('(prefers-reduced-motion: reduce)');
    const root = document.documentElement;
    let leaving = false;

    const roomFile = (url) => url.pathname.split('/').pop() || 'index.html';

    function veil(colour, origin, opening, duration, done) {
        const canvas = document.createElement('canvas');
        canvas.className = 'dot-veil';
        canvas.setAttribute('aria-hidden', 'true');
        const width = window.innerWidth;
        const height = window.innerHeight;
        const dpr = Math.min(window.devicePixelRatio || 1, 2);
        canvas.width = width * dpr;
        canvas.height = height * dpr;
        document.body.appendChild(canvas);
        const ctx = canvas.getContext('2d');
        ctx.scale(dpr, dpr);
        ctx.fillStyle = colour;

        const step = Math.max(22, Math.round(Math.sqrt(width * height) / 34));
        const full = step * 0.76;
        const reach = Math.max(
            Math.hypot(origin.x, origin.y), Math.hypot(width - origin.x, origin.y),
            Math.hypot(origin.x, height - origin.y), Math.hypot(width - origin.x, height - origin.y)
        );
        let start = null;

        function frame(now) {
            if (start === null) start = now;
            const t = Math.min(1, (now - start) / duration);
            ctx.clearRect(0, 0, width, height);
            ctx.beginPath();
            for (let row = 0, y = 0; y <= height + step; row += 1, y += step) {
                for (let x = row % 2 ? step / 2 : 0; x <= width + step; x += step) {
                    const delay = (Math.hypot(x - origin.x, y - origin.y) / reach) * 0.55;
                    const p = Math.max(0, Math.min(1, (t - delay) / 0.45));
                    const eased = p * p * (3 - 2 * p);
                    const radius = full * (opening ? 1 - eased : eased);
                    if (radius > 0.2) {
                        ctx.moveTo(x + radius, y);
                        ctx.arc(x, y, radius, 0, Math.PI * 2);
                    }
                }
            }
            ctx.fill();
            if (t < 1) requestAnimationFrame(frame);
            else done(canvas);
        }
        requestAnimationFrame(frame);
    }

    if (root.classList.contains('is-arriving')) {
        const colour = ROOMS[roomFile(window.location)] || getComputedStyle(root).getPropertyValue('--room');
        requestAnimationFrame(() => {
            veil(colour, { x: window.innerWidth / 2, y: window.innerHeight / 2 }, true, 640, (canvas) => canvas.remove());
            requestAnimationFrame(() => root.classList.remove('is-arriving'));
        });
    }

    document.addEventListener('click', (event) => {
        const link = event.target.closest('a[href]');
        if (!link || event.defaultPrevented || event.button !== 0 || leaving || reduced.matches) return;
        if (event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
        if (link.target && link.target !== '_self') return;
        const url = new URL(link.href, window.location.href);
        const file = roomFile(url);
        if (url.origin !== window.location.origin || !(file in ROOMS)) return;
        if (file === roomFile(window.location)) return;

        event.preventDefault();
        leaving = true;
        try { sessionStorage.setItem(KEY, '1'); } catch (error) { /* Private mode: skip the reveal. */ }
        const menu = document.getElementById('site-menu');
        if (menu && menu.matches(':popover-open')) menu.hidePopover();
        const origin = event.detail === 0
            ? { x: window.innerWidth / 2, y: window.innerHeight / 2 }
            : { x: event.clientX, y: event.clientY };
        veil(ROOMS[file], origin, false, 520, () => { window.location.href = url.href; });
    });

    // Coming back with the browser's Back button must not show a covered page.
    window.addEventListener('pageshow', (event) => {
        if (!event.persisted) return;
        leaving = false;
        document.querySelectorAll('.dot-veil').forEach((canvas) => canvas.remove());
        root.classList.remove('is-arriving');
        try { sessionStorage.removeItem(KEY); } catch (error) { /* Nothing stored. */ }
    });
})();
