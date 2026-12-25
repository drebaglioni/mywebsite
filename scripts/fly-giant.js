// Prints the fly at enormous size as a field of dots that part around the cursor.
(() => {
    const canvas = document.getElementById('giant');
    if (!canvas) return;
    const ctx = canvas.getContext('2d', { willReadFrequently: true });
    const reduced = window.matchMedia('(prefers-reduced-motion: reduce)');
    const drawing = new Image();
    const COLOURS = ['#0b0b0c', '#0047ff', '#ff4f00'];
    const pointer = { x: -9999, y: -9999 };
    let dots = [];
    let width = 0;
    let height = 0;
    let frameId = null;
    let introStart = null;

    function build() {
        const dpr = Math.min(window.devicePixelRatio || 1, 2);
        width = canvas.clientWidth;
        height = canvas.clientHeight;
        canvas.width = width * dpr;
        canvas.height = height * dpr;

        const phone = width <= 760 || height > width;
        const source = document.createElement('canvas');
        source.width = width;
        source.height = height;
        const pen = source.getContext('2d', { willReadFrequently: true });
        const scale = phone ? (width * 2.05) / 992 : Math.max((height * 1.62) / 784, (width * 0.98) / 992);
        pen.translate(width * (phone ? 0.5 : 0.63), height * (phone ? 0.3 : 0.47));
        pen.rotate(phone ? 0.35 : -0.42);
        pen.scale(scale, scale);
        pen.drawImage(drawing, -992 / 2, -784 * 0.42, 992, 784);

        const pixels = pen.getImageData(0, 0, width, height).data;
        const step = phone ? Math.max(4.6, width / 130) : Math.max(5.4, width / 235);
        dots = [];
        for (let row = 0, y = 0; y < height; row += 1, y += step) {
            for (let x = row % 2 ? step / 2 : 0; x < width; x += step) {
                const i = (Math.floor(y) * width + Math.floor(x)) * 4;
                const alpha = pixels[i + 3] / 255;
                if (alpha < 0.08) continue;
                const [r, g, b] = [pixels[i], pixels[i + 1], pixels[i + 2]];
                const light = (0.3 * r + 0.59 * g + 0.11 * b) / 255;
                const colour = r > b + 60 ? 2 : b > r + 40 ? 1 : 0;
                const weight = colour ? Math.sqrt(alpha) * (colour === 2 ? 1.12 - light * 0.5 : 0.86) : Math.sqrt(alpha * (1 - light * 0.92));
                dots.push({ x, y, colour, radius: step * 0.55 * weight, dx: 0, dy: 0, seed: Math.random() });
            }
        }
        ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
        paint(reduced.matches ? 1 : null);
    }

    function paint(fixedIntro) {
        const now = performance.now();
        if (introStart === null) introStart = now;
        const intro = fixedIntro === 1 ? 1 : Math.min(1, (now - introStart) / 1300);
        const reach = Math.max(70, width * 0.075);
        let moving = intro < 1;

        ctx.clearRect(0, 0, width, height);
        for (let colour = 0; colour < 3; colour += 1) {
            ctx.beginPath();
            for (const dot of dots) {
                if (dot.colour !== colour) continue;
                const ox = dot.x - pointer.x;
                const oy = dot.y - pointer.y;
                const distance = Math.hypot(ox, oy);
                let tx = 0;
                let ty = 0;
                if (distance < reach) {
                    const push = ((reach - distance) / reach) * reach * 0.45 / (distance || 1);
                    tx = ox * push;
                    ty = oy * push;
                }
                dot.dx += (tx - dot.dx) * 0.16;
                dot.dy += (ty - dot.dy) * 0.16;
                if (Math.abs(tx - dot.dx) + Math.abs(ty - dot.dy) > 0.1) moving = true;
                const grown = Math.max(0, Math.min(1, (intro - dot.seed * 0.5) / 0.5));
                const radius = dot.radius * grown;
                if (radius < 0.2) continue;
                const x = dot.x + dot.dx;
                const y = dot.y + dot.dy;
                ctx.moveTo(x + radius, y);
                ctx.arc(x, y, radius, 0, Math.PI * 2);
            }
            ctx.fillStyle = COLOURS[colour];
            ctx.fill();
        }
        frameId = moving && !reduced.matches ? requestAnimationFrame(() => paint()) : null;
    }

    const wake = () => { if (frameId === null && dots.length && !reduced.matches) frameId = requestAnimationFrame(() => paint()); };

    canvas.parentElement.addEventListener('pointermove', (event) => {
        const box = canvas.getBoundingClientRect();
        pointer.x = event.clientX - box.left;
        pointer.y = event.clientY - box.top;
        wake();
    }, { passive: true });
    canvas.parentElement.addEventListener('pointerleave', () => {
        pointer.x = -9999;
        pointer.y = -9999;
        wake();
    });

    let resizeTimer = null;
    let builtWidth = 0;
    window.addEventListener('resize', () => {
        // Phone toolbars change the height while scrolling; only a new width needs a redraw.
        if (window.innerWidth === builtWidth) return;
        clearTimeout(resizeTimer);
        resizeTimer = setTimeout(() => { builtWidth = window.innerWidth; build(); }, 150);
    }, { passive: true });

    drawing.onload = () => { builtWidth = window.innerWidth; build(); };
    drawing.src = 'assets/images/fly-gambit/giant-fly.svg';
})();
