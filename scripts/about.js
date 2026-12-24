// The introduction types itself in under three seconds. The full text is always in the page,
// so the layout never jumps and nothing is lost if this script does not run.
(() => {
    const bio = document.getElementById('bio');
    if (!bio || window.matchMedia('(prefers-reduced-motion: reduce)').matches) return;

    const TOTAL_MS = 2600;
    const walker = document.createTreeWalker(bio, NodeFilter.SHOW_TEXT);
    const nodes = [];
    while (walker.nextNode()) nodes.push(walker.currentNode);

    const letters = [];
    nodes.forEach((node) => {
        const words = document.createDocumentFragment();
        node.textContent.split(/(\s+)/).forEach((word) => {
            if (!word.trim()) {
                words.append(word);
                return;
            }
            const span = document.createElement('span');
            span.textContent = word;
            span.className = 'untyped';
            letters.push(span);
            words.append(span);
        });
        node.replaceWith(words);
    });

    const start = performance.now();
    let shown = 0;
    let caret = null;
    (function type(now) {
        const target = Math.min(letters.length, Math.ceil(((now - start) / TOTAL_MS) * letters.length));
        while (shown < target) {
            letters[shown].classList.remove('untyped');
            shown += 1;
        }
        if (caret) caret.classList.remove('caret');
        if (shown < letters.length) {
            caret = letters[Math.max(0, shown - 1)];
            caret.classList.add('caret');
            requestAnimationFrame(type);
        }
    })(start);
})();
