// Home's menu is the sun. Press it and its orange fills the page, the sun itself goes black, and the pages stand where
// the name stood. Press it again, or anywhere beside the words, and the orange goes back in. The words are ordinary links.
(() => {
    const header = document.querySelector('.site-header');
    const sun = header.querySelector('.sun');
    const pages = header.querySelector('.site-links');
    const theme = document.querySelector('meta[name="theme-color"]');
    const paper = theme.content;

    function setOpen(open) {
        if (header.classList.contains('is-open') === open) return;
        header.classList.toggle('is-open', open);
        header.classList.add('is-known');
        sun.setAttribute('aria-expanded', String(open));
        theme.content = open ? '#ff4f00' : paper;
        // scripts/home.js rests from the press until the orange is all the way back.
        const tell = () => header.dispatchEvent(new Event('menuchange'));
        if (open) tell();
        else Promise.allSettled(pages.getAnimations().map((move) => move.finished)).then(tell);
    }

    function shut() {
        if (pages.contains(document.activeElement)) sun.focus({ preventScroll: true });
        setOpen(false);
    }

    // Pressed again while the orange is still on its way, it turns back.
    sun.addEventListener('click', () => {
        const byKey = sun.matches(':focus-visible');
        setOpen(!header.classList.contains('is-open'));
        if (byKey) pages.querySelector('a').focus({ preventScroll: true });
    });
    pages.addEventListener('click', (event) => { if (!event.target.closest('a')) shut(); });
    document.addEventListener('keydown', (event) => { if (event.key === 'Escape') shut(); });

    // Left for another page, it is shut before anyone comes back to this one.
    addEventListener('pagehide', () => {
        pages.style.transition = 'none';
        setOpen(false);
        pages.getBoundingClientRect();
        pages.style.transition = '';
    });
})();
