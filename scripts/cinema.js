// Cinema: pick a tape off the stack, watch it go in, and it plays on the television.
(() => {
    const byId = (id) => document.getElementById(id);
    const cinema = byId('cinema');
    const tapes = byId('tapes');
    const now = byId('now');
    const insert = byId('insert');
    const insertVideo = byId('insert-video');
    const picture = byId('picture');
    const fill = byId('picture-fill');
    const trailer = byId('trailer');
    const soundButton = byId('sound');
    const reduced = window.matchMedia('(prefers-reduced-motion: reduce)');

    let films = [];
    let film = null;
    let run = 0;
    let staticTimer = null;
    let lastTape = null;

    /* ---------- Sound: made here, and silent until someone turns it on ---------- */
    const sound = {
        on: false,
        context: null,
        start() {
            if (!this.context) {
                this.context = new AudioContext();
                this.noise = this.context.createBuffer(1, this.context.sampleRate * 2, this.context.sampleRate);
                const data = this.noise.getChannelData(0);
                for (let i = 0; i < data.length; i += 1) data[i] = Math.random() * 2 - 1;
                this.room = this.context.createGain();
                this.room.gain.value = 0;
                this.room.connect(this.context.destination);
                [[60, 0.05], [120, 0.022], [15700, 0.0012]].forEach(([frequency, level]) => {
                    const tone = this.context.createOscillator();
                    const gain = this.context.createGain();
                    tone.frequency.value = frequency;
                    gain.gain.value = level;
                    tone.connect(gain).connect(this.room);
                    tone.start();
                });
            }
            this.context.resume();
            this.room.gain.setTargetAtTime(1, this.context.currentTime, 0.4);
        },
        stop() {
            this.hiss(0);
            if (this.context) this.room.gain.setTargetAtTime(0, this.context.currentTime, 0.1);
        },
        burst(delay, length, frequency, level) {
            if (!this.on) return;
            const at = this.context.currentTime + delay;
            const source = this.context.createBufferSource();
            const filter = this.context.createBiquadFilter();
            const gain = this.context.createGain();
            source.buffer = this.noise;
            filter.type = 'bandpass';
            filter.frequency.value = frequency;
            gain.gain.setValueAtTime(level, at);
            gain.gain.exponentialRampToValueAtTime(0.0001, at + length);
            source.connect(filter).connect(gain).connect(this.context.destination);
            source.start(at, Math.random());
            source.stop(at + length);
        },
        clunk(delay = 0) {
            this.burst(delay, 0.05, 1900, 0.5);
            this.burst(delay + 0.03, 0.2, 130, 1.6);
            this.burst(delay + 0.16, 0.09, 700, 0.4);
        },
        hiss(seconds) {
            if (this.hissing) {
                this.hissing.stop();
                this.hissing = null;
            }
            if (!this.on || !seconds) return;
            const gain = this.context.createGain();
            gain.gain.value = 0.06;
            this.hissing = this.context.createBufferSource();
            this.hissing.buffer = this.noise;
            this.hissing.loop = true;
            this.hissing.connect(gain).connect(this.context.destination);
            this.hissing.start();
            this.hissing.stop(this.context.currentTime + seconds);
        }
    };

    soundButton.addEventListener('click', () => {
        sound.on = !sound.on;
        if (sound.on) {
            sound.start();
            sound.clunk();
        } else {
            sound.stop();
        }
        soundButton.setAttribute('aria-pressed', String(sound.on));
        soundButton.textContent = sound.on ? 'Sound on' : 'Sound off';
    });

    /* ---------- Static: fresh grey noise, about 25 times a second ---------- */
    const tvStatic = (() => {
        const canvas = byId('static');
        const context = canvas.getContext('2d', { alpha: false });
        const frame = context.createImageData(canvas.width, canvas.height);
        const pixels = new Uint32Array(frame.data.buffer);
        let timer = null;

        function draw() {
            for (let i = 0; i < pixels.length; i += 1) {
                pixels[i] = 0xff000000 | Math.floor(90 + Math.random() * 60) * 0x010101;
            }
            context.putImageData(frame, 0, 0);
        }

        return {
            start() {
                clearInterval(timer);
                draw();
                timer = setInterval(draw, 40);
            },
            stop() { clearInterval(timer); }
        };
    })();

    /* ---------- The stack ---------- */
    // The tape video is only fetched once someone reaches for a film.
    const fetchVideo = () => { insertVideo.preload = 'auto'; };
    tapes.addEventListener('pointerover', fetchVideo, { once: true });
    tapes.addEventListener('focusin', fetchVideo, { once: true });

    function renderTapes() {
        tapes.replaceChildren(...films.map((item, index) => {
            const tape = document.createElement('button');
            tape.type = 'button';
            tape.className = 'tape';
            tape.style.setProperty('--accent', item.accent || '#f4d33f');
            // Nobody stacks tapes perfectly straight.
            tape.style.setProperty('--nudge', `${[0, 7, -4, 3, -8, 5, -2, 9, -6, 2, -9, 4, -3][index % 13]}px`);
            tape.setAttribute('aria-label', `${item.title}, ${item.creator}, ${item.rating} out of 5 stars`);
            const label = document.createElement('span');
            const title = document.createElement('strong');
            const stars = document.createElement('span');
            label.className = 'tape-label';
            title.textContent = item.title;
            stars.className = 'tape-stars';
            stars.textContent = '★'.repeat(item.rating || 0);
            label.append(title, stars);
            tape.append(label);
            tape.addEventListener('click', () => { lastTape = tape; load(item); });
            return tape;
        }));
    }

    /* ---------- Shelf, tape going in, static, picture ---------- */
    function setState(state) {
        cinema.dataset.state = state;
        insert.hidden = state !== 'inserting';
        tapes.hidden = state !== 'shelf';
        now.hidden = state !== 'playing';
    }

    function closeTrailer() {
        trailer.replaceChildren();
        byId('play').textContent = 'Play the trailer';
    }

    function load(item) {
        film = item;
        run += 1;
        const token = run;
        closeTrailer();
        const image = item.still || item.poster;
        picture.src = image;
        picture.alt = `${item.still ? 'Still' : 'Poster'} from ${item.title}`;
        fill.src = image;
        if (reduced.matches) {
            showFilm(token);
            return;
        }
        setState('inserting');
        sound.clunk(0.9);
        insertVideo.currentTime = 0;
        insertVideo.playbackRate = 1.45;
        insertVideo.play().catch(() => showStatic(token));
    }

    function showStatic(token) {
        if (token !== run || cinema.dataset.state === 'static') return;
        insertVideo.pause();
        setState('static');
        tvStatic.start();
        sound.hiss(1.1);
        staticTimer = setTimeout(() => showFilm(token), 1100);
    }

    function showFilm(token) {
        if (token !== run) return;
        tvStatic.stop();
        picture.hidden = false;
        fill.hidden = false;
        byId('film-title').textContent = film.title;
        byId('film-meta').textContent = [(film.creator || '').replace(/;\s*/g, ' and '), film.year].filter(Boolean).join(', ');
        byId('film-rating').textContent = '★'.repeat(film.rating || 0);
        byId('film-rating').setAttribute('aria-label', `${film.rating} out of 5 stars`);
        byId('film-note').textContent = film.notes || '';
        byId('film-note').hidden = !film.notes;
        byId('play').hidden = !film.trailer;
        byId('youtube').hidden = !film.trailer;
        byId('youtube').href = `https://www.youtube.com/watch?v=${encodeURIComponent(film.trailer || '')}`;
        setState('playing');
        byId('film-title').focus({ preventScroll: true });
        if (window.scrollY > cinema.offsetTop) window.scrollTo({ top: 0 });
    }

    function eject() {
        run += 1;
        clearTimeout(staticTimer);
        insertVideo.pause();
        tvStatic.stop();
        closeTrailer();
        sound.hiss(0);
        sound.clunk();
        picture.hidden = true;
        fill.hidden = true;
        setState('shelf');
        if (lastTape) lastTape.focus({ preventScroll: true });
    }

    insertVideo.addEventListener('ended', () => showStatic(run));
    insertVideo.addEventListener('error', () => { if (cinema.dataset.state === 'inserting') showStatic(run); });
    byId('skip').addEventListener('click', () => showStatic(run));
    byId('eject').addEventListener('click', eject);

    byId('play').addEventListener('click', () => {
        if (trailer.firstChild) {
            closeTrailer();
            return;
        }
        const frame = document.createElement('iframe');
        frame.src = `https://www.youtube-nocookie.com/embed/${encodeURIComponent(film.trailer)}?autoplay=1&rel=0`;
        frame.title = `Trailer for ${film.title}`;
        frame.allow = 'autoplay; encrypted-media; picture-in-picture';
        frame.allowFullscreen = true;
        trailer.append(frame);
        byId('play').textContent = 'Stop the trailer';
    });

    document.addEventListener('keydown', (event) => {
        if (event.key === 'Escape' && cinema.dataset.state !== 'shelf') eject();
    });

    fetch('data/cinema.json', { cache: 'no-cache' })
        .then((response) => {
            if (!response.ok) throw new Error(`Cinema data returned ${response.status}`);
            return response.json();
        })
        .then((data) => {
            films = data.filter((item) => item && item.id && item.title);
            renderTapes();
        })
        .catch((error) => {
            tapes.textContent = 'The tapes could not be loaded. Please try again.';
            console.error(error);
        });
})();
