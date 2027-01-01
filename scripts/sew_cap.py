"""Makes the Prompt cap for the Studio: dyes a photograph of a plain grey cotton cap and sews the words into it, thread by thread.

    pip install numpy scipy pillow scikit-image
    python scripts/sew_cap.py DejaVuSansMono.ttf [orange,green,black] [front,back]

It reads front.jpg and back.jpg from the folder it is run in. Where they come from: assets/images/studio/CREDITS.txt.
EM is the size of the words in centimetres; S0 and T0 are how far the middle of them is from the middle seam and from the bill.
The pictures on the site were then trimmed and saved as webp."""
import sys, os
import numpy as np
from PIL import Image, ImageDraw, ImageFont
from scipy.ndimage import gaussian_filter, gaussian_filter1d, map_coordinates, label, convolve, distance_transform_edt, binary_erosion
from skimage.morphology import skeletonize
FONT = sys.argv[1]; rng = np.random.default_rng(5)
lin = lambda v: np.where(v <= .04045, v / 12.92, ((v + .055) / 1.055) ** 2.4)
enc = lambda v: np.where(v <= .0031308, v * 12.92, 1.055 * np.clip(v, 0, None) ** (1 / 2.4) - .055)
rgb = lambda h: lin(np.array([int(h[i:i + 2], 16) for i in (0, 2, 4)]) / 255)
DYES = {'orange': ('d97757', 1.22, '1b1816'), 'green': ('0f9474', 1.26, 'f4f1ea'), 'black': ('252527', 1.35, 'f1eee8')}

PALE = {'orange': 'f3b795', 'green': '8fd0b6', 'black': '8d8b88'}
def cut_out(img, seeds):
    """The cap without its white background, its edge pixels taken from just inside it."""
    near = img.min(-1) > .935; lab, _ = label(near); bg = np.isin(lab, [lab[s] for s in seeds])
    fg = ~bg; lab, n = label(fg); size = np.bincount(lab.ravel()); size[0] = 0; fg = lab == size.argmax()
    core = binary_erosion(fg, iterations=9); idx = distance_transform_edt(~core, return_indices=True)[1]
    alpha = np.clip((gaussian_filter(binary_erosion(fg, iterations=3).astype(float), 1.0) - .1) / .8, 0, 1)
    fill = img[idx[0], idx[1]]; keep = gaussian_filter(core.astype(float), 1.5)[..., None]
    img = img * keep + fill * (1 - keep)
    # The white studio shines on the rim of the cap. The rim is brought down to the cloth just inside it.
    deep = distance_transform_edt(fg); inner = ((deep > 26) & (deep < 80)).astype(float); grey = img.mean(-1); near = gaussian_filter(grey * inner, 14) / np.maximum(gaussian_filter(inner, 14), 1e-4)
    glow = gaussian_filter(grey * fg, 3) / np.maximum(gaussian_filter(fg.astype(float), 3), 1e-4); down = np.clip(near / np.maximum(glow, 1e-3), .45, 1); band = np.clip((30 - deep) / 12, 0, 1) * (gaussian_filter(inner, 14) > .01)
    return img * (1 - band * (1 - down))[..., None], alpha

# ------------------------------------------------------------------ the words, flat
Q = 220                                                          # points per centimetre
EM = float(os.environ.get('EM', 1.38)); PITCH, YARN = .030, .024    # cm
LINES = os.environ.get('WORDS', 'make no mistakes').split('|')
LONG = max(map(len, LINES)); W_, H_ = int((LONG * .6 + 1) * EM * Q), int((len(LINES) * 1.2 + .8) * EM * Q)
def words():
    im = Image.new('L', (W_, H_)); d = ImageDraw.Draw(im); f = ImageFont.truetype(FONT, int(EM * Q)); cell = f.getlength('m') * .94
    for i, line in enumerate(LINES):
        for n, c in enumerate(line): d.text((W_ / 2 - len(line) / 2 * cell + (n + .5) * cell, H_ / 2 + (.24 + (i - (len(LINES) - 1) / 2) * 1.15) * EM * Q), c, font=f, fill=255, anchor='ms')
    return gaussian_filter(np.asarray(im, float) / 255, .012 * Q) > float(os.environ.get('FAT', .36))
def middles(mask):
    ring = np.array([[1, 1, 1], [1, 0, 1], [1, 1, 1]]); sk = skeletonize(mask); thick = mask.sum() / sk.sum()
    for _ in range(3):
        deg = convolve(sk.astype(int), ring, mode='constant') * sk; lab, n = label(sk & (deg < 3), np.ones((3, 3))); knots = convolve((sk & (deg >= 3)).astype(int), np.ones((3, 3), int)) > 0
        for k in range(1, n + 1):
            part = lab == k
            if part.sum() < .75 * thick and (part & (deg == 1)).any() and (part & knots).any(): sk = sk & ~part
        sk = skeletonize(sk)
    deg = convolve(sk.astype(int), ring, mode='constant') * sk; free = sk & (deg == 1); lab, n = label(sk & (deg < 3), np.ones((3, 3))); out = []
    blobs, m = label(mask, np.ones((3, 3)))
    for k in range(1, m + 1):
        at = np.argwhere(blobs == k); h = np.ptp(at[:, 0])
        if len(at) < (1.9 * thick) ** 2 and h < 2 * thick: y, x = at.mean(0); lab[blobs == k] = 0; out.append((np.stack([y + np.arange(-3., 4.), np.full(7, x)], -1), False, True, True))
    for k in range(1, n + 1):
        left = {tuple(p) for p in np.argwhere(lab == k)}
        if len(left) < 6: continue
        near = lambda p: sorted((q for q in ((p[0] + a, p[1] + b) for a in (-1, 0, 1) for b in (-1, 0, 1)) if q in left), key=lambda q: abs(q[0] - p[0]) + abs(q[1] - p[1]))
        ends = [p for p in left if len(near(p)) <= 2]; p = ends[0] if ends else next(iter(left)); path = [p]; left.discard(p)
        while near(p): p = near(p)[0]; path.append(p); left.discard(p)
        out.append((np.array(path, float), not ends and len(path) > 20, bool(free[path[0]]), bool(free[path[-1]])))
    return out, thick
def stitch(mask):
    """Every thread runs across its stroke, rises over the middle and goes down through the cloth at both edges."""
    inside = lambda y, x: mask[np.clip(np.round(y).astype(int), 0, H_ - 1), np.clip(np.round(x).astype(int), 0, W_ - 1)]
    paths, thick = middles(mask); T = []
    for path, closed, f0, f1 in paths:
        if not closed:
            for end, fr in ((0, f0), (1, f1)):
                tip = path[0] if end == 0 else path[-1]; m = min(len(path) - 1, int(thick * .7)); way = tip - (path[m] if end == 0 else path[-1 - m]); way /= max(np.linalg.norm(way), 1e-6)
                more = tip + way * np.arange(1, int(thick * (1.1 if fr else .4)))[:, None]; more = more[np.cumprod(inside(more[:, 0], more[:, 1])).astype(bool)]
                path = np.concatenate([more[::-1], path]) if end == 0 else np.concatenate([path, more])
        mode = 'wrap' if closed else 'nearest'; ln = np.stack([gaussian_filter1d(path[:, c], thick * .25, mode=mode) for c in (0, 1)], -1)
        run = np.r_[0, np.cumsum(np.linalg.norm(np.diff(ln, axis=0), axis=1))]; n = max(2, int(round(run[-1] / (PITCH * Q)))); at = (np.arange(n) + .5) * run[-1] / n
        c = np.stack([np.interp(at, run, ln[:, k]) for k in (0, 1)], -1); t = np.stack([np.interp(at, run, np.gradient(gaussian_filter1d(ln[:, k], thick * .35, mode=mode))) for k in (0, 1)], -1)
        t /= np.maximum(np.linalg.norm(t, axis=1, keepdims=True), 1e-9); a = np.stack([-t[:, 1], t[:, 0]], -1) + .16 * t; far = np.arange(1, int(thick * 1.4)); reach = []
        for s in (-1, 1): ray = c[:, None] + s * a[:, None] * far[None, :, None]; reach.append(np.minimum(np.cumprod(inside(ray[..., 0], ray[..., 1]), 1).sum(1), thick * .62) + rng.normal(.3, .008 * Q, n))
        for k in range(n):
            if reach[0][k] + reach[1][k] > thick * .35: T.append((*(c[k] - a[k] * reach[0][k]), *(c[k] + a[k] * reach[1][k])))
    height = np.zeros((H_, W_)); tone = np.zeros((H_, W_)); r = YARN * Q
    for i in range(len(T)):
        y0, x0, y1, x1 = T[i]; L = np.hypot(y1 - y0, x1 - x0); ya, yb, xa, xb = int(min(y0, y1) - r - 2), int(max(y0, y1) + r + 3), int(min(x0, x1) - r - 2), int(max(x0, x1) + r + 3)
        yy, xx = np.mgrid[ya:yb, xa:xb]; k = ((yy - y0) * (y1 - y0) + (xx - x0) * (x1 - x0)) / L ** 2; off = np.abs((yy - y0) * (x1 - x0) - (xx - x0) * (y1 - y0)) / L
        kk = np.clip(k, 0, 1); over = np.maximum(np.abs(k - kk) * L, 0); dd = np.hypot(off, over); on = dd < r * (.65 + .35 * np.sin(np.pi * kk))
        h = .42 * L * np.sqrt(np.clip(4 * kk * (1 - kk), 0, 1)) * .55 + r * np.sqrt(np.clip(1 - (dd / r) ** 2, 0, 1)) * .55 + 1 + rng.normal(0, .25)
        hh, tt = height[ya:yb, xa:xb], tone[ya:yb, xa:xb]; win = on & (h > hh); hh[win] = h[win]; tt[win] = rng.uniform(.93, 1.0)
    return height, tone, len(T)

mask = words(); height, tone, n = stitch(mask); print('stitches', n)
cover = (height > 0).astype(float); smoothh = gaussian_filter(height, 1.2)
gy, gx = np.gradient(smoothh); nz = 1 / np.sqrt(1 + gx ** 2 + gy ** 2); LIGHT = np.array([-.42, -.62, .66]); LIGHT /= np.linalg.norm(LIGHT)
lit = np.clip((-gx * LIGHT[0] - gy * LIGHT[1] + LIGHT[2]) * nz, 0, 1); broad = gaussian_filter(height, .03 * Q); by, bx = np.gradient(broad); bz = 1 / np.sqrt(1 + bx ** 2 + by ** 2)
soft = np.clip((-bx * LIGHT[0] - by * LIGHT[1] + LIGHT[2]) * bz, 0, 1)
sink = np.clip(distance_transform_edt(cover > 0) / (.022 * Q), 0, 1)                    # threads darken where they go into the cloth
shade = (.40 + .42 * lit + .34 * soft) * (.62 + .38 * sink) * tone

# ------------------------------------------------------------------ where each point of the cloth is in the photograph
K = 2.0; CM = 53.0                                              # the numbers below were read off a half-size print
seam = np.array([(455, 522), (460, 450), (474, 385), (497, 300), (540, 220), (610, 130)], float)
XC, R = 765., 490.
def rim(x): return np.interp(x, [265, 360, 455, 600, 750, 960, 1060], [521, 520, 525, 548, 577, 606, 636])
def place(shape, s0, t0):
    """Photo point -> centimetres across and up the front (s from the middle seam, t from the rim)."""
    yy, xx = np.mgrid[:shape[0], :shape[1]]; x, y = xx / K, yy / K
    base = gaussian_filter1d(rim(np.arange(0, 1300.)), 40); drop = np.interp(x, np.arange(0, 1300.), base) - 525
    up = (525 + .80 * drop - y); t = up / (CM * .97)
    lean = np.interp(525 - up, seam[::-1, 1], seam[::-1, 0]) * .6 - 460 * .6                          # the seam leans to the right as it climbs
    phi = np.arcsin(np.clip((x - lean - XC) / R, -.999, .999)); phi0 = np.arcsin((460 - XC) / R)
    return (phi - phi0) * R / CM - s0, t - t0
def sample(a, s, t, scale=None): return map_coordinates(a, [H_ / 2 - t * Q, W_ / 2 + s * Q], order=1, mode='constant')

def dye(img, name, metal=None):
    hue, gamma, _ = DYES[name]; L = lin(img) @ [.2126, .7152, .0722]; ref = np.median(L[L < .6]); k = (L / ref)
    c = rgb(hue)[None, None] * (k ** gamma)[..., None]; c = c / (1 + np.clip(c - .8, 0, None))
    if name == 'black': c = c + .004
    # Washed: the dye goes thin along the seams and the folds that stand up, never as dots and never as an outline.
    wash = float(os.environ.get('WASH', 1)); g = L / ref; body = gaussian_filter((L < .8).astype(float), 3); inner = np.clip((gaussian_filter(body, 14) - .80) / .19, 0, 1)
    ridge = gaussian_filter(np.clip(gaussian_filter(g, 4.5) - gaussian_filter(g, 26), 0, .3), 2.0); fold = gaussian_filter(g, 14) - gaussian_filter(g, 110)
    rub = (np.clip(ridge * 2.0, 0, .30) + np.clip(fold * .45, 0, .09)) * inner * wash * {'orange': .9, 'green': .38, 'black': .16}[name]; pale = rgb(PALE[name])[None, None] * (.45 + .55 * k[..., None])
    c = c * (1 - rub[..., None]) + pale * rub[..., None]
    return c if metal is None else c * (1 - metal[..., None]) + lin(img) * metal[..., None]

def front(name, s0, t0):
    img = np.asarray(Image.open('front.jpg').convert('RGB'), float) / 255; img, alpha = cut_out(img, [(2, 2), (2, -3), (-3, 2), (-3, -3)])
    for x, y in ((1215, 378), (1215, 412)):                      # two marks on the cloth, healed with the cloth beside them
        x, y = int(x * K), int(y * K); yy, xx = np.mgrid[-30:30, -30:30]; w = np.clip((26 - np.hypot(yy, xx)) / 8, 0, 1)[..., None]; img[y - 30:y + 30, x - 30:x + 30] = img[y - 30:y + 30, x - 30:x + 30] * (1 - w) + img[y - 30:y + 30, x - 100:x - 40] * w
    base = dye(img, name); L = lin(img) @ [.2126, .7152, .0722]; low = gaussian_filter(L, 26); s, t = place(L.shape, s0, t0); low = low / np.median(low[(np.abs(s) < 3) & (np.abs(t) < 1.2)])
    pre = lambda a: gaussian_filter(a, 1.15)                    # three points of drawing go into one of the photograph
    a = gaussian_filter(sample(pre(cover), s, t), .45); a = np.clip(a * 1.04, 0, 1); sh = gaussian_filter(sample(pre(shade * cover), s, t), .45) / np.maximum(a, .02)
    thread = rgb(DYES[name][2])[None, None] * (np.clip(sh, 0, 1.08) ** 1.25 * low ** .8)[..., None]
    if name == 'orange': thread = thread + .014 * (np.clip(sh - .62, 0, 1) * 2 * low)[..., None]
    # The cloth is drawn down beside the thread: a little darker right at the needle holes, and gently dished around the word.
    hole = np.clip(gaussian_filter(a, 1.6) * 1.6, 0, 1) * (1 - a); dish = gaussian_filter(a, 9); dy, dx = np.gradient(dish); tilt = np.clip((dx * -.42 + dy * -.62) * 9, -.10, .10)
    cloth = base * (1 - .42 * hole)[..., None] * (1 - .10 * np.clip(dish * 1.6, 0, 1) + tilt * (1 - a))[..., None]
    out = cloth * (1 - a)[..., None] + thread * a[..., None]; grain = gaussian_filter(rng.normal(size=L.shape), .7); out = out * (1 + .018 * grain * a)[..., None]
    return out, alpha
def back(name):
    raw = np.asarray(Image.open('back.jpg').convert('RGB'), float) / 255; img, alpha = cut_out(raw, [(2, 2), (2, -3), (-3, 2), (-3, -3), (1400, 600)])
    m = Image.new('L', (raw.shape[1], raw.shape[0])); d = ImageDraw.Draw(m); p = lambda *q: [(x * K, y * K) for x, y in q]
    d.polygon(p((549, 826), (560, 822), (688, 806), (687, 868), (680, 893), (640, 903), (549, 921)), fill=255)
    yellow = gaussian_filter((raw[..., 0] + raw[..., 1]) / 2 - raw[..., 2], 1.5); box = Image.new('L', m.size); ImageDraw.Draw(box).polygon(p((762, 740), (800, 732), (836, 745), (836, 850), (826, 876), (788, 876), (788, 858), (806, 850), (808, 770), (762, 772)), fill=255)
    metal = np.maximum(gaussian_filter(np.asarray(m, float) / 255, 1), np.asarray(box, float) / 255 * np.clip((yellow - .005) / .03, 0, 1))
    return dye(img, name, metal), alpha
def save(c, a, path): Image.fromarray(np.uint8((np.dstack([np.clip(enc(c), 0, 1), a]) * 255).round()), 'RGBA').save(path)
if __name__ == '__main__':
    s0, t0 = float(os.environ.get('S0', .8)), float(os.environ.get('T0', 2.8))
    for name in (sys.argv[2].split(',') if len(sys.argv) > 2 else DYES):
        for side in (sys.argv[3].split(',') if len(sys.argv) > 3 else ('front', 'back')): save(*(front(name, s0, t0) if side == 'front' else back(name)), f'{name}_{side}{os.environ.get("TAG", "")}.png'); print(name, side)
