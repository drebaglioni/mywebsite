"""Draws the Typo cap for the Studio: five panels of wide corduroy, modelled rib by rib and stitch by stitch, then lit
like a photograph. The words, their size and the colours are near the top of their sections.

    pip install bpy scipy pillow numpy          (bpy is Blender)
    python scripts/make_cap.py front|back out.png 1400 110 SourceSerif4-SemiBold.ttf

The font is Source Serif 4 SemiBold, from https://github.com/adobe-fonts/source-serif. The pictures on the site were then
brightened a little, so that the lit ribs are #d97757, trimmed, and saved as webp."""
import sys, math
import numpy as np
import bpy
from mathutils import Vector
from scipy.spatial import cKDTree
from scipy.ndimage import gaussian_filter, gaussian_filter1d
from PIL import Image, ImageDraw, ImageFont

side, out, WIDTH, SAMPLES = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4])
rng = np.random.default_rng(7)

# 1 unit = 10 cm. The front of the cap looks towards -y.
A, B, H = 0.98, 0.81, 0.955
TURN = math.radians(-15 if side == 'front' else 180 + 14)       # the cap is turned; the lights stay                      # half length, half width, height
WALE, RIB = 0.0385, 0.0095                       # one rib of corduroy, and how high it stands
TM = math.radians(66)                           # where the bill meets the crown
XM = B * math.sin(TM)
C0 = 0.27                                       # how much the bill, and the rim with it, is bent
def lin(h):
    v = np.array([int(h[i:i + 2], 16) / 255 for i in (1, 3, 5)])
    return np.where(v <= 0.04045, v / 12.92, ((v + 0.055) / 1.055) ** 2.4)
ORANGE, CREAM = lin('#df7450'), lin('#f3efe4')

def smooth(a, b, x):
    t = np.clip((x - a) / (b - a), 0, 1); return t * t * (3 - 2 * t)
def wale(u, amp=1.0):
    """Round ribs with a narrow valley between them. Gives height 0..1 and how deep in the valley a point is."""
    w = np.abs((u / WALE) % 1 - 0.5) * 2                       # 0 on the crest, 1 in the valley
    h = np.sqrt(np.clip(1 - (w * 0.985) ** 2.6, 0, 1))
    return h * amp, smooth(0.62, 1.0, w)

# ------------------------------------------------------------------ meshes
def mesh(name, V, F, mat, col=None, shade=True):
    me = bpy.data.meshes.new(name)
    V = np.asarray(V, np.float32).reshape(-1, 3); F = np.asarray(F, np.int32).reshape(-1, 4)
    me.vertices.add(len(V)); me.vertices.foreach_set('co', V.ravel())
    me.loops.add(F.size); me.loops.foreach_set('vertex_index', F.ravel())
    me.polygons.add(len(F)); me.polygons.foreach_set('loop_start', np.arange(0, F.size, 4, dtype=np.int32))
    me.update(calc_edges=True)
    me.polygons.foreach_set('use_smooth', np.full(len(F), shade)); me.update()
    if col is not None:
        at = me.color_attributes.new('Col', 'FLOAT_COLOR', 'POINT')
        c = np.ones((len(V), 4), np.float32); c[:, :3] = np.asarray(col, np.float32).reshape(-1, 3); at.data.foreach_set('color', c.ravel())
    ob = bpy.data.objects.new(name, me); bpy.context.collection.objects.link(ob); me.materials.append(mat)
    return ob
def grid(n, m, wrap=False):
    i, j = np.meshgrid(np.arange(n - 1), np.arange(m if wrap else m - 1), indexing='ij'); k = (j + 1) % m
    return np.stack([i * m + j, i * m + k, (i + 1) * m + k, (i + 1) * m + j], -1).reshape(-1, 4)
def normals(P, wrap=False):
    dv = np.gradient(P, axis=0)
    du = (np.roll(P, -1, 1) - np.roll(P, 1, 1)) if wrap else np.gradient(P, axis=1)
    n = np.cross(du, dv); return n / np.maximum(np.linalg.norm(n, axis=-1, keepdims=True), 1e-12)
def tubes(L, r, sides=7, flat=None):
    """Many threads at once. L: threads x points x 3. r: radius at each point. flat: directions they are pressed along."""
    L = np.asarray(L, float); M, K, _ = L.shape
    T = np.gradient(L, axis=1); T /= np.maximum(np.linalg.norm(T, axis=-1, keepdims=True), 1e-9)
    ref = np.broadcast_to(np.array([0.13, 0.31, 0.94]), T.shape) if flat is None else flat
    U = np.cross(T, ref); U /= np.maximum(np.linalg.norm(U, axis=-1, keepdims=True), 1e-9); W = np.cross(U, T)
    a = np.linspace(0, 2 * np.pi, sides, endpoint=False); r = np.broadcast_to(np.asarray(r, float), (M, K))[..., None, None]
    V = L[:, :, None] + r * (np.cos(a)[None, None, :, None] * U[:, :, None] + np.sin(a)[None, None, :, None] * W[:, :, None] * (1 if flat is None else 0.8))
    F = grid(K, sides, True); F = (F[None] + (np.arange(M) * K * sides)[:, None, None]).reshape(-1, 4)
    return V.reshape(-1, 3), F
def stitches(line, up, length, gap, r, lift, jitter=0.0012):
    """A line of machine stitches along a path: thread that dives into the cloth at both ends."""
    seg = np.linalg.norm(np.diff(line, axis=0), axis=1); s = np.r_[0, np.cumsum(seg)]; n = int(s[-1] / (length + gap))
    if n < 1: return np.zeros((0, 7, 3)), np.zeros((0, 7, 3))
    at = (np.arange(n) + 0.5) * s[-1] / n; k = np.linspace(-0.5, 0.5, 7)
    q = at[:, None] + k[None] * length + rng.normal(0, jitter, (n, 1))
    P = np.stack([np.interp(q, s, line[:, i]) for i in range(3)], -1); U = np.stack([np.interp(q, s, up[:, i]) for i in range(3)], -1)
    U /= np.linalg.norm(U, axis=-1, keepdims=True)
    return P + U * (lift * (1 - (2 * k) ** 4 * 1.6) + rng.normal(0, 0.0004, (n, 1)))[..., None], U

# ------------------------------------------------------------------ materials
def material(name, rough=0.9, sheen=0.0, attr=True, colour=None, metal=0.0, fuzz=0.0, scale=420):
    m = bpy.data.materials.new(name); m.use_nodes = True; t = m.node_tree; b = t.nodes['Principled BSDF']
    b.inputs['Roughness'].default_value = rough; b.inputs['Metallic'].default_value = metal; b.inputs['Specular IOR Level'].default_value = 0.5 if metal else 0.18
    b.inputs['Sheen Weight'].default_value = sheen; b.inputs['Sheen Roughness'].default_value = 0.42; b.inputs['Sheen Tint'].default_value = (1, 0.72, 0.58, 1)
    if attr:
        a = t.nodes.new('ShaderNodeVertexColor'); a.layer_name = 'Col'; src = a.outputs['Color']
    else:
        a = t.nodes.new('ShaderNodeRGB'); a.outputs[0].default_value = (*colour, 1); src = a.outputs[0]
    if fuzz:
        co = t.nodes.new('ShaderNodeTexCoord'); n = t.nodes.new('ShaderNodeTexNoise'); n.inputs['Scale'].default_value = scale; n.inputs['Detail'].default_value = 3
        t.links.new(co.outputs['Object'], n.inputs['Vector'])
        bump = t.nodes.new('ShaderNodeBump'); bump.inputs['Strength'].default_value = fuzz; bump.inputs['Distance'].default_value = 0.004
        t.links.new(n.outputs[0], bump.inputs['Height']); t.links.new(bump.outputs[0], b.inputs['Normal'])
        ramp = t.nodes.new('ShaderNodeMapRange'); ramp.inputs[1].default_value = 0.3; ramp.inputs[2].default_value = 0.7; ramp.inputs[3].default_value = 0.80; ramp.inputs[4].default_value = 1.16
        t.links.new(n.outputs[0], ramp.inputs[0])
        mul = t.nodes.new('ShaderNodeVectorMath'); mul.operation = 'SCALE'; t.links.new(src, mul.inputs[0]); t.links.new(ramp.outputs[0], mul.inputs['Scale']); src = mul.outputs[0]
    t.links.new(src, b.inputs['Base Color']); return m

bpy.ops.wm.read_factory_settings(use_empty=True)
CORD = material('corduroy', 0.95, 0.35, fuzz=0.55)
THREAD = material('thread', 0.55, 0.15, attr=False, colour=ORANGE * 0.86)
IVORY = material('ivory', 0.5, 0.2, attr=True)
LINING = material('lining', 0.95, 0.0, attr=True, fuzz=0.2, scale=300)
BRASS = material('brass', 0.32, attr=False, colour=(0.62, 0.40, 0.17), metal=1.0)

def cloth(groove, tint=None, seed=0):
    """Cloth is darker down in its valleys, and never quite one colour."""
    c = ORANGE * (1 - 0.50 * groove[..., None])
    n = gaussian_filter(np.random.default_rng(seed).normal(size=groove.shape), 14); n /= n.std()
    return c * (1 + 0.035 * n[..., None]) * (1 if tint is None else tint[..., None])

# ------------------------------------------------------------------ the crown
NT, NV = 2600, 760
theta = np.linspace(-np.pi, np.pi, NT, endpoint=False)         # 0 is the front
SEAMS = np.radians([-180, -120, -58, 58, 120, 180])
# The profile, walked at an even pace from the rim to the button.
f = np.linspace(0, np.pi / 2, 6000); e = 2 / 2.42
r0, z0 = np.cos(f) ** e, np.sin(f) ** e
r0 = r0 * (1 + 0.035 * np.sin(np.pi * np.clip(z0 / 0.75, 0, 1)))    # soft crowns are a little fuller above the band
arc = np.r_[0, np.cumsum(np.hypot(np.diff(r0) * 0.9, np.diff(z0) * H))]; q = np.linspace(0, arc[-1], NV)
rv, zv = np.interp(q, arc, r0), np.interp(q, arc, z0)
rv[-1] = 1e-4
TH, V = np.meshgrid(theta, np.arange(NV))
R, Z = rv[:, None], zv[:, None]
rim = -C0 * np.where(np.abs(TH) < np.pi / 2, (B * np.sin(TH)) ** 2, B * B)
X = B * np.sin(TH) * R; Y = -A * np.cos(TH) * R - 0.05 * Z ** 1.5 * (1 - 0.5 * Z); Zz = rim + (H - rim) * Z
P = np.stack([X, Y, Zz], -1)

# It is a soft cap: the top gives a little, and there are slow folds in it.
def folds(sy, sx, seed):
    n = gaussian_filter(np.random.default_rng(seed).normal(size=(NV, NT)), (sy, sx), mode=('nearest', 'wrap')); return n / n.std()
N = normals(P, True)
fade = smooth(0, 0.18, Z) * smooth(1, 0.86, Z)
dt = np.min(np.abs(((TH[..., None] - SEAMS) + np.pi) % (2 * np.pi) - np.pi), axis=-1)
step = np.linalg.norm(np.roll(P, -1, 1) - P, axis=-1)
dseam = dt * step / (2 * np.pi / NT)                           # how far a point is from the nearest seam
front = np.exp(-(TH / 0.75) ** 2)
P = P + N * ((folds(75, 85, 3) * 0.020 + folds(110, 34, 5) * 0.0075 + folds(34, 60, 9) * 0.005) * fade)[..., None]
# It has been worn: the front has started to give above the words, and creases run up from the corners of the bill.
for a0, w0, tilt, depth in ((0.98, 0.10, 0.55, 0.032), (1.25, 0.30, 0.35, 0.024), (-1.0, 0.12, -0.5, 0.028)):
    along = (TH - a0) - tilt * (q[:, None] - w0); P = P - N * (depth * np.exp(-(along / 0.07) ** 2) * np.exp(-((q[:, None] - w0 - 0.12) / 0.20) ** 2) * fade)[..., None]
P[..., 2] -= 0.022 * np.exp(-((TH - 0.35) / 0.5) ** 2) * smooth(0.6, 0.95, Z) * smooth(1.0, 0.9, Z)
# Each panel is full in the middle and pulled in at its seams, with small puckers where it is sewn.
pucker = np.sin(np.arange(NV) * 0.32)[:, None] * 0.0022 * np.exp(-dseam / 0.045)
P = P + N * ((0.022 * (1 - np.exp(-dseam / 0.075)) - 0.013 * np.exp(-(dseam / 0.0065) ** 2) + pucker) * smooth(1.0, 0.93, Z))[..., None]
N = normals(P, True)
STITCH = 0.034
hem = q[:, None] * np.ones_like(TH)                            # height above the rim along the cloth
dent = np.exp(-((dseam - STITCH) / 0.007) ** 2) * smooth(1, 0.9, Z) + np.exp(-((hem - 0.055) / 0.007) ** 2)
P = P - N * (0.006 * np.clip(dent, 0, 1))[..., None]
P = P - N * (0.018 * smooth(0.012, 0, hem))[..., None]          # the folded edge

# The ribs of each panel run straight up it, and its seams cut across them.
CUTS = np.radians([-180, -120, -58, 58, 120, 180]); u = np.zeros_like(TH); panel = np.zeros(TH.shape, int)
run = np.concatenate([np.zeros((NV, 1)), np.cumsum(step, 1)[:, :-1]], 1)
for k in range(5):
    a, b = CUTS[k], CUTS[k + 1]; mid = (a + b) / 2; inn = (theta >= a - 1e-9) & (theta < b)
    im = np.searchsorted(theta, mid); u[:, inn] = run[:, inn] - run[:, [im]] + (0.013 * k if k != 2 else WALE / 2); panel[:, inn] = k
im0 = np.searchsorted(theta, 0); U0 = run - run[:, [im0]]        # distance from the middle of the front

# ------------------------------------------------------------------ the words
PX = 1400                                                       # picture points per unit
FONT, EM = sys.argv[5], 0.212
CENTRE, LEAD = 0.44, 0.186                                     # how far up the front they stand, and the space between lines
img = Image.new('L', (int(1.5 * PX), int(0.8 * PX))); d = ImageDraw.Draw(img); font = ImageFont.truetype(FONT, int(EM * PX))
for i, line in enumerate(['don\u2019t make', 'mistakes']):
    d.text((img.width / 2, img.height / 2 + (0.5 * EM * 0.5 + (i - 0.5) * LEAD) * PX), line, font=font, fill=255, anchor='ms')
WORDS = np.asarray(img, float) / 255
def words_at(uu, ww, sigma):
    m = gaussian_filter(WORDS, sigma * PX) if sigma else WORDS
    i = np.clip(((CENTRE - ww) * PX + img.height / 2).astype(int), 0, img.height - 1); j = np.clip((uu * PX + img.width / 2).astype(int), 0, img.width - 1)
    return m[i, j] * (np.abs(uu) < 0.7) * (np.abs(ww - CENTRE) < 0.39)
near = (np.abs(TH) < 1.2)
pad = words_at(U0, hem, 0.007) * near; press = words_at(U0, hem, 0.016) * near

flat = np.clip(dent * 0.75 + np.exp(-(dseam / 0.011) ** 2) + smooth(0.02, 0, hem) * 0.6 + np.clip(press * 2.2, 0, 1) * 0.9, 0, 1)
h, g = wale(u + 0.0035 * folds(60, 40, 11) * 0.5)
G = P.copy()                                                    # the cloth without its ribs, for things to be sewn to
P = P + N * (RIB * h * (1 - flat) + RIB * 0.45 * flat + 0.004 * smooth(0.3, 0.7, pad))[..., None]
groove = g * (1 - flat) + 0.55 * np.exp(-(dseam / 0.008) ** 2) + 0.25 * np.clip(dent, 0, 1)
colour = cloth(np.clip(groove, 0, 1.2), seed=1)
under = smooth(0.45, 0.62, pad)[..., None]; colour = colour * (1 - under) + CREAM * 0.62 * under
HOLES = [math.radians(a) for a in (-36, 36, -89, 89, -150, 150)]
iv = np.searchsorted(zv, 0.80)
for a in HOLES:
    c = G[iv, np.searchsorted(theta, a)]; dist = np.linalg.norm(G - c, axis=-1)
    P = P - N * (0.05 * smooth(0.021, 0.012, dist))[..., None]; colour = colour * (1 - 0.93 * smooth(0.021, 0.014, dist))[..., None]

# The gap at the back, over the strap.
GW, GH = 0.37, 0.36
back = np.searchsorted(theta, np.pi - 1e-6) - 1
ub = np.where(TH > 0, run - run[:, [-1]], run - run[:, [0]])
gone = (ub / GW) ** 2 + (hem / GH) ** 2 < 1
F = grid(NV, NT, True); keep = ~gone.reshape(-1)[F].any(1)
mesh('crown', P, F[keep], CORD, colour)
# Inside: plain cotton, taped seams and a band.
IN = P * 0 + G - N * 0.028; taped = np.exp(-(dseam / 0.05) ** 8)[..., None]
inner = (ORANGE * 0.55) * (1 - taped) + CREAM * 0.75 * taped
s2 = 3; k = np.arange(0, NV, s2); j = np.arange(0, NT, s2); Fi = grid(len(k), len(j), True); gi = gone[np.ix_(k, j)].reshape(-1)
mesh('lining', IN[np.ix_(k, j)], Fi[~gi[Fi].any(1)], LINING, inner[np.ix_(k, j)])
sw = (hem < 0.30) ; kb = k[q[k] < 0.32]
band = G[np.ix_(kb, j)] - N[np.ix_(kb, j)] * 0.05; gb = gone[np.ix_(kb, j)].reshape(-1); Fb = grid(len(kb), len(j), True)
mesh('sweatband', band, Fb[~gb[Fb].any(1)], LINING, np.broadcast_to(lin('#7a5140'), band.shape))

FUZZ = []
def fuzz(P, N, F, height, colour, per, rng=np.random.default_rng(21)):
    """Pile: short fibres standing on the ribs, leaning every way and a little downhill."""
    a, b, c = P.reshape(-1, 3)[F[:, 0]], P.reshape(-1, 3)[F[:, 1]], P.reshape(-1, 3)[F[:, 3]]
    area = np.linalg.norm(np.cross(b - a, c - a), axis=1); hh = height.reshape(-1)[F[:, 0]]
    n = int(area.sum() * per); pick = rng.choice(len(F), n, p=area / area.sum()); pick = pick[rng.random(n) < hh[pick]]; n = len(pick)
    p = a[pick] + (b - a)[pick] * rng.random((n, 1)) + (c - a)[pick] * rng.random((n, 1)); m = N.reshape(-1, 3)[F[pick, 0]]
    d = m * 0.8 + rng.normal(0, 0.42, (n, 3)) + [0, 0, -0.22]; d /= np.linalg.norm(d, axis=1, keepdims=True); l = rng.uniform(0.003, 0.0075, (n, 1))
    q_ = np.stack([p - m * 0.001, p + d * l * 0.5, p + (d + [0, 0, -0.15]) * l], 1); FUZZ.append((q_, np.clip(colour.reshape(-1, 3)[F[pick, 0]], 0, 1) ** 0.62 * rng.uniform(0.90, 1.12, (n, 1))))
PER = 210000
fuzz(P, normals(P, True), F[keep], np.clip(h * 1.15 - 0.2, 0, 1) * (1 - np.clip(flat * 1.3, 0, 1)) * (np.cos(TH + TURN) > -0.35) * smooth(0.004, 0.03, hem), colour, PER)

SEW, SEWU = [], []
def sew(line, up, length=0.030, gap=0.009, r=0.0044, lift=0.0075):
    p, w = stitches(line, up, length, gap, r, lift); SEW.append(p); SEWU.append(w)
# Two rows down every seam, one row around the rim.
for a in SEAMS[1:]:
    for sgn in (-1, 1):
        rows = np.arange(np.searchsorted(q, 0.05), np.searchsorted(q, q[-1] - 0.09)); per = np.maximum(step[rows, 0], 1e-6)
        ia = int(round((a + np.pi) / (2 * np.pi) * NT)) % NT
        cols = (ia + np.round(sgn * STITCH / np.maximum(step[rows, ia], 1e-5)).astype(int)) % NT
        ok = ~gone[rows, cols]; line = G[rows, cols][ok]; up = N[rows, cols][ok]
        for c in range(3): line[:, c] = gaussian_filter1d(line[:, c], 6)
        sew(line, up)
ih = np.searchsorted(q, 0.055); ok = ~gone[ih]; sew(G[ih][ok], N[ih][ok])

# Eyelets, sewn round and round.
for a in HOLES:
    ia = np.searchsorted(theta, a); c, n = G[iv, ia] + N[iv, ia] * 0.010, N[iv, ia]; t1 = np.cross(n, [0, 0, 1.0]); t1 /= np.linalg.norm(t1); t2 = np.cross(n, t1)
    w = np.linspace(0, 2 * np.pi, 46, endpoint=False); ray = np.cos(w)[:, None] * t1 + np.sin(w)[:, None] * t2
    k = np.linspace(0, 1, 7); L = c + ray[:, None] * (0.0165 + 0.021 * k)[None, :, None] + n * (0.008 * np.sin(np.pi * np.clip(k * 0.9 + 0.1, 0, 1)) - 0.004)[None, :, None]
    SEW.append(L); SEWU.append(np.broadcast_to(n, L.shape))

# ------------------------------------------------------------------ embroidery: every thread is there
row_of = lambda ww: np.clip(np.interp(ww, q, np.arange(NV)), 0, NV - 1.001)
def on_front(uu, ww):
    """The place on the front that is uu across from its middle and ww up from the rim."""
    i = row_of(ww); i0 = i.astype(int); fr = i - i0; res = np.zeros(uu.shape + (3,)); nn = np.zeros_like(res)
    for idx, wt in ((i0, 1 - fr), (i0 + 1, fr)):
        x = uu / np.interp(idx, np.arange(NV), step[:, im0]) + im0
        for _ in range(3): x = x + (uu - U0[idx, np.clip(x.astype(int), 0, NT - 2)]) / step[idx, np.clip(x.astype(int), 0, NT - 2)] - (x - x.astype(int)) * 1.0 + (x - x.astype(int)) * 0 
        x = np.clip(x, 0, NT - 2); x0 = x.astype(int); fx = (uu - U0[idx, x0]) / step[idx, x0]
        res += wt[..., None] * (G[idx, x0] * (1 - fx)[..., None] + G[idx, x0 + 1] * fx[..., None]); nn += wt[..., None] * N[idx, x0]
    return res, nn / np.linalg.norm(nn, axis=-1, keepdims=True)
PITCH, SLANT = 0.0046, math.radians(24)
cs, sn = math.cos(SLANT), math.sin(SLANT); threads = []
line_t = np.arange(-0.9, 0.9, 1 / PX)
for o in np.arange(-0.75, 0.75, PITCH):
    xs, ys = line_t * cs - o * sn, line_t * sn + o * cs                # across, up from the middle
    i = np.round(img.height / 2 - ys * PX).astype(int); jx = np.round(img.width / 2 + xs * PX).astype(int)
    ok = (i >= 0) & (i < img.height) & (jx >= 0) & (jx < img.width); on = np.zeros(len(xs), bool); on[ok] = WORDS[i[ok], jx[ok]] > 0.5
    ed = np.flatnonzero(np.diff(np.r_[0, on.astype(int), 0])).reshape(-1, 2)
    for a, b in ed:
        a, b = line_t[min(a, len(line_t) - 1)], line_t[min(b, len(line_t) - 1)]
        if b - a < 0.004: continue
        a -= 0.002 + rng.uniform(0, 0.0022); b += 0.002 + rng.uniform(0, 0.0022)
        n = max(1, int(round((b - a) / 0.085)))                 # long ones are tacked down on the way
        cut = np.linspace(a, b, n + 1); cut[1:-1] += rng.uniform(-0.018, 0.018, n - 1)
        for s0, s1 in zip(cut[:-1], cut[1:]): threads.append((s0, s1, o))
threads = np.array(threads); k = np.linspace(0, 1, 9)
along = threads[:, :1] + (threads[:, 1:2] - threads[:, :1]) * k; off = threads[:, 2:3] + rng.normal(0, 0.0004, (len(threads), 1))
pt, nn = on_front(along * cs - off * sn, along * sn + off * cs + CENTRE)
length = threads[:, 1] - threads[:, 0]; rise = np.clip(length * 0.30, 0.005, 0.011)[:, None] * np.clip(np.sin(np.pi * k), 0, 1) ** 0.55
pt = pt + nn * (0.0065 + rise + rng.normal(0, 0.0006, (len(threads), 1)))[..., None]
v, F = tubes(pt, 0.0030, 7, nn); shadev = np.repeat(CREAM[None] * rng.uniform(0.84, 1.03, (len(threads), 1)), 9 * 7, 0)
mesh('words', v, F, IVORY, shadev)

# The mistake: one thread was never cut. It leaves the last s and hangs down over the bill.
ys = np.array([WORDS[:, c].max() for c in range(img.width)]); lower = WORDS[int(img.height / 2 + 0.05 * PX):]
cx = np.flatnonzero(lower.max(0) > 0.5).max(); cy = np.flatnonzero(WORDS[int(img.height / 2 + 0.05 * PX):, cx - 14] > 0.5).max() + int(img.height / 2 + 0.05 * PX)
su, sww = (cx - 14 - img.width / 2) / PX, CENTRE - (cy - img.height / 2) / PX

# ------------------------------------------------------------------ the bill
LEN = 0.75; YC = -A * math.cos(TM); WB, LB = 0.775, A + LEN + YC
C1, SLOPE = 0.16, 0.17
def bill_z(x, y):
    fwd = np.maximum(0, -A * np.sqrt(np.clip(1 - (x / B) ** 2, 0, 1)) - y)
    return -C0 * x ** 2 - C1 * x ** 2 * fwd - SLOPE * fwd - 0.10 * fwd ** 2 + 0.0
NS, NK = 1500, 520
sb = np.linspace(-1, 1, NS); sb = np.sign(sb) * (1 - (1 - np.abs(sb)) ** 1.15)
ph = sb * np.pi / 2; ex = 2 / 2.35
O = np.stack([WB * np.sign(ph) * np.abs(np.sin(ph)) ** ex, YC - LB * np.clip(np.cos(ph), 0, 1) ** ex], -1)
th = sb * TM; I = np.stack([0.965 * B * np.sin(th), -0.965 * A * np.cos(th)], -1)
THICK = 0.026
edge_tree = cKDTree(O)
def bill_side(ts, sign):
    xy = I[None] * (1 - ts[:, None, None]) + O[None] * ts[:, None, None]
    return np.concatenate([xy, bill_z(xy[..., 0], xy[..., 1])[..., None]], -1)
top = bill_side(np.linspace(0, 1, NK), 1); Nt = normals(top); Nt *= np.sign(Nt[..., 2:3])
dedge = edge_tree.query(top[..., :2].reshape(-1, 2))[0].reshape(top.shape[:2])
ROWS = [0.045, 0.125, 0.205, 0.285, 0.365, 0.445]
bd = sum(np.exp(-((dedge - r) / 0.0075) ** 2) for r in ROWS)
ub = np.cumsum(np.r_[0, np.linalg.norm(np.diff(top[NK // 2], axis=0), axis=1)]); ub -= ub[NS // 2]
ux = top[..., 0] * (1 + 0.10 * top[..., 0] ** 2)
wob = gaussian_filter(rng.normal(size=ux.shape), (40, 40)); wob /= wob.std()
hb, gb = wale(ux + WALE / 2 + 0.0012 * wob); fl = np.clip(bd * 0.8 + smooth(0.014, 0, dedge) * 0.3, 0, 1)
low = gaussian_filter(rng.normal(size=ux.shape), (90, 90)); low /= low.std()
round_edge = THICK * (np.sqrt(np.clip(1 - np.clip(1 - dedge / THICK, 0, 1) ** 2, 0, 1)))
shut = smooth(0, 0.022, dedge)
Btop = top + Nt * (round_edge + 0.004 * low * smooth(0, 0.2, dedge) + (RIB * hb * (1 - fl) + RIB * 0.3 * fl - 0.005 * np.clip(bd, 0, 1)) * shut)[..., None]
cb = cloth(np.clip(gb * (1 - fl) + 0.3 * bd, 0, 1.1), seed=2); mesh('bill', Btop, grid(NK, NS), CORD, cb)
if side == 'front': fuzz(Btop, Nt, grid(NK, NS), np.clip(hb * 1.15 - 0.2, 0, 1) * (1 - np.clip(fl * 1.3, 0, 1)) * smooth(0.004, 0.03, dedge), cb, PER)
Bbot = top - Nt * (round_edge + RIB * hb * 0.8 * shut)[..., None]
mesh('underbill', Bbot, grid(NK, NS), CORD, cloth(np.clip(gb, 0, 1), seed=4))
# Six rows of stitching that follow the edge.
To = np.gradient(O, axis=0); To /= np.maximum(np.linalg.norm(To, axis=1, keepdims=True), 1e-9); inward = np.stack([-To[:, 1], To[:, 0]], -1)
if inward[NS // 2, 1] < 0: inward = -inward
for r in ROWS:
    c = O + inward * r; inside = (c[:, 0] / B) ** 2 + (c[:, 1] / A) ** 2 > 1.0; inside &= (edge_tree.query(c)[0] > r - 0.004) & (c[:, 1] < YC - 0.0)
    c = c[inside]
    line = np.c_[c, bill_z(c[:, 0], c[:, 1]) ]; eps = 1e-3
    up = np.c_[-(bill_z(c[:, 0] + eps, c[:, 1]) - bill_z(c[:, 0] - eps, c[:, 1])) / (2 * eps), -(bill_z(c[:, 0], c[:, 1] + eps) - bill_z(c[:, 0], c[:, 1] - eps)) / (2 * eps), np.ones(len(c))]
    up /= np.linalg.norm(up, axis=1, keepdims=True)
    sew(line + up * (THICK - 0.002), up, 0.032, 0.010, lift=0.0070)

SEW = np.concatenate(SEW); SEWU = np.concatenate(SEWU); v, F = tubes(SEW, 0.0046, 7, SEWU); mesh('stitching', v, F, THREAD)

# ------------------------------------------------------------------ the button
nb, mb = 220, 500; a = np.linspace(0, np.pi / 2 * 1.12, nb); w = np.linspace(0, 2 * np.pi, mb, endpoint=False); AA, WW = np.meshgrid(a, w, indexing='ij')
bp = np.stack([0.075 * np.sin(AA) * np.cos(WW), 0.075 * np.sin(AA) * np.sin(WW), 0.040 * np.cos(AA)], -1); bn = -normals(bp, True); bn *= np.sign((bn * bp).sum(-1, keepdims=True))
hh, gg = wale(bp[..., 0] * 1.1 + WALE / 2); apex = G[-6].mean(0)
bpos = bp + bn * (RIB * 0.8 * hh)[..., None] + apex + [0, 0, 0.004]; mesh('button', bpos, grid(nb, mb, True), CORD, cloth(gg, seed=6)); fuzz(bpos, bn, grid(nb, mb, True), np.clip(hh - 0.1, 0, 1), cloth(gg, seed=6), PER)

# ------------------------------------------------------------------ the loose thread
fall = np.linspace(0, 1, 240)
pu = su + 0.030 * fall + 0.022 * np.sin(fall * 6.5) * smooth(0, 0.35, fall); pw = sww * (1 - fall) + 0.050 * fall
p1, n1 = on_front(pu, pw); p1 = p1 + n1 * (0.016 + 0.008 * np.sin(fall * 5) ** 2 + 0.030 * smooth(0.6, 1, fall))[:, None]
# It wanders over the bill and hangs off the edge.
s3 = np.linspace(0, 1, 300); x0, y0 = p1[-1, 0], p1[-1, 1]
half = O[NS // 2:]; edge_y = lambda x: np.interp(x, half[:, 0], half[:, 1])
xx = x0 + 0.02 * s3 + 0.060 * np.sin(s3 * 5.2) * (1 - 0.3 * s3); yy = (y0 - 0.02) * (1 - s3) + (edge_y(xx[-1]) - 0.022) * s3
rest = bill_z(xx, yy) + (THICK + RIB) * 1.12 + 0.010
zz = rest + (p1[-1, 2] - rest[0]) * np.exp(-s3 / 0.04)
h3 = np.linspace(0, 1, 160)[1:]; drop = np.c_[xx[-1] + 0.022 * np.sin(h3 * 4.6) + 0.03 * h3 ** 2, yy[-1] - 0.012 + 0.016 * np.sin(h3 * 3), zz[-1] - 0.03 - 0.200 * h3]
loose = np.concatenate([p1, np.c_[xx, yy, zz][6:], drop])
for c in range(3): loose[:, c] = gaussian_filter1d(loose[:, c], 7, mode='nearest')
v, F = tubes(loose[None], 0.0046, 10); side == 'front' and mesh('loose', v, F, IVORY, np.broadcast_to(CREAM, v.shape))

# ------------------------------------------------------------------ the strap at the back
if side == 'back':
    # A binding around the gap.
    an = np.linspace(0, np.pi, 400); bu, bw = GW * np.cos(an), GH * np.sin(an)
    def on_back(uu, ww):
        i = np.clip(row_of(ww).astype(int), 0, NV - 1); res = np.zeros((len(uu), 3)); nn = res.copy()
        for m_, (uv, iv_) in enumerate(zip(uu, i)):
            col = int(round(uv / step[iv_, 0])) % NT; res[m_] = G[iv_, col]; nn[m_] = N[iv_, col]
        for c in range(3): res[:, c] = gaussian_filter1d(res[:, c], 5, mode='nearest')
        return res, nn
    bl, bnn = on_back(bu, np.maximum(bw, 0.0)); K = 60; aa = np.linspace(0, 2 * np.pi, K, endpoint=False)
    T = np.gradient(bl, axis=0); T /= np.linalg.norm(T, axis=1, keepdims=True); W1 = np.cross(T, bnn); W1 /= np.linalg.norm(W1, axis=1, keepdims=True)
    ring = bl[:, None] + 0.030 * np.cos(aa)[None, :, None] * W1[:, None] + (0.017 * np.sin(aa) + 0.003)[None, :, None] * bnn[:, None]
    mesh('binding', ring, grid(400, K, True), LINING, np.broadcast_to(ORANGE * 0.92, ring.shape))
    for sgn in (-1,):
        p_, w_ = stitches(bl + W1 * 0.017 * sgn, bnn, 0.028, 0.009, 0.004, 0.021); v, F = tubes(p_, 0.0042, 7, w_); mesh('bindsew', v, F, THREAD)
    # The strap: ribs run along it.
    def ribbon(t0, t1, lo, hi, outw, name, m=900, seed=8):
        tt = np.linspace(t0, t1, m); hw = np.linspace(0, 1, 240); T2, HW = np.meshgrid(tt, hw); y = lo + (hi - lo) * HW
        zr = -C0 * B * B; rad = 1 + 0.012 * np.sin(np.pi * HW)
        p = np.stack([B * np.sin(T2) * rad, -A * np.cos(T2) * rad, zr + y], -1); n = np.stack([np.sin(T2) / B, -np.cos(T2) / A, 0 * T2], -1); n /= np.linalg.norm(n, axis=-1, keepdims=True)
        ed = np.minimum(HW, 1 - HW) * (hi - lo); h_, g_ = wale(y + 0.0); sq = np.exp(-((ed - 0.022) / 0.006) ** 2); body = 0.016 * np.sqrt(np.clip(1 - np.clip(1 - ed / 0.016, 0, 1) ** 2, 0, 1))
        q_ = p + n * (outw + body + RIB * 0.8 * h_ * (1 - sq))[..., None]
        cc = cloth(np.clip(g_ + 0.3 * sq, 0, 1), seed=seed); mesh(name, q_, grid(240, m), CORD, cc); fuzz(q_, n, grid(240, m), np.clip(h_ - 0.1, 0, 1) * (1 - sq), cc, PER); mesh(name + 'in', p + n * (outw - 0.004), grid(240, m), LINING, np.broadcast_to(ORANGE * 0.5, p.shape))
        for r_ in (0.022, hi - lo - 0.022):
            i = int(r_ / (hi - lo) * 239); ps, ws = stitches((p + n * (outw + 0.016))[i], n[i], 0.030, 0.009, 0.004, 0.008); v, F = tubes(ps, 0.0044, 7, ws); mesh(name + 'sew', v, F, THREAD)
    PI = np.pi; BK = 0.10                                          # the buckle sits a little to one side
    ribbon(PI - 0.44, PI + 0.44, 0.012, 0.128, -0.012, 'strap'); ribbon(PI + BK, PI + 0.355, 0.014, 0.126, 0.012, 'strap2', 500, 9)
    # Brass buckle: a rounded frame and a bar.
    def at(t, y, o):
        n = np.array([math.sin(t) / B, -math.cos(t) / A, 0]); n /= np.linalg.norm(n); return np.array([B * math.sin(t), -A * math.cos(t), -C0 * B * B + y]) + n * o
    fr = []
    for w_ in np.linspace(0, 2 * np.pi, 160):
        c_, s_ = math.cos(w_), math.sin(w_); k_ = 2 / 7; fr.append(at(PI + BK + 0.085 * np.sign(c_) * abs(c_) ** k_, 0.070 + 0.084 * np.sign(s_) * abs(s_) ** k_, 0.050))
    v, F = tubes(np.array(fr)[None], 0.0125, 16); mesh('buckle', v, F, BRASS)
    bar = np.array([at(PI + BK + 0.01, y, 0.048) for y in np.linspace(-0.012, 0.152, 20)]); v, F = tubes(bar[None], 0.0095, 14); mesh('bar', v, F, BRASS)

# ------------------------------------------------------------------ the pile
FP = np.concatenate([a for a, _ in FUZZ]); FC = np.concatenate([b for _, b in FUZZ]); print('fibres', len(FP))
hc = bpy.data.hair_curves.new('pile'); hc.add_curves([3] * len(FP)); hc.attributes['position'].data.foreach_set('vector', FP.astype(np.float32).ravel())
ra = hc.attributes.get('radius') or hc.attributes.new('radius', 'FLOAT', 'POINT'); ra.data.foreach_set('value', np.tile([0.00105, 0.0009, 0.0003], len(FP)).astype(np.float32))
at = hc.attributes.new('Col', 'FLOAT_COLOR', 'CURVE'); at.data.foreach_set('color', np.c_[FC, np.ones(len(FC))].astype(np.float32).ravel())
PILE = material('pile', 0.85, 0.0); hc.materials.append(PILE); ho = bpy.data.objects.new('pile', hc); bpy.context.collection.objects.link(ho)

# ------------------------------------------------------------------ the studio
sc = bpy.context.scene; sc.render.engine = 'CYCLES'; sc.cycles.device = 'CPU'; sc.cycles.samples = SAMPLES; sc.cycles.use_denoising = True; sc.cycles.max_bounces = 6
sc.cycles.use_adaptive_sampling = True; sc.cycles.adaptive_threshold = 0.02
sc.render.film_transparent = True; sc.view_settings.view_transform = 'Standard'; sc.view_settings.look = 'None'
world = bpy.data.worlds.new('w'); sc.world = world; world.use_nodes = True; world.node_tree.nodes['Background'].inputs[0].default_value = (1, 0.98, 0.96, 1); world.node_tree.nodes['Background'].inputs[1].default_value = 0.30
turn = TURN
root = bpy.data.objects.new('cap', None); bpy.context.collection.objects.link(root)
for o in list(bpy.data.objects):
    if o.type in ('MESH', 'CURVES'): o.parent = root
root.rotation_euler = (0, 0, turn)
def lamp(pos, size, power, colour=(1, 1, 1)):
    l = bpy.data.lights.new('l', 'AREA'); l.size = size; l.energy = power; l.color = colour; o = bpy.data.objects.new('l', l); bpy.context.collection.objects.link(o)
    o.location = pos; o.rotation_euler = (Vector((0, -0.2, 0.35)) - Vector(pos)).to_track_quat('-Z', 'Y').to_euler()
lamp((-4.2, -3.2, 4.0), 1.7, 385, (1, 0.975, 0.95))             # the window: from the left, so that every rib has a dark side
lamp((4.6, -3.5, 1.6), 3.2, 60)
lamp((1.8, 4.0, 3.6), 2.0, 170)
cam = bpy.data.cameras.new('c'); cam.lens = 138; co = bpy.data.objects.new('c', cam); bpy.context.collection.objects.link(co); sc.camera = co
el = math.radians(15 if side == 'front' else 0.5); dist = 8.6; aim = Vector((-0.08, 0, -0.03) if side == 'front' else (0, 0, 0.33))
co.location = aim + Vector((0, -math.cos(el) * dist, math.sin(el) * dist)); co.rotation_euler = (aim - co.location).to_track_quat('-Z', 'Y').to_euler()
sc.render.resolution_x = WIDTH; sc.render.resolution_y = int(WIDTH * (0.98 if side == 'front' else 0.8)); sc.render.image_settings.file_format = 'PNG'; sc.render.image_settings.color_mode = 'RGBA'; sc.render.image_settings.color_depth = '16'
sc.render.filepath = out; bpy.ops.render.render(write_still=True)
