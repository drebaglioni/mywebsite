"""Draws the big figures on Home as bundles of lines and stores each one in assets/shapes/<name>.bin.

scripts/home.js hangs the dots along these lines. Every figure is one unit tall, faces out of the page (+z) and
stands upright (+y). Each bend of a line also keeps which way it faces, how much ink it holds (full for a pen stroke,
none for open marble, something in between for a fold or a hollow) and how much of the light something else keeps
from it. Where the lines lie very close, every other one is marked, so that a coarse screen can leave it out.

    python3 scripts/make_shapes.py <name> <folder with the sources> <where to write>

Needs numpy, scipy, scikit-image and pillow, plus ufbx for the statues. The sources and their licences are listed in
assets/shapes/CREDITS.txt.
"""
import json
import struct
import sys
from pathlib import Path

import numpy as np

UNIT = 30000  # whole steps in one unit of length
STEP = 10     # and the size of one step between two bends
KEY = np.array([.55, .62, .56])  # where the light comes from when a figure looks to the right, as in scripts/home.js


# ---- lines -------------------------------------------------------------------------------------------------------

def unit(v):
    return v / np.maximum(np.linalg.norm(v, axis=-1, keepdims=True), 1e-12)


def length(points):
    return np.linalg.norm(np.diff(points, axis=0), axis=1).sum()


def even(points, others, step):
    """The same line, and whatever else is known along it, with bends at even distances."""
    far = np.r_[0, np.cumsum(np.linalg.norm(np.diff(points, axis=0), axis=1))]
    t = np.linspace(0, far[-1], max(2, int(round(far[-1] / step)) + 1))
    along = lambda a: np.stack([np.interp(t, far, a[:, i]) for i in range(a.shape[1])], 1)
    return along(points), [along(other) for other in others]


def simplify(points, facing, shades, slack=.0005, reach=.04, turn=.985, shade=.06):
    """Drops the bends a line can do without: those that change neither its course, its light nor its ink."""
    keep, at, last = [0], 0, len(points) - 1
    while at < last:
        good = at + 1
        for to in range(at + 2, min(last, at + 14) + 1):
            chord = points[to] - points[at]
            if np.abs(chord).max() > reach:
                break
            middle = slice(at + 1, to)
            between = points[middle] - points[at]
            t = np.clip(between @ chord / max(chord @ chord, 1e-12), 0, 1)[:, None]
            if np.linalg.norm(between - t * chord, axis=1).max() > slack:
                break
            guess = unit(facing[at] * (1 - t) + facing[to] * t)
            if (guess * facing[middle]).sum(1).min() < turn:
                break
            if np.abs(shades[at] * (1 - t) + shades[to] * t - shades[middle]).max() > shade:
                break
            good = to
        keep.append(good)
        at = good
    return points[keep], facing[keep], shades[keep]


class Lines:
    def __init__(self, step):
        self.all = []  # points, which way they face, their ink and shadow, and a mark: 1 = both sides show, 2 = every other line
        self.step = step

    def add(self, points, facing, ink=0., mark=0, least=.01):
        points = np.asarray(points, float)
        facing = np.broadcast_to(np.asarray(facing, float), points.shape)
        shades = np.stack([np.broadcast_to(np.asarray(ink, float), (len(points),)), np.zeros(len(points))], 1)
        if len(points) > 1 and length(points) >= least:
            points, (facing, shades) = even(points, [facing, shades], self.step)
            self.all.append((points, unit(facing), shades, mark))

    def mirrored(self):
        return [(p * [-1, 1, 1], n * [-1, 1, 1], shades, mark) for p, n, shades, mark in self.all]

    def total(self):
        return sum(length(line[0]) for line in self.all)

    def write(self, path):
        # From foot to crown, so the dots travel as little as they can when one figure becomes the next.
        lines = sorted(((*simplify(p, n, shades), mark) for p, n, shades, mark in self.all), key=lambda line: line[0][:, 1].mean())
        counts, starts, steps, facings, tones = [], [], [], [], []
        for points, facing, shades, mark in lines:
            at = np.round(points[0] * UNIT).astype(int)
            starts.append(at.copy())
            sides, held = [facing[0]], [shades[0]]
            for p, n, shade in zip(points[1:], facing[1:], shades[1:]):
                gap = p * UNIT - at
                for k in range(pieces := int(np.ceil(np.abs(gap).max() / (127 * STEP))) or 1):
                    move = np.clip(np.round((p * UNIT - at) / (pieces - k) / STEP), -127, 127).astype(int)
                    at += move * STEP
                    steps.append(move)
                    sides.append(n)
                    held.append(shade)
            counts.append(len(sides) | (mark & 1) << 15 | (mark & 2) << 13)
            n = np.array(sides)
            n = n / np.abs(n).sum(1, keepdims=True)
            fold = (1 - np.abs(n[:, [1, 0]])) * np.where(n[:, :2] >= 0, 1, -1)
            facings.append(np.where(n[:, 2:] < 0, fold, n[:, :2]))
            tones += held
        with open(path, 'wb') as f:
            f.write(struct.pack('<II', len(lines), len(tones)))
            f.write(np.array(counts, '<u2').tobytes())
            f.write(np.array(starts).astype('<i2').tobytes())
            f.write(np.array(steps).astype('i1').tobytes())
            f.write(np.round(np.concatenate(facings) * 127).astype('i1').tobytes())
            f.write(np.round(np.clip(tones, 0, 1) * 255).astype('u1').tobytes())
        return len(lines), len(tones)


# ---- light and sight ---------------------------------------------------------------------------------------------

def reaches(points, facing, solid, towards, fine=250, slack=.016, lift=.009):
    """Which of these points can be seen from far away in each direction, with a cloud of points for the solid."""
    from scipy import ndimage
    points = points + facing * lift
    seen = np.zeros((len(points), len(towards)), bool)
    for i, d in enumerate(unit(np.asarray(towards, float))):
        a = unit(np.cross(d, [0, 1, 0] if abs(d[1]) < .9 else [1, 0, 0]))
        b = np.cross(d, a)
        spot = lambda some: np.round(np.stack([some @ a, some @ b], 1) * fine).astype(int) + fine
        sheet = np.full((2 * fine + 1, 2 * fine + 1), -9.)
        x, y = spot(solid).T
        np.maximum.at(sheet, (y, x), solid @ d)
        x, y = spot(points).T
        seen[:, i] = points @ d > ndimage.maximum_filter(sheet, 3)[y, x] - slack
    return seen


def around(middle, wide, count):
    """Evenly scattered directions no further than this from the middle one."""
    k = np.arange(count) + .5
    up, turn = 1 - k / count * (1 - np.cos(wide)), k * np.pi * (3 - 5 ** .5)
    side = np.sqrt(1 - up ** 2)
    middle = unit(np.asarray(middle, float))
    a = unit(np.cross(middle, [0, 1, 0] if abs(middle[1]) < .9 else [1, 0, 0]))
    return (np.outer(np.cos(turn) * side, a) + np.outer(np.sin(turn) * side, np.cross(middle, a)) + np.outer(up, middle))


def spin(v, angle):
    c, s = np.cos(angle), np.sin(angle)
    x, y, z = np.moveaxis(np.asarray(v, float), -1, 0)
    return np.stack([c * x + s * z, y, c * z - s * x], -1)


def light_up(lines, solid, look, way=1, about=.44):
    """Darkens the hollows, casts the shadows, and leaves out whatever never comes into sight."""
    from scipy.ndimage import maximum_filter1d
    cuts = np.cumsum([len(line[0]) for line in lines.all])[:-1]
    p, n, shades = (np.concatenate([line[i] for line in lines.all]) for i in range(3))

    everywhere = around([0, 1, 0], np.pi, 220)
    weight = np.maximum(n @ everywhere.T, 0)
    open_to_light = (reaches(p, n, solid, everywhere) * weight).sum(1) / weight.sum(1)
    key = spin(KEY * [way, 1, 1], -look)
    shadow = 1 - reaches(p, n, solid, around(key, .11, 28)).mean(1)
    shades = np.stack([np.clip(1.06 - open_to_light, 0, 1), shadow], 1)

    looks = [spin(spin_up([0, 0, 1.], nod), -look - turn) for turn in np.linspace(-about, about, 7) for nod in (-.2, .05, .3)]
    sight = reaches(p, n, solid, looks, slack=.022).any(1)
    kept = []
    for q, m, shade, stays, mark in zip(*(np.split(some, cuts) for some in (p, n, shades, sight)), [line[3] for line in lines.all]):
        stays = maximum_filter1d(stays.astype(int), 19)  # a little past what is seen, so no line ends in plain view
        for part in np.split(np.arange(len(q)), np.flatnonzero(np.diff(stays)) + 1):
            if stays[part[0]] and len(part) > 3:
                kept.append((q[part], m[part], shade[part], mark))
    lines.all = kept
    return lines


def spin_up(v, angle):
    c, s = np.cos(angle), np.sin(angle)
    return np.array([v[0], c * v[1] + s * v[2], c * v[2] - s * v[1]])


# ---- drawings ----------------------------------------------------------------------------------------------------
# Every stroke in solid ink, laid over a figure blown up from its outline.

def pillow(mask, reach, deep, soft=0):
    from scipy import ndimage
    k = np.minimum(ndimage.distance_transform_edt(mask) / reach, 1)
    puffed = deep * np.sqrt(np.clip(1 - (1 - k) ** 2, 0, 1))
    return ndimage.gaussian_filter(puffed, soft) if soft else puffed


def pen(lines, high, tall, middle, soft):
    """A pen that draws on the swollen figure instead of on flat paper. A stroke rides over the small dips and the
    steep edges, so that it stays one stroke when the figure turns."""
    from scipy import ndimage
    slope_y, slope_x = np.gradient(ndimage.gaussian_filter(high, soft) * tall)
    calm = ndimage.gaussian_filter(high, 14)

    def lay(x, y, up, ink, other=0):
        look = lambda sheet: ndimage.map_coordinates(sheet, [y, x], order=1)
        n = unit(np.stack([-look(slope_x), look(slope_y), np.ones(len(x))], 1))
        p = np.stack([(x - middle[0]) / tall, (middle[1] - y) / tall, look(calm if ink == 1 else high) + .006], 1) + n * up
        lines.add(p, n, ink, 1 + 2 * other)
    return lay


def strokes(ink, fine, width, lay, soft, least, first, apart, rings=None):
    """Lines all the way round each stroke, then further in until it is full, or for as many rings as are wanted."""
    from scipy import ndimage
    from skimage import measure
    deep = ndimage.distance_transform_edt(ink > .5) - ndimage.distance_transform_edt(ink <= .5)
    deep = ndimage.gaussian_filter(deep, soft)
    half = width * fine / 2
    for level in np.arange(first * half, deep.max(), apart * half)[:rings]:
        for run in measure.find_contours(deep, level):
            x, y = run[:, 1] / fine, run[:, 0] / fine
            far = np.r_[0, np.cumsum(np.hypot(np.diff(x), np.diff(y)))]
            if far[-1] >= least:
                t = np.linspace(0, far[-1], max(4, int(far[-1] / 6)))
                lay(np.interp(t, far, x), np.interp(t, far, y), .003, 1.)


def level_lines(mask, rows, lay, least, ink, close=False):
    for k, y in enumerate(rows):
        edge = np.flatnonzero(np.diff(np.r_[0, mask[int(round(y))].astype(int), 0]))
        for a, b in zip(edge[::2], edge[1::2]):
            if b - a >= least:
                x = np.linspace(a, b - 1, max(2, int((b - a) / 9) + 1))
                lay(x, np.full(len(x), y), 0., ink, k % 2 * close)


def feathered(source, width, spine=None):
    """The man in the feathered hat."""
    from PIL import Image, ImageDraw
    from scipy import ndimage
    Image.MAX_IMAGE_PIXELS = None
    fine, W, H = 2, 1774, 2072
    ink = Image.open(source / 'drawing.jpg').convert('L').resize((W * fine, H * fine), Image.LANCZOS)
    drawn = np.asarray(ink.resize((W, H), Image.LANCZOS), float) > 128
    ink = np.asarray(ink, np.float32) / 255
    left, top, right, foot = 342, 325, 1276, 1915
    tall, middle = foot - top, ((left + right) / 2 if spine is None else left + spine, (top + foot) / 2)

    # The outline: close the gaps between strokes, then flood from outside and from the gap under the pipe.
    parts = ndimage.label(ndimage.distance_transform_edt(~drawn) >= 9)[0]
    outside = np.isin(parts, [parts[y, x] for x, y in ((2, 2), (760, 985), (980, 1130), (900, 1060)) if parts[y, x]])
    body = ndimage.binary_opening(ndimage.distance_transform_edt(~outside) >= 9) | drawn

    def area(*corners):
        sheet = Image.new('1', (W, H))
        ImageDraw.Draw(sheet).polygon(corners, fill=1)
        return np.asarray(sheet) & body

    down, across = np.arange(H)[:, None], np.arange(W)[None]
    hat = area((360, 300), (640, 300), (660, 560), (640, 606), (360, 612))
    head = body & (down > 560) & (down < 1075) & (across < 700)
    bowl = area((1095, 940), (1225, 940), (1225, 1090), (1175, 1190), (1125, 1160), (1095, 1040))
    pipe = area((520, 830), (640, 825), (900, 900), (1190, 1130), (1170, 1200), (1120, 1170), (880, 985), (640, 905), (540, 890)) & ~bowl & (across > 640)
    hands = area((925, 1330), (1040, 1210), (1160, 1165), (1300, 1150), (1300, 1530), (1080, 1520), (930, 1440))
    sleeve = area((470, 1128), (420, 1170), (396, 1270), (420, 1370), (485, 1450), (912, 1492), (903, 1284), (668, 1298), (590, 1205))
    hair = area((395, 590), (468, 590), (478, 760), (470, 935), (385, 840), (372, 700))
    shoe = area((640, 1835), (1110, 1870), (1110, 1925), (640, 1910))
    torso = body & (down > 985) & ~pipe & ~bowl

    high = np.maximum.reduce([pillow(torso, 210, .125), pillow(head, 115, .092), pillow(hat, 125, .105)])
    high = ndimage.gaussian_filter(high, 5) * body
    high += pillow(hair, 34, .018, 3) + pillow(sleeve, 110, .05, 4) + pillow(hands, 70, .03, 4) + pillow(shoe, 40, .015, 2)
    high = np.where(pipe, pillow(pipe, 16, .014), np.where(bowl, pillow(bowl, 48, .036), high))
    high = ndimage.gaussian_filter(high, 1.6)

    lines = Lines(.006)
    lay = pen(lines, high, tall, middle, 4)
    strokes(ink, fine, width * tall, lay, .7, 5, .35, 1.45)
    level_lines(body & (ndimage.distance_transform_edt(~drawn) > 5), np.arange(top + 7, foot - 3, 11), lay, 14, 0.)
    return lines


def man(source):
    return feathered(source, .002)


def pair(source):
    """The same man, back to back with himself."""
    lines = feathered(source, .003, spine=4)
    lines.all += lines.mirrored()
    return lines


def cape(_):
    """The caped man on the Projects page, turned to look right so that he can look either way."""
    from PIL import Image
    from scipy import ndimage
    figure = Image.open(Path(__file__).parent.parent / 'assets/images/projects/dark-figure.png').convert('RGBA')
    fine, W, H = 2, figure.width * 3 + 80, figure.height * 3 + 80
    big = Image.new('L', (W * fine, H * fine), 0)
    big.paste(figure.getchannel('A').resize((figure.width * 3 * fine, figure.height * 3 * fine), Image.BICUBIC), (40 * fine, 40 * fine))
    drawn = np.asarray(big.resize((W, H), Image.LANCZOS), float) > 128
    ink = ndimage.gaussian_filter(np.asarray(big, np.float32) / 255, 1.6)
    down, across = np.where(drawn)
    top, foot = down.min(), down.max()
    tall, middle = foot - top, ((across.min() + across.max()) / 2, (top + foot) / 2)

    parts = ndimage.label(ndimage.distance_transform_edt(~drawn) >= 7)[0]
    outside = parts == parts[2, 2]
    body = ndimage.binary_opening(ndimage.distance_transform_edt(~outside) >= 7, iterations=2) | drawn
    high = ndimage.gaussian_filter(np.maximum(pillow(body, 190, .12), pillow(body, 40, .045)), 6) * body
    high += .02 * ndimage.gaussian_filter(drawn.astype(float), 9)
    high = ndimage.gaussian_filter(high, 2)

    lines = Lines(.006)
    lay = pen(lines, high, tall, middle, 6)
    strokes(ink, fine, .0034 * tall, lay, .8, 8, .45, .55, rings=2)
    level_lines(drawn & (ndimage.distance_transform_edt(drawn) > 4), np.arange(top + 4, foot, 7.6), lay, 6, .9, close=True)
    level_lines(body & (ndimage.distance_transform_edt(~drawn) > 5), np.arange(top + 8.2, foot, 12), lay, 12, 0.)
    lines.all = lines.mirrored()
    return lines


# ---- statues -----------------------------------------------------------------------------------------------------
# Cut into level lines that carry the fine relief of the original.

def statue_mesh(path):
    """Opens a scan: its corners, which way they face, where they lie on its pictures, and its triangles."""
    import ufbx
    points, facing, spots, faces, base = [], [], [], [], 0
    for node in ufbx.load_file(str(path)).nodes:
        mesh = node.mesh
        if not mesh:
            continue
        read = lambda some: (np.array([tuple(v) for v in some.values], float), np.array(some.indices))
        (p, pi), (n, ni), (uv, ui) = read(mesh.vertex_position), read(mesh.vertex_normal), read(mesh.vertex_uv)
        world = np.array([[getattr(getattr(node.geometry_to_world, f'c{c}'), axis) for c in range(4)] for axis in 'xyz'])
        points.append((p @ world[:, :3].T + world[:, 3])[pi])
        facing.append((n @ np.linalg.inv(world[:, :3]))[ni])
        spots.append(uv[ui])
        faces.append(np.array([(f.index_begin, f.index_begin + k, f.index_begin + k + 1) for f in mesh.faces for k in range(1, f.num_indices - 1)]) + base)
        base += len(pi)
    return [np.concatenate(some) for some in (points, facing, spots, faces)]


def object_mesh(path):
    """The same out of an .obj file, which has no pictures to go with it."""
    rows = [line.split() for line in path.read_text().splitlines()]
    read = lambda key: np.array([row[1:4] for row in rows if row and row[0] == key], float)
    p, n = read('v'), read('vn')
    corners = [[[int(i or 0) - 1 for i in corner.split('/')] for corner in row[1:]] for row in rows if row and row[0] == 'f']
    corners = np.array([face[k] for face in corners for i in range(1, len(face) - 1) for k in (0, i, i + 1)])
    return p[corners[:, 0]], n[corners[:, 2]], None, np.arange(len(corners)).reshape(-1, 3)


def scan_mesh(path, tip=0.):
    """The same out of the millions of triangles of a full scan, stood upright. Its relief is all in its shape."""
    raw = path.read_bytes()
    if path.suffix == '.stl':
        count = int(np.frombuffer(raw, '<u4', 1, 80)[0])
        points = np.frombuffer(raw, np.dtype([('facing', '<f4', 3), ('corners', '<f4', (3, 3)), ('more', '<u2')]), count, 84)['corners'].reshape(-1, 3)
        faces = np.arange(len(points)).reshape(-1, 3)
    else:
        rows = raw.split(b'\n')
        points = np.array(b' '.join(row[2:] for row in rows if row[:2] == b'v ').split(), float).reshape(sum(row[:2] == b'v ' for row in rows), -1)[:, :3]
        rows = [[int(corner.split(b'/')[0]) - 1 for corner in row[2:].split()] for row in rows if row[:2] == b'f ']
        faces = np.array([(row[0], row[k], row[k + 1]) for row in rows for k in range(1, len(row) - 1)])
    points, faces = weld(points, faces)
    c, s = np.cos(np.radians(tip)), np.sin(np.radians(tip))
    points = points @ np.array([[1, 0, 0], [0, c, s], [0, -s, c]])
    a, b, c = (points[faces[:, i]] for i in range(3))
    sides = np.cross(b - a, c - a)
    if (a * sides).sum() < 0:  # inside out
        sides, faces = -sides, faces[:, ::-1]
    facing = np.stack([sum(np.bincount(faces[:, i], sides[:, axis], len(points)) for i in range(3)) for axis in range(3)], 1)
    return points, unit(facing), None, faces


def cover(points, facing, spots, faces, relief, count):
    """A few million points all over it, each with its fine relief."""
    from PIL import Image
    Image.MAX_IMAGE_PIXELS = None
    corner = lambda some, i: some[faces[:, i]]
    e1, e2 = corner(points, 1) - corner(points, 0), corner(points, 2) - corner(points, 0)
    dice = np.random.default_rng(1)
    area = np.linalg.norm(np.cross(e1, e2), axis=1) / 2
    which = np.searchsorted(np.cumsum(area) / area.sum(), (np.arange(count) + dice.random(count)) / count).clip(0, len(faces) - 1)
    r = dice.random((count, 2))
    r[r.sum(1) > 1] = 1 - r[r.sum(1) > 1]
    share = np.stack([1 - r.sum(1), r[:, 0], r[:, 1]], 1)[:, :, None]
    mix = lambda some: (some[faces[which]] * share).sum(1)
    p, n = mix(points), unit(mix(facing))
    if not relief:
        return p, n

    d1, d2 = corner(spots, 1) - corner(spots, 0), corner(spots, 2) - corner(spots, 0)
    size = d1[:, 0] * d2[:, 1] - d2[:, 0] * d1[:, 1]
    size = np.where(np.abs(size) < 1e-14, 1e-14, size)[:, None]
    t, b = ((e1 * d2[:, 1:] - e2 * d1[:, 1:]) / size)[which], ((e2 * d1[:, :1] - e1 * d2[:, :1]) / size)[which]
    t = unit(t - (t * n).sum(1, keepdims=True) * n)
    b = unit(b - (b * n).sum(1, keepdims=True) * n - (b * t).sum(1, keepdims=True) * t)

    picture = Image.open(relief).convert('RGB')
    sheet, uv = np.asarray(picture, np.float32) / 255, mix(spots)
    x, y = (uv[:, 0] % 1) * picture.width - .5, (1 - uv[:, 1] % 1) * picture.height - .5
    x0, y0 = np.floor(x).astype(int), np.floor(y).astype(int)
    fx, fy = (x - x0)[:, None], (y - y0)[:, None]
    at = lambda i, j: sheet[np.clip(j, 0, picture.height - 1), np.clip(i, 0, picture.width - 1)]
    lean = (at(x0, y0) * (1 - fx) + at(x0 + 1, y0) * fx) * (1 - fy) + (at(x0, y0 + 1) * (1 - fx) + at(x0 + 1, y0 + 1) * fx) * fy
    lean = lean * 2 - 1
    return p, unit(t * lean[:, :1] + b * lean[:, 1:2] + n * lean[:, 2:])


def weld(points, faces, slack=1e-6):
    """Joins the corners that sit on top of each other, so a line can run on from one face to the next."""
    grid = np.round(points / (np.ptp(points, axis=0).max() * slack)).astype(np.int64)
    _, first, where = np.unique(grid, axis=0, return_index=True, return_inverse=True)
    faces = where.reshape(-1)[faces]
    faces = faces[(faces[:, 0] != faces[:, 1]) & (faces[:, 1] != faces[:, 2]) & (faces[:, 0] != faces[:, 2])]
    return points[first].astype(float), faces


def cut(points, faces, field, levels):
    """The lines along which a surface crosses each level."""
    low, high = field[faces].min(1), field[faces].max(1)
    for level in levels:
        some = faces[(low < level) & (high >= level)]
        if not len(some):
            continue
        side = field[some] >= level
        key = []
        for a, b in ((0, 1), (1, 2), (2, 0)):
            i, j = some[:, a], some[:, b]
            key.append(np.where(side[:, a] != side[:, b], np.minimum(i, j) * len(points) + np.maximum(i, j), -1))
        key = np.stack(key, 1)
        links = {}
        for a, b in np.take_along_axis(key, np.argsort(key < 0, axis=1, kind='stable'), 1)[:, :2]:
            links.setdefault(a, []).append(b)
            links.setdefault(b, []).append(a)
        edges = np.array(list(links))
        i, j = edges // len(points), edges % len(points)
        t = ((field[i] - level) / (field[i] - field[j]))[:, None]
        crossing = points[i] * (1 - t) + points[j] * t
        place, seen = {edge: k for k, edge in enumerate(edges)}, set()
        for start in [edge for edge in links if len(links[edge]) == 1] + list(links):  # open ends first
            if start in seen:
                continue
            run, now = [start], start
            seen.add(start)
            while ahead := [edge for edge in links[now] if edge not in seen]:
                now = ahead[0]
                seen.add(now)
                run.append(now)
            if len(run) > 2 and start in links[now]:
                run.append(start)
            if len(run) > 1:
                yield crossing[[place[edge] for edge in run]]


def engrave(mesh, relief, gap, look, way=1, low=0., turn=0., fray=0., deepen=0., count=2_500_000):
    """Level lines from this part of its height to the top, turned to face the page. The lower edge can crumble away, and
    the fine carving can be deepened, since eyes and scales are hardly bigger than the lines are apart."""
    from scipy.spatial import cKDTree
    p, n = cover(*mesh, relief, count)
    points, faces = weld(mesh[0], mesh[3])
    points, p, n = (spin(some, np.radians(turn)) for some in (points, p, n))
    top, foot = points[:, 1].max(), points[:, 1].min()
    bottom = foot + low * (top - foot)
    kept = points[points[:, 1] >= bottom]
    middle = np.array([(kept[:, 0].min() + kept[:, 0].max()) / 2, (bottom + top) / 2, (kept[:, 2].min() + kept[:, 2].max()) / 2])
    points, p = (points - middle) / (top - bottom), (p - middle) / (top - bottom)
    near = np.abs(p[:, 1]) < .52
    p, n = p[near], n[near]

    lines = Lines(.0045)
    for run in cut(points, faces, points[:, 1], np.arange(-.5 + gap / 2, .5, gap)):
        lines.add(run, [0, 0, 1.], mark=2 * (round((run[0, 1] + .5) / gap - .5) % 2), least=.012)
    at = np.concatenate([line[0] for line in lines.all])
    far, which = cKDTree(p).query(at, k=8)
    share = 1 / (far + 1e-4)
    facing = unit((n[which] * (share / share.sum(1, keepdims=True))[:, :, None]).sum(1))
    if deepen:
        near = n[::40][cKDTree(p[::40]).query(at, k=12)[1]]
        near = near * ((near * facing[:, None]).sum(-1, keepdims=True) > 0)
        facing = unit(facing + deepen * (facing - unit(near.sum(1))))
    lines.all = [(line[0], some, *line[2:]) for line, some in zip(lines.all, np.split(facing, np.cumsum([len(line[0]) for line in lines.all])[:-1]))]
    light_up(lines, p[::4], look, way)
    if not fray:
        return lines

    whole, lines.all = lines.all, []
    for q, m, shades, mark in whole:
        rough = .5 + .28 * np.sin(q[:, 0] * 31 + q[:, 1] * 17) + .22 * np.sin(q[:, 0] * 73 - q[:, 2] * 41 + q[:, 1] * 50 + 1.7)
        stays = (q[:, 1] + .5) / fray > rough * .95
        for part in np.split(np.arange(len(q)), np.flatnonzero(np.diff(stays.astype(int))) + 1):
            if stays[part[0]] and len(part) > 1:
                lines.all.append((q[part], m[part], shades[part], mark))
    return lines


def statue(scan, relief, **how):
    return engrave(statue_mesh(scan), relief, **how)


def marble(scan, tip=0., **how):
    return engrave(scan_mesh(scan, tip), None, **how)


# ---- chess pieces ------------------------------------------------------------------------------------------------
# Turned as on a lathe, then carved, after the Staunton pattern that tournament sets have followed since 1849. The
# foot is two across, and the king a little under five tall.

class Outline:
    """How far out a turned piece is, from the foot up."""

    def __init__(self, *start):
        self.at = [start]

    def to(self, *spots):
        for spot in spots:
            self.bend(spot)
        return self

    def bend(self, *controls):
        p = np.array([self.at[-1], *controls], float)[:, None]
        t = np.linspace(0, 1, 2 + int(300 * np.linalg.norm(np.diff(p, axis=0), axis=-1).sum()))[1:, None]
        while len(p) > 1:
            p = p[:-1] * (1 - t) + p[1:] * t
        self.at += [tuple(spot) for spot in p[0]]
        return self

    def bead(self, out, top):
        """A half-round moulding from here up to this height."""
        r, y = self.at[-1]
        a = np.linspace(-np.pi / 2, np.pi / 2, 90)[1:]
        self.at += list(zip(r + out * np.cos(a), y + (top - y) * (1 + np.sin(a)) / 2))
        return self


def foot():
    """What every piece stands on: a plinth, a bell and a ring."""
    return (Outline(0, 0).to((.955, 0)).bend((1, 0), (1, .045)).to((1, .235)).bend((1, .285), (.95, .285)).to((.895, .295), (.895, .335), (.925, .345))
            .bend((.985, .37), (.985, .60), (.86, .715)).bend((.765, .80), (.69, .84), (.672, .935)).to((.66, .945)).bead(.056, 1.07).to((.632, 1.08), (.632, 1.112)))


def turned(outline):
    """How far any place is from the surface of a turned piece: less than nothing inside."""
    from scipy import ndimage
    from scipy.spatial import cKDTree
    from skimage import draw
    rim, fine = np.array(outline.at), 320
    rim, _ = even(rim, [], .0012)
    high, wide = int((rim[:, 1].max() + .2) * fine), int(1.25 * fine)
    y, x = np.mgrid[0:high, 0:wide]
    far = cKDTree(rim).query(np.stack([x.ravel() / fine, y.ravel() / fine - .1], 1))[0].reshape(high, wide)
    inside = np.zeros((high, wide), bool)
    inside[draw.polygon((rim[:, 1] + .1) * fine, rim[:, 0] * fine, (high, wide))] = True
    sheet = ndimage.spline_filter(np.where(inside, -far, far))
    return lambda x, y, z: ndimage.map_coordinates(sheet, [(np.broadcast_to(y, x.shape) + .1) * fine, np.hypot(x, z) * fine], order=3, prefilter=False, mode='nearest')


def both(a, b, round=.02):
    """Where two solids overlap, with the edge between them a little rounded."""
    return np.maximum(a, b) + np.maximum(round - np.abs(a - b), 0) ** 2 / (4 * round)


def rings(outline, y, step):
    """The circles at one height of a turned piece, and which way it faces along them."""
    rim = np.array(outline.at)
    lean = unit(np.gradient(rim, axis=0))
    for i in np.flatnonzero((rim[:-1, 1] < y) != (rim[1:, 1] < y)):
        t = (y - rim[i, 1]) / (rim[i + 1, 1] - rim[i, 1])
        r, (dr, dy) = rim[i, 0] * (1 - t) + rim[i + 1, 0] * t, unit(lean[i] * (1 - t) + lean[i + 1] * t)
        a = np.linspace(0, 2 * np.pi, max(24, int(r * 2 * np.pi / step)))
        ring = np.stack([np.cos(a), np.zeros(len(a)), np.sin(a)], 1)
        yield ring * r + [0, y, 0], ring * dy - [0, dr, 0]


def skin(solid, tall, cell=.016):
    """Points all over the surface of a solid."""
    span = np.arange(-1.05, 1.05, cell)
    grid = np.stack(np.meshgrid(span, np.arange(0, tall + .02, cell), span, indexing='ij'), -1).reshape(-1, 3)
    return grid[np.abs(solid(*grid.T)) < cell * .75]


def carve(outline, solid, special, look, gap):
    """Level lines round a piece: true circles where it is turned, and cuts through the solid where it is carved."""
    from skimage import measure
    tall = max(max(y for _, y in outline.at), special[1])
    lines, scale = Lines(.0045), lambda p: (p - [0, tall / 2, 0]) / tall
    cells = np.linspace(-1.06, 1.06, 440)
    X, Z = np.meshgrid(cells, cells)

    def slope(p, h=.003):
        return unit(np.stack([solid(*(p + d).T) - solid(*(p - d).T) for d in np.eye(3) * h], 1))

    for k, y in enumerate(np.arange(gap / 2, 1, gap) * tall):
        if special[0] < y < special[1]:
            for run in measure.find_contours(solid(X, y, Z), 0):
                p = np.stack([np.interp(run[:, 1], np.arange(440), cells), np.full(len(run), y), np.interp(run[:, 0], np.arange(440), cells)], 1)
                lines.add(scale(p), slope(p), mark=k % 2 * 2, least=.004)
        else:
            for p, n in rings(outline, y, .0045 * tall):
                lines.add(scale(p), n, mark=k % 2 * 2, least=.004)
    return light_up(lines, scale(skin(solid, tall)), look)


def king(_):
    outline = (foot().bend((.52, 1.30), (.37, 1.75), (.345, 2.25)).bend((.338, 2.42), (.345, 2.56), (.41, 2.665)).to((.50, 2.675)).bead(.12, 2.865)
               .to((.45, 2.875), (.45, 2.905)).bead(.062, 3.005).to((.42, 3.015), (.42, 3.07)).bead(.072, 3.18).to((.415, 3.19), (.415, 3.205))
               .bend((.44, 3.42), (.53, 3.64), (.635, 3.80)).bend((.668, 3.85), (.655, 3.905), (.59, 3.92)).bend((.42, 3.96), (.25, 3.985), (.185, 4.05))
               .to((.15, 4.06)).bead(.045, 4.15).to((.11, 4.16)).bend((.085, 4.19), (.08, 4.22), (.08, 4.26)).to((0, 4.26)))
    lathe = turned(outline)

    def cross(x, y, z):
        y, arms = y - 4.47, []
        for along, across, far in ((x, y, .235), (-x, y, .235), (y, x, .285), (-y, x, .30)):
            flare = .05 + .072 * np.clip(along / far, 0, 1.2) ** 2.2
            arms.append(both(np.abs(across) - flare, np.maximum(along - far + 1.6 * across ** 2, -along - .05), .03))
        return both(np.minimum.reduce(arms), np.abs(z) - .068 - .30 * (x ** 2 + y ** 2), .05)
    return carve(outline, lambda x, y, z: np.minimum(lathe(x, y, z), cross(x, y, z)), (4.16, 4.76), .22, .0025)


def queen(_):
    outline = (foot().bend((.51, 1.28), (.365, 1.66), (.342, 2.10)).bend((.335, 2.28), (.345, 2.43), (.405, 2.54)).to((.49, 2.55)).bead(.12, 2.74)
               .to((.445, 2.75), (.445, 2.78)).bead(.06, 2.88).to((.415, 2.89), (.415, 2.94)).bead(.068, 3.045).to((.40, 3.055), (.40, 3.075))
               .bend((.395, 3.30), (.43, 3.56), (.665, 3.86)).bend((.69, 3.895), (.65, 3.92), (.61, 3.885)).bend((.53, 3.80), (.50, 3.76), (.475, 3.70))
               .bend((.465, 3.87), (.32, 4.0), (.13, 4.035)).to((.10, 4.045), (.10, 4.07)))
    a = np.linspace(-.93, np.pi / 2, 80)
    outline.at += list(zip(.128 * np.cos(a), 4.17 + .128 * np.sin(a)))
    lathe = turned(outline)

    def solid(x, y, z):
        r, part = np.hypot(x, z), 2 * np.pi / 9
        a = (np.arctan2(z, x) + part / 2) % part - part / 2
        gouge = np.maximum(np.hypot(r * np.sin(a), y - 3.93) - .172, .5 - r)
        return both(lathe(x, y, z), -gouge, .03)
    return carve(outline, solid, (3.70, 3.93), .1, .0025)


def outer(run, facing):
    """Whether a closed line runs round the outside of a hollow figure and not round its inside."""
    x, z = run[:, 0], run[:, 2]
    dx, dz = np.gradient(x), np.gradient(z)
    turning = np.sign((x * dz - z * dx).sum())
    return ((facing[:, 0] * dz - facing[:, 2] * dx) * turning).sum() > 0


def mend(runs, reach):
    """Joins lines whose ends nearly meet, across the small tears in a surface."""
    whole, apart = [], lambda a, b: np.linalg.norm(a - b)
    while runs:
        run, runs = runs[0], runs[1:]
        while near := [(apart(run[-1], other[0]), i, other) for i, one in enumerate(runs) for other in (one, one[::-1]) if apart(run[-1], other[0]) < reach]:
            _, i, other = min(near, key=lambda some: some[0])
            run, runs = np.concatenate([run, other]), runs[:i] + runs[i + 1:]
        whole.append(np.concatenate([run, run[:1]]) if apart(run[-1], run[0]) < reach else run)
    return whole


def knight(source):
    """A carved horse on a turned foot."""
    from itertools import groupby
    from scipy.spatial import cKDTree
    gap, look, start = .0028, .2, 1.15
    points, facing, _, faces = object_mesh(source / 'Staunton' / 'knight.obj')
    size = np.percentile(np.hypot(points[:, 0], points[:, 2])[points[:, 1] < points[:, 1].min() + .1], 98)
    points = spin((points - [0, points[:, 1].min(), 0]) / size, np.pi / 2)
    facing = spin(facing, np.pi / 2)
    tall = points[:, 1].max()
    p, n = cover(points, facing, None, faces, None, 1_500_000)
    p, n = p[p[:, 1] > start - .02], n[p[:, 1] > start - .02]
    tree = cKDTree(p)
    base = foot().to((.632, start + .03), (0, start + .03))
    lines, scale = Lines(.0045), lambda q: (q - [0, tall / 2, 0]) / tall
    rows = np.arange(gap / 2, 1, gap) * tall
    for k, y in enumerate(rows):
        for q, m in rings(base, y, .0045 * tall):
            lines.add(scale(q), m, mark=k % 2 * 2, least=.004)

    def faces_out(run):
        """Which way the outer skin faces along a line, taking in as much of the carving as one line stands for. The
        tuft between the ears is finer than the lines, so it is softened."""
        near = n[tree.query(run, k=40)[1]]
        facing = (near * ((near * near[:, :1]).sum(-1, keepdims=True) > .3)).mean(1)
        tuft = np.linalg.norm(run * [1, 1, 0] - [.32, 3.14, 0], axis=1) < .17
        if tuft.any():
            near = n[tree.query(run[tuft], k=1500)[1]]
            facing[tuft] = (near * ((near * unit(facing[tuft])[:, None]).sum(-1, keepdims=True) > .1)).mean(1)
        return facing

    points, faces = weld(points, faces)
    for y, runs in groupby(cut(points, faces, points[:, 1], rows[rows > start]), key=lambda run: run[0, 1].round(6)):
        runs = [even(run, [], .0045 * tall)[0] for run in runs if length(run) > .02]
        for run in mend([run for run in runs if outer(run, faces_out(run))], .12):
            lines.add(scale(run), faces_out(run), mark=round(y / tall / gap - .5) % 2 * 2, least=.012)
    return light_up(lines, scale(np.concatenate([p[::3], skin(turned(base), start)])), look)


FIGURES = {
    'cape': cape,
    'man': man,
    'pair': pair,
    'penelope': lambda source: statue(source / 'ThreeDScans/Penelope/Penelope.fbx', source / 'ThreeDScans/Penelope/Penelope_normals.png', gap=.0036, look=.1, way=-1, low=.33, fray=.12),
    'glycon': lambda source: marble(source / 'Scans/glycon/model.obj', gap=.003, look=.1, way=1, turn=228, deepen=1.6),
    'hermanubis': lambda source: marble(source / 'Scans/hermanubis/model.stl', tip=-90, gap=.003, look=.1, way=1, low=.4, turn=-50, fray=.1, deepen=1.6),
    'hounds': lambda source: marble(source / 'Scans/hounds/model.obj', tip=-90, gap=.003, look=.1, way=-1, turn=4, deepen=1.6),
    'king': king,
    'knight': knight,
    'queen': queen,
}


if __name__ == '__main__':
    name, source, target = sys.argv[1], Path(sys.argv[2]), Path(sys.argv[3])
    figure = FIGURES[name](source)
    count, bends = figure.write(target / f'{name}.bin')
    box = np.concatenate([line[0] for line in figure.all])
    print(json.dumps({'name': name, 'lines': count, 'bends': bends, 'length': round(figure.total()), 'kb': round((target / f'{name}.bin').stat().st_size / 1024),
                      'low': box.min(0).round(2).tolist(), 'high': box.max(0).round(2).tolist()}))
