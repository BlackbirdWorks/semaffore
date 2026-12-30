<script setup lang="ts">
import { onMounted, onUnmounted, ref } from 'vue';
import { isMotionAllowed } from './motion';

const canvasRef = ref<HTMLCanvasElement | null>(null);

type FlagOutcome = 'check' | 'error' | 'nil';

interface FlagState {
  baseState: FlagOutcome;
  baseAlpha: number;
  wCheck: number;
  wError: number;
  wNil: number;
  energy: number;
  pulse: number;
}

interface TracePoint {
  x: number;
  y: number;
}

interface EvalTrace {
  points: TracePoint[];
  lengths: number[];
  totalLength: number;
  progress: number;
  speed: number;
  targetCol: number;
  targetRow: number;
  nextState: FlagOutcome;
}

interface RolloutWave {
  x: number;
  y: number;
  r: number;
  speed: number;
  maxR: number;
  alpha: number;
  flipped: Set<string>;
}

interface Palette {
  dotRest: string;
  checkRgb: string;
  errorRgb: string;
  nilRgb: string;
  wave: string;
}

interface ViewportBounds {
  minCol: number;
  maxCol: number;
  minRow: number;
  maxRow: number;
  scrollX: number;
  scrollY: number;
}

const GRID = 48;
const FIELD_RADIUS = 172;
const PIXEL = 2;
const AMBIENT_INTERVAL_MS = 1650;
const MAX_AMBIENT_TRACES = 3;
const PRUNE_MARGIN_CELLS = 4;

const CHECK_PIXELS: ReadonlyArray<readonly [number, number]> = [
  [0, 2],
  [1, 3],
  [2, 4],
  [3, 3],
  [4, 2],
  [5, 1],
  [6, 0],
];
const CHECK_W = 7 * PIXEL;
const CHECK_H = 5 * PIXEL;

const ERROR_PIXELS: ReadonlyArray<readonly [number, number]> = [
  [0, 0],
  [4, 0],
  [1, 1],
  [3, 1],
  [2, 2],
  [1, 3],
  [3, 3],
  [0, 4],
  [4, 4],
];
const ERROR_W = 5 * PIXEL;
const ERROR_H = 5 * PIXEL;

const NIL_PIXELS: ReadonlyArray<readonly [number, number]> = [
  [5, 0],
  [2, 1],
  [3, 1],
  [4, 1],
  [1, 2],
  [3, 2],
  [4, 2],
  [1, 3],
  [2, 3],
  [4, 3],
  [1, 4],
  [2, 4],
  [3, 4],
  [0, 5],
];
const NIL_W = 6 * PIXEL;
const NIL_H = 6 * PIXEL;

const STATE_ORDER: readonly FlagOutcome[] = ['error', 'nil', 'check'];

function nextCycleState(state: FlagOutcome): FlagOutcome {
  if (state === 'error') return 'nil';
  if (state === 'nil') return 'check';
  return 'error';
}

function hash2d(c: number, r: number, seed: number): number {
  let h = (c * 374761393 + r * 668265263 + seed * 1442695041) | 0;
  h = ((h ^ (h >>> 13)) * 1274126177) | 0;
  return ((h ^ (h >>> 16)) >>> 0) / 4294967296;
}

function nodeKey(c: number, r: number): string {
  return `${c},${r}`;
}

function outcomeRgb(palette: Palette, state: FlagOutcome): string {
  if (state === 'check') return palette.checkRgb;
  if (state === 'error') return palette.errorRgb;
  return palette.nilRgb;
}

function buildManhattanPath(startC: number, startR: number, endC: number, endR: number): {
  points: TracePoint[];
  lengths: number[];
  totalLength: number;
} {
  const points: TracePoint[] = [{ x: startC * GRID + 0.5, y: startR * GRID + 0.5 }];
  const midC = startC + Math.round((endC - startC) * 0.5);
  if (midC !== startC) {
    points.push({ x: midC * GRID + 0.5, y: startR * GRID + 0.5 });
  }
  if (endR !== startR) {
    points.push({ x: midC * GRID + 0.5, y: endR * GRID + 0.5 });
  }
  if (endC !== midC || points.length === 1) {
    points.push({ x: endC * GRID + 0.5, y: endR * GRID + 0.5 });
  }

  const lengths: number[] = [];
  let totalLength = 0;
  for (let i = 1; i < points.length; i += 1) {
    const seg = Math.hypot(points[i].x - points[i - 1].x, points[i].y - points[i - 1].y);
    lengths.push(seg);
    totalLength += seg;
  }
  return { points, lengths, totalLength: Math.max(totalLength, 1) };
}

function samplePath(points: TracePoint[], lengths: number[], dist: number): TracePoint {
  let remaining = Math.max(0, dist);
  for (let i = 0; i < lengths.length; i += 1) {
    const seg = lengths[i];
    if (remaining <= seg || i === lengths.length - 1) {
      const t = seg > 0 ? Math.min(1, remaining / seg) : 1;
      return {
        x: points[i].x + (points[i + 1].x - points[i].x) * t,
        y: points[i].y + (points[i + 1].y - points[i].y) * t,
      };
    }
    remaining -= seg;
  }
  return points[points.length - 1];
}

function readViewportBounds(width: number, height: number): ViewportBounds {
  const scrollX = window.scrollX;
  const scrollY = window.scrollY;
  return {
    minCol: Math.floor(scrollX / GRID) - 1,
    maxCol: Math.ceil((scrollX + width) / GRID) + 1,
    minRow: Math.floor(scrollY / GRID) - 1,
    maxRow: Math.ceil((scrollY + height) / GRID) + 1,
    scrollX,
    scrollY,
  };
}

function isWithinMargin(c: number, r: number, bounds: ViewportBounds): boolean {
  return (
    c >= bounds.minCol - PRUNE_MARGIN_CELLS &&
    c <= bounds.maxCol + PRUNE_MARGIN_CELLS &&
    r >= bounds.minRow - PRUNE_MARGIN_CELLS &&
    r <= bounds.maxRow + PRUNE_MARGIN_CELLS
  );
}

let cleanupFn: (() => void) | null = null;

onMounted(() => {
  const canvas = canvasRef.value;
  if (!canvas) return;
  const ctx = canvas.getContext('2d');
  if (!ctx) return;

  const layoutSeed = Math.floor(Math.random() * 1_000_000) + 1;
  const stateSeed = Math.floor(Math.random() * 1_000_000) + 1009;
  const alphaSeed = Math.floor(Math.random() * 1_000_000) + 7919;

  const rawFlagCell = (c: number, r: number): boolean => hash2d(c, r, layoutSeed) < 0.19;
  const isFlagCell = (c: number, r: number): boolean =>
    rawFlagCell(c, r) && !rawFlagCell(c - 1, r) && !rawFlagCell(c, r - 1);

  const forcedColorsQuery = window.matchMedia('(forced-colors: active)');

  const readPalette = (): Palette => {
    const isDark = document.documentElement.classList.contains('dark');
    return isDark
      ? {
          dotRest: 'rgba(147, 161, 176, 0.24)',
          checkRgb: '34, 197, 94',
          errorRgb: '239, 68, 68',
          nilRgb: '245, 158, 11',
          wave: 'rgba(240, 123, 66, 0.42)',
        }
      : {
          dotRest: 'rgba(17, 22, 29, 0.2)',
          checkRgb: '21, 128, 61',
          errorRgb: '185, 28, 28',
          nilRgb: '180, 83, 9',
          wave: 'rgba(181, 61, 21, 0.36)',
        };
  };

  let palette = readPalette();
  let width = 0;
  let height = 0;
  let dpr = 1;
  let rafId: number | null = null;
  let ambientTimer: number | null = null;
  let lastFrameTs = 0;

  const pointer = { x: -9999, y: -9999, active: false };
  const flagStates = new Map<string, FlagState>();
  const evalTraces: EvalTrace[] = [];
  const rolloutWaves: RolloutWave[] = [];

  const getOrCreateFlag = (c: number, r: number): FlagState => {
    const key = nodeKey(c, r);
    let state = flagStates.get(key);
    if (!state) {
      const h = hash2d(c, r, stateSeed);
      const baseState: FlagOutcome = h < 0.4 ? 'check' : h < 0.72 ? 'error' : 'nil';
      const baseAlpha = 0.58 + hash2d(c, r, alphaSeed) * 0.3;
      state = {
        baseState,
        baseAlpha,
        wCheck: baseState === 'check' ? 1 : 0,
        wError: baseState === 'error' ? 1 : 0,
        wNil: baseState === 'nil' ? 1 : 0,
        energy: 0,
        pulse: 0,
      };
      flagStates.set(key, state);
    }
    return state;
  };

  const drawSubPath = (
    points: TracePoint[],
    lengths: number[],
    startDist: number,
    endDist: number,
  ) => {
    if (endDist <= startDist) return;
    const clampedStart = Math.max(0, startDist);
    const startPt = samplePath(points, lengths, clampedStart);
    ctx.beginPath();
    ctx.moveTo(startPt.x - window.scrollX, startPt.y - window.scrollY);

    let acc = 0;
    for (let i = 0; i < lengths.length; i += 1) {
      const segEnd = acc + lengths[i];
      if (segEnd > clampedStart && segEnd < endDist) {
        ctx.lineTo(points[i + 1].x - window.scrollX, points[i + 1].y - window.scrollY);
      }
      acc = segEnd;
    }

    const endPt = samplePath(points, lengths, endDist);
    ctx.lineTo(endPt.x - window.scrollX, endPt.y - window.scrollY);
    ctx.stroke();
  };

  const drawBitmap = (
    pixels: ReadonlyArray<readonly [number, number]>,
    cx: number,
    cy: number,
    w: number,
    h: number,
    rgb: string,
    alpha: number,
  ) => {
    if (alpha <= 0.02) return;
    const originX = Math.round(cx - w * 0.5);
    const originY = Math.round(cy - h * 0.5);
    ctx.fillStyle = `rgba(${rgb}, ${Math.min(1, alpha).toFixed(3)})`;
    for (const [px, py] of pixels) {
      ctx.fillRect(originX + px * PIXEL, originY + py * PIXEL, PIXEL, PIXEL);
    }
  };

  const drawFlagIcon = (sx: number, sy: number, flag: FlagState) => {
    const intensity = Math.min(1, flag.baseAlpha + flag.energy * 0.38);

    if (flag.pulse > 0.04) {
      const expand = Math.round((1 - flag.pulse) * 10);
      const half = 7 + expand;
      const pulseRgb = outcomeRgb(palette, flag.baseState);
      ctx.strokeStyle = `rgba(${pulseRgb}, ${(flag.pulse * 0.46).toFixed(3)})`;
      ctx.lineWidth = 1;
      ctx.strokeRect(
        Math.round(sx - half) + 0.5,
        Math.round(sy - half) + 0.5,
        half * 2,
        half * 2,
      );
    }

    drawBitmap(ERROR_PIXELS, sx, sy, ERROR_W, ERROR_H, palette.errorRgb, flag.wError * intensity);
    drawBitmap(NIL_PIXELS, sx, sy, NIL_W, NIL_H, palette.nilRgb, flag.wNil * intensity);
    drawBitmap(CHECK_PIXELS, sx, sy, CHECK_W, CHECK_H, palette.checkRgb, flag.wCheck * intensity);
  };

  const flipWaveFlags = (wave: RolloutWave) => {
    const wMinC = Math.floor((wave.x - wave.r - 20) / GRID);
    const wMaxC = Math.ceil((wave.x + wave.r + 20) / GRID);
    const wMinR = Math.floor((wave.y - wave.r - 20) / GRID);
    const wMaxR = Math.ceil((wave.y + wave.r + 20) / GRID);
    for (let r = wMinR; r <= wMaxR; r += 1) {
      for (let c = wMinC; c <= wMaxC; c += 1) {
        if (!isFlagCell(c, r)) continue;
        const key = nodeKey(c, r);
        if (wave.flipped.has(key)) continue;
        if (Math.abs(Math.hypot(c * GRID - wave.x, r * GRID - wave.y) - wave.r) >= 28) continue;
        wave.flipped.add(key);
        const flag = getOrCreateFlag(c, r);
        flag.baseState = nextCycleState(flag.baseState);
        flag.pulse = 0.95;
        flag.energy = 1;
      }
    }
  };

  const stepRolloutWaves = (canAnimate: boolean, dtFactor: number, bounds: ViewportBounds) => {
    for (let i = rolloutWaves.length - 1; i >= 0; i -= 1) {
      const wave = rolloutWaves[i];
      if (canAnimate) {
        wave.r += wave.speed * dtFactor;
        wave.alpha *= Math.pow(0.962, dtFactor);
        flipWaveFlags(wave);
      }

      ctx.beginPath();
      ctx.arc(wave.x - bounds.scrollX, wave.y - bounds.scrollY, wave.r, 0, Math.PI * 2);
      ctx.strokeStyle = palette.wave;
      ctx.globalAlpha = Math.max(0, wave.alpha);
      ctx.lineWidth = 1.5;
      ctx.stroke();

      if (wave.alpha < 0.025 || wave.r > wave.maxR) {
        rolloutWaves.splice(i, 1);
      }
    }
    ctx.globalAlpha = 1;
  };

  const drawHoverTraces = (pointerDocX: number, pointerDocY: number, bounds: ViewportBounds) => {
    if (!pointer.active || !isMotionAllowed()) return;
    const nearestC = Math.round(pointerDocX / GRID);
    const nearestR = Math.round(pointerDocY / GRID);
    const candidates: Array<{ c: number; r: number; dist: number }> = [];

    const pMinC = Math.floor((pointerDocX - FIELD_RADIUS) / GRID);
    const pMaxC = Math.ceil((pointerDocX + FIELD_RADIUS) / GRID);
    const pMinR = Math.floor((pointerDocY - FIELD_RADIUS) / GRID);
    const pMaxR = Math.ceil((pointerDocY + FIELD_RADIUS) / GRID);

    for (let r = pMinR; r <= pMaxR; r += 1) {
      for (let c = pMinC; c <= pMaxC; c += 1) {
        if (!isFlagCell(c, r)) continue;
        const dist = Math.hypot(c * GRID - pointerDocX, r * GRID - pointerDocY);
        if (dist < FIELD_RADIUS && dist > 10) {
          candidates.push({ c, r, dist });
        }
      }
    }

    candidates.sort((a, b) => a.dist - b.dist);
    const startX = nearestC * GRID + 0.5 - bounds.scrollX;
    const startY = nearestR * GRID + 0.5 - bounds.scrollY;
    const limit = Math.min(4, candidates.length);
    for (let i = 0; i < limit; i += 1) {
      const cand = candidates[i];
      const fade = (1 - cand.dist / FIELD_RADIUS) * 0.24;
      const endX = cand.c * GRID + 0.5 - bounds.scrollX;
      const endY = cand.r * GRID + 0.5 - bounds.scrollY;

      ctx.beginPath();
      ctx.moveTo(startX, startY);
      ctx.lineTo(endX, startY);
      ctx.lineTo(endX, endY);
      ctx.strokeStyle = `rgba(${palette.checkRgb}, ${fade.toFixed(3)})`;
      ctx.lineWidth = 1;
      ctx.stroke();
    }
  };

  const stepEvalTraces = (canAnimate: boolean, dtFactor: number, bounds: ViewportBounds) => {
    for (let i = evalTraces.length - 1; i >= 0; i -= 1) {
      const tr = evalTraces[i];
      if (canAnimate) {
        tr.progress += tr.speed * dtFactor;
      }

      const headDist = tr.progress * tr.totalLength;
      const tailDist = headDist - Math.min(68, tr.totalLength * 0.65);
      const rgb = outcomeRgb(palette, tr.nextState);

      ctx.strokeStyle = `rgba(${rgb}, 0.4)`;
      ctx.lineWidth = 1.5;
      drawSubPath(tr.points, tr.lengths, tailDist, headDist);

      const headPt = samplePath(tr.points, tr.lengths, headDist);
      ctx.fillStyle = `rgba(${rgb}, 0.88)`;
      ctx.fillRect(
        Math.round(headPt.x - bounds.scrollX - 2),
        Math.round(headPt.y - bounds.scrollY - 2),
        4,
        4,
      );

      if (tr.progress >= 1) {
        const flag = getOrCreateFlag(tr.targetCol, tr.targetRow);
        flag.baseState = tr.nextState;
        flag.pulse = 0.88;
        flag.energy = 0.9;
        evalTraces.splice(i, 1);
      }
    }
  };

  const drawAnchorDots = (bounds: ViewportBounds) => {
    ctx.fillStyle = palette.dotRest;
    for (let r = bounds.minRow; r <= bounds.maxRow; r += 1) {
      const restY = Math.round(r * GRID - bounds.scrollY - 1);
      for (let c = bounds.minCol; c <= bounds.maxCol; c += 1) {
        if (isFlagCell(c, r)) continue;
        const restX = Math.round(c * GRID - bounds.scrollX - 1);
        ctx.fillRect(restX, restY, 3, 3);
      }
    }
  };

  const computeHoverEnergy = (c: number, r: number, pointerDocX: number, pointerDocY: number) => {
    if (!pointer.active) return 0;
    const dist = Math.hypot(c * GRID - pointerDocX, r * GRID - pointerDocY);
    return dist < FIELD_RADIUS ? 1 - dist / FIELD_RADIUS : 0;
  };

  const collectActiveTraceTargets = (): Set<string> => {
    const targets = new Set<string>();
    for (const tr of evalTraces) {
      targets.add(nodeKey(tr.targetCol, tr.targetRow));
    }
    return targets;
  };

  const stepSingleFlag = (
    flag: FlagState,
    activeState: FlagOutcome,
    hoverEnergy: number,
    blend: number,
    dtFactor: number,
  ): boolean => {
    const tCheck = activeState === 'check' ? 1 : 0;
    const tError = activeState === 'error' ? 1 : 0;
    const tNil = activeState === 'nil' ? 1 : 0;

    flag.wCheck += (tCheck - flag.wCheck) * blend;
    flag.wError += (tError - flag.wError) * blend;
    flag.wNil += (tNil - flag.wNil) * blend;
    flag.energy += (hoverEnergy - flag.energy) * Math.min(1, 0.15 * dtFactor);
    flag.pulse = Math.max(0, flag.pulse - 0.022 * dtFactor);

    const isSettling =
      Math.abs(tCheck - flag.wCheck) > 0.01 ||
      Math.abs(tError - flag.wError) > 0.01 ||
      Math.abs(tNil - flag.wNil) > 0.01 ||
      Math.abs(hoverEnergy - flag.energy) > 0.01 ||
      flag.pulse > 0.02;

    if (!isSettling) {
      flag.wCheck = tCheck;
      flag.wError = tError;
      flag.wNil = tNil;
      flag.energy = hoverEnergy;
    }
    return isSettling;
  };

  const pruneAndStepFlagStates = (
    canAnimate: boolean,
    dtFactor: number,
    pointerDocX: number,
    pointerDocY: number,
    bounds: ViewportBounds,
  ): boolean => {
    const activeTargets = collectActiveTraceTargets();
    const blend = Math.min(1, 0.16 * dtFactor);
    let moving = false;

    for (const [key, flag] of flagStates) {
      const [cStr, rStr] = key.split(',');
      const c = Number(cStr);
      const r = Number(rStr);
      const hoverEnergy = canAnimate ? computeHoverEnergy(c, r, pointerDocX, pointerDocY) : 0;
      const activeState: FlagOutcome = hoverEnergy > 0 ? 'check' : flag.baseState;

      if (canAnimate) {
        if (stepSingleFlag(flag, activeState, hoverEnergy, blend, dtFactor)) {
          moving = true;
          continue;
        }
      }

      const settled =
        Math.abs((flag.baseState === 'check' ? 1 : 0) - flag.wCheck) <= 0.01 &&
        Math.abs((flag.baseState === 'error' ? 1 : 0) - flag.wError) <= 0.01 &&
        Math.abs((flag.baseState === 'nil' ? 1 : 0) - flag.wNil) <= 0.01 &&
        flag.energy <= 0.02 &&
        flag.pulse <= 0.02;

      if (settled && !activeTargets.has(key) && !isWithinMargin(c, r, bounds)) {
        flagStates.delete(key);
      }
    }

    return moving;
  };

  const drawVisibleFlags = (bounds: ViewportBounds) => {
    for (let r = bounds.minRow; r <= bounds.maxRow; r += 1) {
      const restY = r * GRID - bounds.scrollY + 0.5;
      for (let c = bounds.minCol; c <= bounds.maxCol; c += 1) {
        if (!isFlagCell(c, r)) continue;
        const restX = c * GRID - bounds.scrollX + 0.5;
        drawFlagIcon(restX, restY, getOrCreateFlag(c, r));
      }
    }
  };

  const drawFrame = (advance: boolean, dtFactor: number): boolean => {
    ctx.clearRect(0, 0, width, height);
    const bounds = readViewportBounds(width, height);
    const pointerDocX = pointer.x + bounds.scrollX;
    const pointerDocY = pointer.y + bounds.scrollY;
    const canAnimate = advance && isMotionAllowed();

    stepRolloutWaves(canAnimate, dtFactor, bounds);
    drawHoverTraces(pointerDocX, pointerDocY, bounds);
    stepEvalTraces(canAnimate, dtFactor, bounds);
    drawAnchorDots(bounds);
    const flagsMoving = pruneAndStepFlagStates(canAnimate, dtFactor, pointerDocX, pointerDocY, bounds);
    drawVisibleFlags(bounds);

    return evalTraces.length > 0 || rolloutWaves.length > 0 || flagsMoving;
  };

  const loop = (ts: number) => {
    if (!isMotionAllowed() || document.hidden) {
      rafId = null;
      lastFrameTs = 0;
      return;
    }
    const rawDt = lastFrameTs > 0 ? ts - lastFrameTs : 16.67;
    lastFrameTs = ts;
    const dtFactor = Math.min(2.2, Math.max(0.5, rawDt / 16.67));

    if (drawFrame(true, dtFactor)) {
      rafId = window.requestAnimationFrame(loop);
    } else {
      rafId = null;
      lastFrameTs = 0;
    }
  };

  const wake = () => {
    if (!isMotionAllowed() || document.hidden || rafId !== null) return;
    lastFrameTs = 0;
    rafId = window.requestAnimationFrame(loop);
  };

  const stop = () => {
    if (rafId !== null) {
      window.cancelAnimationFrame(rafId);
      rafId = null;
      lastFrameTs = 0;
    }
  };

  const spawnAmbientEvaluation = () => {
    if (!isMotionAllowed() || document.hidden) return;
    if (evalTraces.length >= MAX_AMBIENT_TRACES) return;
    if (width === 0 || height === 0) return;

    const minCol = Math.floor(window.scrollX / GRID) + 1;
    const maxCol = Math.ceil((window.scrollX + width) / GRID) - 1;
    const minRow = Math.floor(window.scrollY / GRID) + 1;
    const maxRow = Math.ceil((window.scrollY + height) / GRID) - 1;

    const visibleFlags: Array<{ c: number; r: number }> = [];
    for (let r = minRow; r <= maxRow; r += 1) {
      for (let c = minCol; c <= maxCol; c += 1) {
        if (isFlagCell(c, r)) visibleFlags.push({ c, r });
      }
    }
    if (!visibleFlags.length) return;

    const target = visibleFlags[Math.floor(Math.random() * visibleFlags.length)];
    const flag = getOrCreateFlag(target.c, target.r);
    const others = STATE_ORDER.filter((s) => s !== flag.baseState);
    const nextState = others[Math.floor(Math.random() * others.length)];

    const offsetC = (Math.random() < 0.5 ? -1 : 1) * (1 + Math.floor(Math.random() * 3));
    const offsetR = (Math.random() < 0.5 ? -1 : 1) * (1 + Math.floor(Math.random() * 2));
    const path = buildManhattanPath(target.c + offsetC, target.r + offsetR, target.c, target.r);

    evalTraces.push({
      points: path.points,
      lengths: path.lengths,
      totalLength: path.totalLength,
      progress: 0,
      speed: 0.022 + Math.random() * 0.01,
      targetCol: target.c,
      targetRow: target.r,
      nextState,
    });
    wake();
  };

  const startAmbient = () => {
    if (ambientTimer !== null || !isMotionAllowed() || document.hidden) return;
    ambientTimer = window.setInterval(spawnAmbientEvaluation, AMBIENT_INTERVAL_MS);
  };

  const stopAmbient = () => {
    if (ambientTimer !== null) {
      window.clearInterval(ambientTimer);
      ambientTimer = null;
    }
  };

  const resize = () => {
    width = Math.max(1, window.innerWidth);
    height = Math.max(1, window.innerHeight);
    dpr = Math.min(window.devicePixelRatio || 1, 2);
    canvas.width = Math.floor(width * dpr);
    canvas.height = Math.floor(height * dpr);
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    drawFrame(false, 1);
    if (pointer.active) wake();
  };

  const onPointerMove = (event: PointerEvent) => {
    pointer.x = event.clientX;
    pointer.y = event.clientY;
    pointer.active = true;
    wake();
  };

  const onPointerLeave = () => {
    pointer.active = false;
    wake();
  };

  const onPointerDown = (event: PointerEvent) => {
    if (!isMotionAllowed()) return;
    const target = event.target as HTMLElement | null;
    if (
      target?.closest(
        'a, button, input, textarea, select, pre, code, summary, details, .VPNav, .VPSidebar, .VPLocalNav, .VPDocSearch',
      )
    ) {
      return;
    }
    rolloutWaves.push({
      x: event.clientX + window.scrollX,
      y: event.clientY + window.scrollY,
      r: 8,
      speed: 7,
      maxR: Math.max(width, height) * 0.55,
      alpha: 0.85,
      flipped: new Set<string>(),
    });
    wake();
  };

  const onScroll = () => {
    if (rafId === null) {
      drawFrame(false, 1);
      if (pointer.active) wake();
    }
  };

  const onMotionChange = () => {
    if (isMotionAllowed()) {
      startAmbient();
      wake();
    } else {
      stopAmbient();
      stop();
      evalTraces.length = 0;
      rolloutWaves.length = 0;
      for (const flag of flagStates.values()) {
        flag.wCheck = flag.baseState === 'check' ? 1 : 0;
        flag.wError = flag.baseState === 'error' ? 1 : 0;
        flag.wNil = flag.baseState === 'nil' ? 1 : 0;
        flag.energy = 0;
        flag.pulse = 0;
      }
      drawFrame(false, 1);
    }
  };

  const onVisibilityChange = () => {
    if (document.hidden) {
      stopAmbient();
      stop();
    } else {
      startAmbient();
      wake();
    }
  };

  const themeObserver = new MutationObserver(() => {
    palette = readPalette();
    drawFrame(false, 1);
  });
  themeObserver.observe(document.documentElement, {
    attributes: true,
    attributeFilter: ['class'],
  });

  window.addEventListener('pointermove', onPointerMove, { passive: true });
  document.addEventListener('pointerleave', onPointerLeave, { passive: true });
  window.addEventListener('pointerdown', onPointerDown, { passive: true });
  window.addEventListener('scroll', onScroll, { passive: true });
  window.addEventListener('resize', resize, { passive: true });
  window.addEventListener('semaffore-motion-change', onMotionChange);
  forcedColorsQuery.addEventListener('change', onMotionChange);
  document.addEventListener('visibilitychange', onVisibilityChange);

  resize();
  startAmbient();
  const bootTimer = window.setTimeout(spawnAmbientEvaluation, 550);

  cleanupFn = () => {
    window.clearTimeout(bootTimer);
    stopAmbient();
    stop();
    themeObserver.disconnect();
    window.removeEventListener('pointermove', onPointerMove);
    document.removeEventListener('pointerleave', onPointerLeave);
    window.removeEventListener('pointerdown', onPointerDown);
    window.removeEventListener('scroll', onScroll);
    window.removeEventListener('resize', resize);
    window.removeEventListener('semaffore-motion-change', onMotionChange);
    forcedColorsQuery.removeEventListener('change', onMotionChange);
    document.removeEventListener('visibilitychange', onVisibilityChange);
  };
});

onUnmounted(() => {
  cleanupFn?.();
  cleanupFn = null;
});
</script>

<template>
  <canvas ref="canvasRef" class="flag-field-canvas" aria-hidden="true" />
</template>
