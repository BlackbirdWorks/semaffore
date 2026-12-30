export function isMotionAllowed(): boolean {
  if (typeof window === 'undefined') return false;
  if (window.matchMedia('(forced-colors: active)').matches) return false;
  const pref = document.documentElement.dataset.motion;
  if (pref === 'paused') return false;
  if (pref === 'active') return true;
  return !window.matchMedia('(prefers-reduced-motion: reduce)').matches;
}
