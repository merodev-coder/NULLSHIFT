export function safe(x: unknown, depth = 0): boolean {
  if (depth > 32) return false;
  if (typeof x === "string") return !x.includes("\0") && x.isWellFormed();
  if (typeof x === "number") return Number.isFinite(x);
  return (
    !x ||
    typeof x !== "object" ||
    Object.entries(x).every(([k, v]) => safe(k) && safe(v, depth + 1))
  );
}
