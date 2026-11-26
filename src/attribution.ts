export const attributionWindowMs = 7 * 24 * 60 * 60 * 1000;

export function withinAttributionWindow(
  presentedAt: string,
  occurredAt: string,
  windowMs = attributionWindowMs,
) {
  const presented = Date.parse(presentedAt);
  const occurred = Date.parse(occurredAt);
  if (Number.isNaN(presented) || Number.isNaN(occurred)) return false;
  const delta = occurred - presented;
  return delta >= 0 && delta <= windowMs;
}

