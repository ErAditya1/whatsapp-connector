import type { proto } from '@whiskeysockets/baileys';

/** Unwraps disappearing / view-once / edited wrappers (like Baileys' normalizeMessageContent). */
function unwrap(content: proto.IMessage | null | undefined): {
  message: proto.IMessage | undefined;
  viewOnce: boolean;
} {
  let m = content ?? undefined;
  let viewOnce = false;
  for (let i = 0; i < 5 && m; i++) {
    if (m.viewOnceMessage || m.viewOnceMessageV2 || m.viewOnceMessageV2Extension) viewOnce = true;
    const inner =
      m.ephemeralMessage?.message ||
      m.viewOnceMessage?.message ||
      m.viewOnceMessageV2?.message ||
      m.viewOnceMessageV2Extension?.message ||
      m.editedMessage?.message;
    if (!inner) break;
    m = inner;
  }
  return { message: m, viewOnce };
}

/** Same limit as the API: files above this are not downloaded. */
export const MAX_MEDIA_BYTES = 16 * 1024 * 1024;

export type MediaKind = 'image' | 'video' | 'audio' | 'document';

export type MediaInfo = {
  kind: MediaKind;
  mimeType?: string;
  fileName?: string;
  caption?: string;
  size?: number;
  voice?: boolean;
  sticker?: boolean;
  viewOnce?: boolean;
};

const toNumber = (v: unknown): number | undefined => {
  if (v === null || v === undefined) return undefined;
  if (typeof v === 'number') return v;
  const n = Number((v as { toString(): string }).toString());
  return Number.isFinite(n) ? n : undefined;
};

/**
 * Finds the file in a WhatsApp message (photo, video, voice note, document, sticker), looking
 * through wrappers such as disappearing-message and document-with-caption. Returns null for
 * text. View-once media is marked `viewOnce` so the file is not downloaded or kept.
 */
export function detectMedia(message: proto.IMessage | null | undefined): MediaInfo | null {
  if (!message) return null;
  const { message: m, viewOnce } = unwrap(message);
  if (!m) return null;

  const base = viewOnce ? { viewOnce: true } : {};
  if (m.imageMessage) {
    const x = m.imageMessage;
    return { ...base, kind: 'image', mimeType: x.mimetype || 'image/jpeg', caption: x.caption || undefined, size: toNumber(x.fileLength) };
  }
  if (m.stickerMessage) {
    const x = m.stickerMessage;
    return { ...base, kind: 'image', sticker: true, mimeType: x.mimetype || 'image/webp', size: toNumber(x.fileLength) };
  }
  if (m.videoMessage) {
    const x = m.videoMessage;
    return { ...base, kind: 'video', mimeType: x.mimetype || 'video/mp4', caption: x.caption || undefined, size: toNumber(x.fileLength) };
  }
  if (m.audioMessage) {
    const x = m.audioMessage;
    return { ...base, kind: 'audio', voice: Boolean(x.ptt), mimeType: x.mimetype || 'audio/ogg', size: toNumber(x.fileLength) };
  }
  const doc = m.documentMessage || m.documentWithCaptionMessage?.message?.documentMessage;
  if (doc) {
    return {
      ...base,
      kind: 'document',
      mimeType: doc.mimetype || 'application/octet-stream',
      fileName: doc.fileName || doc.title || undefined,
      caption: doc.caption || undefined,
      size: toNumber(doc.fileLength),
    };
  }
  return null;
}

/** Job payload for the API: base64 file, or the reason there is none. */
export async function buildMediaPayload(
  info: MediaInfo,
  download: () => Promise<Buffer>,
  enabled = true,
): Promise<{
  kind: MediaKind;
  data: string | null;
  mimeType?: string;
  fileName?: string;
  voice?: boolean;
  sticker?: boolean;
  tooLarge?: boolean;
  error?: string;
}> {
  const base = {
    kind: info.kind,
    mimeType: info.mimeType,
    fileName: info.fileName,
    voice: info.voice,
    sticker: info.sticker,
  };
  if (!enabled) return { ...base, data: null, error: 'Media saving is turned off' };
  if (info.viewOnce) return { ...base, data: null, error: 'View-once media is not saved' };
  if ((info.size ?? 0) > MAX_MEDIA_BYTES) return { ...base, data: null, tooLarge: true };
  try {
    const buffer = await download();
    if (buffer.length > MAX_MEDIA_BYTES) return { ...base, data: null, tooLarge: true };
    return { ...base, data: buffer.toString('base64') };
  } catch (err) {
    return { ...base, data: null, error: `Download failed: ${String((err as Error)?.message || err).slice(0, 120)}` };
  }
}
