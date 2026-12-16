import { MAX_MEDIA_BYTES, buildMediaPayload, detectMedia } from './media';

describe('detectMedia', () => {
  it('finds photos, voice notes, stickers and documents', () => {
    expect(detectMedia({ imageMessage: { mimetype: 'image/jpeg', caption: 'bill', fileLength: 1200 as any } })).toMatchObject({
      kind: 'image',
      caption: 'bill',
      size: 1200,
    });
    expect(detectMedia({ audioMessage: { mimetype: 'audio/ogg; codecs=opus', ptt: true } })).toMatchObject({
      kind: 'audio',
      voice: true,
    });
    expect(detectMedia({ stickerMessage: {} })).toMatchObject({ kind: 'image', sticker: true, mimeType: 'image/webp' });
    expect(
      detectMedia({
        documentWithCaptionMessage: {
          message: { documentMessage: { fileName: 'invoice.pdf', mimetype: 'application/pdf', caption: 'pay' } },
        },
      }),
    ).toMatchObject({ kind: 'document', fileName: 'invoice.pdf', caption: 'pay' });
  });

  it('looks inside disappearing-message wrappers and ignores plain text', () => {
    expect(detectMedia({ ephemeralMessage: { message: { videoMessage: { caption: 'x' } } } })).toMatchObject({
      kind: 'video',
    });
    expect(detectMedia({ conversation: 'hi' })).toBeNull();
    expect(detectMedia(null)).toBeNull();
  });

  it('marks view-once media', () => {
    expect(
      detectMedia({ ephemeralMessage: { message: { viewOnceMessage: { message: { imageMessage: {} } } } } }),
    ).toMatchObject({ kind: 'image', viewOnce: true });
    expect(detectMedia({ viewOnceMessageV2: { message: { imageMessage: {} } } })).toMatchObject({
      kind: 'image',
      viewOnce: true,
    });
  });
});

describe('buildMediaPayload', () => {
  it('sends the file as base64', async () => {
    const p = await buildMediaPayload({ kind: 'image', mimeType: 'image/png' }, async () => Buffer.from('abc'));
    expect(p).toMatchObject({ kind: 'image', data: Buffer.from('abc').toString('base64') });
  });

  it('skips big files without downloading, and view-once media', async () => {
    const download = jest.fn();
    expect(await buildMediaPayload({ kind: 'video', size: MAX_MEDIA_BYTES + 1 }, download)).toMatchObject({
      data: null,
      tooLarge: true,
    });
    expect(await buildMediaPayload({ kind: 'image', viewOnce: true }, download)).toMatchObject({ data: null });
    expect(download).not.toHaveBeenCalled();
  });

  it('reports a failed download instead of throwing', async () => {
    const p = await buildMediaPayload({ kind: 'audio' }, async () => {
      throw new Error('403 expired');
    });
    expect(p.data).toBeNull();
    expect(p.error).toContain('403 expired');
  });
});

describe('INBOUND_MEDIA_ENABLED=false', () => {
  it('does not download', async () => {
    const download = jest.fn();
    const p = await buildMediaPayload({ kind: 'image' }, download, false);
    expect(p).toMatchObject({ data: null, error: 'Media saving is turned off' });
    expect(download).not.toHaveBeenCalled();
  });
});
