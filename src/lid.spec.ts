import { LidRedis, legacyLidMapKey, lidMapKey, lidReverseKey, phoneForChat } from './lid';

function fakeRedis(seed: Record<string, Record<string, string>> = {}) {
  const store: Record<string, Record<string, string>> = JSON.parse(JSON.stringify(seed));
  const redis: LidRedis = {
    hget: async (k, f) => store[k]?.[f] ?? null,
    hgetall: async (k) => ({ ...(store[k] || {}) }),
    hset: async (k, f, v) => {
      (store[k] ||= {})[f] = v;
      return 1;
    },
  };
  return { redis, store };
}

const CH = 'ch1';
const LID = '125000000000001@lid';

describe('phoneForChat', () => {
  it('uses the phone JID as is', async () => {
    const { redis } = fakeRedis();
    expect(await phoneForChat(redis, CH, '919800000001@s.whatsapp.net', {})).toBe('919800000001');
  });

  it('takes the number WhatsApp sends with a LID chat and remembers both ways', async () => {
    const { redis, store } = fakeRedis();
    const phone = await phoneForChat(redis, CH, LID, { senderPn: '919800000001@s.whatsapp.net' });
    expect(phone).toBe('919800000001');
    expect(store[lidMapKey(CH)]['919800000001']).toBe(LID);
    expect(store[lidReverseKey(CH)][LID]).toBe('919800000001');
  });

  it('finds the number later when the message has none (owner writing from the phone)', async () => {
    const { redis } = fakeRedis({ [lidReverseKey(CH)]: { [LID]: '919800000001' } });
    expect(await phoneForChat(redis, CH, LID, {})).toBe('919800000001');
  });

  it('reads pairs saved under the old map keys', async () => {
    const { redis, store } = fakeRedis({ [legacyLidMapKey(CH)]: { '919800000002': LID } });
    expect(await phoneForChat(redis, CH, LID, {})).toBe('919800000002');
    expect(store[lidReverseKey(CH)][LID]).toBe('919800000002');
  });

  it('returns null instead of using the LID digits as a phone number', async () => {
    const { redis } = fakeRedis();
    expect(await phoneForChat(redis, CH, LID, {})).toBeNull();
    expect(await phoneForChat(redis, CH, LID, { remoteJidAlt: '999@lid' })).toBeNull();
  });
});
