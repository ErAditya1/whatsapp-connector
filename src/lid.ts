/**
 * WhatsApp addresses some chats by LID (<id>@lid) instead of the phone number. We keep
 * LID <-> phone pairs in Redis so replies reach the LID and contacts are saved under the real
 * number, never under the LID digits (which would create a duplicate contact).
 */

export type LidRedis = {
  hget(key: string, field: string): Promise<string | null>;
  hgetall(key: string): Promise<Record<string, string>>;
  hset(key: string, field: string, value: string): Promise<unknown>;
};

/** phone -> LID JID. */
export const lidMapKey = (channelId: string) => `gateway:lidmap:${channelId}`;
/** LID JID -> phone. */
export const lidReverseKey = (channelId: string) => `gateway:lidrev:${channelId}`;
/** phone -> LID JID, written by an older hotfix on the server. */
export const legacyLidMapKey = (channelId: string) => `wa:lidmap:${channelId}`;

/**
 * The contact's phone number (digits) for a chat, or null when the chat is addressed by LID
 * and the number is not known yet. Remembers every LID <-> phone pair it learns.
 */
export async function phoneForChat(
  redis: LidRedis,
  channelId: string,
  remoteJid: string,
  key: { senderPn?: string; remoteJidAlt?: string },
  onError?: (err: unknown) => void,
): Promise<string | null> {
  if (!remoteJid.endsWith('@lid')) return remoteJid.split('@')[0];

  const alt = [key.senderPn, key.remoteJidAlt].find((j) => j && !j.endsWith('@lid'));
  if (alt) {
    const phone = alt.split('@')[0];
    try {
      await redis.hset(lidMapKey(channelId), phone, remoteJid);
      await redis.hset(lidReverseKey(channelId), remoteJid, phone);
    } catch (err) {
      onError?.(err);
    }
    return phone;
  }

  const known = await redis.hget(lidReverseKey(channelId), remoteJid).catch(() => null);
  if (known) return known;

  // Pairs saved before the reverse map existed (including the old server key).
  for (const mapKey of [lidMapKey(channelId), legacyLidMapKey(channelId)]) {
    const all = await redis.hgetall(mapKey).catch(() => ({}) as Record<string, string>);
    const hit = Object.entries(all || {}).find(([, lid]) => lid === remoteJid);
    if (hit) {
      await redis.hset(lidReverseKey(channelId), remoteJid, hit[0]).catch(() => undefined);
      return hit[0];
    }
  }
  return null;
}
