import Redis from 'ioredis';
import { PrismaClient } from '@prisma/client';
import { config } from './config';

/**
 * Layer 3 Defense-in-Depth:
 * Gateway independently verifies reactive 24h window and hard rate limits
 * before sending any message through Baileys, even if API layer has a bug.
 */
export class GatewayPolicy {
  constructor(
    private readonly redis: Redis,
    private readonly prisma: PrismaClient,
  ) {}

  async assertCanSend(
    channelId: string,
    toPhone: string,
    kind?: 'team_alert',
  ): Promise<void> {
    const channel = await this.prisma.channel.findUnique({
      where: { id: channelId },
      select: { id: true, organizationId: true, type: true, status: true },
    });

    if (!channel) {
      throw new Error(`GATEWAY_POLICY_DENIED: Channel ${channelId} not found`);
    }
    if (channel.type !== 'LINKED_DEVICE') {
      throw new Error(`GATEWAY_POLICY_DENIED: Channel ${channelId} is not LINKED_DEVICE`);
    }
    if (channel.status === 'BANNED' || channel.status === 'DISABLED' || channel.status === 'LOGGED_OUT') {
      throw new Error(`GATEWAY_POLICY_DENIED: Channel status is ${channel.status}`);
    }

    // 1. Reactive-only check: contact must have sent an inbound message in the last 24h
    const normalized = toPhone.replace(/\D/g, '');
    const contact = await this.prisma.contact.findFirst({
      where: {
        organizationId: channel.organizationId,
        phone: { in: [toPhone, normalized, `+${normalized}`] },
      },
      select: { id: true, isOptedOut: true, lastInboundAt: true },
    });

    if (contact?.isOptedOut) {
      throw new Error('GATEWAY_POLICY_DENIED: Contact has opted out');
    }

    const windowOpen =
      Boolean(contact?.lastInboundAt) &&
      Date.now() - new Date(contact!.lastInboundAt!).getTime() <= 24 * 60 * 60 * 1000;

    if (!windowOpen) {
      // Only exception: an internal team alert to a recipient who verified with "JOIN <code>".
      // Re-checked here against the DB so an API bug cannot turn this into cold outreach.
      const verified =
        kind === 'team_alert'
          ? await this.prisma.alertRecipient.findFirst({
              where: {
                organizationId: channel.organizationId,
                phone: normalized,
                isActive: true,
                verifiedAt: { not: null },
              },
              select: { id: true },
            })
          : null;
      if (!verified) {
        throw new Error(
          !contact?.lastInboundAt
            ? 'GATEWAY_POLICY_DENIED: First-contact / cold outreach is blocked on linked devices'
            : 'GATEWAY_POLICY_DENIED: 24h reactive window expired on linked device',
        );
      }
      const dayKey = `gw:alert:${channel.organizationId}:${normalized}:${new Date().toISOString().slice(0, 10)}`;
      const alerts = await this.redis.incr(dayKey);
      if (alerts === 1) await this.redis.expire(dayKey, 86400 + 3600);
      if (alerts > config.alertsPerRecipientPerDay) {
        throw new Error(
          `GATEWAY_POLICY_DENIED: Team alert limit (${config.alertsPerRecipientPerDay}/day) reached for this recipient`,
        );
      }
    }

    // 2. Hard per-channel rate limits (20/min, 600/day)
    const minKey = `gw:rl:min:${channelId}:${Math.floor(Date.now() / 60000)}`;
    const minCount = await this.redis.incr(minKey);
    if (minCount === 1) await this.redis.expire(minKey, 70);
    if (minCount > config.rateLimitPerMinute) {
      throw new Error(`GATEWAY_POLICY_DENIED: Linked channel minute rate limit (${config.rateLimitPerMinute}/min) exceeded`);
    }

    const dayStr = new Date().toISOString().slice(0, 10);
    const dayKey = `gw:rl:day:${channelId}:${dayStr}`;
    const dayCount = await this.redis.incr(dayKey);
    if (dayCount === 1) await this.redis.expire(dayKey, 86400 + 3600);
    if (dayCount > config.rateLimitPerDay) {
      throw new Error(`GATEWAY_POLICY_DENIED: Linked channel daily rate limit (${config.rateLimitPerDay}/day) exceeded`);
    }
  }
}
