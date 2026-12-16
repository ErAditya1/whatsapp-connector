import { PrismaClient } from '@prisma/client';
import Redis from 'ioredis';
import Bull from 'bull';
import pino from 'pino';
import { config } from './config';
import { CryptoHelper } from './crypto';
import { RedisLeaseManager } from './lease';
import { GatewayPolicy } from './policy';
import { SessionManager } from './session-manager';

const logger = pino({ level: process.env.LOG_LEVEL || 'info' });

async function bootstrap() {
  const prisma = new PrismaClient();
  await prisma.$connect();

  const redis = new Redis({
    host: config.redisHost,
    port: config.redisPort,
    maxRetriesPerRequest: null,
  });

  const redisConfig = {
    redis: { host: config.redisHost, port: config.redisPort },
  };

  const inboundQueue = new Bull(config.inboundQueueName, redisConfig);
  const outboundQueue = new Bull(config.linkedOutboundQueueName, redisConfig);
  const controlQueue = new Bull(config.linkedControlQueueName, redisConfig);

  const crypto = new CryptoHelper(config.encryptionKey);
  const leaseManager = new RedisLeaseManager(redis, config.workerId);
  const policy = new GatewayPolicy(redis, prisma);
  const sessionManager = new SessionManager(
    prisma,
    redis,
    crypto,
    leaseManager,
    inboundQueue,
    policy,
  );

  // Control commands: connect, pairing_code, reconnect, logout
  controlQueue.process(async (job) => {
    const { action, channelId, phone } = job.data;
    logger.info({ action, channelId }, 'Processing linked control job');

    switch (action) {
      case 'connect':
        await sessionManager.connect(channelId);
        return { ok: true };
      case 'reconnect':
        // User asked for a new QR: replace a socket whose QR codes may have expired.
        await sessionManager.connect(channelId, { force: true });
        return { ok: true };
      case 'pairing_code':
        if (!phone) throw new Error('Phone required for pairing_code');
        const code = await sessionManager.requestPairingCode(channelId, phone);
        return { code };
      case 'logout':
        await sessionManager.logout(channelId);
        return { ok: true };
      default:
        throw new Error(`Unknown control action: ${action}`);
    }
  });

  // Outbound message sending via linked device
  outboundQueue.process(async (job) => {
    const { channelId, to, text, mediaType, mediaUrl, caption, messageId, kind } =
      job.data;
    logger.info({ channelId, messageId }, 'Processing linked outbound job');

    let result: { waMessageId?: string };
    if (mediaUrl && mediaType) {
      result = await sessionManager.sendMedia(
        channelId,
        to,
        mediaType,
        mediaUrl,
        caption,
      );
    } else {
      result = await sessionManager.sendText(
        channelId,
        to,
        text,
        kind === 'team_alert' ? 'team_alert' : undefined,
      );
    }

    if (messageId && result.waMessageId) {
      const updated = await prisma.message
        .update({
          where: { id: messageId },
          data: {
            waMessageId: result.waMessageId,
            status: 'SENT',
            sentAt: new Date(),
          },
          select: { organizationId: true },
        })
        .catch(() => null);
      if (updated) {
        await redis
          .xadd(
            'gateway_events',
            '*',
            'type',
            'message.status',
            'payload',
            JSON.stringify({
              channelId,
              organizationId: updated.organizationId,
              messageId,
              waMessageId: result.waMessageId,
              status: 'SENT',
            }),
          )
          .catch(() => {});
      }
    }

    logger.info(
      { channelId, messageId, waMessageId: result.waMessageId },
      'Linked outbound job sent',
    );
    return result;
  });

  outboundQueue.on('failed', async (job, err) => {
    const { channelId, messageId } = job.data || {};
    logger.error(
      { jobId: job.id, channelId, messageId, err: err.message },
      'Linked outbound job failed',
    );
    const maxAttempts = job.opts?.attempts ?? 1;
    if (messageId && job.attemptsMade >= maxAttempts) {
      await prisma.message
        .update({
          where: { id: messageId },
          data: { status: 'FAILED', errorMsg: err.message },
        })
        .catch(() => {});
    }
  });

  // Restore all previously CONNECTED linked channels on startup
  const activeChannels = await prisma.channel.findMany({
    where: {
      type: 'LINKED_DEVICE',
      status: { in: ['CONNECTED', 'DISCONNECTED'] },
      session: { isNot: null },
    },
    select: { id: true },
  });

  logger.info(
    { workerId: config.workerId, count: activeChannels.length },
    'Restoring linked device sessions',
  );
  for (const ch of activeChannels) {
    sessionManager.connect(ch.id).catch((err) =>
      logger.error({ channelId: ch.id, err: err.message }, 'Startup restore failed'),
    );
  }

  // Graceful shutdown
  const shutdown = async (signal: string) => {
    logger.info({ signal }, 'Shutting down gateway...');
    await sessionManager.shutdown();
    await Promise.all([
      controlQueue.close(),
      outboundQueue.close(),
      inboundQueue.close(),
    ]);
    await redis.quit();
    await prisma.$disconnect();
    process.exit(0);
  };

  process.on('SIGINT', () => shutdown('SIGINT'));
  process.on('SIGTERM', () => shutdown('SIGTERM'));

  // Baileys fires background work (retry receipts, session asserts) whose rejections are not
  // awaited anywhere. One bad-request from WhatsApp must not take every channel down.
  process.on('unhandledRejection', (reason: any) => {
    logger.warn(
      { err: reason?.message || String(reason), status: reason?.output?.statusCode },
      'Unhandled rejection in gateway (ignored)',
    );
  });

  logger.info({ workerId: config.workerId }, 'WAutomator Linked Device Gateway started');
}

bootstrap().catch((err) => {
  logger.error({ err: err.message }, 'Gateway bootstrap failed');
  process.exit(1);
});
