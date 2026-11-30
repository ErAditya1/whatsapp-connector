import makeWASocket, {
  DisconnectReason,
  WASocket,
  fetchLatestBaileysVersion,
  makeCacheableSignalKeyStore,
} from '@whiskeysockets/baileys';
import { PrismaClient } from '@prisma/client';
import Redis from 'ioredis';
import bull from 'bull';
import pino from 'pino';
import * as QRCode from 'qrcode';
import { config } from './config';
import { CryptoHelper } from './crypto';
import { RedisLeaseManager } from './lease';
import { useDbAuthState } from './db-auth-state';
import { GatewayPolicy } from './policy';

export class SessionManager {
  private readonly logger = pino({ level: process.env.LOG_LEVEL || 'info' });
  private readonly sessions = new Map<string, WASocket>();
  private readonly retryAttempts = new Map<string, number>();
  private readonly reconnectTimers = new Map<string, NodeJS.Timeout>();
  private readonly intentionallyClosing = new Set<string>();
  private readonly sentMessageCache = new Map<string, { conversation: string }>();
  private readonly msgRetryStore = new Map<string, unknown>();
  private readonly msgRetryCounterCache = {
    get: <T>(key: string) => this.msgRetryStore.get(key) as T | undefined,
    set: <T>(key: string, value: T) => {
      if (this.msgRetryStore.size > 2000) this.msgRetryStore.clear();
      this.msgRetryStore.set(key, value);
    },
    del: (key: string) => {
      this.msgRetryStore.delete(key);
    },
    flushAll: () => {
      this.msgRetryStore.clear();
    },
  };

  constructor(
    private readonly prisma: PrismaClient,
    private readonly redis: Redis,
    private readonly crypto: CryptoHelper,
    private readonly leaseManager: RedisLeaseManager,
    private readonly inboundQueue: bull.Queue,
    private readonly policy: GatewayPolicy,
  ) {}

  private async emitGatewayEvent(
    type: string,
    payload: Record<string, any>,
  ): Promise<void> {
    await this.redis.xadd(
      config.gatewayEventsStream,
      'MAXLEN',
      '~',
      5000,
      '*',
      'type',
      type,
      'payload',
      JSON.stringify(payload),
    );
  }

  async connect(channelId: string): Promise<void> {
    if (this.sessions.has(channelId)) {
      this.logger.info({ channelId }, 'Session already active in this worker');
      return;
    }

    const channel = await this.prisma.channel.findUnique({
      where: { id: channelId },
    });
    if (!channel || channel.type !== 'LINKED_DEVICE') {
      this.logger.warn({ channelId }, 'Channel not found or not LINKED_DEVICE');
      return;
    }
    if (channel.status === 'BANNED' || channel.status === 'DISABLED') {
      this.logger.warn({ channelId, status: channel.status }, 'Refusing to connect BANNED/DISABLED channel');
      return;
    }

    const acquired = await this.leaseManager.acquire(channelId);
    if (!acquired) {
      this.logger.warn({ channelId }, 'Could not acquire Redis lease; owned by another worker');
      return;
    }

    this.intentionallyClosing.delete(channelId);
    const { state, saveCreds, clearSession } = await useDbAuthState(
      this.prisma,
      this.crypto,
      channelId,
    );

    const { version } = await fetchLatestBaileysVersion().catch(() => ({
      version: [2, 3000, 1015901307] as [number, number, number],
    }));

    const baileysLogger = pino({ level: 'silent' }) as any;
    const sock = makeWASocket({
      version,
      auth: {
        creds: state.creds,
        keys: makeCacheableSignalKeyStore(state.keys, baileysLogger),
      },
      logger: baileysLogger,
      printQRInTerminal: false,
      browser: ['WAutomator', 'Chrome', '120.0.0'],
      syncFullHistory: false,
      markOnlineOnConnect: false,
      msgRetryCounterCache: this.msgRetryCounterCache,
      getMessage: async (key) => {
        if (!key.id) return undefined;
        const cached = this.sentMessageCache.get(key.id);
        if (cached) return cached;
        const row = await this.prisma.message
          .findUnique({
            where: { waMessageId: key.id },
            select: { content: true },
          })
          .catch(() => null);
        const body = (row?.content as any)?.body;
        return typeof body === 'string' ? { conversation: body } : undefined;
      },
    });

    this.sessions.set(channelId, sock);

    sock.ev.on('creds.update', async () => {
      await saveCreds().catch((err) =>
        this.logger.error({ channelId, err: err.message }, 'Failed saving creds'),
      );
    });

    sock.ev.on('connection.update', async (update) => {
      const { connection, lastDisconnect, qr } = update;

      if (qr) {
        const qrDataUrl = await QRCode.toDataURL(qr).catch(() => null);
        await this.prisma.channel.update({
          where: { id: channelId },
          data: { status: 'QR_REQUIRED' },
        });
        await this.emitGatewayEvent('channel.qr', {
          channelId,
          organizationId: channel.organizationId,
          qr,
          qrDataUrl,
        });
        await this.emitGatewayEvent('channel.status', {
          channelId,
          organizationId: channel.organizationId,
          status: 'QR_REQUIRED',
        });
      }

      if (connection === 'open') {
        this.retryAttempts.set(channelId, 0);
        const rawPhone = sock.user?.id?.split(':')[0]?.split('@')[0] || null;
        await this.prisma.channel.update({
          where: { id: channelId },
          data: {
            status: 'CONNECTED',
            phone: rawPhone || channel.phone,
            lastConnectedAt: new Date(),
            statusReason: null,
          },
        });
        await this.emitGatewayEvent('channel.status', {
          channelId,
          organizationId: channel.organizationId,
          status: 'CONNECTED',
          phone: rawPhone,
        });
        this.logger.info({ channelId, phone: rawPhone }, 'Linked device connected');
      }

      if (connection === 'close') {
        this.sessions.delete(channelId);
        if (this.intentionallyClosing.has(channelId)) {
          return;
        }

        const statusCode = (lastDisconnect?.error as any)?.output?.statusCode;
        const reasonText =
          (lastDisconnect?.error as any)?.message || `code:${statusCode}`;

        await this.handleDisconnect(
          channelId,
          channel.organizationId,
          statusCode,
          reasonText,
          clearSession,
        );
      }
    });

    sock.ev.on('messages.upsert', async ({ messages, type }) => {
      // Only trigger inbound pipeline on live 'notify' messages (never 'append' history sync)
      if (type !== 'notify') return;

      for (const m of messages) {
        const remoteJid = m.key?.remoteJid;
        if (!remoteJid || !m.message) continue;

        // Ignore groups, status broadcasts, newsletters
        if (
          remoteJid.endsWith('@g.us') ||
          remoteJid === 'status@broadcast' ||
          remoteJid.endsWith('@newsletter')
        ) {
          continue;
        }

        // Ignore internal WhatsApp protocol/sync/key-distribution messages
        if (
          m.message.protocolMessage ||
          m.message.senderKeyDistributionMessage
        ) {
          continue;
        }

        // Baileys v6.7+ uses @lid JIDs alongside senderPn / remoteJidAlt
        const keyAny = m.key as { senderPn?: string; remoteJidAlt?: string };
        const resolvedJid =
          remoteJid.endsWith('@lid') && (keyAny.senderPn || keyAny.remoteJidAlt)
            ? (keyAny.senderPn || keyAny.remoteJidAlt)!
            : remoteJid;

        const phone = resolvedJid.split('@')[0];
        const waMessageId = m.key?.id || `baileys-${Date.now()}-${Math.random()}`;
        const fromMe = Boolean(m.key?.fromMe);
        const textBody =
          m.message?.conversation ||
          m.message?.extendedTextMessage?.text ||
          m.message?.imageMessage?.caption ||
          m.message?.videoMessage?.caption ||
          '';

        await this.inboundQueue.add(
          'linked_incoming_message',
          {
            source: 'LINKED_DEVICE',
            channelId,
            organizationId: channel.organizationId,
            fromPhone: phone,
            pushName: m.pushName || undefined,
            waMessageId,
            fromMe,
            text: textBody,
            raw: m,
          },
          {
            attempts: 3,
            backoff: 3000,
            jobId: `inbound:${waMessageId}`,
            removeOnComplete: true,
          },
        );
      }
    });

    sock.ev.on('messages.update', async (updates) => {
      for (const upd of updates) {
        const waMessageId = upd.key?.id;
        const statusNum = upd.update?.status;
        if (!waMessageId || statusNum === undefined) continue;

        let status: string | null = null;
        if (statusNum === 3) status = 'DELIVERED';
        else if (statusNum === 4) status = 'READ';
        else if (statusNum === 2) status = 'SENT';

        if (status) {
          await this.emitGatewayEvent('message.status', {
            channelId,
            organizationId: channel.organizationId,
            waMessageId,
            status,
          });
        }
      }
    });
  }

  private async handleDisconnect(
    channelId: string,
    organizationId: string,
    statusCode: number | undefined,
    reasonText: string,
    clearSession: () => Promise<void>,
  ) {
    // 1. Logged out by user from phone -> delete session, never auto-reconnect
    if (statusCode === DisconnectReason.loggedOut) {
      await clearSession();
      await this.leaseManager.release(channelId);
      await this.prisma.channel.update({
        where: { id: channelId },
        data: { status: 'LOGGED_OUT', statusReason: 'Logged out from phone' },
      });
      await this.emitGatewayEvent('channel.status', {
        channelId,
        organizationId,
        status: 'LOGGED_OUT',
        reason: 'Logged out from phone',
      });
      await this.emitGatewayEvent('channel.alert', {
        channelId,
        organizationId,
        severity: 'warning',
        message: 'WhatsApp linked device was logged out from the phone.',
      });
      return;
    }

    // 2. Connection replaced -> another socket opened elsewhere, do NOT reconnect
    if (statusCode === DisconnectReason.connectionReplaced) {
      await this.leaseManager.release(channelId);
      await this.prisma.channel.update({
        where: { id: channelId },
        data: { status: 'DISCONNECTED', statusReason: 'Connection replaced by another session' },
      });
      await this.emitGatewayEvent('channel.status', {
        channelId,
        organizationId,
        status: 'DISCONNECTED',
        reason: 'Connection replaced',
      });
      await this.emitGatewayEvent('channel.alert', {
        channelId,
        organizationId,
        severity: 'error',
        message: 'Linked device connection was replaced by another active session.',
      });
      return;
    }

    // 3. Forbidden / 403 / Banned -> stop all sending, never auto-retry
    if (statusCode === DisconnectReason.forbidden || statusCode === 403) {
      await this.leaseManager.release(channelId);
      await this.prisma.channel.update({
        where: { id: channelId },
        data: { status: 'BANNED', statusReason: reasonText },
      });
      await this.emitGatewayEvent('channel.status', {
        channelId,
        organizationId,
        status: 'BANNED',
        reason: reasonText,
      });
      await this.emitGatewayEvent('channel.alert', {
        channelId,
        organizationId,
        severity: 'critical',
        message: 'Linked device was banned or restricted by WhatsApp (403 Forbidden).',
      });
      return;
    }

    // 4. Transient disconnects (restartRequired, connectionLost, timedOut, etc.) -> exponential backoff 1s -> max 5m
    const attempt = (this.retryAttempts.get(channelId) || 0) + 1;
    this.retryAttempts.set(channelId, attempt);
    const delayMs = Math.min(1000 * Math.pow(2, attempt - 1), 5 * 60 * 1000);

    await this.prisma.channel.update({
      where: { id: channelId },
      data: { status: 'DISCONNECTED', statusReason: `Reconnecting (${reasonText})` },
    });
    await this.emitGatewayEvent('channel.status', {
      channelId,
      organizationId,
      status: 'DISCONNECTED',
      reason: reasonText,
    });

    const timer = setTimeout(() => {
      this.reconnectTimers.delete(channelId);
      this.connect(channelId).catch((err) =>
        this.logger.error({ channelId, err: err.message }, 'Reconnect failed'),
      );
    }, delayMs);
    this.reconnectTimers.set(channelId, timer);
  }

  async requestPairingCode(channelId: string, phone: string): Promise<string> {
    if (!this.sessions.has(channelId)) {
      await this.connect(channelId);
    }
    const sock = this.sessions.get(channelId);
    if (!sock) {
      throw new Error(`Session not available for channel ${channelId}`);
    }
    const cleanPhone = phone.replace(/\D/g, '');
    const code = await sock.requestPairingCode(cleanPhone);
    await this.emitGatewayEvent('channel.pairing_code', {
      channelId,
      code,
      phone: cleanPhone,
    });
    return code;
  }

  async sendText(channelId: string, toPhone: string, text: string): Promise<{ waMessageId?: string }> {
    // Layer 3 policy check inside gateway
    await this.policy.assertCanSend(channelId, toPhone);

    const sock = this.sessions.get(channelId);
    if (!sock) {
      throw new Error(`Channel ${channelId} socket is not connected`);
    }

    const cleanPhone = toPhone.replace(/\D/g, '');
    const jid = `${cleanPhone}@s.whatsapp.net`;
    const sent = await sock.sendMessage(jid, { text });
    if (sent?.key?.id) {
      if (this.sentMessageCache.size > 500) this.sentMessageCache.clear();
      this.sentMessageCache.set(sent.key.id, { conversation: text });
    }
    return { waMessageId: sent?.key?.id ?? undefined };
  }

  async sendMedia(
    channelId: string,
    toPhone: string,
    mediaType: 'image' | 'video' | 'document' | 'audio',
    mediaUrl: string,
    caption?: string,
  ): Promise<{ waMessageId?: string }> {
    await this.policy.assertCanSend(channelId, toPhone);

    const sock = this.sessions.get(channelId);
    if (!sock) {
      throw new Error(`Channel ${channelId} socket is not connected`);
    }

    const cleanPhone = toPhone.replace(/\D/g, '');
    const jid = `${cleanPhone}@s.whatsapp.net`;
    const payload: any =
      mediaType === 'audio'
        ? { audio: { url: mediaUrl }, ptt: false }
        : { [mediaType]: { url: mediaUrl }, caption };

    const sent = await sock.sendMessage(jid, payload);
    return { waMessageId: sent?.key?.id ?? undefined };
  }

  async logout(channelId: string): Promise<void> {
    this.intentionallyClosing.add(channelId);
    const timer = this.reconnectTimers.get(channelId);
    if (timer) {
      clearTimeout(timer);
      this.reconnectTimers.delete(channelId);
    }

    const sock = this.sessions.get(channelId);
    if (sock) {
      await sock.logout().catch(() => {});
      this.sessions.delete(channelId);
    }

    await this.prisma.linkedDeviceSession
      .delete({ where: { channelId } })
      .catch(() => {});
    await this.leaseManager.release(channelId);

    const channel = await this.prisma.channel.update({
      where: { id: channelId },
      data: { status: 'LOGGED_OUT', statusReason: 'Logged out by user' },
    });

    await this.emitGatewayEvent('channel.status', {
      channelId,
      organizationId: channel.organizationId,
      status: 'LOGGED_OUT',
    });
  }

  async shutdown(): Promise<void> {
    for (const timer of this.reconnectTimers.values()) {
      clearTimeout(timer);
    }
    this.reconnectTimers.clear();

    for (const [channelId, sock] of this.sessions.entries()) {
      this.intentionallyClosing.add(channelId);
      try {
        sock.end(undefined);
      } catch {
        // ignore close errors during shutdown
      }
    }
    this.sessions.clear();
    await this.leaseManager.releaseAll();
  }
}
