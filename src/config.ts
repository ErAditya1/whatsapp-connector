import * as dotenv from 'dotenv';
import * as path from 'path';
import * as os from 'os';

dotenv.config({ path: path.resolve(__dirname, '../../api/.env') });
dotenv.config();

if (process.env.NODE_ENV === 'production' && (process.env.ENCRYPTION_KEY || '').length < 32) {
  // Sessions are encrypted with this key; a default key in production would expose every linked phone.
  throw new Error('ENCRYPTION_KEY (32+ chars, same as the api) is required in production');
}

export const config = {
  workerId: process.env.WORKER_ID || `${os.hostname()}-${process.pid}`,
  redisHost: process.env.REDIS_HOST || 'localhost',
  redisPort: Number(process.env.REDIS_PORT || 6379),
  encryptionKey:
    process.env.ENCRYPTION_KEY || 'wautomator-default-32-byte-secret-key-12345',
  databaseUrl: process.env.DATABASE_URL,
  inboundQueueName: 'inbound_queue',
  linkedOutboundQueueName: 'linked_outbound_queue',
  linkedControlQueueName: 'linked_control_queue',
  gatewayEventsStream: 'gateway_events',
  leaseTtlMs: 30_000,
  leaseRenewMs: 10_000,
  rateLimitPerMinute: Number(process.env.LINKED_RATE_LIMIT_MIN || 20),
  rateLimitPerDay: Number(process.env.LINKED_RATE_LIMIT_DAY || 600),
  /** Team alerts outside the 24h window, per verified recipient per day. */
  /** INBOUND_MEDIA_ENABLED=false (shared api/.env): do not download files customers send. */
  inboundMediaEnabled: String(process.env.INBOUND_MEDIA_ENABLED ?? 'true').trim().toLowerCase() !== 'false',
  alertsPerRecipientPerDay: Number(process.env.LINKED_ALERTS_PER_RECIPIENT_DAY || 30),
};
