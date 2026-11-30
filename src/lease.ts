import Redis from 'ioredis';
import { config } from './config';

export class RedisLeaseManager {
  private readonly timers = new Map<string, NodeJS.Timeout>();

  constructor(
    private readonly redis: Redis,
    private readonly workerId: string = config.workerId,
  ) {}

  private key(channelId: string) {
    return `lease:channel:${channelId}`;
  }

  async acquire(channelId: string): Promise<boolean> {
    const res = await this.redis.set(
      this.key(channelId),
      this.workerId,
      'PX',
      config.leaseTtlMs,
      'NX',
    );
    if (res === 'OK') {
      this.startRenewal(channelId);
      return true;
    }
    // Check if we already own it
    const current = await this.redis.get(this.key(channelId));
    if (current === this.workerId) {
      await this.renew(channelId);
      this.startRenewal(channelId);
      return true;
    }
    return false;
  }

  async renew(channelId: string): Promise<boolean> {
    const script = `
      if redis.call("get", KEYS[1]) == ARGV[1] then
        return redis.call("pexpire", KEYS[1], ARGV[2])
      else
        return 0
      end
    `;
    const res = await this.redis.eval(
      script,
      1,
      this.key(channelId),
      this.workerId,
      config.leaseTtlMs,
    );
    return res === 1;
  }

  private startRenewal(channelId: string) {
    this.stopRenewal(channelId);
    const timer = setInterval(() => {
      this.renew(channelId).catch(() => {});
    }, config.leaseRenewMs);
    this.timers.set(channelId, timer);
  }

  private stopRenewal(channelId: string) {
    const existing = this.timers.get(channelId);
    if (existing) {
      clearInterval(existing);
      this.timers.delete(channelId);
    }
  }

  async release(channelId: string): Promise<void> {
    this.stopRenewal(channelId);
    const script = `
      if redis.call("get", KEYS[1]) == ARGV[1] then
        return redis.call("del", KEYS[1])
      else
        return 0
      end
    `;
    await this.redis.eval(script, 1, this.key(channelId), this.workerId);
  }

  async releaseAll(): Promise<void> {
    const channelIds = Array.from(this.timers.keys());
    await Promise.all(channelIds.map((id) => this.release(id)));
  }
}
