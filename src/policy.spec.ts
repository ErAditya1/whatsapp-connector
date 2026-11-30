import { GatewayPolicy } from './policy';

describe('GatewayPolicy', () => {
  let redis: any;
  let prisma: any;
  let policy: GatewayPolicy;

  beforeEach(() => {
    redis = {
      incr: jest.fn().mockResolvedValue(1),
      expire: jest.fn().mockResolvedValue(1),
    };
    prisma = {
      channel: {
        findUnique: jest.fn().mockResolvedValue({
          id: 'ch-linked-1',
          organizationId: 'org-1',
          type: 'LINKED_DEVICE',
          status: 'CONNECTED',
        }),
      },
      contact: {
        findFirst: jest.fn().mockResolvedValue({
          id: 'ct-1',
          isOptedOut: false,
          lastInboundAt: new Date(Date.now() - 1000 * 60 * 30), // 30m ago
        }),
      },
    };
    policy = new GatewayPolicy(redis, prisma);
  });

  it('allows reactive reply within 24h window', async () => {
    await expect(policy.assertCanSend('ch-linked-1', '919999999999')).resolves.toBeUndefined();
  });

  it('blocks first-contact / cold outreach when contact has no lastInboundAt', async () => {
    prisma.contact.findFirst.mockResolvedValue(null);
    await expect(policy.assertCanSend('ch-linked-1', '919999999999')).rejects.toThrow(
      /First-contact \/ cold outreach is blocked/,
    );
  });

  it('blocks reply when 24h reactive window has expired', async () => {
    prisma.contact.findFirst.mockResolvedValue({
      id: 'ct-1',
      isOptedOut: false,
      lastInboundAt: new Date(Date.now() - 25 * 60 * 60 * 1000),
    });
    await expect(policy.assertCanSend('ch-linked-1', '919999999999')).rejects.toThrow(
      /24h reactive window expired/,
    );
  });

  it('blocks opted-out contacts', async () => {
    prisma.contact.findFirst.mockResolvedValue({
      id: 'ct-1',
      isOptedOut: true,
      lastInboundAt: new Date(),
    });
    await expect(policy.assertCanSend('ch-linked-1', '919999999999')).rejects.toThrow(
      /opted out/,
    );
  });

  it('blocks when minute rate limit is exceeded', async () => {
    redis.incr.mockResolvedValue(21);
    await expect(policy.assertCanSend('ch-linked-1', '919999999999')).rejects.toThrow(
      /minute rate limit/,
    );
  });

  it('blocks BANNED channels', async () => {
    prisma.channel.findUnique.mockResolvedValue({
      id: 'ch-linked-1',
      organizationId: 'org-1',
      type: 'LINKED_DEVICE',
      status: 'BANNED',
    });
    await expect(policy.assertCanSend('ch-linked-1', '919999999999')).rejects.toThrow(
      /Channel status is BANNED/,
    );
  });
});
