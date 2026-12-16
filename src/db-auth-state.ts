import { PrismaClient } from '@prisma/client';
import {
  AuthenticationCreds,
  AuthenticationState,
  BufferJSON,
  initAuthCreds,
  SignalDataTypeMap,
} from '@whiskeysockets/baileys';
import { CryptoHelper } from './crypto';

/**
 * Custom Baileys AuthState persisted in PostgreSQL (`LinkedDeviceSession`)
 * with AES-256-GCM encryption at rest. No session files on disk.
 */

export async function useDbAuthState(
  prisma: PrismaClient,
  crypto: CryptoHelper,
  channelId: string,
): Promise<{
  state: AuthenticationState;
  saveCreds: () => Promise<void>;
  clearSession: () => Promise<void>;
}> {
  const existing = await prisma.linkedDeviceSession.findUnique({
    where: { channelId },
  });

  let creds: AuthenticationCreds;
  let keysMap: Record<string, string> = {};

  if (existing) {
    creds = JSON.parse(crypto.decrypt(existing.credsEnc), BufferJSON.reviver);
    keysMap = (existing.keysEnc as Record<string, string>) || {};
  } else {
    creds = initAuthCreds();
  }

  let persistChain: Promise<void> = Promise.resolve();
  const persist = () => {
    persistChain = persistChain
      .catch(() => { })
      .then(async () => {
        const credsEnc = crypto.encrypt(JSON.stringify(creds, BufferJSON.replacer));
        await prisma.linkedDeviceSession.upsert({
          where: { channelId },
          update: { credsEnc, keysEnc: keysMap },
          create: { channelId, credsEnc, keysEnc: keysMap },
        });
      });
    return persistChain;
  };

  const state: AuthenticationState = {
    creds,
    keys: {
      get: async <T extends keyof SignalDataTypeMap>(
        type: T,
        ids: string[],
      ): Promise<{ [id: string]: SignalDataTypeMap[T] }> => {
        const result: { [id: string]: SignalDataTypeMap[T] } = {};
        for (const id of ids) {
          const composite = `${type}:${id}`;
          const encVal = keysMap[composite];
          if (encVal) {
            result[id] = JSON.parse(crypto.decrypt(encVal), BufferJSON.reviver);
          }
        }
        return result;
      },
      set: async (data: any) => {
        for (const category of Object.keys(data)) {
          const categoryData = data[category];
          for (const id of Object.keys(categoryData)) {
            const value = categoryData[id];
            const composite = `${category}:${id}`;
            if (value === null || value === undefined) {
              delete keysMap[composite];
            } else {
              keysMap[composite] = crypto.encrypt(
                JSON.stringify(value, BufferJSON.replacer),
              );
            }
          }
        }
        await persist();
      },
    },
  };

  return {
    state,
    saveCreds: persist,
    clearSession: async () => {
      keysMap = {};
      await prisma.linkedDeviceSession
        .delete({ where: { channelId } })
        .catch(() => { });
    },
  };
}
