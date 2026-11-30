# Build from the whatsapp-api root so the shared Prisma schema is available:
#   docker build -f gateway/Dockerfile -t wautomator-gateway .
FROM node:20-alpine AS builder
WORKDIR /app/gateway
COPY api/prisma/schema.prisma /app/api/prisma/schema.prisma
COPY gateway/package*.json ./
COPY gateway/scripts ./scripts
# postinstall copies the schema and generates this service's Prisma client
RUN npm ci
COPY gateway/tsconfig.json ./
COPY gateway/src ./src
RUN npm run build && npm prune --omit=dev --ignore-scripts

FROM node:20-alpine
WORKDIR /app
ENV NODE_ENV=production
COPY --from=builder /app/gateway/package*.json ./
COPY --from=builder /app/gateway/node_modules ./node_modules
COPY --from=builder /app/gateway/dist ./dist
CMD ["node", "dist/index.js"]
