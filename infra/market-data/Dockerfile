FROM node:24-alpine3.22 AS build
WORKDIR /app
COPY package.json package-lock.json tsconfig.base.json ./
COPY services/market-data/package.json services/market-data/
RUN npm ci --workspace services/market-data --include-workspace-root --include=dev
COPY services/market-data/src services/market-data/src
COPY services/market-data/tsconfig.build.json services/market-data/
RUN npm run build --workspace services/market-data
RUN npm prune --omit=dev

FROM node:24-alpine3.22
RUN apk add --no-cache postgresql17-client flock
ENV NODE_ENV=production
WORKDIR /app
COPY --from=build /app /app
COPY scripts/postgres-backup.mjs /app/scripts/postgres-backup.mjs
COPY infra/container/service-entrypoint.sh /usr/local/bin/service-entrypoint
RUN chmod 0555 /usr/local/bin/service-entrypoint /app/scripts/postgres-backup.mjs
WORKDIR /app/services/market-data
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/service-entrypoint"]
CMD ["node", "dist/index.js"]
