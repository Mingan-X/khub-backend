FROM python:3.12-slim-bookworm@sha256:44cf1793efa7c7a476bb0f2cff81443f4a072c90c1cb127e2924933daa3e8c64 AS source
ADD --checksum=sha256:cf160eeb5f5617b021fc4729c54e5ca12ca6eb7183707ca3d33f22f0a95153d7 https://codeload.github.com/mem0ai/mem0/tar.gz/cae3d8cda89437863e047a311688d7f44cceef60 /tmp/mem0.tar.gz
RUN mkdir /source && tar -xzf /tmp/mem0.tar.gz -C /source --strip-components=1

FROM python:3.12-slim-bookworm@sha256:44cf1793efa7c7a476bb0f2cff81443f4a072c90c1cb127e2924933daa3e8c64 AS api
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 MEM0_TELEMETRY=false
WORKDIR /app
COPY requirements.lock ./requirements.lock
RUN pip install --no-cache-dir --require-hashes -r requirements.lock
COPY --from=source /source/server /app
COPY mem0_entrypoint.py /app/khub_entrypoint.py
RUN useradd -u 10001 -m appuser && mkdir -p /app/history && chown appuser:appuser /app/history
USER appuser
EXPOSE 8000
CMD ["python", "khub_entrypoint.py"]

FROM node:22-alpine@sha256:1314fb30ec37592d5845e5a160d522c0e680972aa534549940b8d73bde88481a AS ui-build
WORKDIR /app
ENV NEXT_TELEMETRY_DISABLED=1 NODE_OPTIONS=--max-old-space-size=1536
COPY --from=source /source/server/dashboard /app
RUN corepack enable && corepack prepare pnpm@10.34.2 --activate && pnpm install --frozen-lockfile
ENV NEXT_PUBLIC_API_URL=NEXT_PUBLIC_API_URL NEXT_PUBLIC_INSTANCE_NAME=NEXT_PUBLIC_INSTANCE_NAME
RUN pnpm build

FROM node:22-alpine@sha256:1314fb30ec37592d5845e5a160d522c0e680972aa534549940b8d73bde88481a AS dashboard
WORKDIR /app
ENV NODE_ENV=production NEXT_TELEMETRY_DISABLED=1 PORT=3000 HOSTNAME=0.0.0.0
COPY --from=ui-build --chown=node:node /app/public ./public
COPY --from=ui-build --chown=node:node /app/.next/standalone ./
COPY --from=ui-build --chown=node:node /app/.next/static ./.next/static
COPY --from=source --chmod=755 /source/server/dashboard/entrypoint.sh /entrypoint.sh
USER node
EXPOSE 3000
ENTRYPOINT ["/entrypoint.sh"]
CMD ["node", "server.js"]
