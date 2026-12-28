FROM node:22-bookworm-slim

RUN apt-get update \
    && apt-get install -y ffmpeg ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

RUN npm install --no-save express ws

COPY server.js /app/server.js

ENV NODE_ENV=production
ENV PORT=10000

EXPOSE 10000

CMD ["node", "server.js"]
