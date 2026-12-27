FROM node:24-alpine AS build
WORKDIR /srv
COPY package*.json ./
RUN npm ci
COPY tsconfig.json ./
COPY src src
COPY sdk sdk
RUN npm run build && npm prune --omit=dev
FROM node:24-alpine
WORKDIR /srv
COPY --from=build /srv /srv
USER node
CMD ["node","dist/src/server.js"]
