# Multi-stage build для оптимизации размера образа
# Используем Debian-based образ (glibc), т.к. Temporal не поддерживает musl/alpine
FROM node:20-bullseye-slim AS builder

WORKDIR /app

# Копируем package files для кэширования зависимостей
COPY package*.json ./
COPY tsconfig.json ./

# Устанавливаем все зависимости (включая dev для сборки)
RUN npm ci

# Копируем исходный код
COPY src ./src
COPY schemas ./schemas
COPY queries ./queries

# Собираем проект
RUN npm run build

# Production stage
FROM node:20-bullseye-slim

WORKDIR /app

# Копируем только production зависимости
COPY package*.json ./
RUN npm ci --omit=dev

# Копируем собранное приложение из builder stage
COPY --from=builder /app/dist ./dist
COPY --from=builder /app/schemas ./schemas
COPY --from=builder /app/queries ./queries

# Настраиваем права для стандартного пользователя образа (node)
RUN chown -R node:node /app
USER node

# По умолчанию запускаем worker, но можно переопределить через command
CMD ["node", "dist/worker.js"]
