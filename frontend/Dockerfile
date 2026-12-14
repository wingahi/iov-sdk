# 控制台镜像：多阶段构建，构建产物交给 Nginx 托管，运行时镜像不含 Node 与源码。
# 构建：docker build --build-arg VITE_API_BASE= -t iov-sdk-frontend:local frontend

# ---------- 构建阶段：安装依赖并产出静态资源 ----------
FROM node:22-alpine AS build

WORKDIR /app

# 默认使用国内镜像，可通过 --build-arg NPM_REGISTRY=https://registry.npmjs.org 切换
ARG NPM_REGISTRY=https://registry.npmmirror.com
# 留空表示与前端同源（由 Nginx 反代 /v1 等端点），生产推荐留空
ARG VITE_API_BASE=

ENV VITE_API_BASE=${VITE_API_BASE}

COPY package.json package-lock.json ./
RUN npm ci --no-audit --no-fund --registry=${NPM_REGISTRY}

COPY . .
RUN npm run build

# ---------- 运行阶段：Nginx 托管 dist 并同源反代后端 ----------
FROM nginx:1.27-alpine AS runtime

COPY deploy/nginx.conf /etc/nginx/conf.d/default.conf
COPY --from=build /app/dist /usr/share/nginx/html

EXPOSE 80
