# IOV-SDK 平台核心镜像（Python 3.11，对应《04》技术约束：平台核心不引入 JVM）
FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

# 依赖均提供 cp311 manylinux wheel，无需本地编译工具链
COPY pyproject.toml ./
COPY src ./src
RUN pip install --no-cache-dir --retries 10 --timeout 60 \
    -i https://mirrors.cloud.tencent.com/pypi/simple \
    --trusted-host mirrors.cloud.tencent.com .

COPY migrations ./migrations
COPY deploy ./deploy

EXPOSE 8080 9090

CMD ["iov-api"]
