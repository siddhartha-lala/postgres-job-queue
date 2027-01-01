FROM node:24-slim AS client
WORKDIR /client
COPY apps/inspector/package*.json ./
RUN npm ci --no-audit --no-fund
COPY apps/inspector/ ./
RUN npm run build

FROM python:3.14-slim
WORKDIR /app
RUN pip install --no-cache-dir uv==0.12.23
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --extra web --no-dev --no-install-project
COPY src/ src/
COPY apps/ apps/
RUN uv sync --locked --extra web --no-dev
COPY --from=client /client/dist apps/inspector/dist
ENV PATH="/app/.venv/bin:$PATH" PYTHONPATH=/app PYTHONUNBUFFERED=1
USER 65534:65534
