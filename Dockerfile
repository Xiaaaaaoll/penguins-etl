# Palmer Penguins ETL pipeline image
FROM python:3.12-slim

# uv installs the exact versions pinned in uv.lock
COPY --from=ghcr.io/astral-sh/uv:0.12 /uv /usr/local/bin/uv

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    PYTHONUNBUFFERED=1 \
    PATH="/app/.venv/bin:$PATH"

WORKDIR /app

# Install dependencies first so this layer is cached between code changes
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-install-project

# Project code, sample data and tests
COPY src ./src
COPY data ./data
COPY tests ./tests
RUN uv sync --frozen

# Default: run the full pipeline on the bundled sample, writing to /app/output
# (mount a host folder there so results persist after the container exits).
CMD ["penguins-etl", "--input", "data/penguins.csv", "--output-dir", "output"]
