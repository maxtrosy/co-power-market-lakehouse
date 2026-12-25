FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PATH="/app/.venv/bin:$PATH"
WORKDIR /app
RUN pip install --no-cache-dir uv==0.13.13
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --locked --no-cache --no-install-project --extra streaming --extra dbt
COPY src ./src
COPY orchestration ./orchestration
COPY app ./app
COPY dbt ./dbt
RUN uv sync --locked --no-cache --extra streaming --extra dbt
CMD ["dagster", "dev", "-m", "orchestration.definitions"]
