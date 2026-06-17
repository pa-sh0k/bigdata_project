FROM python:3.11-slim

COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

WORKDIR /app
RUN uv pip install --system kafka-python==2.0.2
COPY generator.py .

CMD ["python", "-u", "generator.py"]
