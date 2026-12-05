FROM python:3.12-slim
COPY dist/*.whl /tmp/
RUN pip install --no-cache-dir /tmp/*.whl
WORKDIR /app
COPY tests/kind/app.py /app/app.py
