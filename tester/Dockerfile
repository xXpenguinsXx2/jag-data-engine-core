# Build stage: compile all dependencies
FROM python:3.11-alpine AS builder

WORKDIR /build

RUN apk add --no-cache \
    gcc \
    g++ \
    musl-dev \
    linux-headers \
    && pip install --upgrade pip setuptools

COPY data-engine /build/engine
COPY tester/requirements.txt .

WORKDIR /build/engine
RUN pip install --user --no-cache-dir .

WORKDIR /build
RUN pip install --user --no-cache-dir -r requirements.txt

# Runtime stage: minimal final image
FROM python:3.11-alpine

WORKDIR /app

RUN apk add --no-cache libstdc++ && pip install --upgrade pip

COPY --from=builder /root/.local /root/.local
COPY data-engine /engine
COPY tester .

ENV PATH=/root/.local/bin:$PATH \
    PYTHONPATH=/engine:/root/.local/lib/python3.11/site-packages

EXPOSE 8501

CMD ["streamlit", "run", "app.py", "--server.port=8501", "--server.address=0.0.0.0"]
