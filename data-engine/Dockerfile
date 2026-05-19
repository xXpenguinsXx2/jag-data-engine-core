# Build stage: compile dependencies with build tools
FROM python:3.11-alpine AS builder

WORKDIR /install

RUN apk add --no-cache \
    gcc \
    g++ \
    musl-dev \
    linux-headers \
    && pip install --upgrade pip setuptools

COPY requirements.txt .
RUN pip install --user --no-cache-dir -r requirements.txt

# Runtime stage: minimal final image
FROM python:3.11-alpine

WORKDIR /engine

RUN apk add --no-cache libstdc++ && pip install --upgrade pip

COPY --from=builder /root/.local /root/.local
COPY . .

ENV PATH=/root/.local/bin:$PATH \
    PYTHONPATH=/engine:$PYTHONPATH

CMD ["sleep", "infinity"]
