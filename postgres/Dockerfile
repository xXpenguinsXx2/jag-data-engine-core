# PostgreSQL with Parquet support for testing
FROM postgres:14-bookworm

# Install build dependencies and Arrow libraries from Apache Arrow apt repository
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    gnupg \
    lsb-release \
    wget \
    build-essential \
    cmake \
    git \
    make \
    postgresql-server-dev-14 \
    pkg-config \
    python3-dev \
    python3-pip \
    libglib2.0-dev \
    libcurl4-openssl-dev \
    libssl-dev \
    uuid-dev \
    libpulse-dev \
    && rm -rf /var/lib/apt/lists/*

RUN curl -sSL https://apache.jfrog.io/artifactory/arrow/$(lsb_release --id --short | tr 'A-Z' 'a-z')/apache-arrow-apt-source-latest-$(lsb_release --codename --short).deb -o /tmp/apache-arrow-apt-source.deb \
    && apt-get update \
    && apt-get install -y --no-install-recommends /tmp/apache-arrow-apt-source.deb \
    && apt-get update \
    && apt-get install -y --no-install-recommends \
        libarrow-dev \
        libparquet-dev \
        libparquet-glib-dev \
    && rm -rf /var/lib/apt/lists/* \
    && rm -f /tmp/apache-arrow-apt-source.deb

# Install Python packages for parquet support
RUN pip install --no-cache-dir --break-system-packages \
    pyarrow \
    pandas

# Build and install parquet_s3_fdw so PostgreSQL can read parquet files locally
RUN set -eux; \
    curl -sSL https://github.com/pgspider/parquet_s3_fdw/archive/refs/tags/v1.1.1.tar.gz -o /tmp/parquet_s3_fdw.tar.gz; \
    tar -xzf /tmp/parquet_s3_fdw.tar.gz -C /tmp; \
    cd /tmp/parquet_s3_fdw-1.1.1; \
    make; \
    make install; \
    rm -rf /tmp/parquet_s3_fdw.tar.gz /tmp/parquet_s3_fdw-1.1.1

# Copy initialization scripts
COPY init-db.sh /docker-entrypoint-initdb.d/
RUN chmod +x /docker-entrypoint-initdb.d/init-db.sh

EXPOSE 5432
