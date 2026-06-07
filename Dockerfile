# Build stage
FROM mcr.microsoft.com/devcontainers/cpp:ubuntu-22.04 AS builder

# Install vcpkg dependencies (some libs need build tools)
RUN apt-get update && apt-get install -y \
    pkg-config \
    libtool \
    autoconf \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Clone vcpkg if not already present or use a pre-installed one
ENV VCPKG_ROOT=/opt/vcpkg
RUN git clone https://github.com/microsoft/vcpkg.git $VCPKG_ROOT && \
    $VCPKG_ROOT/bootstrap-vcpkg.sh

COPY vcpkg.json .
RUN $VCPKG_ROOT/vcpkg install

COPY . .

RUN cmake -B build -S . \
    -DCMAKE_TOOLCHAIN_FILE=$VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake \
    -DCMAKE_BUILD_TYPE=Release

RUN cmake --build build

# Runtime stage
FROM ubuntu:22.04

RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y \
    libssl-dev \
    ffmpeg \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY --from=builder /app/build/transcoder .

ENTRYPOINT ["./transcoder"]
