# ---- build ----
FROM debian:bookworm-slim AS build
RUN apt-get update && apt-get install -y --no-install-recommends g++ make \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY Makefile ./
COPY include ./include
COPY src ./src
RUN make -j"$(nproc)"

# ---- runtime: only the binary, running as a non-root user ----
FROM debian:bookworm-slim
RUN useradd --system --uid 10001 cache && mkdir /data && chown cache /data
COPY --from=build /src/my_redis_server /usr/local/bin/my_redis_server
USER cache
WORKDIR /data
EXPOSE 6379
VOLUME /data
ENTRYPOINT ["my_redis_server", "--dump", "/data/dump.my_rdb"]
CMD ["--port", "6379", "--capacity", "1000000", "--policy", "lru"]
