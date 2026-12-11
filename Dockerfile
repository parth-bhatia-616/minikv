FROM ubuntu:24.04 AS build
RUN apt-get update && apt-get install -y --no-install-recommends g++ cmake make && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY CMakeLists.txt ./
COPY src ./src
COPY tests ./tests
COPY bench ./bench
RUN cmake -S . -B build -DCMAKE_BUILD_TYPE=Release && cmake --build build --target minikv -j2

FROM ubuntu:24.04
RUN useradd -m app && mkdir /data && chown app /data
COPY --from=build /src/build/minikv /usr/local/bin/minikv
USER app
EXPOSE 6380
# The password comes from the MINIKV_PASSWORD environment variable (set it as a secret on the host).
CMD ["minikv","--host","0.0.0.0","--port","6380","--aof","/data/minikv.aof","--fsync","everysec","--max-keys","100000","--max-value-bytes","1048576","--max-clients","200","--disable-commands","FLUSHALL,KEYS,REWRITEAOF"]
