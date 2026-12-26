# Build and test on Linux, then ship only the executable.
#   docker build --target test .      runs the whole test suite
#   docker build -t fluxmq .          produces the runtime image
FROM alpine:3.22 AS build
RUN apk add --no-cache cmake g++ make python3
WORKDIR /fluxmq
COPY . .
RUN cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DFLUXMQ_BENCHMARKS=ON \
    -DCMAKE_COMPILE_WARNING_AS_ERROR=ON && cmake --build build -j4

FROM build AS test
RUN ctest --test-dir build --output-on-failure

FROM alpine:3.22
RUN apk add --no-cache libstdc++ && adduser -D fluxmq && install -d -o fluxmq /data
COPY --from=build /fluxmq/build/fluxmq /usr/local/bin/fluxmq
USER fluxmq
VOLUME /data
ENTRYPOINT ["fluxmq"]
CMD ["serve", "9000", "--data-dir", "/data"]
