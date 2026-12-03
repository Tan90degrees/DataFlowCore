FROM golang:1.25.6-bookworm AS build
ARG TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=1 go build -trimpath -ldflags='-s -w' -o /out/dataflow ./cmd/dataflow
COPY scripts/fetch-pdfium.sh /tmp/fetch-pdfium.sh
RUN sh /tmp/fetch-pdfium.sh /pdfium "$TARGETARCH"

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libgcc-s1 \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /dataflow && chown 10001:10001 /dataflow
COPY --from=build /out/dataflow /usr/local/bin/dataflow
COPY --from=build /pdfium/lib/libpdfium.so /usr/local/lib/libpdfium.so
COPY --from=build /pdfium/LICENSE /usr/share/doc/pdfium/LICENSE
ENV DATAFLOW_DATA_ROOT=/dataflow \
    DATAFLOW_PDFIUM_LIBRARY=/usr/local/lib/libpdfium.so
USER 10001:10001
EXPOSE 8080 8082
ENTRYPOINT ["dataflow"]
CMD ["control", "--host", "0.0.0.0", "--data-root", "/dataflow"]
