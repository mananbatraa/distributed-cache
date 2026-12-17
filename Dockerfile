# syntax=docker/dockerfile:1
FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/dcache ./cmd/dcache-bench

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/dcache /out/dcache-bench /usr/local/bin/
EXPOSE 6379 9121
USER nonroot:nonroot
HEALTHCHECK --interval=5s --timeout=3s --retries=5 CMD ["/usr/local/bin/dcache", "healthcheck"]
ENTRYPOINT ["/usr/local/bin/dcache"]
