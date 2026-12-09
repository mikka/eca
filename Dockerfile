# syntax=docker/dockerfile:1

ARG GO_VERSION=1.27

FROM golang:${GO_VERSION}-alpine AS builder
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY cmd ./cmd
COPY internal ./internal

RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/eca ./cmd/eca

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=builder /out/eca /eca

EXPOSE 8080
ENV ECA_ADDR=":8080" \
    ECA_DATA_PATH="/data/maildir"

USER nonroot:nonroot
ENTRYPOINT ["/eca"]
