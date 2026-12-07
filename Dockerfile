# syntax=docker/dockerfile:1

FROM golang:1.26.11@sha256:dd1390438221f8eeb6ac8d2c298a22a55a7212a09d2e66bee100f6103e036d62 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd/one-autoscaler-provider/ cmd/one-autoscaler-provider/
COPY internal/ internal/
COPY proto/ proto/
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /one-autoscaler-provider ./cmd/one-autoscaler-provider

FROM gcr.io/distroless/static:nonroot
LABEL org.opencontainers.image.source="https://github.com/alekc/one-autoscaler-provider" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.title="one-autoscaler-provider"
COPY --from=build /one-autoscaler-provider /one-autoscaler-provider
USER 65532:65532
EXPOSE 8086 8080
ENTRYPOINT ["/one-autoscaler-provider"]
