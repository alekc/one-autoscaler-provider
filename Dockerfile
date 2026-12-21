# syntax=docker/dockerfile:1

FROM golang:1.26.12@sha256:32e4116251cf38ec753a68834050bf4c973d3fd6678ffc02a0d932d1bcd4b0f3 AS build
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
