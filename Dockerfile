# Build stage
FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o /out/inference_router ./cmd/inference_router

# Runtime stage
FROM alpine:3.20
RUN addgroup -S router && adduser -S router -G router
WORKDIR /app
COPY --from=build /out/inference_router /usr/local/bin/inference_router
USER router
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/inference_router"]
CMD ["-config", "/app/config.yaml"]