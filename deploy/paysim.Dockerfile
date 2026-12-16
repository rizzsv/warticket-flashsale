# Payment gateway simulator (W3-03). Build context: repository root.
FROM golang:1.26.8-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd/paysim ./cmd/paysim
COPY internal ./internal
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/paysim ./cmd/paysim

# No shell in the runtime image; the compose health check runs `paysim -healthcheck`.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/paysim /paysim
EXPOSE 8090
USER nonroot:nonroot
ENTRYPOINT ["/paysim"]
