FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/db-gateway ./cmd/db-gateway

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/db-gateway /usr/local/bin/db-gateway
EXPOSE 5432 6432 9092 8089
ENTRYPOINT ["/usr/local/bin/db-gateway"]
