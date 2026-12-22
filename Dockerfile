FROM golang:1.23-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /tracerelay ./cmd/tracerelay

FROM alpine:3.21
RUN apk add --no-cache ca-certificates
WORKDIR /app
COPY --from=build /tracerelay /usr/local/bin/tracerelay
COPY web ./web
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["tracerelay"]
