# syntax=docker/dockerfile:1
FROM golang:1.26.10-alpine AS build
WORKDIR /src
ENV CGO_ENABLED=0 GOTOOLCHAIN=local
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
RUN go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /out/payment-processor ./cmd/payment-processor

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/payment-processor /payment-processor
COPY LICENSE /LICENSE
USER nonroot:nonroot
# 8080: public listener (POST /webhook only); 8081: private listener.
EXPOSE 8080 8081
ENTRYPOINT ["/payment-processor"]
CMD ["serve"]
