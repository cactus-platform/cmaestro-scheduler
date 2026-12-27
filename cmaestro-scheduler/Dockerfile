# syntax=docker/dockerfile:1
# Build from this directory: docker build -t cmaestro-scheduler .
FROM golang:1.26.3 AS build
ENV CGO_ENABLED=0
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN go build -trimpath -ldflags="-s -w" -o /out/scheduler ./cmd/scheduler

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /out/scheduler /scheduler
USER 10001:10001
ENV PORT=8081
EXPOSE 8081
ENTRYPOINT ["/scheduler"]
