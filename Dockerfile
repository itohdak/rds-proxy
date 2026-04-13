FROM golang:1.23.6 AS builder

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags "-s -w" -o /out/rdsproxy-lab ./cmd/rdsproxy-lab

FROM public.ecr.aws/docker/library/alpine:3.21

RUN addgroup -S app && adduser -S -G app app
WORKDIR /app
COPY --from=builder /out/rdsproxy-lab /usr/local/bin/rdsproxy-lab
USER app
EXPOSE 8080
ENTRYPOINT ["rdsproxy-lab"]
