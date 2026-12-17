FROM golang:1.23-alpine AS builder
WORKDIR /app
COPY go.mod ./
COPY main.go index.html ./
RUN go mod tidy && CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -ldflags="-s -w" -o orchid-server .

FROM alpine:3.20
RUN apk add --no-cache tzdata
ENV TZ=Asia/Ho_Chi_Minh
WORKDIR /app
COPY --from=builder /app/orchid-server .
VOLUME ["/data"]
EXPOSE 1883 8080
CMD ["./orchid-server"]
