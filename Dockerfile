FROM golang:1.22 AS builder
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o /ekspose .

FROM alpine
COPY --from=builder /ekspose /usr/local/bin/ekspose
ENTRYPOINT ["/usr/local/bin/ekspose"]