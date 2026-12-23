FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /out/ ./cmd/stepwell ./examples/loan/cmd/loan

FROM alpine:3.23
COPY --from=build /out/ /usr/local/bin/
USER nobody
