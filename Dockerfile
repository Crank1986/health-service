#образ с компилятором Go
FROM golang:1.26.1-alpine AS builder
WORKDIR /build

COPY go.mod go.sum ./
RUN go mod download

COPY *.go ./
COPY internal ./internal
COPY cmd ./cmd

# По умолчанию собираем сервис пользователей из корня проекта
ARG GO_PACKAGE=.
RUN CGO_ENABLED=0 go build -o /build/server "$GO_PACKAGE"

#Собираем новый образ, чистый без Go компилятора
FROM alpine:latest

##Добавляем непривелигированного пользователя
RUN addgroup -g 1001 -S appuser && adduser -u 1001 -S appuser -G appuser

WORKDIR /app
COPY --from=builder /build/server ./server

USER appuser

ARG HTTP_PORT=8000

EXPOSE ${HTTP_PORT}
CMD [ "./server" ]