# syntax=docker/dockerfile:1
# Сборка: Go 1.26 (go.mod и зависимости требуют >= 1.26). Слой зависимостей отдельно, чтобы правка кода его не сбрасывала.
FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/hl-analytics .

# Рантайм: distroless static — только сертификаты и tzdata, без shell; пользователь nonroot.
# UID числом: по имени пользователя kubelet не может проверить runAsNonRoot и падает с CreateContainerConfigError.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/hl-analytics /hl-analytics
# 6060 — pprof, слушает 127.0.0.1 пода: порт указан только для port-forward.
EXPOSE 8080 6060
USER 65532:65532
ENTRYPOINT ["/hl-analytics"]
