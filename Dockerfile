FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd/ cmd/
COPY internal/ internal/
RUN CGO_ENABLED=0 go build -trimpath -o /out/ ./cmd/api ./cmd/worker ./cmd/exercise

FROM alpine:3.23
COPY --from=build /out/ /usr/local/bin/
USER 65534:65534
CMD ["api"]
