FROM golang:1.27.5-bookworm AS build
WORKDIR /src/loom
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags='-s -w' -o /out/loom ./cmd/loom
RUN mkdir -p /out/loom-data && chown 65532:65532 /out/loom-data && chmod 0700 /out/loom-data && touch /out/loom-data/.keep && chown 65532:65532 /out/loom-data/.keep

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/loom /loom
COPY --from=build --chown=65532:65532 /out/loom-data/ /var/lib/loom/
EXPOSE 8080
ENTRYPOINT ["/loom"]
