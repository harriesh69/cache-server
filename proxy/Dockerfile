FROM golang:1.22-alpine AS build
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /cacheproxy ./cmd/cacheproxy

# Static binary on an empty image: no shell, no package manager, ~5 MB.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /cacheproxy /cacheproxy
EXPOSE 7000 9100
ENTRYPOINT ["/cacheproxy"]
