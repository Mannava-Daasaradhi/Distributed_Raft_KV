# Build the node binary, ship it on a tiny static base.
FROM golang:1.26 AS build
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /raftkvd ./cmd/raftkvd

FROM gcr.io/distroless/static-debian12
COPY --from=build /raftkvd /raftkvd
EXPOSE 8000 9000
ENTRYPOINT ["/raftkvd"]
