FROM golang:1.27.5-alpine AS build
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /server ./cmd/server && mkdir /data

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /server /server
COPY --from=build --chown=65532:65532 /data /data
USER 65532:65532
ENV HOST=0.0.0.0 PORT=8080 DB_PATH=/data/latch.sqlite TMPDIR=/data
VOLUME ["/data"]
EXPOSE 8080
ENTRYPOINT ["/server"]
