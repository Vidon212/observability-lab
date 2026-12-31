FROM golang:1.27.5-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY main.go engine.go sink.go planning.go ./
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/lab .

FROM scratch
COPY --from=build /out/lab /lab
USER 65532:65532
ENTRYPOINT ["/lab"]
