FROM golang:1.27.5-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY main.go ./
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/lab .

FROM scratch
COPY --from=build /out/lab /lab
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/lab"]
