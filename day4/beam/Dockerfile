FROM golang:1.27.5-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY main.go ./
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/lab .
RUN addgroup -g 65532 lab && adduser -D -u 65532 -G lab lab

FROM scratch
# The SDK calls os/user.Current during initialization, before main.
COPY --from=build /etc/passwd /etc/passwd
COPY --from=build /etc/group /etc/group
COPY --from=build --chown=65532:65532 /home/lab /home/lab
COPY --from=build /out/lab /lab
USER 65532:65532
ENTRYPOINT ["/lab"]
