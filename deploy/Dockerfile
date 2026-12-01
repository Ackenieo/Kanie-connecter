FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/meshd ./cmd/meshd
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/meshctl ./cmd/meshctl

FROM alpine:3.20
RUN apk add --no-cache git git-daemon ca-certificates && \
    git config --system pack.windowMemory 64m && \
    git config --system pack.threads 1 && \
    git config --system receive.denyNonFastForwards true && \
    git config --system receive.denyDeletes true
COPY --from=build /out/meshd /usr/local/bin/meshd
COPY --from=build /out/meshctl /usr/local/bin/meshctl
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/meshd"]
