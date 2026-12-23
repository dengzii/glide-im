# ---------- 构建阶段 ----------
# --platform=$BUILDPLATFORM: 多架构构建时始终在原生平台编译，通过 Go 交叉编译产出目标架构二进制
FROM --platform=$BUILDPLATFORM golang:1.22-alpine AS builder

# 国内网络默认走 goproxy.cn，海外构建可覆盖:
#   docker build --build-arg GOPROXY=https://proxy.golang.org,direct .
ARG GOPROXY=https://goproxy.cn,direct
# buildx 多架构构建时自动注入；普通 docker build 为空，Go 自动回退到本机平台
ARG TARGETOS
ARG TARGETARCH
ENV GOPROXY=${GOPROXY} \
    CGO_ENABLED=0 \
    GOOS=${TARGETOS} \
    GOARCH=${TARGETARCH}

WORKDIR /src

# 先拷贝依赖清单，利用构建缓存
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN go build -trimpath -ldflags="-s -w" -o /out/glide-server ./cmd/glide-server

# ---------- 运行阶段 ----------
FROM alpine:3.19

RUN apk add --no-cache ca-certificates tzdata

WORKDIR /app
COPY --from=builder /out/glide-server ./glide-server
# 镜像内置默认配置；运行时可用 -v 挂载覆盖 /app/config/config.toml
COPY config/config.toml ./config/config.toml

# 8083: WebSocket  8092: RPC 管理接口  9090: Prometheus 指标
EXPOSE 8083 8092 9090

ENTRYPOINT ["/app/glide-server"]
