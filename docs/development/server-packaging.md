# AMG Linux Server 交付与运维指南

本页记录 AMG Linux Server 交付包（linux/amd64 与 linux/arm64）的架构契约、目录模型、部署方案、高可用边界以及全量冷备份与恢复规程。

## 1. 架构与定位

AMG（Agent Message Gateway）在服务器单节点场景下与 Mac App 共享完全相同的核心实现与 Broker 架构：
- **无第二 Server 实现**：完全基于统一的 `cmd/amg` CLI，利用既有的 `amg serve` 子命令拉起服务，参数 `--data-dir`、`--config`、`--web-dir` 统一管理。
- **默认 Loopback 监听**：网关默认绑定 `127.0.0.1:17890`，不默认向公网或全网卡（0.0.0.0）暴露。容器部署通过 Compose 端口映射限制在宿主机回环口。
- **不自动部署、不侵入系统**：交付包提供独立的自包含文件结构与配置文件模板，不含强制 `sudo` 命令，不擅自修改宿主机系统服务或内核参数。
- **默认无鉴权、可信网络边界**：`GET /api/v1/hello` 返回 `name`、`version`、`protocol`、`mode`（`--mode local|hub`，缺省 `local`）与可信网络说明；服务不引入全局管理密钥门禁，管理面与 App 操作依赖回环或私有网络（Tailscale / 内网）边界。非回环监听会打印启动警告。

## 2. 目录模型与职责边界

服务器运行包含三个明确的目录语义：

| 目录类型 | 默认路径（Systemd / 容器） | CLI 参数 / 环境变量 | 职责与持久化说明 |
|---|---|---|---|
| **Data 状态目录** | `/var/lib/amg` | `--data-dir` | **核心状态**：包含 SQLite 数据库（`amg.db`、`amg.db-wal`、`amg.db-shm`）、内嵌 NATS JetStream 消息存储（`jetstream/`）、插件注册状态（`plugins.json`）以及内置应用数据（如 `apps/inbox.json`）。旧版本遗留的 `management.key` 若存在则原样保留，但当前版本不再生成或校验。 |
| **Config 配置目录** | `/etc/amg/amg.json` | `--config` | **声明式配置**：只读挂载的 JSON 配置文件，声明开机预载的 agents、subscriptions 与 plugins。 |
| **Web 资源目录** | `/usr/local/share/amg/web` 或 `/opt/amg/web` | `--web-dir` | **静态资源**：生产 Web Pad、管理视图与品牌静态资源（HTML/CSS/JS/brand）。 |

打包与容器构建过程严格执行安全边界：仓库根目录的 `.dockerignore` 在容器构建上下文中剥离私有 `.amg/` 目录、本地构建中间件（`bin/`、`dist/`）及任何凭据与 token 文件；交付包内的 `.dockerignore` 由打包脚本单独生成（仅排除 `dist/`），确保预编译的 `bin/amg` 不被排除。

## 3. 高可用（HA）边界

**高可用（High Availability / 多节点集群 / 双活）明确不在 AMG 的设计与支持范围内。**

- **单节点定位**：AMG 定位于个人与互信团队 Agent 工作流的消息中间件。
- **内嵌 Broker 约束**：消息正文权威存储采用进程内嵌的 NATS JetStream（`nats-server/v2`，配置为 `DontListen` 且仅通过 in-process 驱动连接），不支持跨机器集群拓扑或跨节点数据同步。
- **一致性模型**：事件序号与消费游标由本地 SQLite 检查点与 JetStream 单实例严格绑定。切勿尝试在网络共享存储（如 NFS）上并行挂载同一数据目录启动多个实例。

## 4. 停机、全量备份与恢复规程

### 4.1 前置条件：必须先停机（Stop First）
AMG 运行期间，SQLite 处于 WAL 模式，JetStream 持续向底层文件写入流分段。在服务运行状态下执行裸文件拷贝或文件系统快照容易造成 SQLite 检查点未刷新或 JetStream 分段写入不完整，导致元数据与消息流序号失步。因此：**必须先停止 AMG 进程，再执行备份或恢复。**

### 4.2 必须整组备份：禁止仅备份 SQLite
**严禁仅备份 `amg.db`。**
AMG 架构严格遵循“JetStream 是事件正文唯一权威存储，SQLite 仅保存索引与流检查点”的原则。若仅备份 SQLite：
- 恢复后所有历史事件正文完全丢失；
- SQLite 中的消费检查点与已清空的 JetStream 产生冲突；
- 会话接续、`amg_open` 详情读取和重放均将失效。

备份必须包含 `--data-dir` 下的整组文件：
1. `amg.db`、`amg.db-wal`、`amg.db-shm`
2. `jetstream/` 完整目录
3. 旧版本遗留的 `management.key`（若存在；当前版本不再读取，仍随整组备份保留）
4. `plugins.json`
5. `apps/` 目录（含 `apps/inbox.json`）

### 4.3 备份操作步骤

```bash
# 1. 停止运行中的服务
systemctl stop amg
# 或容器环境:
# docker compose stop amg

# 2. 将整个数据目录打包为带时间戳的压缩归档
tar -czf "amg-backup-$(date +%Y%m%d%H%M%S).tar.gz" -C /var/lib/amg .

# 3. 备份声明式配置文件（若有修改）
cp /etc/amg/amg.json "amg-config-$(date +%Y%m%d%H%M%S).json"

# 4. 重新拉起服务
systemctl start amg
# 或容器环境:
# docker compose start amg
```

### 4.4 恢复操作步骤

```bash
# 1. 停止当前服务，确保进程完全退出
systemctl stop amg

# 2. 清空或重建受损的数据目录
rm -rf /var/lib/amg/*

# 3. 将整组备份完整解压至数据目录
tar -xzf amg-backup-<TIMESTAMP>.tar.gz -C /var/lib/amg

# 4. 恢复并校准文件属主与权限（App 状态文件维持 0600；旧版 management.key 若在也一并收紧）
chown -R amg:amg /var/lib/amg
chmod 700 /var/lib/amg
chmod 600 /var/lib/amg/apps/inbox.json /var/lib/amg/management.key 2>/dev/null || true

# 5. 恢复配置文件（若需要）
cp amg-config-<TIMESTAMP>.json /etc/amg/amg.json

# 6. 重新启动服务
systemctl start amg
```

## 5. 交付包生成与分发

### 5.1 构建目标
在仓库根目录执行：
```bash
make package-server
```
该目标调用 `scripts/package-server.sh`，完成以下动作：
1. 交叉构建 `linux/amd64` 与 `linux/arm64` 纯 Go 静态无 CGO 依赖二进制 `amg`；
2. 校验输出二进制的 ELF 头格式；
3. 打包 `bin/amg`、`web/` 资源、`config/amg.json`、`systemd/amg.service`、`compose.yaml`、`Dockerfile`、`.dockerignore` 与专属运维说明；
4. 产出独立 tarball：`dist/server/amg-server-linux-amd64.tar.gz` 与 `dist/server/amg-server-linux-arm64.tar.gz`；
5. 生成 `dist/server/SHA256SUMS` 校验清单。
6. 打包前剥离 macOS 资源分叉与扩展属性（`COPYFILE_DISABLE=1`，tar 优先 `--no-xattrs`、旧版回退 `--no-mac-metadata`），并拒绝任何 `._*` sidecar 进入 staging，避免 Linux 端出现 provenance 扩展头告警。
7. 要求仓库工作区处于干净提交状态（`git status --porcelain` 为空）：Go 工具链将 `vcs.revision` 嵌入二进制，`version.Get()` 据此自证构建自哪个 final head，脏树打包会被脚本直接拒绝。
8. 需要显式版本号时可传 `--version vX.Y.Z`，经 `internal/version` 既有 ldflags（`-X github.com/arcadia/amg/internal/version.Version=...`）嵌入，不覆盖或伪造 VCS 构建元数据。

### 5.2 部署方式

#### 方式一：Systemd 服务单元
1. 解压交付包：
   ```bash
   tar -xzf amg-server-linux-amd64.tar.gz -C /opt/amg
   ```
2. 安装二进制与静态资源：
   ```bash
   cp /opt/amg/bin/amg /usr/local/bin/amg
   mkdir -p /usr/local/share/amg
   cp -R /opt/amg/web /usr/local/share/amg/web
   mkdir -p /etc/amg
   cp /opt/amg/config/amg.json /etc/amg/amg.json
   ```
3. 建立非特权运行用户与目录：
   ```bash
   useradd -r -s /usr/sbin/nologin -d /var/lib/amg amg
   mkdir -p /var/lib/amg
   chown -R amg:amg /var/lib/amg
   chmod 700 /var/lib/amg
   ```
4. 安装 Systemd 单元并启动：
   ```bash
   cp /opt/amg/systemd/amg.service /etc/systemd/system/amg.service
   systemctl daemon-reload
   systemctl enable --now amg
   ```

#### 方式二：Docker Compose 容器
交付包附带轻量 `compose.yaml`：
```yaml
services:
  amg:
    image: amg:latest
    build:
      context: .
      dockerfile: Dockerfile
    container_name: amg-server
    restart: unless-stopped
    ports:
      - "127.0.0.1:17890:17890"
    volumes:
      - amg-data:/var/lib/amg
      - ./config:/etc/amg:ro
```
镜像默认 CMD 在容器内监听 `0.0.0.0:17890`；宿主机暴露范围完全由 Compose 端口映射 `127.0.0.1:17890:17890` 控制。
执行启动：
```bash
docker compose up -d
```
网关只在宿主机 `127.0.0.1:17890` 暴露。

启动后可用 `curl -s http://127.0.0.1:17890/api/v1/hello` 核对 `version`、`mode` 与 `trusted_network` 字段；`/health` 供容器 HEALTHCHECK 使用。容器内监听 `0.0.0.0:17890`，宿主机仍只经 Compose 映射暴露回环口，因此服务无鉴权也仅处于本机可信边界内。

### 5.3 源码构建镜像的 Build Args

仓库根目录的 `Dockerfile` 从源码构建容器镜像（区别于交付包内基于预编译 `bin/amg` 的轻量 `Dockerfile`），支持两个 build args：

| Build Arg | 默认值 | 说明 |
|---|---|---|
| `GO_VERSION` | `1.27` | 选择官方 `golang:<版本>-alpine` 工具链镜像，版本需满足 `go.mod` 的 `go` 指令；`1.27-alpine` 为 Docker Hub `library/golang` 官方已发布标签。 |
| `GOPROXY` | `https://proxy.golang.org,direct` | Go 模块代理，与 `go` 工具链标准默认一致；无法直连 `proxy.golang.org` 的网络可用 `--build-arg GOPROXY=<可达代理>,direct` 覆盖，仓库不内置任何区域性镜像默认值。 |

```bash
# 默认（官方代理可达时）：
docker build -t amg:latest .

# 受限网络指定可达模块代理：
docker build --build-arg GOPROXY=https://goproxy.cn,direct -t amg:latest .
```
