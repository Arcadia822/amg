# AMG Mac 原生壳（amg-mac）

本页记录 mac 原生壳的设计、实现契约与已完成的实机走查证据。

## 1. 定位与约束

- Mac 端只是原生宿主壳：负责系统菜单栏、窗口、WebKit 渲染容器与网关子进程生命周期；不实现任何生产 UI。
- Go + cgo Objective-C（AppKit / WebKit），纯手写代码，不使用 Interface Builder、Storyboard、XIB 或 `xcodebuild`。
- 本机仅有 Apple Command Line Tools（clang 17、Swift 6.2，无完整 Xcode）。构建仅需 `clang`、`codesign` 与 Go 工具链。
- 不修改全局配置，不写入项目之外的目录。

## 2. 线程模型与初始化顺序

AppKit 要求 `[NSApplication sharedApplication]`、窗口与 `[NSApp run]` 运行在进程主线程，因此：

1. `main()` 首先调用 `runtime.LockOSThread()` 把主 goroutine 固定到操作系统线程 0。
2. 调用 `initMacApp()` 创建 `NSApplication` 与委托。此时窗口与 `WKWebView` **尚未**创建。
3. 调用 `app.StartServices(ctx)` 在后台 goroutine 中拉起网关并做健康探针；结果通过 `setTargetURL` / `setErrorPage` 记录为待处理动作。
4. 调用 `runMacApp()` 进入 `[NSApp run]`；`applicationDidFinishLaunching` 创建状态栏菜单、窗口与 `WKWebView`，然后回调 `goOnUIReady()`。
5. 只有 `uiReady` 且存在待处理 URL/HTML 时才真正加载页面（`flushPending`，`sync.Mutex` 保护，只加载一次）。

因此无论健康探针多快返回，都不会在 `WKWebView` 存在之前触碰 UI；所有 UI 操作经 `dispatch_async(dispatch_get_main_queue(), ...)` 投递到主队列，由主线程执行。

`WKWebViewConfiguration` 显式设置 `config.defaultWebpagePreferences.allowsContentJavaScript = YES;`（macOS 11+ 的正式属性）。`preferences.javaScriptEnabled` 自 macOS 11 起弃用，不再使用。

原生管理桥通过 `WKScriptMessageHandler` 接收网关页面的请求，按精确 origin 校验来源，再由宿主原样转发给网关，不附加任何凭据；网关在受信任的本地网络边界下直接执行管理作用域请求（2026-10-26 FAC-18 起无全局管理密钥）。回传时，宿主解码 UTF-8 JSON 并执行 `JSON.parse`，将包含 `id`、`status`、`body` 的对象交给 `window.__amgNativeResolve`，由 `id` 找到并完成对应请求。若直接传入 JSON 字符串，回调取不到 `id`，即使网关返回 HTTP 200，页面仍会等待至超时。接收 token 仅在人点击查看凭据后显示。


```mermaid
sequenceDiagram
    autonumber
    participant M as Thread 0 (AppKit)
    participant G as Go 后台 goroutine
    participant S as amg serve 子进程

    M->>M: runtime.LockOSThread()
    M->>M: initMacApp() 创建 NSApplication + 委托
    M->>G: StartServices(ctx)
    G->>S: amg serve --listen 127.0.0.1:0 ...
    M->>M: runMacApp() → applicationDidFinishLaunching
    M->>M: 创建 NSStatusItem / NSWindow / WKWebView
    M->>G: goOnUIReady()
    S-->>G: stderr: AMG listening http://127.0.0.1:PORT
    G->>S: 健康探针 /health
    G->>M: setTargetURL(actualURL) → loadTargetURL
    M->>M: WKWebView 加载网关页面
```

## 3. 状态栏菜单与窗口行为

- 状态栏创建真实 `NSStatusItem`（单色紧凑 Logo 与标题 `AMG`）；Dock 使用全彩六空心节点 Logo。批准矢量源与 PNG/ICNS 位于 `web/brand/`，打包时声明 `CFBundleIconFile` 并嵌入资源，直接运行二进制也从资源目录加载图标。菜单项：
  - **打开 AMG**（`Cmd+O`）：`makeKeyAndOrderFront:` + `activateIgnoringOtherApps:`。
  - **重新加载**（`Cmd+R`）：`[webView reload]`。
  - **退出 AMG**（`Cmd+Q`）：触发有序停机。
- 关窗不退出：`windowShouldClose:` 执行 `[sender orderOut:nil]` 后返回 `NO`，窗口隐藏、应用继续驻留菜单栏，由“打开 AMG”唤回。

## 4. 网关子进程

启动命令（`--listen` 固定为 `127.0.0.1:0`，由内核分配空闲端口）：

```bash
amg serve --listen 127.0.0.1:0 --data-dir <dir> [--config <file>] [--web-dir <dir>]
```

### 4.1 实际监听地址来自子进程输出

`amg serve` 在开始服务后向 **stderr** 打印 `AMG listening http://127.0.0.1:<port>`。`amg-mac` 解析该行取得实际 URL（`parseListenURL`），健康探针与 `WKWebView` 加载都使用这个实际地址，不再自行预分配端口，避免“先探测释放再绑定”的竞态。

就绪与健康：`WaitForReady`（20s）等 listen 行；`WaitForHealthy`（30s，150ms 间隔）依次探测 `/health`、`/api/v1/health`、`/`，任一响应码 `< 500` 即判定就绪。子进程若提前退出，探针立即失败并显示错误页。

### 4.2 资源与默认路径

| 资源 | 查找顺序（`resolveResource` / `resolveBinary`） |
| :--- | :--- |
| `amg` 二进制 | `MacOS/` 同目录 → `Contents/Resources/bin/amg` → `<repo>/bin/amg` → `PATH` |
| web 资源 | `Contents/Resources/web` → `MacOS/web` → `<repo>/web` |

当前 bundle 仅包含网关二进制与 web 资源，不分发 OMP/pi 扩展。扩展由 Runtime 插件自行部署：Herdr 与 Tern 两个 Runtime 提供方都读取仓库内 `extensions/omp/index.ts`（可用 `AMG_OMP_EXTENSION_PATH` 指定实际安装位置，Tern 供方参数与前提见 [Tern Runtime 的说明](../../examples/plugins/tern_runtime/README.md)，Herdr 供方见 [Herdr Runtime 的说明](../../examples/plugins/herdr_runtime/README.md)）；`amg serve` 与 `amg-mac` 都不解析、不接收扩展路径。默认数据目录：检出目录下 `<repo>/.amg/data`；非检出环境（如独立运行 `.app`）回退到 `~/Library/Application Support/AMG/data`。

### 4.3 有序停止与归属

- 子进程以独立进程组启动（`Setpgid: true`）。
- 只持有自身派生的 PID（`cmd.Process.Pid`），不扫描进程表，不 `killall`，不影响其他服务。
- 退出流程：`SIGTERM` → 最多等待 5s（内嵌 NATS JetStream 刷盘、SQLite 提交）→ 仍在则 `SIGKILL` 并额外等待 2s 回收；子进程回收完成后才 `TerminateMacApp()` 关闭 UI。

## 5. 可走查 Accessibility 标识

| 组件 | `accessibilityIdentifier` |
| :--- | :--- |
| 主窗口 `NSWindow` | `amg.window.main` |
| `WKWebView` | `amg.webview.main` |
| 状态栏按钮 | `amg.statusitem.button` |
| 状态栏菜单 `NSMenu` | `amg.menu.main` |
| 菜单项 打开 / 重新加载 / 退出 | `amg.menu.item.open` / `amg.menu.item.reload` / `amg.menu.item.quit` |

自动化走查示例：

```bash
osascript -e 'tell application "System Events" to tell process "amg-mac" to get name of every window'
```

## 6. 生命周期日志

日志同时写入 stdout 与 `<data-dir>/logs/amg-mac.log`，格式 `[RFC3339] [LEVEL] 消息`；子进程输出以 `[GATEWAY]` 前缀收拢。

### 6.1 生命周期状态与日志锚点

| 状态 | 进入条件 | 关键日志（logger.go 原文） |
| :--- | :--- | :--- |
| `starting` | `main()` 建日志、解析资源路径 | `log opened path=…`、`amg-mac start pid=… data-dir=… web-dir=…` |
| `gateway` | `Start()` 拉起子进程 | `gateway started pid=… bin=…`；子进程行以 `[GATEWAY]` 前缀原样记录，含 `AMG listening http://127.0.0.1:PORT` |
| `probing` | `WaitForReady` → `WaitForHealthy` | `gateway healthy url=… status=…`；失败为 `gateway start failed: …` / `gateway listen address unavailable: …` / `gateway health probe failed: …` |
| `ready` | UI 就绪且拿到实际 URL | `loading http://127.0.0.1:PORT` → `navigation finished url=…` |
| `resident` | 关窗（`orderOut:`）后常驻菜单栏 | `window hidden; app stays resident`；菜单 `menu: open` / `menu: quit` |
| `quitting` | 菜单退出、Cmd+Q、SIGINT/SIGTERM | `stopping gateway pid=… via SIGTERM`；超时才 `gateway pid=… did not exit in 5s; sending SIGKILL` |
| `exited` | 子进程回收 + UI 终止 | `gateway reaped pid=…`（或 `… after SIGKILL`）、`gateway exited pid=… err=…`、`amg-mac exit` |

失败可见性：任一步失败都写 `ERROR` 日志并把错误文本渲染进 WebView 错误卡片（`setErrorPage`），不静默、不伪造成功。

### 6.2 日志样例

```log
[2026-10-13T10:00:00Z] [INFO] log opened path=/repo/.amg/data/logs/amg-mac.log
[2026-10-13T10:00:00Z] [INFO] amg-mac start pid=12345 data-dir=/repo/.amg/data web-dir=/repo/web
[2026-10-13T10:00:00Z] [INFO] gateway started pid=12346 bin=/repo/bin/amg
[2026-10-13T10:00:00Z] [GATEWAY] AMG listening http://127.0.0.1:54321
[2026-10-13T10:00:01Z] [INFO] gateway healthy url=http://127.0.0.1:54321/health status=200
[2026-10-13T10:00:01Z] [INFO] loading http://127.0.0.1:54321
[2026-10-13T10:00:02Z] [INFO] navigation finished url=http://127.0.0.1:54321/
[2026-10-13T10:01:00Z] [INFO] window hidden; app stays resident
[2026-10-13T10:03:00Z] [INFO] menu: quit
[2026-10-13T10:03:00Z] [INFO] stopping gateway pid=12346 via SIGTERM
[2026-10-13T10:03:00Z] [INFO] gateway reaped pid=12346
```

### 6.3 实测记录（dist/AMG.app，2026-10-13）

协调者以 `dist/AMG.app` 实跑（app pid 41896，子进程 pid 43196，`PPID=41896`），显式传入 `--data-dir .../mac-integration --config .../examples/amg.json`；bundle 资源解析结果为 `Resources/web` 与 `Resources/extensions/omp/index.ts`（ps 实测，均为绝对路径）：

```log
[2026-10-13T17:29:03+08:00] [INFO] log opened path=/Users/arcadia/Documents/amg/.amg/data/mac-integration/logs/amg-mac.log
[2026-10-13T17:29:03+08:00] [INFO] amg-mac start pid=41896 data-dir=/Users/arcadia/Documents/amg/.amg/data/mac-integration web-dir=/Users/arcadia/Documents/amg/dist/AMG.app/Contents/Resources/web extension=/Users/arcadia/Documents/amg/dist/AMG.app/Contents/Resources/extensions/omp/index.ts
[2026-10-13T17:29:03+08:00] [INFO] gateway started pid=43196 bin=/Users/arcadia/Documents/amg/dist/AMG.app/Contents/Resources/bin/amg
[2026-10-13T17:29:03+08:00] [GATEWAY] AMG listening http://127.0.0.1:62475
[2026-10-13T17:29:03+08:00] [INFO] gateway healthy url=http://127.0.0.1:62475/health status=200
[2026-10-13T17:29:04+08:00] [INFO] loading http://127.0.0.1:62475
[2026-10-13T17:29:04+08:00] [INFO] navigation finished url=http://127.0.0.1:62475/
```

已证：动态端口（62475）来自子进程 stderr、健康探针 200、`WKWebView` 完成导航（`didFinishNavigation` 触发于网关根页面）。

### 6.4 关窗/唤回/退出的实测记录（2026-10-13 第二轮）

用实际产物走查：宿主为 `dist/AMG.app` 内已修复 WebKit 弃用告警的 `amg-mac`，网关分别用 bundle 内置旧 `bin/amg` 与主树新 `bin/amg` 对照。

**关窗与唤回**（app pid 97221，`--data-dir .../mac-native2`）：lldb 在同一进程内调用真实 `performClose:`，委托返回 `NO` 并 `orderOut:`；随后调用状态栏菜单第 0 项（打开 AMG）的真实 action。

```log
[17:57:19] [INFO] window hidden; app stays resident
[17:57:19] [INFO] menu: open
```

lldb 表达式同步给出：`isVisible` 由 `YES` → 隐藏，`[[NSApplication sharedApplication] windows] count` 仍为 `4`（窗口未销毁），唤回后 `YES`。

**退出（关门回收子进程）**：

```log
# 网关为 bundle 内置旧二进制（缺 BaseContext 修复）
[17:53:54] [INFO] menu: quit
[17:53:54] [INFO] stopping gateway pid=43196 via SIGTERM
[17:53:59] [WARN] gateway pid=43196 did not exit in 5s; sending SIGKILL
[17:53:59] [INFO] gateway reaped pid=43196 after SIGKILL

# 网关为主树新构建 bin/amg（--gateway-bin 显式传入）
[17:58:37] [INFO] menu: quit
[17:58:39] [INFO] stopping gateway pid=3881 via SIGTERM
[17:58:39] [INFO] gateway reaped pid=3881
```

对照结论：旧网关在 5s 宽限期内不退出（其 `http.Server.Shutdown` 等待 SSE 长连接，超时 10s），被升级为 `SIGKILL`；协调者修 `BaseContext = signal ctx` 后，新 `bin/amg` 在宽限期内干净回收，不再触发 `SIGKILL`。两次退出后 `ps` 中 app 与 gateway 两个 pid 均为空。

**另一处实测偏差**：旧 bundle 网关曾在启动后明显延迟才打印 `AMG listening …`（`[17:54:32] gateway started` → `[17:55:34] [GATEWAY] AMG listening …`，相隔 62 秒），导致宿主 20s `WaitForReady` 超时并显示错误卡片（日志 `gateway listen address unavailable: gateway did not report listen URL within 20s`）。新 `bin/amg` 在同一秒内完成 listen → healthy → loading，随后 1 秒内 `navigation finished`，未再出现该超时（时间戳见 §6.3 与本节上文）。

**最终包实测**（`dist/AMG.app`，`make mac` 2.26s，bundle 内置 host+harness+core 与内置 `bin/amg`，无调试器介入）：

```log
[18:18:23] [INFO] amg-mac start pid=44987 (web-dir/extension 均为 bundle 绝对路径)
[18:18:24] [INFO] gateway started pid=44991 bin=…/Resources/bin/amg
[18:18:24] [GATEWAY] AMG listening http://127.0.0.1:57910
[18:18:24] [INFO] gateway healthy url=http://127.0.0.1:57910/health status=200
[18:18:25] [INFO] loading http://127.0.0.1:57910
[18:18:28] [INFO] navigation finished url=http://127.0.0.1:57910/
[18:18:29] [INFO] menu: quit
[18:18:29] [INFO] stopping gateway pid=44991 via SIGTERM
[18:18:29] [INFO] gateway exited pid=44991 err=<nil>
[18:18:29] [INFO] gateway reaped pid=44991
```

启动到真实页面导航约 5 秒；退出无 `SIGKILL`，app 与 gateway 进程均消失（`pgrep` 为空）。单独运行 bundle 内 `Resources/bin/amg` 时，`AMG listening` 在 2 秒内打印（隔离测量，用于排除网关自身迟缓）。

**走查注意**：不要在宿主启动后的 20 秒内用调试器附加。附加会冻结宿主线程，其 stderr 读取 goroutine 无法消费子进程的 `AMG listening` 行，从而误报 `gateway listen address unavailable: gateway did not report listen URL within 20s` 并停在占位页——这曾在一次附加走查中出现，去掉附加后同一包子进程 2 秒即报 listen、5 秒完成导航，属观测方法造成的假象而非产品缺陷。

## 7. 实际走查证据（不改全局 TCC）

### 7.0 已尝试的通道与确切结果

| 通道 | 实际命令 | 结果 |
| :--- | :--- | :--- |
| System Events 点击关闭按钮 | `osascript -e 'tell application "System Events" to tell process "amg-mac" to click button 1 of window 1'` | 失败：`-1719 execution error: “System Events”遇到一个错误：“osascript”不允许辅助访问` |
| System Events 读取窗口 | `osascript -e 'tell application "System Events" to get name of every window of process "amg-mac"'` | 失败：`-1728` |
| AppleEvent 退出 | `osascript -e 'tell application "AMG" to quit'` | **生效**：进入 `applicationShouldTerminate:` → 有序停机（日志 `menu: quit` → `stopping gateway … via SIGTERM`） |
| TCC 数据库 | `sqlite3 ~/Library/Application\ Support/com.apple.TCC/TCC.db …` | `authorization denied`（未尝试修改任何权限） |
| **lldb 附加 + 断点 + 表达式** | 见 §7.1 | **生效**：可读窗口状态、调用真实 `performClose:` 与真实菜单 action |

### 7.1 lldb 走查配方（对自有进程，免 TCC）

直接附加会因 AppKit 的异常停止语义被自动恢复，因此先落一个事件循环断点，使停下时位于主线程（`thread #1, queue = 'com.apple.main-thread'`），再在同一进程内执行真实 AppKit 调用：
**附加时机约束**：宿主的 `WaitForReady` 依赖自身 goroutine 读取子进程 stderr，附加冻结宿主会使该读取停滞。因此在宿主启动 20 秒内不做附加；需要走查关窗/唤回/退出时，先等日志出现 `navigation finished url=http://…` 再附加（本页证据均按此顺序取得）。


```bash
lldb --batch \
  -o 'process attach --pid <app pid>' \
  -o 'breakpoint set -n "-[NSApplication nextEventMatchingMask:untilDate:inMode:dequeue:]"' \
  -o 'continue' \
  -o 'expr -l objc++ -O -- (BOOL)[(id)[(id)[[NSApplication sharedApplication] delegate] valueForKey:@"window"] isVisible]' \
  -o 'expr -l objc++ -- (void)[(id)[(id)[[NSApplication sharedApplication] delegate] valueForKey:@"window"] performClose:nil]' \
  -o 'expr -l objc++ -O -- (long)[[[NSApplication sharedApplication] windows] count]' \
  -o 'expr -l objc++ -- (void)[(id)[(id)[(id)[[NSApplication sharedApplication] delegate] valueForKey:@"statusItem"] menu] performActionForItemAtIndex:0]' \
  -o 'detach' -o 'quit'
```

菜单索引：`0`=打开 AMG，`2`=重新加载，`4`=退出 AMG。以上都是**真实控件路径**（`performClose:` 走 `windowShouldClose:`；菜单 action 直接发给其 target），不是内部开关。

### 7.2 实测结果

| 动作 | 实测结果 | 佐证 |
| :--- | :--- | :--- |
| 初始状态 | 主窗口 `isVisible = YES`；`[[NSApplication sharedApplication] windows] count = 4`（含 AppKit 内部窗口） | lldb 表达式输出 |
| 关窗（`performClose:`） | 委托返回 `NO` 并执行 `orderOut:`；窗口不可见，`windows count` 仍为 4（窗口未销毁）；应用继续存活 | lldb 输出 + 日志 `window hidden; app stays resident` |
| 唤回（菜单索引 0） | 主窗口 `isVisible` 恢复 `YES` | lldb 输出 + 日志 `menu: open` |
| 退出（AppleEvent/菜单退出路径） | 日志 `menu: quit` → `stopping gateway pid=… via SIGTERM` → `gateway reaped pid=…`；app 与 gateway 两个 pid 均消失 | 见 §6.4 |

### 7.3 可选观测：CGWindowList（仅元数据）

`CGWindowListCopyWindowInfo` 只需元数据即可读窗口号/层级/`IsOnscreen`/bounds/alpha（`kCGWindowName` 与像素内容受 Screen Recording 限制）。上表的 AppKit 状态查询已能直接给出同一结论，CGWindowList 仅作交叉验证；临时助手放 `/tmp`，不入库、不是测试开关：

```swift
import CoreGraphics
import Foundation
let pid = Int32(CommandLine.arguments[1])!
let list = CGWindowListCopyWindowInfo([.optionAll], kCGNullWindowID) as? [[String: Any]] ?? []
for w in list where (w[kCGWindowOwnerPID as String] as? Int32) == pid {
    print("id=\(w[kCGWindowNumber as String] ?? "?")",
          "layer=\(w[kCGWindowLayer as String] ?? "?")",
          "onscreen=\(w[kCGWindowIsOnscreen as String] ?? false)",
          "bounds=\(w[kCGWindowBounds as String] ?? [:])")
}
```

### 7.4 可选的行为补齐（需授权后改代码）

若希望窗口唤回也能完全免权限触发，可实现标准 AppKit 行为
`- (BOOL)applicationShouldHandleReopen:(NSApplication *)sender hasVisibleWindows:(BOOL)flag`，
在窗口被 `orderOut:` 隐藏后返回 `YES` 并 `makeKeyAndOrderFront:`。这是 Dock 图标点击的正常产品行为（非测试开关），补上后 `open -a` 即可作为唤回触发器；未获授权前不改，本次走查用菜单真实 action 验证。


## 8. CLI 配置

| 参数 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `--gateway-bin` | 自动解析 | `amg` 二进制路径 |
| `--data-dir` | `<repo>/.amg/data` | 网关数据目录，日志写入其 `logs/` |
| `--config` | 空 | 透传 `amg serve --config` |
| `--web-dir` | 自动解析 | 透传 `amg serve --web-dir` |

端口始终由 `amg serve --listen 127.0.0.1:0` 动态分配；不提供固定端口、尺寸、标题等开关。

## 9. 打包

`scripts/package-mac.sh`（bash 执行，`Makefile` 由协调者以 bash 调用）：

```bash
./scripts/package-mac.sh                                  # 默认嵌入 gateway 与 web 资源（不嵌入 OMP/pi 扩展）
./scripts/package-mac.sh --gateway-bin ./bin/amg -o dist
```

产物结构（无空 bundle，网关二进制与 web 资源缺一即报错退出）：

```
AMG.app/Contents/
├── Info.plist
├── PkgInfo
├── MacOS/amg-mac
└── Resources/
    ├── bin/amg
    └── web/
```

- 网关二进制优先使用 `--gateway-bin`，其次 `<repo>/bin/amg`，再者由 `<repo>/cmd/amg` 构建。
- 签名：`codesign --force --deep --sign -`（ad-hoc），随后 `codesign --verify --deep --strict`。
- 脚本仅删除预定义产物 `<output-dir>/<APP_NAME>.app`，并拒绝 `/`、`.`、空输出目录；不触碰其他路径。
- `Info.plist` 设置 `NSPrincipalClass=NSApplication`、`NSHighResolutionCapable`、`NSAllowsLocalNetworking`。

## 10. 协调者构建与走查

```bash
CGO_ENABLED=1 go build -o bin/amg-mac ./cmd/amg-mac
./bin/amg-mac --gateway-bin ./bin/amg
```

走查要点：状态栏出现 AMG；窗口先显示启动占位，网关就绪后切换页面；关窗后应用仍在菜单栏；“打开 AMG”唤回窗口；退出后日志显示子进程 SIGTERM 回收。

## 11. 2026-10-13 实测覆盖面与未覆盖项（历史记录）

**历史已实测**：`make mac` 编译 + ad-hoc 签名产出 `dist/AMG.app`；bundle 内 `web` 与 `bin/amg` 以绝对路径解析并被网关实际使用；运行期动态端口取自子进程 stderr，健康探针返回 200，`WKWebView` 完成到网关页面的导航（§6.3、§6.4）；关窗经 `performClose:` → `windowShouldClose:` → `orderOut:`，窗口不可见但未销毁（`windows count` 不变）、应用继续常驻（§7.2）；状态栏菜单「打开 AMG」的真实 action 使窗口恢复可见；退出经真实菜单 action 与 AppleEvent 两条路径均触发 `SIGTERM` → 子进程被回收（§6.4、§7.2）。

**未覆盖**：AX 抓取（本机未授权 TCC，故改用 §7.1 的 lldb + AppKit 状态查询，未安装或修改任何权限）；CGWindowList 交叉验证（§7.3 给出用法，本轮未执行，结论已由 AppKit 状态直接给出）；bundle 内置旧网关曾在启动后 62 秒才打印 `AMG listening`（§6.4），新构建已不再出现。

过程细节与逐条时间戳见 §6.3、§6.4、§7.0–§7.2；未实现的平台能力（OAuth、集中问答等）不在本页范围，见 [实现状态](../../README.md#实现与验收状态2026-10-15)。
