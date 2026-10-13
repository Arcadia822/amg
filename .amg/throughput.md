# 当前依赖与调度

完成条件是 make check 与 make smoke 均退出 0，Mac App 实际走查通过，八个 Harness 均有核实及适用接入记录，M4 新 App 和无 App 行为插件可运行。

当前六个 herdr 独立 Session 分别实现核心状态、Go 插件、Harness 适配、已批准三页 UI、Mac 宿主与真实 smoke 程序。协调者实现 CLI/MCP/HTTP 与配置文件解析并负责唯一集成。共享前置为 Go 单模块、model 类型与实施契约。

用户批准之前三页、统一 Pad 与接入引导，不新增人工规则配置入口。规则由配置文件/CLI 维护，解析结果只读呈现。每个 App 的 JSON Schema 是字段、类型与 enum 规则解析权威。核心与插件接口稳定后集成并实际运行，避免把工作者 READY 当已验收。

工作完成通过 herdr agent prompt wR:p1 报告，Session 间依赖同样通过 herdr agent prompt 传递。后台 lifecycle wait 在任务完成后唤醒当前会话，不反复轮询。

每项失败验收最多三轮修复。外部条件缺失不记为通过。当前已发现核心数据库查询死锁、重复载荷与插件伪转发等实现问题并交回修正；运行结果尚未验收。
