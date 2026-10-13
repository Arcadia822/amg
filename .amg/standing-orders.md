# AMG 自主开发约束

1. 用户授权完成 M1～M4。M0 已完成，沿用已更新产品结论，不重新访谈，不用旧文档的未完成描述阻塞开发。
2. 所有独立工作必须在 herdr 中的独立 OMP Session 执行。禁止 functions.task、subagent、嵌套代理或其他绕过方式。
3. 每个工作 Session 使用独立 Git worktree。仅修改 AMG 主目录及其 worktree，不改全局配置或其他项目。读取必要本地 API 可以。
4. Session 之间使用 herdr agent prompt <name-or-pane> <message> 进行跨 Session 通讯。协调者 pane 为 wR:p1。汇报证据和依赖，不冒充其他 Session，不只写文件而不通讯。
5. 当前主 Session 是集成负责人。工作者不得在主目录写代码，不自行合并，不修改其他分支，不 rebase 或 force-push。
6. 使用 Poteto Mode。当前工具平台与其原版 Task 参数不同，以用户 herdr 要求为准；不使用 subagent。架构探索通过独立 Session 执行。
7. 整体 UI 必须先交用户评审调整并明确通过，才能实施生产 UI。设计材料与设计 mockup 可以准备，禁止提前接入真实生产 UI。
8. 保持事件全局唯一、默认静默红点、可选通知、已看仅 Agent 读取详情改变、人类只读查看、通知合并不删除旧事件、有限保留、Session 结束不取消持久订阅、持久规则只启动全新 Session。
9. 业务查询操作继续用 MCP 或 Agent 已有工具，不扩大到记事本、定时调度或通用工作流引擎。专业平台事件目录与严格 eq/in 规则表达属于范围。
10. 不合并 PR，不向非自有项目提 PR。只在核实自有目标与已有授权时创建 PR。允许项目依赖安装、本地服务和代码提交。
11. 重大未定设计、破坏性操作、无法获取的真实访问前提向协调者升级。每个失败验收最多修复三轮，失败不能伪报成功。
12. make check 与 make smoke 作为最终集成验收入口。工作者实现期间不运行 build/lint/tests/formatters；阶段完成后由协调者统一安排验证。真实表面还须 smoke，测试通过不能代替。
13. 不产生占位实现、模拟支持或假 fallback。八个 Harness 分开记录核实事实与接入验证，不把注入能力当成启动能力。
14. 用户报告是事实，不重新测试以证明用户观察。未知状态明确标注。
