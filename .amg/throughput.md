# 当前依赖与调度

完成条件是 make check 与 make smoke 均退出 0，Mac App 实际走查通过，八个 Harness 均有核实及适用接入记录，M4 新 App 和无 App 行为插件可运行。

当前同时运行四个 herdr 独立 Session，各自有 worktree。Go 与 Rust 候选用于架构选择。Harness 事实调查向架构候选提供 OMP 实际协议。UI 设计 Session 产出评审材料，不实现生产界面。

下一步由协调者读取候选并确定单一技术栈和共享契约。契约确定后，核心状态与 Broker、平台与插件、CLI/MCP、Harness 适配按独立目录分派。生产 UI 等用户明确通过整体设计后加入实现。只有集成负责人更新公共契约与集成分支。

工作完成通过 herdr agent prompt wR:p1 报告，Session 间依赖同样通过 herdr agent prompt 传递。后台 lifecycle wait 在任务完成后唤醒当前会话，不反复轮询。

每项失败验收最多三轮修复。外部条件缺失不记为通过。用户 UI 评审等待期间仍推进独立后端。
