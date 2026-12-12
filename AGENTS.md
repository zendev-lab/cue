# 仓库协作约定

Cue 是持久、可观察的本地结构化进程执行内核。

## 仓库开发 Skill

修改或排查执行语义、IPC、持久化和 daemon 生命周期时，使用
[cue-runtime-change](.agents/skills/cue-runtime-change/SKILL.md) 选择责任层与回归边界。
日常使用 Cue 执行命令仍阅读 [产品 Skill](skills/cue/SKILL.md)。

## 阅读顺序与依据

1. 从[架构](ARCHITECTURE.md)和[设计文档](docs/design/README.md)定位改动涉及的组件。
2. 查阅实现和测试，核对当前行为。涉及运行中的客户端或 daemon 时，确认实际版本和运行结果。
3. 讨论方向或取舍时参考[愿景](VISION.md)和[设计原则](PRINCIPLES.md)。

## 写作与标题

- 新增或修改的文档标题使用中文。Cue、IPC、API 和代码标识可按需保留，已有英文文档无需全文翻译。
- 提交描述和 PR 标题使用英文，保留 zendev 的 emoji、type、scope 语法。PR 描述使用中文并沿用仓库模板。

## 开发与交付

- 按 [贡献指南](CONTRIBUTING.md) 选择检查，使用仓库固定的工具版本和现有 PR 模板。
- 调研、计划、审查和验收记录等笔记放在 `.agents/notes/`，按需阅读，不作为当前事实依据。
  正式文档（`docs/`、README、CONTRIBUTING 等）不得引用笔记；只有 AGENTS.md、Skill
  和笔记索引可以简短指向笔记。
- 在独立 worktree 中修改，保留主工作区和其他任务的未提交内容。
- Core 拥有执行语义；Composition 实现物理机制，不能静默改写逻辑 Scope 或计划。
- CLI 变更验证实际二进制、输出和退出码；进程生命周期变更验证取消、退出和故障路径。
- 默认以 Draft PR 交付。PR 正文不写验证记录，验证结果留在 CI 和任务报告中。
- 完成后报告实际修改、校验结果和未验证部分；草稿 PR、CI 通过、合并及发布分别说明。
