# 贡献指南

## 设计变更

直接在 PR 中说明改动的动机和取舍。改变公开行为时，在同一份 PR 中提交实现、覆盖该行为的测试和相关文档。涉及协议或持久化格式时，说明对现有客户端、daemon 和数据的影响。

协作和写作约定见 [AGENTS.md](AGENTS.md)。

## 本地准备

从独立 worktree 开始工作，不迁移其他任务的未提交内容。Rust 版本和依赖以 `rust-toolchain.toml`、Cargo manifest 与锁文件为准；检查入口在 `justfile`。

安装仓库现有 hooks：

```shell
uvx prek install
```

## 验证

只修改文档时，对改动文件运行 `uvx prek run --files <文件列表>`，并检查 `git diff --check`。

实现变更按 [测试规范](docs/testing.md) 验证所影响的行为。仓库完整检查入口为：

```shell
just ci
uvx prek run --all-files
```

完整检查覆盖架构、格式、clippy、测试、MSRV 和发行产物。CLI 与 daemon 变更需在隔离 socket/数据库上验证真实命令与故障路径；不要用工作中的用户 daemon 做破坏性测试。

## 提交与 PR

提交和 PR 遵循 zendev profile，保留 emoji、type 和可选 scope；语言规则以 [AGENTS.md 的“写作与标题”](AGENTS.md#写作与标题) 为准。示例：

```text
📝 docs(repo): add collaboration and contribution guides
🐛 fix(client): correct wait command exit codes
```

使用 [仓库 PR 模板](.github/pull_request_template.md)，保留所需章节，说明问题、最终变更、必要影响及后续工作。正文不罗列本地测试情况、命令或 CI 状态；可选章节没有内容时省略。安全漏洞请私下报告，流程见 [SECURITY.md](SECURITY.md)。
