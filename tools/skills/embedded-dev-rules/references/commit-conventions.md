# 提交信息规范

## 基本要求

- 提交信息必须使用英文。
- 默认只生成提交信息文本，不执行 `git commit` 等提交操作，除非用户明确要求。
- 一次提交只表达一类改动；同时存在多类改动时拆分（原子性提交原则）。

## 类型

| 类型 | 含义 |
| --- | --- |
| `feat` | 增加新功能 |
| `fix` | 修复 bug |
| `docs` | 只改动了文档相关的内容 |
| `style` | 不影响代码含义的改动，如去空格、改缩进、增删分号 |
| `refactor` | 代码重构，既不是新功能也不是修 bug |
| `test` | 增加测试或修改现有测试 |
| `perf` | 提高性能的改动 |
| `chore` | 不修改 src 或 test 的其余修改，如构建过程、辅助工具 |

## 格式

```text
<type>(<scope>): <subject>

<optional body>

<optional footer>
```

### 1. 作用域 scope

scope 为必填项，用于描述改动的范围，格式为模块名。

- 模块相关 config 文件的修改，scope 使用该模块名称，而不是 `config`。
- 一次 commit 修改多个模块时，拆分成多次 commit，以便追踪和维护。

scope 示例：

| scope | 含义 |
| --- | --- |
| `campan` | 模块名称 |
| `build` | 项目编译修改或问题修复 |
| `board` | 板级包多模块修改 |

### 2. 描述 subject

commit 的简要概述，不超过 50 个字符，避免自动换行影响美观。

1. 以动词开头，使用第一人称现在时，如 `change`，而不是 `changed` 或 `changes`。
2. 第一个字母小写。
3. 结尾不加句号。

### 3. 正文 body（可选）

commit 的具体修改内容，可以分多行。

1. 使用第一人称现在时，如 `change`，而不是 `changed` 或 `changes`。
2. 说明代码修改的动机以及与以前行为的对比。小的修改不作要求，重大需求、更新等必须添加 body。

### 4. 脚注 footer（可选）

footer 只用于两种情况：

1. 不兼容变动：以 `BREAKING CHANGE:` 开头，指明是否产生破坏性修改，如版本升级、接口参数减少、接口删除、迁移等。
2. 关闭 Issue：commit 针对某个 issue 时，在 footer 中关闭该 issue，如 `Close issue 123`。

## 示例

```text
feat(drm): add __drm_atomic_helper_plane_reset

There are a lot of drivers that subclass drm_plane_state, all of them
duplicate the code that links together the plane with plane_state.
Provide a common helper and switch the in-tree drivers to it.
```

```text
fix(dma): guard channel release against double free

Release path could be entered from both error handler and timeout
callback. Add a channel state check and log via UTILS_ALOGE on the
unexpected second entry.
```

```text
feat(mdp): add hal helper for dpu layer alpha readback
```

```text
refactor(mdp): split layer config into per-plane helpers

BREAKING CHANGE: mdp_layer_config() no longer accepts a NULL layer.
```

## 风险说明

涉及中断、DMA、cache、启动代码、链接脚本的提交，在 body 中补充：

1. 受影响的运行场景（中断上下文、时序敏感路径、内存布局）。
2. 已验证的项目与未覆盖的残余风险。
