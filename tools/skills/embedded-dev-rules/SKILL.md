---
name: embedded-dev-rules
description: Applies the chip design and embedded software team's development rules to any code change in this repository. Use when writing, reviewing, or modifying embedded C/C++ code, register or MMIO access, ISR / DMA / cache / startup / linker script changes, debug logging, new file headers, or when preparing commit messages and verification steps for such changes. Also use when the user asks for a design or design proposal only ("设计", "设计方案", "先给方案"), in which case produce the proposal without modifying any code.
---

# Embedded Dev Rules

## 概述

将芯片设计与嵌入式软件团队的研发规则固化为可执行的工作流程：小步修改、复用已有 HAL/MMIO helper、遵守 MISRA/CERT 风格、统一日志宏、限定函数长度、统一文件头与换行编码、规范提交信息，并在每次修改后给出最小验证命令。

## 何时使用

满足以下任一条件时使用：

- 新增或修改 `.c` / `.h` / `.cpp` / `.hpp` / 汇编代码。
- 涉及寄存器读写、中断向量、ISR、DMA、cache 维护、启动代码或链接脚本。
- 需要添加调试打印、失败/异常分支日志。
- 新建源文件，需要写入版权头、确定换行符与编码。
- 准备提交信息，或需要说明修改风险与验证步骤。
- 用户提出「设计」「设计方案」类需求，此时只出方案、不改代码。

## 设计意图：只出方案，不改代码

当用户表述中出现「设计」「设计方案」「方案设计」「架构设计」「怎么设计」等词，或明确要求「先给方案」「不要动代码」时，进入只读模式：

1. 不创建、不修改、不删除任何文件，不执行改变仓库状态的命令。
2. 只输出设计方案：目标与约束、可选方案及取舍、模块与接口划分、数据结构、寄存器与 HAL 使用方式、时序与并发、风险点、验证方式。
3. 为方案取证时，只做当前工程内的只读检索与阅读。
4. 方案输出后停止，等用户明确要求「实现」「落地」「改代码」时再进入下方工作流程。
5. 若判断需求必须改代码才能澄清，先说明原因并请求确认，不自行开工。

## 工作流程

### 1. 修改前：先理解现有风格

1. 只在当前导入的工程目录内检索，禁止越界搜索其它目录。
2. 读取目标文件及其相邻模块，确认命名、缩进、错误码、日志宏、HAL 接口的既有写法。
3. 明确改动边界；一次只做一类改动，避免顺手重构。
4. 遇到不清晰的需求、接口语义或硬件时序，逐条与用户确认，不要自行假设后大面积改动。

### 2. 修改中：遵守硬性约束

| 约束 | 要求 |
| --- | --- |
| 寄存器访问 | 必须走工程已有的 HAL / MMIO helper，禁止手写裸地址强转 |
| 中断 / DMA / cache / 启动 / 链接脚本 | 改动必须显式说明风险与验证步骤 |
| C 语言风格 | 优先满足 MISRA / CERT，规避未定义行为 |
| 注释 | 除被调用超过三处的公共函数外，其余函数与代码一律不加注释；注释必须为英文 |
| 函数长度 | 单函数不超过 100 行，超长则拆分 |
| 日志 | 追踪用 `UTILS_ALOGD`；失败用 `UTILS_ALOGE`；异常用 `UTILS_ALOGW`；禁止用 `UTILS_ALOGI` 做追踪 |
| 新建文件 | LF 换行、UTF-8 编码；C/C++ 文件必须带团队版权头 |

日志级别与文件头的完整写法见 `references/logging-conventions.md`、`references/file-header-and-encoding.md`；可直接复制的模板在 `assets/c-file-header.c`。

### 3. 修改后：说明风险并给出验证

1. 按 `references/verification-and-risk.md` 输出最小验证命令清单（编译、静态检查、单测、目标板冒烟）。
2. 无法运行任何验证时，明确写出原因与残余风险，不得声称已验证。
3. 涉及中断 / DMA / cache / 启动 / 链接脚本时，额外列出需要人工确认的时序与内存布局项。

### 4. 提交信息

按 `references/commit-conventions.md` 生成英文提交信息（`feat` / `fix` / `docs` / `style` / `refactor` / `test` / `perf` / `chore`）。默认只生成信息文本，不执行提交。

## 自查清单

改动完成前逐项确认：

- [ ] 寄存器访问全部经由既有 HAL / MMIO helper。
- [ ] 无 `UTILS_ALOGI` 追踪打印；失败/异常分支级别正确。
- [ ] 新增函数均不超过 100 行，超长已拆分。
- [ ] 仅对调用超过三处的公共函数添加注释，其余函数与代码未添加任何注释。
- [ ] 新增注释为英文。
- [ ] 新建文件为 LF + UTF-8，并带版权头。
- [ ] 未引入未定义行为（越界、悬垂指针、有符号溢出、未初始化读取）。
- [ ] 已输出最小验证命令，或已说明无法验证的原因与残余风险。
- [ ] 检索范围未超出当前工程目录。
- [ ] 用户表达为「设计」类需求时，只输出方案，未改动任何代码。

## 资源

- `references/coding-standards.md`：MISRA/CERT 风格要点、注释规则、函数拆分方式、寄存器访问约束。
- `references/logging-conventions.md`：`UTILS_ALOG*` 使用场景与反例。
- `references/file-header-and-encoding.md`：文件头字段说明、换行符与编码要求。
- `references/commit-conventions.md`：提交信息类型与英文书写要求。
- `references/verification-and-risk.md`：最小验证命令模板与高风险改动的验证项。
- `assets/c-file-header.c`：C/C++ 文件版权头模板，新建文件时复制并替换字段。
- `scripts/check_embedded_style.py`：本地风格自查脚本，检查换行符、版权头、`UTILS_ALOGI`、超长函数、裸寄存器访问与非公共函数上的注释。

## 使用脚本

```bash
python scripts/check_embedded_style.py <file-or-dir> [<file-or-dir> ...]
```

脚本仅做启发式检查，输出 `file:line` 级别的提示；发现问题后按对应参考文档修正，不得把脚本结果当作完整合规证明。
