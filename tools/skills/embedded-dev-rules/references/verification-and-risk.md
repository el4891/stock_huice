# 验证与风险说明

## 每次修改后必须给出

1. 应运行的最小验证命令清单（可执行、可直接复制）。
2. 若无法运行任何验证，明确写出原因与残余风险；不得声称已验证。

## 最小验证命令模板

按工程实际构建方式选择并替换尖括号内容：

```bash
# 1. 编译（增量或目标模块）
<make|cmake --build build|idf.py build> <target>

# 2. 静态检查（若工程已集成）
<cppcheck --enable=warning,style --std=c99 src/...>
<clang-tidy <changed files> -- -I<include dirs>>

# 3. 单元测试（若存在）
<ctest --output-on-failure>
<./build/test/<module>_test>

# 4. 风格自查
python .codebuddy/skills/embedded-dev-rules/scripts/check_embedded_style.py <changed files>
```

## 高风险改动附加验证

### 中断

- 确认向量表入口与优先级未被误改。
- 确认 ISR 内无阻塞调用、无动态分配、无浮点依赖。
- 验证：触发源压测、长时间中断风暴下不丢帧/不溢出。

### DMA

- 确认通道号、传输宽度、地址对齐、buffer 生命周期（DMA 未完成前 buffer 不被释放或复用）。
- 确认完成/错误回调只释放一次资源。
- 验证：大块传输 + 错误注入（总线错误、超时）。

### cache

- 确认 DMA 前后做了正确的 clean / invalidate，方向与范围准确。
- 确认未对同一行缓存出现 clean 与 invalidate 竞争。
- 验证：开启 cache 与关闭 cache 两种配置下数据一致性对比。

### 启动代码

- 确认栈指针、段初始化、时钟与电源序未被打乱。
- 验证：冷启动、热复位、看门狗复位各一次。

### 链接脚本

- 确认段起止地址、对齐、size 与内存映射一致，未与保留区重叠。
- 验证：构建产物 `map` 文件对比（段大小、符号地址），目标板启动一次。

## 风险说明格式

```text
Risk: <受影响场景与机制>
Impact: <功能/时序/内存布局影响>
Mitigation: <已做处理>
Residual: <未覆盖的风险>
Verify: <需要人工确认或补测的项目>
```
