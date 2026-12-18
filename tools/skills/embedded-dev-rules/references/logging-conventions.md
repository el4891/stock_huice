# 日志规范

## 级别选择

| 场景 | 宏 |
| --- | --- |
| 调试信息、流程追踪 | `UTILS_ALOGD` |
| 失败路径（返回错误、资源获取失败、校验不通过） | `UTILS_ALOGE` |
| 异常路径（非预期但可恢复、降级、重试） | `UTILS_ALOGW` |

- 流程追踪统一使用 `UTILS_ALOGD`，不使用 `UTILS_ALOGI`。
- 新增代码中不得出现 `UTILS_ALOGI`；存量代码不在本次改动范围内时不主动批量替换，仅在触碰到的函数内保持一致。

## 写法要求

1. 日志字符串使用英文，简洁描述事件与关键变量。
2. 每条日志带上定位信息：模块名或函数名 + 关键 ID/句柄。
3. 失败路径在返回前打印一次即可，避免同一错误在多层重复打印。
4. 高频路径（中断、DMA 回调、循环体）不打印 `UTILS_ALOGD`，或由工程既有编译开关包裹，避免影响实时性。
5. 不打印裸指针地址之外的敏感信息；涉及密钥、用户数据时按工程既有脱敏方式处理。

## 示例

```c
if (ret != 0) {
    UTILS_ALOGE("mdp: start dma failed, ch=%u ret=%d", ch, ret);
    return ret;
}

UTILS_ALOGW("mdp: frame dropped, fifo full, cnt=%u", cnt);
UTILS_ALOGD("mdp: frame done, seq=%u", seq);
```

## 检查

`scripts/check_embedded_style.py` 会把 `UTILS_ALOGI` 出现位置标记为 error，便于提交前自查。
