# 文件头与编码

## 编码要求

- 新建文件使用 LF 换行符、UTF-8 编码。
- 不在同一文件内混用 CRLF 与 LF；编辑器默认换行风格按 LF 配置。
- 不使用带 BOM 的 UTF-8。

## 版权头模板

新建 `.c` / `.cpp` / `.h` / `.hpp` 文件时，将下列模板置于文件首部：

```c
/**
* @file mdp.c
* @brief mdp component
* @author lomboswer <lomboswer@lombotech.com>
* @date 2022-08-05
* @version 1.0
* @copyright Copyright (c) 2022, LomboTech Co.Ltd.
*/
```

可复制版本：`assets/c-file-header.c`。

## 字段填写

| 字段 | 说明 |
| --- | --- |
| `@file` | 实际文件名，含扩展名 |
| `@brief` | 组件/模块职责，一句话英文描述 |
| `@author` | 责任人姓名与邮箱，沿用工程既有写法 |
| `@date` | 创建日期，`YYYY-MM-DD` |
| `@version` | 初始 `1.0`，随接口变更递增 |
| `@copyright` | 年份与公司，年份取文件创建年份 |

## 头文件额外要求

- 头文件版权头同样必填，`@brief` 描述该头文件对外暴露的接口集合。
- 头文件需带 include guard 或工程既有的 `#pragma once` 约定，与相邻头文件保持一致。
