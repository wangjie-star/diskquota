# 最小限额预留空间借用机制设计说明

本文档说明提交 `e1b2c57368c79d158550f8ad616c2fcc05a7d523`
(`diskquota: borrow min quota reserve for protected file growth`) 的修改内容。

## 背景

`diskquota` 通过在 `diskquota_min_reserve/` 目录下预分配 reserve 文件来支持
最小磁盘限额。reserve 文件会真实占用文件系统 block，从而防止其他数据库对象
使用本应保留给受保护 schema 或 role 的磁盘空间。

原来的最小限额路径在操作系统文件系统被写满后有两个问题：

1. 受保护对象真正写文件前没有在准确位置释放 reserve，因此即使配置了最小限额，
   也可能因为操作系统没有真实可用空间而失败。
2. 如果为了 query temp 文件释放了 reserve，temp 文件删除后可能留下真实可用空间，
   导致没有最小限额保护的对象也能继续写入。

这个提交把机制从“语句开始前释放固定空间”改成“PostgreSQL 即将扩展文件时，
按当前受保护目标释放对应 reserve”。

## 整体架构

该设计分为三层：

1. `diskquota.c` 中的目标识别

   Executor hook 和 utility hook 识别当前操作正在替哪个 schema 和 role 工作，
   并把这个目标记录到 backend-local 的栈中。

2. `diskquota.c` 中的文件扩展拦截

   PostgreSQL core 在 `FileWrite()` 中调用 `FileWrite_hook`。插件在 hook 中判断
   本次写入是否会扩展文件。只有扩展文件的写入才需要释放 reserve。

3. `quotamodel.c` 中的 reserve 文件操作

   quota model 通过缩小目标 reserve 文件释放真实文件系统 block；对于 temp 文件
   临时借用的 reserve，则在语句结束后恢复。

这个设计需要 PostgreSQL core 增加的内容很小：core 只负责定义并调用
`FileWrite_hook`，具体 quota 逻辑仍然保留在扩展里。

## 写入流程

### 持久化关系文件写入

普通表、索引、FSM、VM 等持久化文件扩展的路径如下：

1. `ExecutorRun_hook` 或 `ProcessUtility_hook` 识别目标 namespace/role。
2. `push_active_min_quota_target()` 记录当前 active target。
3. PostgreSQL 在扩展文件时进入 `FileWrite()`。
4. `dq_filewrite_hook()` 计算本次写入会新增多少文件大小。
5. `release_min_quota_reserve_space()` 分别缩小 namespace 和 role 的 reserve 文件。
6. PostgreSQL 执行真实写入。
7. 已释放的 reserve 不恢复，因为这部分空间已经变成目标对象的真实文件使用量。

### Query Temp 文件写入

temp 文件不是持久化 quota 使用量，因此处理方式不同：

1. active target 的记录方式与持久化写入相同。
2. `dq_filewrite_hook()` 识别当前写入的是 `pgsql_tmp` 文件。
3. hook 在 temp 写入前释放 namespace 和 role reserve。
4. hook 把实际释放的字节数记录到 `ActiveMinQuotaTarget`。
5. `ExecutorEnd` 或 `ProcessUtility` cleanup 时弹出 active target。
6. `restore_active_min_quota_temp_release()` 恢复刚才为 temp 文件临时借用的 reserve。

这样可以避免 query spill 结束后，temp 文件被删除所释放出的真实空间被无保护对象使用。

## 数据结构

### `ActiveMinQuotaTarget`

定义在 `diskquota.c`。

```c
typedef struct ActiveMinQuotaTarget
{
    Oid namespaceoid;
    Oid owneroid;
    int64 namespace_temp_released;
    int64 role_temp_released;
    void *owner;
    struct ActiveMinQuotaTarget *prev;
} ActiveMinQuotaTarget;
```

字段含义：

- `namespaceoid`：当前写入上下文对应的 schema quota 目标。
- `owneroid`：当前写入上下文对应的 role quota 目标。
- `namespace_temp_released`：为 temp 文件从 schema reserve 实际释放的字节数。
- `role_temp_released`：为 temp 文件从 role reserve 实际释放的字节数。
- `owner`：当前栈帧的生命周期 owner。executor 写入时是 `QueryDesc *`，
  utility 写入时是 utility parse tree 指针。
- `prev`：上一个 active target，用于支持嵌套执行。

这个栈是 backend-local 的，不放在共享内存中。它只描述当前 backend 正在执行的语句上下文。

## `diskquota.c` 中新增函数说明

### `push_active_min_quota_target()`

把一个 namespace/role 目标压入 backend-local active target 栈。

栈帧分配在 `TopMemoryContext` 中，因为 executor 本身的 memory context 可能在
target 弹出前被 reset。该 target 必须一直有效到 `ExecutorEnd` 或 utility cleanup。

### `pop_active_min_quota_target()`

弹出当前 active target。释放栈帧前，会恢复 temp 文件临时借用的 reserve。

持久化文件写入释放的 reserve 不在这里恢复，因为这些 reserve 已经转换为目标对象的
真实关系文件占用。

### `get_query_min_quota_target()`

解析 DML 语句的 quota target。

该函数处理 `INSERT`、`UPDATE`、`DELETE`。它从 planned statement 的第一个
result relation 中读取 relation namespace 和 owner，并把它们作为本次写入允许借用
最小限额 reserve 的 schema 和 role。

### `get_utility_min_quota_target()`

解析可能创建或扩展存储文件的 utility 语句目标。

当前支持的 utility node：

- `T_CreateStmt`：target schema 是创建 namespace，target role 是 `GetUserId()`。
- `T_CreateSeqStmt`：target schema 是 sequence namespace，target role 优先使用
  sequence owner，否则使用 `GetUserId()`。
- `T_IndexStmt`：target schema 和 role 来自被建索引的 relation。
- `T_CreateTableAsStmt`：target schema 来自 `IntoClause` 的目标 relation，target role
  是 `GetUserId()`。CTAS 的内部 executor 看到的是 SELECT 计划，不能通过
  `resultRelations` 获取目标表，因此需要在 utility 层识别。

### `dq_executor_run()`

DML 写入路径的 Executor hook。

它在调用前一个 executor hook 或 `standard_ExecutorRun()` 前解析并压入 active target。
成功路径下 target 会一直保留到 `dq_executor_end()`，这样 PostgreSQL 可以先清理
executor 拥有的 temp 文件，再恢复 temp reserve。

错误路径下会弹出 target，避免当前 backend 后续写入被错误归属到已经失败的 query。

### `dq_executor_end()`

Executor cleanup hook。

它先调用前一个 `ExecutorEnd_hook` 或 `standard_ExecutorEnd()`，然后在 `PG_FINALLY`
中弹出 active target。这是 executor 正常路径下恢复 temp reserve 的 cleanup 点。

### `dq_filewrite_hook()`

存储写入 hook。

该函数由 PostgreSQL `FileWrite()` 在真实文件系统写入前调用。它的处理步骤是：

1. 调用前一个 `FileWrite_hook`。
2. 如果没有 active min-quota target，则直接返回。
3. 读取当前文件大小。
4. 判断 `offset + amount` 是否会扩展文件。
5. 按扩展 delta 分别释放 schema 和 role reserve。
6. 如果目标文件是 temp 文件，则记录实际释放的字节数，供后续恢复。

这里记录的是“实际释放字节数”，不是请求释放字节数。原因是 reserve 文件可能是稀疏文件，
或者 reserve 文件本身小于请求释放量。

### `is_query_temp_file()`

通过文件路径中是否包含 `pgsql_tmp` 来识别 PostgreSQL temp 文件。

这样做是因为 PostgreSQL 公开的 `File` API 没有把 VFD 的 temp 标志暴露给扩展。

### `restore_active_min_quota_temp_release()`

恢复某个 active target 下为 temp 文件临时借用的 reserve。

该函数会分别恢复 namespace 和 role reserve，然后清空两个计数器。

### `dq_process_utility()`

已有 utility hook 在这个提交后承担两个职责：

1. 对支持的 utility 命令压入 active min-quota target，使 utility 存储写入也能借用 reserve。
2. 继续在 `TRUNCATE`、`VACUUM` 等可能绕过普通 page-extension 路径改变关系大小的命令后
   刷新 quota state。

utility 命令没有对应的 `ExecutorEnd` cleanup 点，因此 target 在 `ProcessUtility` 的
`PG_FINALLY` 中弹出。

## `quotamodel.c` 中新增或修改的函数说明

### `min_quota_reserve_has_space()`

检查扩展某个 reserve 文件后，文件系统上是否还能保留
`diskquota.min_quota_free_space` 配置要求的可用空间。

关键变化是：已有 reserve 使用真实分配 block 计算：

```c
st.st_blocks * 512
```

而不是使用 `st.st_size`。

`st_size` 只是逻辑文件长度。如果之前预分配失败，reserve 文件可能存在 sparse tail。
sparse 字节不真实占用磁盘空间，因此不能作为后续可借用的 reserve。

### `get_reserve_file_allocated_bytes()`

返回某个 reserve 文件真实占用的文件系统 block 字节数。

它封装 `stat()`，并把 `st_blocks` 转成字节。该 helper 用在缩小 reserve 文件时，
用于判断实际释放了多少真实空间。

### `adjust_min_quota_reserve_file()`

把某个 reserve 文件调整到目标大小。

关键行为：

- 缩小时直接 truncate。
- Linux 上扩展时使用 `posix_fallocate()` 分配真实 block。
- 如果分配失败，不扩展逻辑文件大小。
- 不支持 Linux `posix_fallocate()` 的平台，通过 PostgreSQL `FileWrite()` 写零来强制分配 block。

分配失败后不扩展逻辑大小非常重要。否则 reserve 文件会留下 sparse tail，后续
`FileSize()` 会误以为还有更多 reserve 可释放。

### `resize_min_quota_reserve_file()`

SQL 设置最小限额时使用的公开 wrapper。

它调用 `adjust_min_quota_reserve_file(..., check_free_space=true)`，因此设置或修改最小限额时
会遵守 `diskquota.min_quota_free_space`。

### `release_min_quota_reserve_space()`

从某个 quota target 的 reserve 文件中借用真实文件系统空间。

处理步骤：

1. 打开目标 reserve 文件。
2. 用 `FileSize()` 读取逻辑大小。
3. 用 `get_reserve_file_allocated_bytes()` 读取真实分配字节数。
4. 只截断真实分配过 block 的部分。
5. 根据截断前后的真实 allocated blocks 返回实际释放字节数。

返回实际释放字节数对 temp 文件非常关键，因为后续只能恢复真实借出去的那部分空间。

### `restore_min_quota_reserve_space()`

恢复之前从某个 reserve 文件临时借用的空间。

它读取当前逻辑 reserve 大小，并在此基础上扩展实际借用的字节数。这里传入
`check_free_space=false`，因为这不是 DBA 新增 reserve，而是在恢复受保护目标临时借用过的空间。

## `diskquota.h` 中新增导出

这个提交新增两个运行时 reserve 操作接口：

- `release_min_quota_reserve_space()`：在文件扩展前为某个 target 借用 reserve。
- `restore_min_quota_reserve_space()`：恢复临时借用的 reserve。

这两个函数由 `quotamodel.c` 实现，并由 `diskquota.c` 的 `FileWrite` hook 路径调用。

## 与已有最大限额功能的关系

这个改动不替代已有最大限额 enforcement。

已有最大限额逻辑仍然通过 shared quota state、active-table tracking 和 enforcement hook
来阻止超过最大限额的写入。新的 reserve-borrow 路径只处理真实文件系统空间不足时的
最小限额保护。

两者职责不同：

- 最大限额决定对象是否允许继续写入，依据是配置的使用量上限。
- 最小限额 reserve 决定当操作系统文件系统写满时，受保护对象是否还能获得真实 block。

## 重要限制

这个提交只覆盖经过 PostgreSQL `FileWrite()` 的写入路径。

绕过 `FileWrite()` 的路径不在这个 extension hook 覆盖范围内。例如 WAL segment 创建或某些
直接 kernel 文件写入，如果也要求借用最小限额 reserve，需要额外 hook 或其他集成点。

temp 文件识别目前依赖路径中包含 `pgsql_tmp`。这是因为公开 `File` API 没有暴露 VFD 是否为
temp 文件。

## 建议验证场景

使用固定大小的文件系统，把 PostgreSQL `data_directory` 放在该文件系统上，为某个受保护
schema 或 role 设置最小限额，然后用其他用户填满剩余文件系统空间。

建议覆盖：

1. 文件系统写满后，受保护 schema 创建小的 unlogged 表。
2. 受保护 schema 插入足够多数据，使关系文件发生扩展。
3. 受保护 schema 执行会 spill 到 `pgsql_tmp` 的查询。
4. 受保护查询结束后，无保护 schema 在没有真实剩余空间时仍应创建或插入失败。
5. 已有最大限额测试仍应能拒绝超过最大限额的写入。

对于 temp-spill 场景，建议同时检查 SQL 执行结果和 `df` 看到的真实文件系统可用空间。
核心目标是确认 temp 文件删除后没有泄漏出可被无保护对象使用的真实空间。
