# WuwaTerm Telegram changelog

## 0.22.0

- SQLite 存储升级为 schema 4，分离热元数据与冷重试正文（#150）。`channel_queue.db`（权限 `0600`，含 `-wal`/`-shm`）改用 `journal_mode=WAL`、`synchronous=FULL`、`busy_timeout=5000`，仅保存不含正文与 HTML 的元数据。开启 `WUWATERM_CHANNEL_QUEUE_PERSIST=1` 且帖子实际进入重试队列时，重试正文写入惰性创建的 `<stem>.bodies.db`（`DELETE`/`EXTRA`/`secure_delete=ON`），直通投递成功不会创建该文件；投递开始、完成、过期、取消、被覆盖或转为 `delivery_unknown` 时立即删除并覆零对应正文行。
- 频道投递、回复 ID、投递标记、未知记录、队列任务与缓冲编辑整合进单表 `channel_posts`（#147）。`ChatSettings` 增加内存缓存，回复裁剪节流，限流器有界化（#146）；只读查询经独立只读 WAL 连接旁路写队列（#148、#150）；消除频道热路径全表扫描、多余唤醒与诊断时间戳 `fsync`（#149）。
- 现有 SQLite schema 2 和 schema 3 启动时无损迁移至 schema 4（开启任务持久化时将活跃重试正文迁入 `<stem>.bodies.db`；仍在 `DELETE`/`EXTRA`/`secure_delete=ON` 模式下重建 `channel_posts` 并执行 `VACUUM` 清理历史明文页，再切换为 WAL）。旧 JSON 与 schema 1 需先用 v0.21.0 开启任务持久化完成迁移后再升级，切勿删除 WAL。本版不再提供 `export-v1`，缺库且发现旧 JSON 时拒绝启动。详见 [State and recovery](README.md#state-and-recovery)。
- Schema 4（WAL 与冷库）不与 0.21.0 的 schema 2（DELETE）兼容。回退前先停机并保留完整状态目录与备份，切勿删除 `-wal`/`-shm` 或 `<stem>.bodies.db`；导出 schema 1 需使用 v0.21.0 处理升级前的已停机备份或 schema 2 数据库。
- 构建与依赖更新统一使用 `uv.lock` 作为唯一运行时锁文件，CI 与 Docker 构建直接由此导出带哈希的依赖清单，Dependabot 改用 `uv` 生态（#143、#145）。

## 0.21.0

- 群授权、公开模式和频道回复索引并入 `channel_queue.db`（SQLite schema 2）。升级前先停旧实例，备份完整状态目录、自定义路径下的状态文件和数据库日志。首次启动自动导入旧 JSON。仍支持旧版 WAL 校验和迁移，切勿删除 WAL。
- 回退到 0.20.12 前先停机，保留最新数据库及日志，用 [v0.21.0 的 `export-v1`](https://github.com/My-Denia/WuwaTerm-Telegram/blob/v0.21.0/README.md#state-and-recovery) 将最新状态导出到新目录。导出成功后再让旧版使用该目录。直接恢复升级前的备份可能丢失撤权、已完成投递和 `delivery_unknown` 记录。
- 频道回复 ID、投递标记清除和队列任务完成在同一事务中提交。结果未知时不会自动重发，可用 `/unknown_deliveries` 查看。默认队列任务和投递记录仅在内存中，需持续开启 `WUWATERM_CHANNEL_QUEUE_PERSIST=1` 才能跨重启保留。
- 空闲队列无任务可领取时跳过写事务。频道更新时间戳随下次诊断写入或正常停机保存。运行时由单个后台线程串行处理 SQLite 操作，慢提交仍会延迟其他状态操作，轮询和网络任务可继续运行。

## 0.20.12

- Telegram 拒绝手动重发后，频道投递记录恢复原有的 `is_edit` 标志，避免把编辑误记为新消息或把新消息误记为编辑。
- 测试用的样例词典每轮只构建一次，各用例使用独立副本。补充更新重放、轮询健康状态的 90 秒有效期和审核任务的默认数量与时限的回归检查。

## 0.20.11

- Telegram 长轮询超时延长至 30 秒，减少空闲唤醒。频道更新若只改变诊断时间戳，等下次状态变更或正常停机时再保存，省去逐次整文件写入和 `fsync`。
- 空队列清理和消息直通时先做只读检查，无需写入就跳过 SQLite 写事务。持久化队列仍使用 `journal_mode=DELETE`、`synchronous=EXTRA` 和 `secure_delete=ON`。
- 移除未使用的频道回复对账逻辑。0.20.10 至 0.21.x 保留旧版 WAL 校验和迁移，支持回退到 0.20.9。计划从 0.22.0 起，仍有非空旧版 WAL 的队列需先用最后一个 0.21.x 版本迁移。

## 0.20.10

- 持久化频道队列改用 SQLite DELETE 日志、EXTRA 同步和安全删除。启动时检查完整性并自动升级 0.20.9 的 WAL 库。升级前停掉旧进程，保留数据库旁的日志文件。
- 共享 Core 能力探测的等待者各自遵守取消和超时预算。Telegram 回复按分片降级为纯文本，避免从头重发。
- 开启 `WUWATERM_CHANNEL_QUEUE_PERSIST=1` 时回退到 0.20.9：正常停机后单文件 `channel_queue.db` 与 0.20.9 schema v1 兼容（表结构与 `user_version = 1` 不变），切回 0.20.9 启动即可自动重新启用 WAL。

## 0.20.9

- 频道队列改用 Python 标准库 SQLite WAL，替代手工全量重写 JSON 文件与三字典内存镜像：内存模式（`WUWATERM_CHANNEL_QUEUE_PERSIST=0`）使用 `:memory:`，落盘模式（`=1`）使用 `channel_queue.db`（权限 `0600`，`user_version = 1`，需支持 `-wal`/`-shm` 的本地 POSIX 文件系统）。
- 启用 `PRAGMA synchronous=FULL` 保障断电持久性，用 `PRAGMA secure_delete=ON` 将数据库中已删除的正文覆零并通过 WAL 检查点截断日志，校验 WAL 头与活跃帧 salt，清理忙碌时改由后台清扫任务单边退避重试（避免跨唤醒空转），并用事件驱动唤醒替代空闲轮询。
- 升级时若 `channel_queue.db` 尚不存在（或数据库有效、没有任务和投递记录且未标记已迁移），且存在旧版 `channel_queue.json`（或 `WUWATERM_CHANNEL_QUEUE_PATH` 仍指向 `.json`），启动会在单个事务内无损迁移待处理任务与投递记录，并将旧文件重命名为 `channel_queue.json.migrated.<ts>.bak`（权限 `0600`）；旧 JSON 损坏或现有 `.db`/`-wal` 损坏、版本不支持时均 fail-closed 并保留原文件。
- 抽取公共 `OperationExecutionBudget.run()`，合并 `channel.py` 与 `core_backend.py` 中重复的预算取消与总超时包装逻辑。
- 开启 `WUWATERM_CHANNEL_QUEUE_PERSIST=1` 时回退到 0.20.8：停机后运行 `python -m wuwaterm_telegram.channel_queue export-json state/channel_queue.db state/channel_queue.json` 导出 schema-v1 JSON，移走 `channel_queue.db` 及 `-wal`/`-shm` 后再启动 0.20.8；不要直接恢复旧的 `.migrated.<ts>.bak` 备份，以免重发升级后已投递的帖子。

## 0.20.8

- `/kb` 与「查词条」走 `knowledge-inspect-v1` 未命中官方词条或知识证据时，补做一次有界词典查询，在「可能是 Candidates」下展示最多 3 条非官方候选，不视为官方确认。
- 回复消息执行 `/kb <词条>` 时，优先围绕词条截取最多 400 字符的上下文，找不到词条时取消息开头，仅传入零模型调用的 `inspect` 接口。同步更新 Core 契约与 `/kb` 说明文档。
- 校验 `/v1/terms` 的 HTTP 200 响应格式（`_lookup_terms`），非 JSON 或 `matches` 不是列表时按 `invalid_response` 处理。
- 不改变配置和队列存储格式。停机后可回退到 0.20.7。

## 0.20.7

- 拒绝空译文、错位和重复回包。频道长文即使收到完成通知，也要核对全部应译范围。缺段时保留当前进程里已收到的有效前段，由原有队列限次续译。文字与格式片段不一致时只发送已核对的纯文本。
- 管理员可在 `/status` 查看未收到完整译文的帖子数。成功补发后移除对应记录。未知的 Telegram 发送结果仍不会自动重发。
- 不改变配置和队列存储格式。停机后可回退到 0.20.6。进程重启或 Core 缓存失效后，模型仍可能重新计算。

## 0.20.6

- 频道消息在限流期间多次编辑时，保留最新正文和最晚重试时间。队列重启后仍遵守等待期限，避免提前重试。
- 入队日志不再逐次统计整个待处理列表。队列状态仍可查询。配置和持久化格式不变。

## 0.20.5

- 频道投递等待 Telegram 回复期间，即使消息已过期，队列也不会因过期时间反复立即唤醒。到期仍清除正文，保留投递记录等待结果，不自动重发。
- 领取下一条任务无需排序整个待处理队列。配置和队列文件格式不变，可停机切回 0.20.4。

## 0.20.4

- Telegram 要求等待超过 60 秒时不再提前重发。符合恢复条件的频道消息交给原有队列，首次入队和重试都取 Telegram、Core 与队列退避时间中的最大值。超过消息有效期仍会过期。
- 投递结果不明时仍不自动重发。私聊等未使用频道队列的操作遇到长时间限流时可能没有回复。

配置和队列文件格式不变，可停机切回 0.20.3。

## 0.20.3

- 需要管理员权限时，翻译命令和审校按钮在连续两次连不上 Telegram 后提示稍后重试，避免把核验失败说成权限不足。原有静默设置和拒绝提示次数限制仍生效。
- 翻译、查词结果等待限流后重发仍遭限流时，若第二次要求等待不超过 60 秒，等到期并重新核对权限后尝试提示。不会再重发结果。等待过长、权限变化或提示本身发送失败时，仍可能看不到提示。
- 并发请求遇到 Core 限流时，较短的等待时间不再提前解除先前的限流。设置、频道队列和回复索引共用原子写入流程。

配置和状态文件格式不变。回退时停掉 0.20.3，使用原配置和状态目录启动 0.20.2。

## 0.20.2

### Telegram 里的变化

- 频道帖的译文发送或编辑时根本没连上 Telegram（连接没有建立，请求确定没有送达），以前记成「结果不明」、要管理员手动处置，现在进重试队列自动补发。请求可能已经发出的超时和断网仍记「结果不明」，不自动重发。
- 这种重试按现有队列规则走：最多 5 次，等待合计约 80 秒，另加每次翻译和连接的耗时；每次重试会重新翻译（词典直接命中除外）。全部失败后该帖算没发成，计入 `/status` 的「发送失败或结果不明」，不出现在 `/status unknown`。队列默认只在内存里，重启即清空。
- `/review` 三种发了命令或点了按钮却什么都收不到的情况，现在会回一条「网络出错」提示：排队等别人相同内容的审校结果、「刚审校过」的旧消息已不在而改发普通回复、点按钮取修订译文时，连不上 Telegram 复核管理员身份；以及修订译文发送失败。权限已撤销时仍然不回应。
- 「网络出错」提示的下一步改为「重新发送命令或再点一次按钮」。

### 从 0.20.1 升级

不需要改配置，状态文件格式没有变化。

### 回退

停掉 0.20.2，用相同的配置和当前状态目录启动 0.20.1 镜像即可。0.20.2 上面列出的问题会一起回来。

## 0.20.1

### Telegram 里的变化

- `/tr`、`/term`、`/sentence`、`/kb` 的回复因为连不上 Telegram 没发出去时，会自动再试一次。仍然失败，或者无法确认是否已送达时，机器人回一条「网络出错，这条回复可能没送达或不完整」的提示，请你重新发送命令。结果本身不会自动重发。
- 群里发结果前要向 Telegram 复核管理员身份。复核时连不上 Telegram，以前结果会被静默丢掉，现在回同样的提示。`/review` 已经算好的报告会保留（最多 30 分钟，机器人重启即清空），复核通过后重新提交同样的内容即可取回，不再调用模型。
- 修复：`/review` 的报告没发成之后，提交者即使已经失去权限，仍能把报告取走。现在发送报告前都实时复核权限。
- 等待重试期间权限被撤销时，结果和提示都不再发到群里。
- `/review` 分多条发送的报告，后面几条连不上 Telegram 时也会重试一次。

频道帖子的翻译、排队和投递没有变化。

### 从 0.20.0 升级

不需要改配置，Core 最低版本仍是 0.39.0，状态文件格式没有变化。从 0.19.1 或更早版本直接升级时，先看下面 0.20.0 一节的升级说明。

### 回退

停掉 0.20.1，用相同的配置和当前状态目录启动 0.20.0 镜像即可。0.20.0 上面列出的问题会一起回来。

## 0.20.0

### 和以前不一样的地方

- 译文发出前仍然拦两种情况：译文为空、内部占位符漏进译文。严重截断照旧只记日志。对数字、段落数、行数的提示取消了；它们以前只写进日志和计数，不拦发送。
- `/review`：单个段落超过 1800 字时，不再按标点硬切开审校。原文和译文这一段的非空行数相同、每行都不超过 1800 字时，按行对照；否则请你在原文和译文的对应位置各插入空行后重新提交。
- 用全角字母拼写的版本号、剧透标记不再识别和去掉。去掉标记时，不再连带删掉标记前面的横线或装饰行。
- 彝文和私用区字符不再按汉字计数，影响自动判断翻译方向和频道语言门槛。

### 运行和部署

- 机器人不再内嵌 Core 包，翻译照旧通过 HTTP 调 Core。镜像更小，启动时不再核对 Core 版本。
- 轮询遇到网络错误时只记一行 WARNING，不再打印整段堆栈。
- `operations identity` 只报机器人版本和构建提交。
- 发版产物是 wheel、sdist、`image.oci.tar` 和 `SHA256SUMS`，没有 `bundle.json` 和 Core 的 wheel。部署核对改用 `SHA256SUMS`、镜像的 revision 标签和镜像 ID。

### 从 0.19.1 升级

不需要改配置，Core 最低版本仍是 0.39.0。队列文件由 0.8.0 到 0.19.1 任一版本读过的部署，直接换镜像即可。

只有一种情况要先处理：从 0.7.0 或更早版本直接升级，开启了队列存盘（`WUWATERM_CHANNEL_QUEUE_PERSIST=1`），并且停机时有帖子正在翻译或发送。0.20.0 不认这种旧记录，会锁住队列、暂停频道自动翻译，原文件保持不动，`/status unknown` 里有提示。处理办法：停掉 0.20.0，启动一次 0.19.1 让它转换记录，停掉后再换回 0.20.0。0.19.1 会把这类帖子记为投递状态未知，不会自动重发。

不需要保留队列时，也可以发 `/status unknown reset-corrupt`：原文件改名备份，队列清空后恢复自动翻译；里面还没翻的帖子和投递状态未知的记录不再处理。

### 回退

停掉 0.20.0，用相同的配置和当前状态目录启动 0.19.1 镜像即可。0.19.1 能读 0.20.0 写下的队列文件。

## 0.19.1

### Telegram 里的变化

- 有些帖子第一次到达机器人时就带着编辑标记，以前会被永久跳过，现在照常翻译，之后再改也只改那条回复。机器人启动之前发布、又没有任何记录的帖子仍然跳过。
- 长帖或带格式的帖子，Core 处理时间用完、却一段新内容都没翻出来时，会稍后重试，不再直接放弃。重试次数和有效期的上限不变。
- 长帖或带格式的帖子里有版本标签、剧透标记这类行时，译后检查不再把它们误报成漏行或多出的数字。

### 从 0.19.0 升级

不需要改配置，Core 最低版本仍是 0.39.0。

### 回退

停掉 0.19.1，用相同的配置和当前状态目录启动 0.19.0 镜像即可，状态文件格式没有变化。

## 0.19.0

### Telegram 里的变化

- 超过 2000 字的长帖和带格式的帖子，改由 Core 处理。长帖分段翻译时，后面的部分除了参照上一段，还会参照前文已经用过的译名。超长或带格式的翻译命令走同一条路。
- 长帖翻到一半遇到限流或断线，重试时从没翻完的地方接着翻，翻好的部分不重翻。进度只记在内存里，帖子又被改过就从头翻。机器人重启后，排队中的帖子只有在开启了队列存盘（`WUWATERM_CHANNEL_QUEUE_PERSIST=1`，默认关闭）时才会从头翻；没开启就不再翻，`/status` 会计入数量。
- 调用次数快用完时，帖子的修改版会排队稍后再翻，不再直接丢掉；排队期间又改了，只翻最新的一版。重试次数和有效期的上限不变，超过后这次修改仍可能更新不上，`/status` 会列出数量。
- 启动时遇到网络错误会重试几次，不会一次失败就退出。

### 从 0.18.1 升级

先把 Core 升到 0.39.0 或更高，再升机器人。不需要改配置，现有设备令牌的权限够用。

Core 低于 0.39.0 时，2000 字以内的纯文字照常翻译。长帖和带格式的帖子会排队重试，超过次数或有效期就不再翻，`/status` 会提示 Core 不支持文档翻译；对这类内容用翻译命令，会回复暂时无法翻译。

### 回退

停掉 0.19.0，用相同的配置和当前状态目录启动 0.18.1 镜像即可。0.18.1 能读 0.19.0 写下的回复索引、`/status` 记录和保存在磁盘上的重试队列。翻到一半的进度不会带过去。开启了队列存盘时，排队中的帖子会从头翻；没开启时不再翻。

## 0.18.1

### Telegram 里的变化

- 频道短时间连发多帖、被服务限流时，帖子会按服务要求的时间等待后重试，不再因为限流直接漏翻。重试次数和有效期的上限不变。
- `/status` 会显示最近一次收到频道更新的时间，以及近 7 天没翻成或没发成的数量和大类。这些记录写进状态目录，过几天、重启或升级后仍然查得到。从 0.18.1 起开始记，之前的帖子不会补记。

### 从 0.18.0 升级

不需要改配置。

### 回退

停掉 0.18.1，用相同的配置和当前状态目录启动 0.18.0 镜像即可。0.18.0 不认识这次新增的记录，会在下次保存时丢掉；回复索引不受影响。

## 0.18.0

### What changes in Telegram

- `/review` explains why it could not judge a term. For example, if a name appears twice in the source and once in the translation, the report explains that it cannot safely match the occurrences.
- Short formatted translations now show **查词条** when the dictionary has no match. The translation keeps its formatting.
- When Core has no model configured, translation commands can still replace known terms with official names. For example, 今汐装备了声骸 becomes Jinhsi装备了Echo. The rest of the sentence stays in the source language.
- When Core reports that the model quota is exhausted, translation commands say so.

### Upgrade from 0.17.0

The bot now requires the Core HTTP API. Existing `http` and `auto` deployments with a working `WUWATERM_CORE_API_URL` need no configuration changes.

The bot stops before polling if `WUWATERM_CORE_MODE=local` or the URL is missing. To migrate, start Core with your dictionaries, set `WUWATERM_CORE_MODE=http`, and set `WUWATERM_CORE_API_URL` to the address reachable from the bot. Set `WUWATERM_CORE_API_TOKEN` to a Core device token with `meta` and `translate` scopes.

Stop the old bot before switching versions. Compose now mounts only the writable state directory. If settings, the reply index or the persistent queue still live beside the old dictionary, move them to the [state directory](README.md#state-and-recovery) first. Preserve existing state files and keep a backup.

The Python dependency remains `wuwaterm>=0.32.2,<1.0`. The verified build still pins Core 0.33.0 and the Linux native kernel wheel 0.4.4.

### Roll back

Stop 0.18.0 and restart the 0.17.0 image with the same HTTP configuration and current state directory. The state format is unchanged. Keep one poller running and run `python -B -m wuwaterm_telegram.operations health` and check `/status unknown` before retrying any delivery.
