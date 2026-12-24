# WuwaTerm Telegram changelog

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
