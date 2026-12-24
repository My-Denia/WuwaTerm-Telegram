# WuwaTerm Telegram changelog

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
