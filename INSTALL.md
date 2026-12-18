# Установка hermes-tg-console

Плагин для Hermes Agent: один Telegram-бот как пульт — выбор агента (профиля),
список его чатов, подключение к чату, потоковый ответ, вложения, HTML-экспорт
диалога/вызовов, вопросы `clarify`/запросы подтверждения, kanban-продолжения.

## Требования

- Hermes Agent с поддержкой плагинов (`hermes` в PATH) и включённым Telegram-каналом (`TELEGRAM_BOT_TOKEN` в `.env` профиля `default`).
- `git` (для установки с GitHub). Опционально `gh` для приватных репозиториев.
- Python-зависимости плагину не нужны: используется `telegram` (python-telegram-bot), уже установленный вместе с Hermes.

## Установка агентом (одна команда)

Скажите агенту Hermes (в любом чате, профиль `default`):

> Установи плагин из https://github.com/ArsStels/hermes-tg-console , включи его и перезапусти gateway.

Или выполните сами:

```bash
hermes plugins install https://github.com/ArsStels/hermes-tg-console --enable --yes-deps
```

Приватный репозиторий: предварительно `gh auth login` (или `GITHUB_TOKEN` в `.env`)
либо клонируйте вручную и укажите локальный путь:

```bash
git clone https://github.com/ArsStels/hermes-tg-console
hermes plugins install <путь_к_папке> --enable
```

## Установка вручную (файлами)

1. Скопируйте содержимое репозитория в `<hermes-home>/plugins/hermes-tg-console/`
   (обычно `~/.hermes/plugins/hermes-tg-console/` или
   `C:\Users\<user>\AppData\Local\hermes\plugins\hermes-tg-console\`).
   В папке должны лежать `plugin.yaml`, `__init__.py`, `console.py`.
2. Включите плагин в `config.yaml` профиля `default`:

   ```yaml
   plugins:
     enabled:
       - hermes-tg-console
   ```

   или командой `hermes plugins enable hermes-tg-console`.
3. Перезапустите gateway:

   ```bash
   hermes gateway restart --detach
   ```

4. Проверьте `logs/gateway.log` (или `logs/agent.log`) — должны быть строки
   `tg-console: adapter methods wrapped`, `tg-console: callback handler wired`.

В Desktop то же самое: плагин серверный, Desktop его не требует — он просто
работает через тот же gateway.

## Проверка

1. В Telegram напишите боту `/tghelp` — появится справка консоли.
2. `/agents` — список профилей (агентов); `/chats` — чаты выбранного;
   `/new` — новый чат; `/cancel` — выйти из чата.
3. Любое сообщение в открытом чате уходит агенту; фото/файлы — вложениями.
4. `📜 HTML` / `🧾 Вызовы` — HTML-экспорт (лежит в
   `plugin-data/hermes-tg-console/exports/`).

## Заметки для агента-установщика

- Плагин регистрируется через `ctx.register_telegram_handler(...)` и оборачивает
  методы штатного Telegram-адаптера профиля `default`; отдельных ботов не создаёт.
- Пользуется приватными API ядра (`gateway.run._async_profile_runtime_scope`,
  `hermes_cli.gateway_client.connect_gateway`) — это ожидаемо, `plugins validate`
  выдаст предупреждение `private core imports`, установку не блокирует.
- Состояние: `plugin-data/hermes-tg-console/state.json`; чаты/история читаются
  read-only из `state.db` профилей (включая скрытые `kanban`-сессии).
- Вопросы `clarify` и запросы подтверждения приходят в Telegram; подтверждение
  ждёт 25 минут (`approvals.timeout: 1500`) и авто-отклоняется по таймауту.
- После установки/обновления нужен `hermes gateway restart --detach`
  (перезагрузка плагина без рестарта не перевязывает platform-хуки).
