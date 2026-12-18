"""hermes-tg-console — пульт-консоль в Telegram для Hermes.

Один Telegram-бот (адаптер профиля default) может переключаться между
профилями (агентами) и их чатами, подключаться к выбранному чату, писать в
него как из обычного диалога, получать потоковый ответ в Telegram и
экспортировать диалог/вызовы инструментов в HTML.

Регистрируется через ``ctx.register_telegram_handler(factory)``: фабрика
вызывается адаптером при connect() ДО регистрации его собственных PTB-хендлеров,
поэтому мы оборачиваем методы адаптера (_handle_command / _handle_text_message /
_handle_media_message) и добавляем CallbackQueryHandler с префиксом ``tg:``.
"""
from __future__ import annotations


def register(ctx) -> None:
    from .console import attach_to_adapter

    ctx.register_telegram_handler(attach_to_adapter)
