# VK: пользовательское разрешение на фото

CatRuler использует два разных ключа:

- Ключ сообщества, уже привязанный к каналу, для `wall.post`.
- Временный пользовательский токен с `scope=photos` для `photos.getWallUploadServer`
  и `photos.saveWallPhoto`. При его отсутствии или истечении публикация с фото
  останавливается; текст без фото работает по-прежнему.

## Привязка оператором

1. Установите для приложения и воркера один и тот же абсолютный
   `VK_PHOTO_AUTH_FILE` вне Git, например в закрытом каталоге данных приложения.
   Файл должен быть доступен тому же системному пользователю, который запускает
   воркер. При работе в контейнере смонтируйте каталог с файлом только для чтения
   в воркер. Используется тот же `ENCRYPTION_KEY`, что и у приложения.
2. Из корня проекта в интерактивном терминале выполните:

   ```bash
   python -m tools.vk_authorize --app-id 52208947 \
     --channel-id UUID_КАНАЛА_В_CATRULER --group-id ID_СООБЩЕСТВА \
     --user-id ID_ПОЛЬЗОВАТЕЛЯ_ВК
   ```

3. Откройте показанный официальный URL в своём браузере, войдите как
   администратор сообщества и подтвердите доступ к фото. Из адресной строки
   скопируйте **конечный URL** обратно в скрытое поле этой же команды.
   Не отправляйте его в чат и не передавайте через аргументы командной строки.
4. Команда проверит `state`, пользователя, срок и получение адреса загрузки.
   Она не загружает фото и ничего не публикует. Сохраняется только шифрованный
   файл с правами 0600, привязанный к UUID канала и ID группы; он заменяется
   атомарно только после успешной проверки.

Это операторский legacy OAuth для уже существующего приложения и одного канала.
Автоматического продления нет; после истечения повторите привязку. Если VK
отвечает `invalid scope`, этот App ID не выдал запрошенные права: не
переключайте приложение на чужие идентификаторы. Не используйте постоянный
или присланный в чат токен; выполните новую авторизацию.

## Local readiness check (no VK request)

Use the same runtime configuration and service user that will publish. Pass
the configured channel UUID and VK group ID; do not pass OAuth responses or
credentials as command arguments.

```bash
python -m tools.vk_authorize --check-authorization --channel-id CHANNEL_UUID --group-id VK_GROUP_ID
```

The check reads the private encrypted grant without modifying it. JSON
`ready_local` (exit 0) means it matched both supplied IDs and had more than
900 seconds left at the time of the check. JSON includes expiration as
Unix seconds and remaining whole seconds, when safely available. Exit 1
means missing/invalid/mismatched authorization, expiry, or insufficient
remaining validity. `db_verified` and `vk_verified` are always false:
this does not check DB ownership, live VK revocation, upload rights or
publication. A revoked or expired token requires interactive authorization;
this command does not obtain, refresh, or print any token.
