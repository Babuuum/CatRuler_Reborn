# CatRuler: независимые кандидаты для изображений

Сверка 17 декабря 2026 г. по пользовательскому списку. Цель: три художественно разные модели с API, без списаний и без платного обхода лимита. Наличие Free, открытых весов или демонстрации не равно живому, коммерчески пригодному и безопасному для бюджета API. Вживую проверены FLUX.2 Klein, FLUX.1 Schnell и Phoenix в общем Workers-пуле, а также отдельный анонимный Classic Sana. См. [точные результаты](model-live-status.md#релизный-ручной-прогон-результаты-без-публикации).

| Кандидат | Что подтверждено | Что осталось |
| --- | --- | --- |
| BigModel CogView-3-Flash | [Официально бесплатная text-to-image модель](https://docs.bigmodel.cn/cn/guide/models/free/cogview-3-flash), API с ключом, есть 1024×1024, [контракт API](https://docs.bigmodel.cn/api-reference/模型-api/图像生成.md). | Не подходит по решению владельца: выключена по умолчанию и не входит в рабочий реестр. Только явно выбранная офлайн-диагностика. Не подтверждены доступ аккаунта, суточная квота и отсутствие списаний/долга за пределами бесплатного режима. Генерацию не запускали. |
| Agnes Image 2.1 / 2.0 Flash | [Официальный API и точные ID](https://github.com/AgnesAI-Labs/AgnesAI-Models), [Free/default и фактические RPM](https://github.com/AgnesAI-Labs/AgnesAI-Models/blob/main/docs/TOKEN_PLAN_FAQ.md): 20/10/1/1 для 1K/2K/3K/4K. 4 000 изображений в день относятся к подписке, не Free. | Приоритет №2, сначала 2.1, затем 2.0; преимущество 2.1 по качеству и 2.0 по скорости пока гипотеза, замеров не было. Нужен именно Free/default ключ и проверка, что нет автооплаты. Дневной лимит и условия аккаунта неизвестны. |
| Pollinations Classic / Sana | [Официальный анонимный API](https://github.com/pollinations/pollinations/blob/main/.claude/skills/pollinations-api/SKILL.md), лимит 1 запрос/45 секунд на IP, до 768×768, водяной знак. Не тот API, где используется платный `flux`. | Запас для экспериментов, а не первый выбор для паблика. Релизная проверка: 2 картинки 768×768, из них 1 cache HIT и 1 cache MISS. |
| ModelScope / Qwen-Image-2.1, Z-Image | [Каталог и API Qwen](https://modelscope.cn/models/Qwen/Qwen-Image-2.1), [платформа заявляет бесплатные вызовы для некоторых моделей](https://modelscope.cn/posts/1409). | Не принимать цифру 250 изображений/день за факт. Нужны точный ID, бесплатная квота в кабинете и подтверждение условий именно для предполагаемого использования. До этого только кандидат для исследования. |
| Leonardo Phoenix 1.0 | [Cloudflare ID `@cf/leonardo/phoenix-1.0`](https://developers.cloudflare.com/workers-ai/models/phoenix-1.0/); прайс тарифицирует плитки и шаги, независимого бесплатного маршрута не подтверждено. | Релизная проверка: 2/2 JPEG 512×512; второй независимый бесплатный пул не подтверждён. |
| Z-Image Base / Turbo | [У Base открытые веса](https://huggingface.co/Tongyi-MAI/Z-Image). [Облачный Turbo у Pruna через Cloudflare](https://developers.cloudflare.com/ai/models/pruna/z-image-turbo/) стоит 0,005 USD за картинку. | Платный Turbo не вызывать. Точный Base API есть у fal, но он платный ($0.01/MP). Бесплатный хостинг Base с API не подтверждён; ModelScope отдельно требует проверку. |

Kandinsky Lab и FusionBrain не тестировать до ответа провайдера по запросу владельца. Для офлайн-сравнения используются те же семь художественных стилей CatRuler, одна модель и один кот на прогон. Реальное сравнение отдельно требует разрешения на каждую модель и подтверждения отсутствия списаний за весь пакет. Ссылки на официальные ресурсы не заменяют финансовый аудит сервиса.


## Таблица квот пяти кандидатов

Дата сверки всех строк: **17.12.2026**. Phoenix и Classic Sana проходили ручную живую проверку, но не производственный допуск. Метаданные и mock-ответы не проверяют ключ,
заранее не подтверждают отсутствие задолженности и не авторизуют запуск.

| Точный маршрут | Публикуемый лимит и его область | Цена, поведение после порога, статус ключа |
| --- | --- | --- |
| Cloudflare Phoenix 1.0 `@cf/leonardo/phoenix-1.0` | [Model](https://developers.cloudflare.com/workers-ai/models/phoenix-1.0/), [pricing](https://developers.cloudflare.com/workers-ai/platform/pricing/), [limits](https://developers.cloudflare.com/workers-ai/platform/limits/): 530 Neurons за плитку 512² + 10 за шаг; общий 10 000 Neurons/аккаунт/сутки (00:00 UTC), не отдельная бесплатная квота. Лимит по умолчанию для изображений 720 RPM. | Публикуемая единичная цена: $0.00583/плитка и $0.00011/шаг; у Workers Free после исчерпания [429/3036](https://developers.cloudflare.com/workers-ai/platform/errors/), на Paid сверх включённого порога $0.011/1000 Neurons. Допуск точного аккаунта/ключа Phoenix и остаток неизвестны. Прямой [Leonardo API](https://docs.leonardo.ai/docs/getting-started) требует купленные кредиты, бесплатный веб-тариф не является бесплатным API. |
| BigModel `cogview-3-flash` | [Rate limit](https://docs.bigmodel.cn/cn/api/rate-limit.md): модель, аккаунт и уровень определяют численный предел одновременных запросов; значение в кабинете, 1302 означает ограничение частоты, 1305 перегрузку. Это не дневная квота; число в сутки, её таймзона и остаток неизвестны. | [Прайс](https://docs.bigmodel.cn/cn/guide/start/pricing.md) сообщает нулевую цену точного ID `cogview-3-flash`, не всех моделей CogView. Порог после бесплатного режима, возможность долга и жёсткая остановка для аккаунта не подтверждены. Bearer-ключ локально не проверялся. |
| Agnes `agnes-image-2.1-flash` | [Free/default](https://github.com/AgnesAI-Labs/AgnesAI-Models/blob/main/docs/TOKEN_PLAN_FAQ.md): 20/10/1/1 RPM для 1K/2K/3K/4K. 4 000/сутки относятся к Token Plan, не к Free/default. Число в сутки, время сброса, общность ключей/аккаунта и остаток не подтверждены. | [Модель и API](https://wiki.agnes-ai.com/en/docs/agnes-image-21-flash.md) описывают Angel User Trial, не обещание постоянной бесплатности. [Официальный прайс](https://wiki.agnes-ai.com/en/docs/pricing.md): стандартная цена для 1K/2K/3K/4K — $10/$18/$21/$24 за 1000 кадров; в Angel User Trial для default сейчас $0. Agent Plan списывает Credits по стандартной цене с учётом скидки плана; акция на него не распространяется. Дата завершения акции, жёсткая остановка и допуск конкретного Free/default ключа не подтверждены. |
| Pollinations Classic `sana` | [Quick Start](https://github.com/pollinations/pollinations/blob/main/gen.pollinations.ai/src/docs/quick-start.md) и [API guide](https://github.com/pollinations/pollinations/blob/main/.claude/skills/pollinations-api/SKILL.md): один запрос изображения на IP за 45 секунд, максимум 768×768, без общего дневного числа в источнике. | Анонимно, ключа/карты/платежа нет, результат с водяным знаком; превышение документировано как 402 FREE_LIMIT + Retry-After. Это не современный `flux` и не его баланс. Фактический остаток IP неизвестен; два успешных ответа зафиксированы в ручном прогоне. |
| Z-Image **Base** | [Открытые веса](https://huggingface.co/Tongyi-MAI/Z-Image); [API fal Base](https://fal.ai/models/fal-ai/z-image/base/api) подтверждает идентичность `fal-ai/z-image/base`, но бесплатный остаток, численная квота, период и бесплатная жёсткая остановка не подтверждены. | [Прайс fal](https://fal.ai/models/fal-ai/z-image/base): $0.01/MP, расход после запроса. Блокирован: `blocked_no_verified_free_route`; платный путь требует `FAL_KEY`; ключ не запрашивался и не проверялся. [Alibaba](https://www.alibabacloud.com/help/en/model-studio/z-image-api-reference) документирует Turbo, не подтверждает бесплатный Base. |

Для остальных уже известных моделей см. [реестр лимитов CatRuler](model-live-status.md#лимиты-квоты-и-цена-весь-рабочий-реестр).


## Запуск офлайн-проверки контракта

Одна модель, один кот, ровно семь штатных стилей, никаких провайдерских
вызовов и публикаций. Запуск из корня проекта, как и прочие функциональные тесты:

```bash
python -m tools.functional.cat_styles --offline-contract --model agnes_image_21_flash --cat Мурзик --output /tmp/catruler-agnes-run
```

В новой папке находятся `manifest.json` и `report.html`. `provider_requests` —
число реальных вызовов (в этом режиме всегда 0), `fixture_http_requests` —
число обращений к локальной имитации HTTP. Время измеряет только имитацию;
изображения не генерируются. Модели: `cf_phoenix_1`,
`bigmodel_cogview3_flash`, `agnes_image_21_flash`, `pollinations_classic_sana`.
`z_image_base` выводит семь блокировок без запросов и завершает тест с кодом 2.
Эти ключи не добавляют модели в рабочий реестр; `--opt-in` по-прежнему
не отправляет запросов. Для отключённого BigModel ручная диагностика имитирует загрузку только с точного
`cdn.bigmodel.cn`; документация не гарантирует его как реальный домен ответа.

### Pollinations Free API Classic: один ручной запрос

Локальная команда CatRuler, не рабочий реестр и не автопостинг. Без `--live`
показывает план, не пишет файлы и не делает сетевых запросов:

```bash
python -m tools.functional.classic_sana --prompt 'Cat samurai in Nihonga style' --output /tmp/catruler-sana-run --live
```

Только анонимный HTTPS GET к `image.pollinations.ai`, точная модель Sana,
до 768×768. Ключи, перенаправления и переход на Modern API отсутствуют.
Результат записывается только после проверки размера, типа и формата; каталог
должен быть новым. При `402 FREE_LIMIT` команда показывает численный
`Retry-After` при наличии, но запрос не повторяет. После ошибки сети
повтор также только вручную: исход первой генерации может быть неизвестен.
Отдельный семистилевой режим остаётся офлайн; команда не меняет рабочую
модель, приоритеты и расписание публикаций.

Внешний ручной smoke тем же маршрутом: HTTP 200, JPEG 768×768,
86 287 байт, 3.59 с, `x-cache: MISS`. Это проверка сервиса, не живой
прогон новой CLI-команды.


Modern FLUX не заменяет этот маршрут: в [современном каталоге](https://gen.pollinations.ai/image/models)
алиас `flux` соответствует `black-forest-labs/flux.1-schnell` с
`completionImageTokens=0.002` Pollen. `paid_only=false` означает доступность
не только по платным кредитам, но не нулевую цену. Релизный прогон ограничился
чтением каталога, без вызова генерации.
