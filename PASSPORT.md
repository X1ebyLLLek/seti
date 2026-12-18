# Паспорт реализации

Вихарев Данила Александрович, ИСБ-123. Упрощённый уровень. Пути ниже даны от корня проекта.

| Параметр | Значение | Где в коде или данных |
|---|---|---|
| Тег, хеш коммита | `defense-v1`, полный SHA показывает команда `1` и экран 1 при запуске | `git rev-parse defense-v1^{commit}`, scripts/defend.py, version |
| Конфигурация | 15 процессов, star, k=3, ALPHA=3, R=3, минимум 2 ACK, два ретранслятора | overlay/config.py, scripts/defend.py, Lab.config, runs/live-*/configs |
| Язык и библиотеки | Python 3.10, asyncio, TCP, ssl, cryptography, msgpack | requirements.txt, overlay/transport/transport.py |
| Сериализация | MessagePack, бинарный заголовок 24 байта, payload до 65 536 байт, текст до 16 384 байт UTF-8 | overlay/protocol/codec.py, pack и overlay/protocol/frame.py, encode_frame |
| NodeID | SHA-256 от ASCII «ed25519», нулевого байта и 32 байт открытого ключа в этом порядке | overlay/identity/identity.py, canonical_encode и node_id_from_public_key |
| Канал | TLS 1.3, взаимная проверка сертификатов на каждом участке и между концами туннеля | overlay/security/tls.py, _context и _finish. Сквозная сессия в overlay/app/messaging.py, _setup |
| Ожидаемый NodeID | secure_client сравнивает ID из HELLO_ACK с ожидаемым. _check_binding проверяет ID по ключу сертификата. _finish сверяет сертификат и хеш начального обмена | overlay/security/tls.py. При первом входе без ожидаемого ID нет независимого подтверждения личности seed |
| Защита от повтора | TLS и проверка пары sender_node_id, message_id. История messages.jsonl восстанавливает seen после запуска | overlay/app/messaging.py, on_app_message и _load_seen. Повтор тела проверяет repeat_last |
| Остановка lookup | В ближайших k кандидатах без отказов после пополнения нет NEW либо выполнены 32 раунда. Для успеха цели нужен её ответ | overlay/node/node.py, lookup_node вызывает overlay/dht/lookup.py, Lookup.run |
| Выбор ретрансляторов | Случайная выборка без повторений из таблицы, кроме себя, адресата и исключённых узлов. Прямого резервного пути нет | overlay/tunnel/manager.py, build_to вызывает select_relays |
| Пороги туннеля | Зонд при простое 1 с, просрочка ACK свыше 2 с. Первый интервал с просрочкой даёт DEGRADED, второй подряд DEAD. Разрыв TCP может сразу дать DEAD | overlay/config.py, overlay/tunnel/manager.py, _monitor и _set_dead. Восстановление в overlay/app/messaging.py, _recover |
| Запись и срок | Ключ SHA-256 от байтов «node:» и бинарного NodeID. Ed25519, TTL 180 с, republish 90 с. Выбирается наибольшая версия среди полученных допустимых копий | overlay/dht/records.py, record_key и validate_record. overlay/node/node.py, publish_self и put_record |
| Расширение | Передача записи при знакомстве с новым близким узлом даже при полном bucket. Передающий сам входит в R ближайших по своей таблице | overlay/node/node.py, _hand_off_records. История исправлений в results/README.md |

## Проверка чисел

Команда `python scripts/defend.py --results` читает десять файлов `results/experiments-20261026-053315/{star,ring}/run-*/lookups.csv`. Успех означает ответ запрошенного узла. Это архивная серия с меткой 5ebcc62 из метаданных опытов. Источник версии стенда на защите — Git. Измерения заново выполняет `python scripts/run_experiments.py`.

## Порядок показа

См. [запуск и команды](docs/defense.md), [декларацию](AI-DECLARATION.md) и [историю испытаний](results/README.md).
