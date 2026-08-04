# AgentFlow benchmark results

> Шаблон. Заполняйте только фактически измеренными значениями. Не заменяйте
> отсутствующие данные нулями — используйте `N/A` и объясните причину.

## Метаданные запуска

| Поле | Значение |
|---|---|
| Дата и время | |
| Git commit | |
| Сценарий | |
| Длительность | |
| VUs / workflows | |
| ОС и архитектура | |
| CPU / RAM | |
| Docker / k6 version | |
| Конфигурация сервисов | |
| Размер исходных данных | |

## Результаты

| Метрика | Значение | Источник |
|---|---:|---|
| Throughput, HTTP req/s | | k6 `http_reqs` |
| Throughput, workflows/s | | k6 `iterations` / duration |
| Average HTTP latency, ms | | k6 `http_req_duration.avg` |
| HTTP p50, ms | | k6 `http_req_duration.p(50)` |
| HTTP p95, ms | | k6 `http_req_duration.p(95)` |
| HTTP p99, ms | | k6 `http_req_duration.p(99)` |
| HTTP error rate, % | | k6 `http_req_failed` |
| Average workflow duration, ms | | `workflow_duration_ms.avg` |
| Workflow p95, ms | | `workflow_duration_ms.p(95)` |
| Workflow p99, ms | | `workflow_duration_ms.p(99)` |
| Workflow error rate, % | | `workflow_error_rate` |
| Kafka consumer lag | | `platform_kafka_consumer_lag` |
| Peak active runs | | `platform_active_runs` |
| Retry count | | `platform_retry_count` |
| Idempotency cache hit ratio, % | | `platform_cache_hit_ratio` |

## Сравнение уровней параллелизма

| Workflows | Throughput | Avg latency | p50 | p95 | p99 | Error rate | Avg workflow duration |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 10 | | | | | | | |
| 50 | | | | | | | |
| 100 | | | | | | | |

## Сценарии отказов

| Сценарий | Ожидаемое поведение | Фактическое поведение | Recovery time | Потери/дубли | Статус |
|---|---|---|---:|---|---|
| Медленный Mock LLM | Run завершается в пределах budget | | | | |
| Timeout инструмента | Run failed, timeout учтён | | | | |
| Ошибка LLM | Retry, затем Run failed | | | | |
| Повторная доставка Kafka | Один логический запуск | | | | |
| Перезапуск worker | Run безопасно продолжается | | | | |
| Недоступный Qdrant | Контролируемый failed | | | | |
| Отмена Run | Terminal status cancelled | | | | |

## Наблюдения

- Узкие места:
- Неожиданные ошибки:
- Изменение Kafka lag:
- Поведение retries/circuit breaker:
- Использование CPU/RAM:

## Выводы и следующие действия

- 
