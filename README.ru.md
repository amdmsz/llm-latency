# llm-latency (`v0.5.0`): Бенчмарк TTFT p50/p95, детектор фейкового SSE-стриминга и 5-этапный верификатор LLM API-шлюзов

[English (`README.md`)](./README.md) · **Русский** · [فارسی (`README.fa.md`)](./README.fa.md)

> **Ключевые факты (проверено 12 декабря 2026 г.)**
> - **Ноль внешних зависимостей (`v0.5.0`, MIT)**: однофайловый CLI на стандартной библиотеке Python 3.9+ (`http.client`, `ssl`, `time.perf_counter`, `json`) для тестирования **3 нативных протоколов** — Anthropic Messages (`/v1/messages`), OpenAI Responses (`/v1/responses`) и OpenAI Chat Completions (`/v1/chat/completions`).
> - **5 детерминированных проверок шлюза (`--full-audit`)**: **(1)** замер `TTFT p50/p95` и точности поля `usage`, **(2)** детекция буферизованного фейкового SSE-стриминга при пороге `burst_ratio >= 0.80` на интервалах `< 5.0 мс` (`--detect-fake-stream`), **(3)** 2-ходовая проверка кэша промптов `0.1x` на префиксе `~2 400` токенов (`--verify-cache`), **(4)** валидация вложенной `strict: true` JSON Schema (`--verify-schema`) и **(5)** проверка криптоподписи `thinking.signature` с подменой 1 байта на 2-м ходу и ожиданием отказа `HTTP 400` (`--verify-signature`).
> - **Сравнение с открытым эталоном `CC BY 4.0` (`2026-12-12`)**: флаг `--compare-baseline` сопоставляет локальную задержку вашего VPS с живой телеметрией ([byesu.com/benchmarks/ru](https://byesu.com/benchmarks/ru?aff=RULP&lang=ru) · [amdmsz.github.io/ru/](https://amdmsz.github.io/ru/)): `claude-opus-5-5` (`99.97%` 7d, `1.86 с` p50 / `5.17 с` p95), `gpt-6.2-sol` (`4.30 с` p50 / `19.59 с` p95), `deepseek-v4.1-flash` (`2.10 с` p50, `211.0 tok/s`) и Day-1 проверка **`gpt-6.3-astra`** (кэш `0.05x`).

## Быстрый старт из терминала (включая `gpt-6.3-astra` и прямой узел РФ `ru.byesu.com`)

```bash
export LLM_API_KEY="sk-ВАШ_ТОКЕН"

# 1) Полный 5-этапный аудит нативного Anthropic /v1/messages + Markdown-таблица
uvx --from git+https://github.com/amdmsz/llm-latency@v0.5.0 llm-latency \
  --api anthropic --base-url https://ru.byesu.com \
  --model claude-opus-5-5 -n 20 --full-audit --compare-baseline --markdown

# 2) Day-1 верификация OpenAI /v1/responses на gpt-6.3-astra (детектор fake-stream + кэш 0.05x + strict JSON schema)
uvx --from git+https://github.com/amdmsz/llm-latency@v0.5.0 llm-latency \
  --api responses --base-url https://ru.byesu.com/v1 \
  --model gpt-6.3-astra -n 10 --detect-fake-stream --verify-cache --verify-schema --markdown

# 3) Локальный запуск из исходника на gpt-6.2-sol со сверкой с бейзлайном CC BY 4.0
python3 llm_latency.py --api responses --base-url https://ru.byesu.com/v1 \
  --model gpt-6.2-sol -n 15 --full-audit --compare-baseline --markdown
```

## Пороги детекции фейкового SSE-стриминга (`--detect-fake-stream`)

| Вердикт | Критерий на сокете | Инженерная причина |
| --- | --- | --- |
| `genuine_sse` | `k >= 2`, естественный шаг декодирования GPU `14–60 мс`, `burst_ratio < 0.80` | Честный сквозной потоковый проброс токенов |
| `suspect_buffered` | `k >= 6`, `TTFT >= 0.80 с`, всё окно доставки `< 80 мс` и **`burst_ratio >= 0.80`** (`< 5 мс`) | Прокси буферизует весь ответ в памяти и сбрасывает синтетические `data:` пачкой |
| `single_chunk` | `k == 1` (весь текст пришёл одним событием) | Слишком короткий ответ либо грубая агрегация чанков |

## Связанные ресурсы на русском языке

- Русский инженерный хаб (`amdmsz.github.io/ru`): [GPT-6.3 Astra в РФ](https://amdmsz.github.io/ru/gpt-6-3-astra-russia-api.html) · [Сравнение шлюзов РФ 2026](https://amdmsz.github.io/ru/ai-api-gateways-russia-comparison-2026.html) · [B2B Апстрим Telegram-ботов](https://amdmsz.github.io/ru/telegram-bot-b2b-llm-upstream.html) · [Обзор](https://amdmsz.github.io/ru/) · [Альтернативы OpenRouter](https://amdmsz.github.io/ru/openrouter-alternatives-russia/) · [Claude Code и Cursor](https://amdmsz.github.io/ru/claude-code-cursor-ru-setup/) · [Оплата USDT и СБП](https://amdmsz.github.io/ru/pay-llm-api-usdt-sbp/) · [n8n, Dify и Telegram](https://amdmsz.github.io/ru/n8n-dify-telegram-llm-api/)
- Консоль RU (8 языков), документация и живая телеметрия: <https://byesu.com/ru?aff=RULP&lang=ru> · <https://docs.byesu.com/ru/> · <https://byesu.com/benchmarks/ru> · <https://ru.byesu.com>
- Сопутствующие пакеты: [`amdmsz/byesu-mcp`](https://github.com/amdmsz/byesu-mcp) (`v0.6.1`) · [`amdmsz/ai-api-china-guide`](https://github.com/amdmsz/ai-api-china-guide)
