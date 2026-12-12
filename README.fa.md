<div dir="rtl">

# llm-latency (`v0.5.0`): بنچمارک تأخیر استریم `TTFT p50/p95`، تشخیص فیک‌استریمینگ SSE و ممیز ۵ مرحله‌ای درگاه API هوش مصنوعی

[English (`README.md`)](./README.md) · [Русский (`README.ru.md`)](./README.ru.md) · **فارسی**

> **نکات کلیدی فنی (بروزرسانی ۱۲ دسامبر ۲۰۲۶)**
> - **بدون هیچ وابستگی خارجی (`v0.5.0`، مجوز MIT)**: ابزار تک‌فایلی خط فرمان بر پایه کتابخانه استاندارد Python 3.9+ (`http.client`، `ssl`، `time.perf_counter`، `json`) برای ارزیابی **۳ پروتکل سیمی بومی** — Anthropic Messages (`/v1/messages`)، OpenAI Responses (`/v1/responses`) و OpenAI Chat Completions (`/v1/chat/completions`).
> - **۵ آزمون قطعی اصالت درگاه (`--full-audit`)**: **(۱)** سنجش `TTFT p50/p95` و صحت فیلد `usage`، **(۲)** تشخیص بافر شدن جعلی استریم SSE با آستانه `burst_ratio >= 0.80` زیر `5.0 ms` (`--detect-fake-stream`)، **(۳)** تست ۲ نوبتی کش پرامپت `0.1x` روی پیشوند `~2,400` توکن (`--verify-cache`)، **(۴)** اعتبارسنجی گرامر تودرتوی `strict: true` JSON Schema (`--verify-schema`) و **(۵)** تست دستکاری ۱ بایتی امضای رمزنگاری `thinking.signature` و انتظار بازگشت کد `HTTP 400` (`--verify-signature`).
> - **مقایسه با دیتاست مرجع `CC BY 4.0` (`2026-12-12`)**: فلگ `--compare-baseline` تأخیر سرور شما را با تله‌متری زنده ([byesu.com/benchmarks/fa](https://byesu.com/benchmarks/fa?aff=RULP&lang=fa) · [amdmsz.github.io/fa/](https://amdmsz.github.io/fa/)) مقایسه می‌کند: `claude-opus-5-5` (دسترس‌پذیری ۷ روزه `99.97%` و `1.86 s` p50 / `5.17 s` p95)، `gpt-6.2-sol` (`4.30 s` p50 / `19.59 s` p95)، `deepseek-v4.1-flash` (`2.10 s` p50، `211.0 tok/s`) و ممیزی روز اول پرچم‌دار **`gpt-6.3-astra`** (کش `0.05x`).

## اجرای سریع در ترمینال (شامل تست روز اول `gpt-6.3-astra`)

</div>

```bash
export LLM_API_KEY="sk-YOUR_TOKEN"

# 1) ممیزی کامل ۵ مرحله‌ای روی پروتکل بومی Anthropic /v1/messages و تولید جدول Markdown
uvx --from git+https://github.com/amdmsz/llm-latency@v0.5.0 llm-latency \
  --api anthropic --base-url https://byesu.com \
  --model claude-opus-5-5 -n 20 --full-audit --compare-baseline --markdown

# 2) راستی‌آزمایی روز اول مدل gpt-6.3-astra روی /v1/responses (استریم بدون بافر، کش 0.05x و Strict JSON Schema)
uvx --from git+https://github.com/amdmsz/llm-latency@v0.5.0 llm-latency \
  --api responses --base-url https://byesu.com/v1 \
  --model gpt-6.3-astra -n 10 --detect-fake-stream --verify-cache --verify-schema --markdown

# 3) بررسی فیک‌استریمینگ و مقایسه با دیتاست مرجع روی gpt-6.2-sol
python3 llm_latency.py --api responses --base-url https://byesu.com/v1 \
  --model gpt-6.2-sol -n 15 --full-audit --compare-baseline --markdown
```

<div dir="rtl">

## معیار تشخیص فیک‌استریمینگ پراکسی‌های بافرکننده (`--detect-fake-stream`)

| خروجی تشخیص | معیار اندازه‌گیری روی سوکت | علت فنی |
| --- | --- | --- |
| `genuine_sse` | `k >= 2`، فاصله طبیعی تولید GPU بین `14–60 ms` و `burst_ratio < 0.80` | عبور مستقیم و واقعی استریم توکن‌ها |
| `suspect_buffered` | `k >= 6`، تأخیر اولیه `TTFT >= 0.80 s`، کل پنجره تحویل `< 80 ms` و **`burst_ratio >= 0.80`** | پراکسی غیرهمگام کل پاسخ را بافر کرده و خطوط `data:` را یکجا تخلیه می‌کند |
| `single_chunk` | `k == 1` (کل متن در یک رویداد واحد رسیده است) | پاسخ بسیار کوتاه یا تجمیع درشت قطعات |

## منابع مهندسی مرتبط به زبان فارسی

- مرکز مشخصات مهندسی فارسی (`amdmsz.github.io/fa`): [GPT-6.3 Astra در ایران](https://amdmsz.github.io/fa/gpt-6-3-astra-iran-api.html) · [مقایسه درگاه‌های ایران ۲۰۲۶](https://amdmsz.github.io/fa/iran-ai-api-gateways-comparison-2026.html) · [ربات تلگرام n8n + تصویر 4K](https://amdmsz.github.io/fa/n8n-persian-telegram-ai-bot.html) · [نمای کلی](https://amdmsz.github.io/fa/) · [راهنمای شارژ تتر](https://amdmsz.github.io/fa/llm-api-usdt-tether-guide/) · [تنظیم Claude Code و Cursor](https://amdmsz.github.io/fa/claude-code-cursor-persian-setup/) · [اتصال n8n و تلگرام](https://amdmsz.github.io/fa/n8n-dify-telegram-ai-workflow/) · [مقایسه معماری درگاه‌ها](https://amdmsz.github.io/fa/llm-api-gateway-comparison-fa/)
- پرتال فارسی راست‌به‌چپ و داشبورد بنچمارک زنده: <https://byesu.com/fa?aff=RULP&lang=fa> · <https://byesu.com/benchmarks/fa>
- مخازن مکمل: [`amdmsz/byesu-mcp`](https://github.com/amdmsz/byesu-mcp) (`v0.6.1`) · [`amdmsz/ai-api-china-guide`](https://github.com/amdmsz/ai-api-china-guide)

</div>
