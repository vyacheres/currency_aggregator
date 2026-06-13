<div align="center">

# Currency Aggregator

**An exchange-rate pipeline using asynchronous I/O and parallel processing.**

`Python` · `asyncio` · `NumPy` · `SQLite`

[English](#english) · [Русский](#russian)

</div>

---

<a id="english"></a>

## English

### Overview

Currency Aggregator collects exchange rates, processes them in parallel, and stores results in SQLite. It demonstrates asynchronous I/O, process pools, and thread pools in one pipeline.

### Pipeline

| Stage | Implementation |
|---|---|
| Collect rates | `asyncio` and `aiohttp` |
| Calculate statistics | `ProcessPoolExecutor` and NumPy |
| Store results | `ThreadPoolExecutor` and SQLite |

The pipeline uses live and mock sources. The [benchmark report](report/report.md) includes recorded timings, profiling, and logs.

### Run locally

Install the dependencies, then run the pipeline.

```bash
pip install -r requirements.txt
python main.py
```

To run the sequential baseline or profile the pipeline:

```bash
python -c "from benchmark import run_sequential_baseline; run_sequential_baseline()"
python -m cProfile -s cumtime main.py
```

---

<a id="russian"></a>

## Русский

### 📖 О проекте

**Currency Aggregator** — это демонстрационное приложение, в котором
**одновременно** работают три модели конкурентного программирования Python,
каждая решая свою задачу там, где она максимально эффективна:

| Парадигма | Зачем | Где в коде |
|---|---|---|
| 🔄 **asyncio + aiohttp** | Массовый I/O-bound сбор данных по HTTP без блокировок | [`aggregator.collect()`](aggregator.py) |
| ⚙️ **ProcessPoolExecutor** | CPU-bound расчёты (`numpy.mean` / `numpy.std`) в обход GIL | [`aggregator.dispatcher()`](aggregator.py), [`processor.py`](processor.py) |
| 🧵 **ThreadPoolExecutor** | Безопасная синхронная запись в SQLite без блокировки event loop | [`aggregator.store_consumer()`](aggregator.py), [`storage.py`](storage.py) |

---

### 🏗️ Архитектура

Данные проходят через три этапа конвейера, соединённые очередями, и
завершаются строго через **poison pills** (`None`):

```mermaid
flowchart LR
    subgraph S1["Этап 1 · collect()"]
        A["asyncio + aiohttp<br/>as_completed, ретраи,<br/>таймауты, 50 запросов"]
    end

    subgraph S2["Этап 2 · dispatcher()"]
        B["run_in_executor(<br/>ProcessPoolExecutor,<br/>processor.process_rate)"]
    end

    subgraph S3["Этап 3 · store_consumer()"]
        C["run_in_executor(<br/>ThreadPoolExecutor,<br/>storage.save_rate)<br/>→ SQLite (rates)"]
    end

    A -- "asyncio.Queue" --> B
    B -- "multiprocessing.Queue" --> C
```

- **`asyncio.Queue`** связывает сбор данных и диспетчер.
- **`multiprocessing.Queue`** связывает диспетчер и слой сохранения.
- Никаких `Manager`, `shared_memory`, `Value`/`Array` — только очереди.

---

### 🌐 Источники данных — 50 запросов

| Источник | Кол-во | Описание |
|---|---|---|
| 🏦 **Frankfurter API** | 20 | Реальные курсы валют ЕЦБ (`sources.FX_PAIRS`) |
| 🪙 **Binance Public Ticker** | 10 | Курсы криптовалют (`sources.BINANCE_SYMBOLS`) |
| 🎭 **Mock-источники** | 20 | Имитация нестабильных API (`sources.MOCK_PAIRS`) |

---

### 📂 Структура репозитория

```text
currency_aggregator/
├── README.md
├── requirements.txt
├── main.py            # точка входа
├── aggregator.py       # основной класс конвейера (Aggregator)
├── sources.py          # список из 50 запросов (ALL_REQUESTS)
├── processor.py         # CPU-bound функция process_rate (numpy)
├── storage.py           # синхронная работа с SQLite
├── benchmark.py          # последовательный эталон (baseline)
└── report/
    ├── report.md         # отчёт с бенчмарками и анализом
    ├── run_hybrid.log      # лог гибридного запуска
    ├── run_baseline.log    # лог последовательного эталона
    ├── run_ctrlc2.log       # лог graceful shutdown (Ctrl+C)
    └── run_cprofile.log     # лог профилирования cProfile
```

---

### 🚀 Быстрый старт

#### Установка

```bash
pip install -r requirements.txt
```

#### Запуск

```bash
# 1. Последовательный эталон (замер базового времени)
python -c "from benchmark import run_sequential_baseline; run_sequential_baseline()"

# 2. Гибридный конвейер
python main.py

# 3. Проверка БД
python -c "from storage import fetch_all; print(len(fetch_all())); print(fetch_all()[:5])"

# 4. Профилирование
python -m cProfile -s cumtime main.py
```

---

### 🛑 Graceful shutdown

При нажатии `Ctrl+C`:

1. `asyncio.run()` отменяет задачи конвейера (`collect`, `dispatcher`, `store_consumer`).
2. `Aggregator.run()` перехватывает `CancelledError` и в блоке `finally`
   корректно завершает `ProcessPoolExecutor` и `ThreadPoolExecutor`
   (`shutdown(wait=True, cancel_futures=True)`).
3. `main.py` дополнительно перехватывает `KeyboardInterrupt` и вызывает
   `aggregator.shutdown()` для принудительной остановки исполнителей.

---

### 📊 Логирование

Каждая строка лога содержит:

- `processName` — в каком процессе выполняется код (важно для `ProcessPoolExecutor`);
- `threadName` — `MainThread` (event loop) или `storage_N` (воркеры `ThreadPoolExecutor`);
- `cid` (**correlation id**) — позволяет отследить путь конкретного запроса
  через все три этапа конвейера.

```
2026-06-13 15:36:42,341 [MainProcess:storage_0] INFO currency_aggregator.storage: cid=FX-JPY-CHF сохранена запись JPY/CHF avg=0.004970 std=0.000050 source=frankfurter
```

---

### ⚡ Бенчмарки

| Сценарий | Время | Ускорение |
|---|---|---|
| Последовательный эталон | 29.14 сек | 1× |
| **Гибридный конвейер** | **1.91 сек** | **≈ 15×** |

Подробный анализ, графики профилирования и логи — в [`report/report.md`](report/report.md).
