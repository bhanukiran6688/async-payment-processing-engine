# Async Payment Processing Engine

A realistic Python AsyncIO project for learning how to build an asynchronous event-driven backend with:

- bounded queues
- concurrent worker pools
- retry with exponential backoff
- timeout handling
- idempotency protection
- dead-letter routing
- graceful shutdown
- async SQLite persistence
- minimal FastAPI endpoints

This project is intentionally focused on mastering AsyncIO through one clean backend system instead of adding brokers, distributed systems, or heavy infrastructure.

## Tech Stack

- Python 3.12
- AsyncIO
- FastAPI
- Uvicorn
- Pydantic v2
- aiosqlite
- httpx

## Project Structure

```text
async-event-processing-engine/
├── app/
│   ├── api/
│   ├── core/
│   ├── domain/
│   ├── workers/
│   ├── services/
│   ├── storage/
│   └── utils/
├── data/
│   └── state.db
├── scripts/
├── README.md
├── .env.example
└── requirements.txt
````

## Main Concepts Demonstrated

* `async` / `await`
* coroutines
* `asyncio.create_task()`
* `asyncio.TaskGroup`
* `asyncio.Queue`
* producer-consumer pattern
* bounded queues and backpressure
* worker pools
* `asyncio.Semaphore`
* `asyncio.timeout()`
* `CancelledError`
* graceful shutdown
* retry with exponential backoff and jitter
* async locks
* `asyncio.gather()`
* `asyncio.to_thread()`
* task lifecycle coordination
* partial failure handling

## Core Flow

1. An event is submitted through the API or simulation utilities.
2. The event is validated with Pydantic models.
3. The event is placed onto a bounded async queue.
4. Workers consume events concurrently.
5. The processor applies timeout protection and concurrency limits.
6. Duplicate events are skipped using idempotency tracking.
7. Transient failures are retried with exponential backoff.
8. Permanent failures are routed to dead-letter storage.
9. Payment state and event history are persisted in SQLite.
10. Processing stats can be viewed through the API.

## Setup

### 1. Create and activate a virtual environment

```bash
python -m venv .venv
source .venv/bin/activate
```

On Windows PowerShell:

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
```

### 2. Install dependencies

```bash
pip install -r requirements.txt
```

### 3. Configure environment variables

Copy `.env.example` to `.env` and adjust values if needed.

```bash
cp .env.example .env
```

## Run the API

```bash
uvicorn app.main:app --reload
```

Available endpoints:

* `POST /events`
* `GET /payments/{payment_id}`
* `GET /stats`
* `GET /health`

## Example API Request

```bash
curl -X POST http://127.0.0.1:8000/events \
  -H "Content-Type: application/json" \
  -d '{
    "payment_id": "payment-0001",
    "event_type": "payment_initiated",
    "amount": 100.00,
    "currency": "USD",
    "customer_id": "customer-001",
    "idempotency_key": "payment-0001-payment_initiated",
    "metadata": {
      "source": "manual-test"
    }
  }'
```

## Run the Simulation Script

```bash
python -m scripts.run_simulation
```

The simulation script demonstrates:

* burst traffic
* duplicate delivery
* queue backpressure
* retries
* dead-letter routing
* worker concurrency
* graceful shutdown
* processing stats logging

## SQLite Data

The database stores:

* current payment state
* processed events for idempotency
* event history
* dead-letter events

This keeps persistence realistic while remaining easy to inspect and understand.