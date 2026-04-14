# 🚀 FastAPI + aio-pika DLX/DLQ Microservices (uv + Conda)

## 🧠 Overview

This project demonstrates a **production-style async microservice architecture** using:

* FastAPI (API layer)
* aio-pika (RabbitMQ async client)
* DLX (Dead Letter Exchange)
* DLQ (Dead Letter Queue)
* uv (Python package manager)
* Conda (environment management)

---

## 🏗️ Architecture

```
Client → FastAPI → RabbitMQ → Worker
                           ↓
                          DLQ
                           ↑
                   FastAPI (inspect + retry)
```

---

## 📁 Project Structure

```
project/
├── app/
│   ├── main.py
│   ├── api/
│   │   ├── routes.py
│   │   └── dlq_routes.py
│   ├── messaging/
│   │   ├── connection.py
│   │   ├── publisher.py
│   │   └── schemas.py
├── worker/
│   └── worker.py
├── setup.py
├── pyproject.toml
└── README.md
```

---

## ⚙️ Environment Setup (Conda + uv)

### 1. Create Conda Environment

```bash
conda create -n dlq-demo python=3.11 -y
conda activate dlq-demo
```

### 2. Install uv

```bash
pip install uv
```

### 3. Initialize Project

```bash
uv init
```

### 4. Install Dependencies

```bash
uv add fastapi uvicorn aio-pika pydantic
```

---

## 🐇 RabbitMQ Setup

```bash
docker run -d -p 5672:5672 -p 15672:15672 rabbitmq:3-management
```

UI: [http://localhost:15672](http://localhost:15672) (guest/guest)

---

## 🧩 RabbitMQ Setup Script

Run once:

```bash
python setup.py
```

---

## 🚀 Run Services

### Start API

```bash
uvicorn app.main:app --reload
```

### Start Worker

```bash
python worker/worker.py
```

---

## 📡 API Endpoints

### ➤ Create Task

```
POST /tasks
```

```json
{
  "task_id": "1",
  "data": {"name": "Eric"}
}
```

---

### ➤ View Failed Tasks

```
GET /dlq?limit=10
```

---

### ➤ Retry Failed Tasks

```
POST /dlq/retry?limit=5
```

---

## ⚠️ Notes

* Viewing DLQ messages consumes them
* Add retry limits to avoid infinite loops
* Use structured logging in production

---
