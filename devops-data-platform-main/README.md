# Data Platform Project – Product Price Intelligence

**Real-Time + Batch Analytics System**

A scalable end-to-end data engineering platform for product price comparison, tracking, and analytics using real-time stream processing and batch pipelines.

---

## 🚀 Architecture Overview

This project demonstrates a modern data engineering stack:

* **Stream Processing:** Apache Kafka for real-time price events
* **Batch Processing:** Scheduled analytics and reporting jobs
* **Storage:** PostgreSQL (structured), Redis (cache), MinIO (data lake)
* **API Layer:** FastAPI for backend services
* **Frontend:** Streamlit for UI and analytics
* **Infrastructure:** Docker & Docker Compose for containerized deployment

---

## 🧩 System Architecture (4 Layers)

### 1. Infrastructure Layer

Core systems and storage:

* Zookeeper – Kafka coordination
* Kafka Broker – Real-time streaming
* PostgreSQL – Product & pricing data
* Redis – Caching & sessions
* MinIO – Data lake (raw → clean → curated → analytics)

---

### 2. Platform Layer

Data ingestion & management:

* Data Lake Manager – File handling & transformations
* Metadata Service – Schema, lineage, data quality
* Ingestion Orchestrator – CSV/API ingestion
* Kafka Producer – Event simulation

---

### 3. Processing Layer

Data processing engines:

* Stream Processor – Real-time event handling, cache updates
* Batch Processor – Analytics, reporting, data cleanup

---

### 4. Application Layer

User-facing services:

* FastAPI Backend – APIs for products, recommendations
* Streamlit Frontend – Search, comparison, watchlist
* Analytics Dashboard – Trends, insights, data quality

---

## 🔧 Key Features

* Real-time event streaming using Kafka
* Batch analytics for historical insights
* Multi-layer data lake architecture
* Microservices-based scalable design
* RESTful APIs for data access
* Redis caching for low latency
* Data validation and schema enforcement

---

## 🎯 Project Highlights

* 13 microservices deployed via Docker Compose
* Hybrid real-time + batch processing system
* Event-driven architecture (Kafka)
* Data lake implementation using MinIO
* Optimized PostgreSQL schema with indexing
* Low-latency caching with Redis
* Modular ETL pipeline (CSV → API → DB → Analytics)
* Fault-tolerant design with retries & health checks
* Scalable orchestration across services

---

## 🛠 Tech Stack

Kafka • PostgreSQL • Redis • MinIO • FastAPI • Streamlit • Docker • Python

---

## 📌 Use Cases

* Product price comparison platforms
* E-commerce analytics systems
* Real-time event tracking applications
* Data engineering portfolio projects
