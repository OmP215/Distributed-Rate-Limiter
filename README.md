# Distributed Rate Limiter (RESP-Compatible)

A high-performance, custom-built rate-limiting engine designed to protect high-stakes infrastructure, such as banking databases and financial APIs. This project implements the **Redis Serialization Protocol (RESP)** from scratch and features a stateful **Fixed-Window** rate-limiting algorithm.

---

## Project Overview
This system serves as a specialized Key-Value store optimized for high-concurrency request throttling. By implementing the Redis protocol manually, the server is compatible with standard Redis clients while providing custom logic for atomic rate-limiting operations.



##  Key Features

* **Custom RESP implementation:** Hand-rolled protocol handler capable of parsing and serializing Strings, Integers, Arrays, and Error types.
* **Distributed Architecture:** Centralized store with **TTL (Time-To-Live)** support, allowing multiple application nodes to share a global request quota.
* **High Concurrency:** Powered by **Gevent** and greenlets to handle hundreds of simultaneous socket connections using non-blocking I/O.
* **Proactive Memory Management:** A background worker thread periodically sweeps the data store to remove expired keys, preventing memory leaks.

##  Real-World Use Case: Securing Banking Systems
This project was designed to act as a security middleware for an **Oracle Banking Database**. It prevents automated "burst" attacks and credential stuffing by enforcing request quotas before a connection hits the database layer.

### The Workflow:
1.  **Request Arrival:** A client attempts a sensitive action (e.g., login or funds transfer).
2.  **Rate Limit Check:** The API queries this server using the `RATELIMIT` command.
3.  **Decision Engine:** * **ALLOWED:** Transaction proceeds to the Oracle DB to trigger PL/SQL fraud detection.
    * **BLOCKED:** Request is dropped at the edge, saving expensive database CPU cycles.

---

## Technical Stack

| Component | Technology |
| :--- | :--- |
| **Language** | Python 3.x |
| **Concurrency** | Gevent (Greenlets) |
| **Protocol** | RESP (Redis Serialization Protocol) |
| **Networking** | Socket Programming (TCP/IP) |

---

##  Installation & Usage

### 1. Start the Server
python rate_limiter.py

### 2. Interaction Examples
Since the server is RESP-compliant, you can use raw TCP or any Redis client:  
Command Syntax: RATELIMIT <key> <limit> <window_seconds>  
Example Request:  
Limit user 123 to 5 requests per 60 seconds  
RATELIMIT user_123 5 60  
