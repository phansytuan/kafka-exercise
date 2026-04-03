# Kafka Learning Project — Transaction Processing System

## 1. Mô tả tổng quan

Hệ thống mô phỏng xử lý giao dịch (Transaction Processing) gồm hai ứng dụng Spring Boot giao tiếp qua Apache Kafka, triển khai bằng Docker.

| Service | Container | Vai trò | Host Port |
|---------|-----------|---------|-----------|
| **Producer (App A)** | `kafka-learning-producer` | Tạo giao dịch ngẫu nhiên, gửi vào Kafka ≥ 1 000 tx/phút | `8091` |
| **Consumer (App B)** | `kafka-learning-consumer` | Đọc từ Kafka, xử lý đa luồng động, lưu MySQL | `8092` |
| **Kafka (KRaft)** | `kafka-learning-kafka` | Message broker — chế độ KRaft, không cần Zookeeper | `9093` |
| **MySQL 8.0** | `kafka-learning-mysql` | Lưu giao dịch & cấu hình thread pool | `3307` |

> Các host port trên có thể thay đổi trong `docker-compose.yml` nếu bị xung đột.

---

## 2. Kiến trúc hệ thống

```
                         Kafka Cluster (KRaft)
                      ┌──────────────────────┐
                      │  topic:              │
 ┌──────────────┐     │  transaction_logs    │     ┌───────────────┐     ┌──────────┐
 │ Producer App │────▶│  (3 partitions)      │────▶│ Consumer App  │────▶│  MySQL   │
 │   (App A)    │     │                      │     │   (App B)     │     │          │
 │  ~1 200 tx/m │     └──────────────────────┘     │               │     │ transac- │
 └──────────────┘                                  │  ┌──────────┐ │     │ tions    │
                                                   │  │ Dynamic  │ │     │          │
                                                   │  │ Thread   │◀├─────│ app_     │
                                                   │  │ Pool     │ │     │ config   │
                                                   │  └──────────┘ │     └──────────┘
                                                   └───────────────┘
```

**Luồng dữ liệu:**

1. **App A** tạo giao dịch mỗi 50 ms → gửi vào topic `transaction_logs` (key = `userId`).
2. **Kafka** phân phối các message vào 3 partition; cùng `userId` sẽ vào cùng partition.
3. **App B** có 3 Kafka listener (1 per partition) nhận message → đẩy task vào **Dynamic Thread Pool** (1 nhóm các luồng (thread) có khả năng tự co giãn số lượng tùy theo tải thực tế).
4. Các thread trong pool lưu giao dịch vào bảng `transactions` trên **MySQL**.
5. Mỗi 30 giây, App B đọc bảng `app_config` để kiểm tra thay đổi số luồng; nếu khác → tự resize pool **mà không cần restart**.

---

## 3. Cấu trúc dự án

```
kafka-learning/
├── docker-compose.yml                  # Docker orchestration
├── test.sh                             # Script test tự động (20 test cases)
├── init-db/
│   └── 01-init.sql                     # Khởi tạo schema & dữ liệu mặc định
├── pom.xml                             # Parent POM (multi-module)
│
├── producer-app/                       # ── Ứng dụng A (Producer) ──
│   ├── Dockerfile
│   ├── pom.xml
│   └── src/main/
│       ├── java/com/kafkalearning/producer/
│       │   ├── ProducerApplication.java            # Entry point
│       │   ├── config/
│       │   │   └── KafkaTopicConfig.java           # Tạo topic transaction_logs
│       │   ├── controller/
│       │   │   └── TransactionController.java      # REST API gửi giao dịch thủ công
│       │   ├── model/
│       │   │   └── Transaction.java                # DTO: id, timestamp, userId, amount
│       │   └── service/
│       │       ├── TransactionGeneratorScheduler.java  # Scheduler tạo tx tự động
│       │       └── TransactionProducerService.java     # Gửi message → đi Kafka
│       └── resources/
│           └── application.yml
│
└── consumer-app/                       # ── Ứng dụng B (Consumer) ──
    ├── Dockerfile
    ├── pom.xml
    └── src/main/
        ├── java/com/kafkalearning/consumer/
        │   ├── ConsumerApplication.java            # Entry point
        │   ├── config/
        │   │   └── DynamicThreadPoolManager.java   # ⭐ Thread pool động từ DB
        │   ├── controller/
        │   │   └── ConsumerController.java         # REST API quản lý & thống kê
        │   ├── entity/
        │   │   ├── AppConfigEntity.java            # JPA entity: app_config
        │   │   └── TransactionEntity.java          # JPA entity: transactions
        │   ├── model/
        │   │   └── TransactionMessage.java         # DTO nhận từ Kafka
        │   ├── repository/
        │   │   ├── AppConfigRepository.java
        │   │   └── TransactionRepository.java
        │   └── service/
        │       ├── TransactionConsumerService.java     # Kafka listener
        │       └── TransactionPersistenceService.java  # Lưu DB
        └── resources/
            └── application.yml
```

---

## 4. Yêu cầu hệ thống

| Phần mềm | Phiên bản tối thiểu | Ghi chú |
|-----------|---------------------|---------|
| Docker Engine | 20+ | Bắt buộc |
| Docker Compose | v2+ | Plugin `docker compose` (không cần `docker-compose` v1) |
| RAM khả dụng | ≥ 4 GB | Kafka + MySQL + 2 JVM apps |
| Java | 17 | Chỉ cần khi phát triển local (Docker build tự có) |
| Maven | 3.9+ | Chỉ cần khi phát triển local |

---

## 5. Hướng dẫn chạy

### 5.1 Khởi động

```bash
cd kafka-learning
docker compose up --build -d
```

Thứ tự khởi động (tự động bởi healthcheck):
1. Kafka (KRaft) + MySQL → healthy
2. Producer App + Consumer App khởi động

### 5.2 Kiểm tra trạng thái

```bash
docker compose ps
```

Kết quả mong đợi: 4 container `running`, Kafka & MySQL ở trạng thái `healthy`.

### 5.3 Xem logs

```bash
# Tất cả
docker compose logs -f

# Chỉ Producer
docker compose logs -f producer-app

# Chỉ Consumer
docker compose logs -f consumer-app
```

### 5.4 Chạy test tự động

```bash
# Chạy test (container đang chạy sẵn)
./test.sh

# Hoặc khởi động rồi test
./test.sh --start

# Khởi động sạch từ đầu rồi test
./test.sh --clean
```

### 5.5 Dừng hệ thống

```bash
# Dừng (giữ data)
docker compose down

# Dừng và xóa toàn bộ data
docker compose down -v
```

---

## 6. Chi tiết kỹ thuật

### 6.1 App A — Producer

| Đặc điểm | Chi tiết |
|-----------|----------|
| Cơ chế | `@Scheduled(fixedRate = 50)` → 20 lần/giây → **~1 200 tx/phút** |
| Kafka Topic | `transaction_logs`, 3 partitions, replication factor = 1 |
| Message Key | `userId` → đảm bảo ordering per user |
| Serializer | `JsonSerializer` (Spring Kafka) |
| Acks | `all` (đợi tất cả replica xác nhận) |

**Cấu trúc giao dịch:**
```json
{
  "id": "550e8400-e29b-41d4-a716-446655440000",
  "timestamp": "2026-03-31T16:23:45.123",
  "userId": "user_007",
  "amount": 4820.60
}
```

**REST API (cho demo/test):**

| Method | Endpoint | Mô tả | Ví dụ |
|--------|----------|--------|-------|
| `POST` | `/api/transactions/send` | Gửi 1 giao dịch tùy chỉnh | xem bên dưới |
| `POST` | `/api/transactions/send-batch/{count}` | Gửi batch N giao dịch ngẫu nhiên | xem bên dưới |

```bash
# Gửi 1 giao dịch tùy chỉnh
curl -X POST -H "Content-Type: application/json" \
  -d '{"userId":"u1","amount":100}' \
  http://localhost:8091/api/transactions/send

# Gửi batch 500 giao dịch
curl -X POST http://localhost:8091/api/transactions/send-batch/500
```

### 6.2 App B — Consumer

| Đặc điểm | Chi tiết |
|-----------|----------|
| Consumer Group | `transaction-consumer-group` |
| Concurrency | 3 Kafka listeners (1 per partition) |
| Deserializer | `JsonDeserializer` với type mapping |
| Thread Pool | `ThreadPoolExecutor` — kích thước đọc từ bảng `app_config` |
| Refresh Cycle | Mỗi **30 giây** kiểm tra DB → resize nếu thay đổi |
| Queue | `LinkedBlockingQueue(10 000)`, overflow policy: `CallerRunsPolicy` |

**REST API:**

| Method | Endpoint | Mô tả |
|--------|----------|--------|
| `GET` | `/api/thread-pool/status` | Trạng thái pool: size, active, completed, queue |
| `PUT` | `/api/thread-pool/size/{n}` | Thay đổi số luồng (1–100), lưu vào DB |
| `GET` | `/api/transactions/stats` | Tổng giao dịch đã lưu, thông tin pool |

### 6.3 Cơ chế Dynamic Thread Pool (chi tiết)

```
                  ┌─────────────────────┐
                  │  ConsumerController │   PUT /api/thread-pool/size/8
                  │  (REST API)         │──────────┐
                  └─────────────────────┘          │
                                                   ▼
  ┌────────────┐    poll mỗi 30s    ┌──────────────────────┐
  │ app_config │◀───────────────────│ DynamicThreadPoolMgr │
  │ (MySQL)    │───────────────────▶│                      │
  │ value = 8  │   đọc config_value │ ThreadPoolExecutor   │
  └────────────┘                    │   corePoolSize = 8   │
                                    │   maxPoolSize  = 8   │
                                    └──────────────────────┘
                                             │
                                    submit() │
                                             ▼
                                    ┌──────────────────┐
                                    │ tx-processor-0   │── save ──▶ MySQL
                                    │ tx-processor-1   │── save ──▶ MySQL
                                    │ ...              │── save ──▶ MySQL
                                    │ tx-processor-7   │── save ──▶ MySQL
                                    └──────────────────┘
```

**Quy trình thay đổi số luồng:**
1. Gọi API `PUT /api/thread-pool/size/8` **hoặc** cập nhật trực tiếp trong MySQL.
2. Giá trị mới được lưu vào bảng `app_config`.
3. Scheduler (`@Scheduled`) đọc DB mỗi 30 giây.
4. Nếu phát hiện giá trị mới ≠ giá trị hiện tại → gọi `ThreadPoolExecutor.setCorePoolSize()` + `setMaximumPoolSize()`.
5. Pool resize **tại runtime** — không cần rebuild hay restart ứng dụng.

---

## 7. Database Schema

### Bảng `transactions`

| Cột | Kiểu | Ràng buộc | Mô tả |
|-----|------|-----------|--------|
| `transaction_id` | `VARCHAR(64)` | `PRIMARY KEY` | UUID giao dịch |
| `timestamp` | `DATETIME(6)` | `NOT NULL` | Thời điểm tạo (từ Producer) |
| `user_id` | `VARCHAR(50)` | `NOT NULL`, `INDEX` | ID người dùng |
| `amount` | `DECIMAL(15,2)` | `NOT NULL` | Số tiền giao dịch |
| `processed_at` | `DATETIME(6)` | `NOT NULL`, `INDEX` | Thời điểm Consumer xử lý |
| `processed_by_thread` | `VARCHAR(100)` | — | Tên thread đã xử lý (vd: `tx-processor-3`) |

### Bảng `app_config`

| Cột | Kiểu | Ràng buộc | Mô tả |
|-----|------|-----------|--------|
| `config_key` | `VARCHAR(100)` | `PRIMARY KEY` | Tên tham số |
| `config_value` | `VARCHAR(500)` | `NOT NULL` | Giá trị |
| `description` | `VARCHAR(1000)` | — | Mô tả |

**Dữ liệu mặc định:**

| config_key | config_value | description |
|-----------|-------------|-------------|
| `consumer.thread.pool.size` | `4` | Số luồng xử lý song song |

---

## 8. Demo: Thay đổi số luồng động

### Bước 1 — Kiểm tra trạng thái hiện tại

```bash
curl -s http://localhost:8092/api/thread-pool/status | python3 -m json.tool
```
```json
{
    "currentPoolSize": 4,
    "activeThreads": 2,
    "completedTasks": 1523,
    "queueSize": 0
}
```

### Bước 2 — Thay đổi số luồng qua API

```bash
curl -s -X PUT http://localhost:8092/api/thread-pool/size/8 | python3 -m json.tool
```
```json
{
    "status": "updated",
    "newSize": 8,
    "note": "Thread pool will resize on next refresh cycle"
}
```

### Bước 3 — Hoặc thay đổi trực tiếp trong MySQL

```bash
docker exec -it kafka-learning-mysql mysql -uroot -proot123 kafka_learning -e \
  "UPDATE app_config SET config_value='10' WHERE config_key='consumer.thread.pool.size';"
```

### Bước 4 — Xác nhận (sau ≤ 30 giây)

```bash
curl -s http://localhost:8092/api/thread-pool/status | python3 -m json.tool
```
```json
{
    "currentPoolSize": 8,
    "activeThreads": 5,
    "completedTasks": 2847,
    "queueSize": 3
}
```

### Bước 5 — Kiểm tra phân phối thread trong MySQL

```bash
docker exec kafka-learning-mysql mysql -uroot -proot123 kafka_learning -e \
  "SELECT processed_by_thread, COUNT(*) as count
   FROM transactions
   GROUP BY processed_by_thread
   ORDER BY count DESC;"
```

---

## 9. Chạy test tự động

Script `test.sh` bao gồm **20 test cases** chia làm 8 nhóm:

| # | Nhóm | Số test | Nội dung |
|---|------|---------|----------|
| 1 | Container Health | 4 | Kafka, MySQL, Producer, Consumer đều running |
| 2 | Application Readiness | 2 | REST API của Producer & Consumer phản hồi |
| 3 | Producer API | 2 | Gửi batch & gửi đơn lẻ |
| 4 | Consumer API | 3 | Stats, thread pool status, giao dịch đã lưu DB > 0 |
| 5 | Dynamic Thread Pool Resize | 3 | Resize qua API, giá trị lưu DB, pool thực tế thay đổi |
| 6 | Thread Pool Validation | 2 | Từ chối size = 0 và size = 101 (HTTP 400) |
| 7 | MySQL Data Verification | 3 | Dữ liệu tồn tại, không NULL, nhiều thread xử lý |
| 8 | Throughput Verification | 1 | ≥ 1 000 giao dịch/phút |

```bash
./test.sh           # Container đang chạy
./test.sh --start   # docker compose up -d rồi test
./test.sh --clean   # docker compose down -v → up --build → test
```

---

## 10. Công nghệ sử dụng

| Công nghệ | Phiên bản | Mục đích |
|-----------|-----------|----------|
| Java | 17 | Ngôn ngữ chính |
| Spring Boot | 3.2.5 | Application framework |
| Spring Kafka | (managed by Spring Boot) | Kafka producer/consumer integration |
| Spring Data JPA / Hibernate | (managed by Spring Boot) | ORM — truy cập MySQL |
| Apache Kafka | 3.6 (Bitnami, KRaft mode) | Message broker |
| MySQL | 8.0 | Relational database |
| Docker + Docker Compose | v2+ | Container orchestration |
| Lombok | (managed by Spring Boot) | Giảm boilerplate code |
| Maven | 3.9 | Build tool (multi-stage Docker build) |

---

## 11. Cấu hình

### Biến môi trường (docker-compose.yml)

| Biến | Giá trị mặc định | Mô tả |
|------|-------------------|--------|
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka-learning-kafka:29092` | Kafka broker (nội bộ Docker network) |
| `MYSQL_HOST` | `kafka-learning-mysql` | MySQL hostname |
| `MYSQL_PORT` | `3306` | MySQL port (nội bộ container) |
| `MYSQL_DATABASE` | `kafka_learning` | Tên database |
| `MYSQL_USER` | `root` | MySQL user |
| `MYSQL_PASSWORD` | `root123` | MySQL password |

### Cấu hình Producer (`producer-app/src/main/resources/application.yml`)

| Key | Giá trị | Mô tả |
|-----|---------|--------|
| `app.kafka.topic` | `transaction_logs` | Tên topic |
| `spring.kafka.producer.acks` | `all` | Xác nhận ghi |
| `@Scheduled fixedRate` | `50` ms | Tần suất gửi (trong code) |

### Cấu hình Consumer (`consumer-app/src/main/resources/application.yml`)

| Key | Giá trị | Mô tả |
|-----|---------|--------|
| `app.kafka.topic` | `transaction_logs` | Topic lắng nghe |
| `app.thread-pool.default-size` | `4` | Kích thước pool mặc định (nếu DB chưa có) |
| `app.thread-pool.refresh-interval-seconds` | `30` | Chu kỳ kiểm tra DB (giây) |
| `spring.kafka.consumer.group-id` | `transaction-consumer-group` | Consumer group |
| `@KafkaListener concurrency` | `3` | Số Kafka listener (trong code) |

---

## 12. Port Mapping

| Service | Container Port | Host Port | Mục đích |
|---------|---------------|-----------|----------|
| Producer App | 8081 | **8091** | REST API |
| Consumer App | 8082 | **8092** | REST API |
| Kafka (External) | 9092 | **9093** | Truy cập từ host |
| MySQL | 3306 | **3307** | Truy cập từ host |

> Container port cố định. Host port có thể thay đổi trong `docker-compose.yml`.
