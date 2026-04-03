## Mô tả

### 1. Ứng dụng A (Producer)

- Mô phỏng một hệ thống tạo **giao dịch (transaction)**.
- Mỗi giao dịch bao gồm các thông tin:
    - `id`
    - `timestamp`
    - `userId`
    - `amount`
- Các giao dịch được **gửi vào Kafka**.
- Tối thiểu **1.000 giao dịch được gửi trong vòng 1 phút** bởi ứng dụng A.

---

### 2. Ứng dụng B (Consumer)

- Đọc dữ liệu từ **Kafka topic**: `transaction_logs`.
- Sử dụng **đa luồng (multithreading)** để xử lý song song các giao dịch.
- **Số lượng luồng được cấu hình trong database**.
- Khi tham số số luồng trong database thay đổi, **số luồng thực tế của ứng dụng sẽ tự động thay đổi** mà **không cần build lại ứng dụng**.
- Mỗi giao dịch sau khi xử lý sẽ được **ghi vào database**.

---

### 3. Kỹ thuật sử dụng

- **Framework:** Spring Boot
- **Deployment:** Docker
- **Database:** Oracle hoặc MySQL

---

### 4. Kết quả

- **Tài liệu mô tả**
- **Source code + Demo**
- **Trình bày**