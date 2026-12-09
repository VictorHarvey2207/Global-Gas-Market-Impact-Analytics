# Baseline Spark và ML

## Repo và snapshot

GitHub main tại `6672e84702ba0d0f1a57e4be7aca273f33fd94f9` trùng SHA handoff. Branch bàn giao local là `codex/spark-ml-completion`. V0 và M0 chạy logic từ `stream_clean.py` và `predict.py` của commit này. [GitHub main đã ghim](https://github.com/VictorHarvey2207/Global-Gas-Market-Impact-Analytics/tree/6672e84702ba0d0f1a57e4be7aca273f33fd94f9)

ZIP `Global-Gas-Market-Impact-Analytics.zip` có SHA-256 `6ed4ef177ea5b1f6b790c7d9d452990793dd50f513e6911a044e8e461692e8c8`. Đã đối chiếu `consumer.py`, `clean.py` và `predict.py`. ZIP demo khác có 68.455 message Yahoo/FRED, schema cũ và EIA bị bỏ qua, nên không có chuỗi đích Henry Hub theo identity main.

| Snapshot | Dữ liệu | Message | SHA-256 |
|---|---|---:|---|
| real-2014-2025 | Giá trị lịch sử 2014-01-01 đến 2025-12-31, qua Messify hiện có với seed 42 và clock cố định | 22.857 | `48097536784d8349835b972da3051a83909b0e60151f457c1e28d074618ffcb5` |
| fixture | Synthetic có đáp án độc lập, 3 microbatch, seed shuffle 31 | 77 | `c26eaff76655d64788612c824d30290c621f903384a7e2a3462c0b18043424f9` |

D-real dùng bản phân phối FRED của giá spot EIA, ánh xạ về ID EIA hiện có. S&P 500 cũng đến từ FRED, dùng identity yfinance/^GSPC/Close để thử hợp đồng của main. Lab đặt clock Messify là 2025-12-31T15:00 UTC rồi chốt cutoff đánh giá 2026-01-01. Đây là replay dữ liệu lịch sử công khai sau khi áp Messify trong lab. Manifest có URL, hash nguồn và provenance từng chuỗi. [Henry Hub](https://fred.stlouisfed.org/series/DHHNGSP) · [WTI](https://fred.stlouisfed.org/series/DCOILWTICO) · [Brent](https://fred.stlouisfed.org/series/DCOILBRENTEU) · [S&P 500](https://fred.stlouisfed.org/series/SP500) · [Manifest D-real](evidence/snapshot-real.json)

Replay dùng một partition và ghi ACK theo từng batch. Raw Parquet giữ payload bytes, kể cả JSON lỗi. Spark xác minh lại count và hash theo offset tăng, dùng framing độ dài uint64 big-endian rồi đến payload. Dải end-exclusive là 22.857 và 77. Raw capture restart từ checkpoint cũ đọc thêm 0 message ở cả hai bộ. [V0 D-real](evidence/v0-real.json) · [V0 fixture](evidence/v0-fixture.json)

## Runtime và adapter

- Spark 3.5.6, Java 11.0.27, Scala 2.12.18, Python 3.8.10 trong Docker Linux trên WSL2. Kafka 4.1.2, connector Spark 3.5.6 Scala 2.12, client Java 3.4.1, MongoDB 7.0.50. NumPy 1.24.4, PyMongo 4.10.1 và kafka-python 2.2.15.
- Spark local[2], container giới hạn 2 CPU và 4 GiB, driver 2 GiB, 4 shuffle partitions và UTC. Batch AQE bật, Structured Streaming tự tắt AQE. Ba query drain độc lập.
- Adapter V0 đổi topic/database, thay HDFS bằng Parquet cục bộ và dùng trigger availableNow thay trigger 10 giây. Giữ normalization, state key, watermark 500 ngày và aggregate main. Progress và endOffset của cả ba sink xác nhận đã drain. Adapter M0 đổi database và Parquet output. MongoDB và Kafka chạy thực trong mạng Compose riêng. [Adapter](../../experiments/baseline.py)
- Shell sandbox lần đầu không phân giải GitHub và bị Docker socket từ chối. Dùng quyền thực thi đã được duyệt cho clone và Docker. Lần build đầu lỗi phiên bản PyMongo trên Python 3.8; đổi sang PyMongo 4.10.1 và NumPy 1.24.4. V0 đầu tiên lỗi KafkaAdminClient thiếu context manager; đổi sang contextlib.closing và chạy lại với topic mới.

## Kết quả V0

| Hạng mục | D-real | D-fixture |
|---|---:|---:|
| Raw | 22.857 | 77 |
| Accepted | 20.579 | 52 |
| Quarantine | 1.483 | 22 |
| Bad date / missing value / sentinel | 487 / 777 / 219 | 2 / 4 / 16 |
| State counter duplicate / watermark drop | 795 / 0 | 2 / 1 |
| Monthly rows MongoDB | 1.243 | 7 |
| Drain 3 query, giây | 22,24 | 31,80 |

V0 có tổng state counter và thiếu lineage từng record bị state loại. Outlier flags và mean sạch chưa có. Thời gian đo loại publish Kafka, raw capture, export evidence. Kịch bản HDFS, trigger theo giờ thực, nhiều partition và Kubernetes của nhóm ở trạng thái NOT RUN. [Progress D-real](evidence/v0-real-progress.json) · [Progress fixture](evidence/v0-fixture-progress.json)

## M0 native

Bảng monthly MongoDB V0 được xuất Parquet sau drain, với SHA-256 framed của tài liệu đã sắp xếp, bỏ _id và updated_at, là `472dc76c6762f58270b744abbb415b2f041c5a7a2aff03ec62dfa5ed15d45862`. M0 chạy 52,47 s, dùng 32 features và 105 mẫu có nhãn chia 73/16/16. Random forest thắng validation ở 0,3696 USD/MMBtu. RMSE test của random forest 0,5176, so với 0,4650 của no-change trên 16 mẫu native. Forecast lịch sử tính ở cutoff 2026-01-01 là 4,4656 USD/MMBtu, từ base 4,35 tháng 12/2025. [M0 manifest](evidence/m0.json) · [M0 metrics](evidence/m0-metrics.csv)
