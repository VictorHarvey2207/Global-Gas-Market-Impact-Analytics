# Hoàn thiện và nâng cấp Spark

## Khả năng khôi phục từ ZIP

ZIP có batch Kafka→Parquet, duplicate quarantine, rolling median đối xứng ±5 quan sát, outlier flags, mean/min/max/count sạch và 10 thống kê. Streaming main đã có reject reason, state dedup 500 ngày và median/min/max/count. V1 bổ sung audit duplicate từng message, cờ outlier, monthly mean sạch, 10 thống kê có mapping với ZIP và đối soát. ZIP chọn ingest mới nhất và cấp monthly mean cho ML. V1 giữ first-accepted và monthly median của main.

V1 lấy winner từ accepted thật có Kafka metadata, kiểm counter state và offset từng batch. Thiếu bằng chứng thì gán `unresolved`. Fixture restart hai lần từ cùng checkpoint, xác nhận hai duplicate, một late drop và một key được nhận lại sau expiry. Cả D-real và fixture có digest monthly V0 và V1-stream trùng nhau. Monthly V1 cũng khớp toàn bộ median/min/max/n_obs của V1-stream. [V1 D-real](evidence/v1-real.json) · [V1 fixture](evidence/v1-fixture.json)

Rolling median dùng 5 quan sát trước theo obs_date rồi đến Kafka identity. Ratio gắn cờ khi độ lớn >50 hoặc <1/50 với giá trị khác 0, hoặc đảo dấu với ratio 0,5–2. WTI được miễn sign reversal do giá âm hợp lệ. Thiếu lịch sử hoặc median gần 0 thì `not_evaluated`. Mean sạch giữ not_evaluated và bỏ flagged khỏi mẫu số. Cờ nằm cạnh quan sát để truy vết.

## V2 bounded snapshot

Catalog có 45 cấu hình lấy từ ingestion, thêm measure, unit, frequency, aggregation và policy. D-real có 9 chuỗi. V2 kiểm JSON, required identifiers, ngày và cutoff, timestamp, số hữu hạn, đơn vị và domain. Unit đầu vào có thể trống và khi đó dùng unit chuẩn từ catalog. Giữ danh sách lỗi phụ và ưu tiên một lỗi chính để đối soát.

Mã -999/-9999 được kiểm chính xác. Mã 999999 áp dụng theo loại giá trị. Bỏ dung sai sentinel chung ±3,5%. V2 giữ zero rate, volume 1.000.000 và WTI âm trong fixture. Zero price có cờ review nên một sentinel zero cố ý lọt qua. CPI không dương, volume âm và unemployment ngoài [0%,100%] vi phạm domain.

Transport identity dùng topic/partition/offset trong một topic incarnation. Byte trùng ở cùng identity được tính riêng vào transport_replays. Payload khác tại cùng identity làm validation fail. Business key là series_key/period. Với cùng double chính xác, giữ đại diện theo Kafka timestamp rồi identity. Khi conflict, quarantine toàn nhóm. V2 xử lý snapshot hữu hạn, nên ca late đang có trong snapshot vẫn đủ điều kiện. Quarantine cả conflict bảo toàn bằng chứng và có thể mất cả giá đúng.

| Bảng | Grain và contract |
|---|---|
| Raw | Một Kafka message, snapshot_id, topic/partition/offset, timestamp và binary payload |
| Observations | Một accepted message V1 hoặc một key kỳ V2. Có normalized values, unit, frequency, outlier flags và lịch sử |
| Quarantine | Một raw identity bị loại, giá trị hoặc payload và reject reason |
| Duplicate audit | V1 có exact/conflict/late/unresolved và winner khi xác minh. V2 thêm transport replay |
| Monthly | Legacy median/min/max/n_obs trên accepted. Mean, min/max sạch và n_used trên nonflagged. Hàng all-flagged vẫn có median, mean null và n_used=0 |
| Quality, validation, processing | Metric theo run, check PASS/FAIL, thời gian ghi, số file, byte và schema |

V2 giữ mean của volume như thống kê mỗi quan sát. Kỳ gốc tháng/quý dùng period tương ứng và không sinh row cho kỳ trống. is_closed_month chỉ kiểm lịch. [Catalog](../../experiments/catalog_spark.py) · [V2 D-real](evidence/v2-real.json) · [V2 fixture](evidence/v2-fixture.json)

## Đánh giá cleaning trên fixture synthetic

| Metric | V1 | V2 |
|---|---:|---:|
| Recovery source/name/date/value, tolerance 0,00500001 | 6/6 | 6/6 |
| Dư exact duplicate chủ động | 1/1 | 1/1 |
| Nhóm conflict chủ động | 1/1 | 1/1 |
| False rejection trong reference cần giữ | 12/56 (21,43%) | 1/56 (1,79%) |
| Outlier precision, recall, F1 | 1,00 / 1,00 / 1,00 | 1,00 / 1,00 / 1,00 |

12 false rejection của V1 gồm 6 zero rate và 6 volume 1.000.000. V2 mất một quan sát hợp lệ từ nhóm conflict. Detector chỉ chấm accepted có nhãn và đủ lịch sử. D-real có 102 cờ ở cả V1 và V2, precision thực địa N/A vì thiếu nhãn. [Đánh giá có nhãn](evidence/fixture-evaluation.json)

A/B dùng đúng 60 accepted của V2, với eligible n=37, TP=4, FP=0, FN=0 cho cả ratio và MAD. MAD lấy trung vị khoảng lệch tuyệt đối quanh median của cùng window, ngưỡng modified z-score 3,5, fallback ratio khi MAD gần 0. Lượt chạy ratio rồi MAD đo 3,03 s và 1,40 s, có materialization. Phép đo đơn chưa kiểm soát warm-up. Giữ ratio vì metric hòa và ít phép tính hơn.

## Benchmark V2 trên cùng logic

Persist MEMORY_AND_DISK cho classified dùng lại ở bốn sink và gom conditional counts cùng grain. Unpersist sau run. Hai cấu hình có cùng schema và từng hàng trong bốn bảng, sai số numeric tối đa cho phép 1e-10. Ba lần mỗi cấu hình dùng fresh JVM, đảo thứ tự ở lần 2, OS cache còn hiệu lực. Đo write + aggregation + validation sau khi Spark khởi động.

| Metric | Uncached, counts riêng | Persisted, counts gộp |
|---|---:|---:|
| Thời gian các lượt, giây | 43,09 / 42,04 / 46,43 | 39,04 / 37,10 / 40,43 |
| Median, giây | 43,09 | 39,04 |
| Spark jobs / submitted stages | 75 / 75 | 59 / 59 |
| Tasks thành công | 100 | 117 |
| Shuffle read / write bytes | 28.899.736 / 16.182.950 | 8.497.589 / 6.199.860 |
| Disk spill bytes | 0 | 0 |

Thời gian median giảm 9,40% trên D-real này. Chế độ tối ưu dùng nhiều task hơn nhưng giảm shuffle và số lần thực thi. Event counts tính hết app, gồm các job xuất báo cáo nhỏ. Plan thể hiện Exchange/Sort/Window và persisted relation. Kết quả chỉ đại diện cho lab local và input 22.857 payload. [Benchmark JSON](evidence/benchmark.json) · [Uncached plan](evidence/v2-uncached-plan.txt) · [Persisted plan](evidence/v2-persisted-plan.txt)

D-real có 194 nhóm conflict gồm 388 message. Trong các key/tháng cùng hiện diện, V2 đổi 72 median. Hai key/tháng chỉ có ở V0 và hai key/tháng chỉ có ở V2. Riêng Henry Hub đổi 9 median tháng, chênh tối đa 0,21 USD/MMBtu. [So sánh tổng hợp](04_before_after_comparison.md)
