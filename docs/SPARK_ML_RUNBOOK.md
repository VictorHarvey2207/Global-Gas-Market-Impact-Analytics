# Runbook Spark và ML

## Chuẩn bị lab

Chạy tại root branch `codex/spark-ml-completion`. Cần Docker Compose v2 với daemon Linux, PowerShell 7 và Python 3 có PyArrow nếu xuất metrics trên host. Lab không publish port. Spark local[2], 2 CPU, 4 GiB/container và driver 2 GiB. Giữ output và checkpoint dưới `.lab`.

~~~powershell
$LabProject = 'ggm-sparkml-replay'
$ComposeFile = 'experiments/lab.compose.yaml'
$Package = 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6'
docker compose -p $LabProject -f $ComposeFile build spark
docker compose -p $LabProject -f $ComposeFile up -d --wait kafka mongodb
New-Item -ItemType Directory -Force .lab/logs,.lab/events | Out-Null
~~~

Dữ liệu bàn giao nằm tại `.lab/snapshots/real-2014-2025` và `.lab/snapshots/fixture`. Sao chép cả thư mục để giữ fingerprint. Chỉ tải lại nguồn để tạo snapshot mới vì lịch sử công khai có thể bị cập nhật. Fixture truth.json chỉ đưa cho evaluator. Tên topic/database bắt đầu bằng `ggmtest_`, dùng đường dẫn và topic mới mỗi lần chạy.

~~~powershell
# Tạo snapshot mới khi cần
python -m experiments.snapshots real .lab/snapshots/real-new
python -m experiments.snapshots fixture .lab/snapshots/fixture-new
~~~

## V0 và M0

~~~powershell
docker compose -p $LabProject -f $ComposeFile run --rm --no-deps -T spark --packages $Package experiments/baseline.py v0 .lab/snapshots/real-2014-2025 .lab/runs/replay-v0-real ggmtest_replay_v0_real
docker compose -p $LabProject -f $ComposeFile run --rm --no-deps -T spark experiments/baseline.py m0 .lab/runs/replay-v0-real .lab/runs/replay-m0 ggmtest_replay_v0_real
docker compose -p $LabProject -f $ComposeFile run --rm --no-deps -T spark --packages $Package experiments/baseline.py v0 .lab/snapshots/fixture .lab/runs/replay-v0-fixture ggmtest_replay_v0_fixture
~~~

M0 đọc database có trong manifest V0 trong đúng Compose lab. Hai adapter dùng main đã ghim với thay đổi routing, sink và trigger thử nghiệm được lưu trong run. Đối chiếu cutoff và endOffset ba sink qua progress.json. V0 xuất raw, clean, quarantine, monthly. Trên checkout mới có main khác, tạo lại mốc baseline từ SHA đã ghim trước khi so.

## V1, V2 và benchmark

~~~powershell
docker compose -p $LabProject -f $ComposeFile run --rm --no-deps -T spark --packages $Package experiments/baseline.py v1-stream .lab/snapshots/real-2014-2025 .lab/runs/replay-v1-stream-real ggmtest_replay_v1_real
docker compose -p $LabProject -f $ComposeFile run --rm --no-deps -T spark experiments/v1.py .lab/runs/replay-v1-stream-real .lab/runs/replay-v1-real
docker compose -p $LabProject -f $ComposeFile run --rm --no-deps -T spark --packages $Package experiments/baseline.py v1-stream .lab/snapshots/fixture .lab/runs/replay-v1-stream-fixture ggmtest_replay_v1_fixture
docker compose -p $LabProject -f $ComposeFile run --rm --no-deps -T spark experiments/v1.py .lab/runs/replay-v1-stream-fixture .lab/runs/replay-v1-fixture
docker compose -p $LabProject -f $ComposeFile run --rm --no-deps -T spark experiments/v2.py .lab/runs/replay-v0-real .lab/runs/replay-v2-real
docker compose -p $LabProject -f $ComposeFile run --rm --no-deps -T spark experiments/v2.py .lab/runs/replay-v0-fixture .lab/runs/replay-v2-fixture
docker compose -p $LabProject -f $ComposeFile run --rm --no-deps -T spark experiments/evaluate.py .lab/snapshots/fixture/truth.json .lab/runs/replay-v1-fixture .lab/runs/replay-v2-fixture .lab/runs/replay-evaluation
./experiments/benchmark.ps1 -Repeats 3 -Label replay-bench -Project $LabProject -InputRun .lab/runs/replay-v0-real
python -m experiments.collect_benchmark --label replay-bench --output .lab/runs/replay-benchmark.json
~~~

Đọc manifest.json và gold/validation_results trước khi dùng downstream. `complete` nghĩa là các check ghi trong manifest đều pass. `partial` giữ output và bằng chứng cho việc điều tra. Với replay một partition có cùng hash payload, đối chiếu offset tương đối giữa topic. Kafka identity đầy đủ của mỗi lần replay vẫn khác theo topic. Dùng `--detector mad` để chạy policy B trên một run V2 mới.

## M1 và đối chiếu có kiểm soát

~~~powershell
docker compose -p $LabProject -f $ComposeFile run --rm --no-deps -T spark experiments/m1.py .lab/runs/replay-v0-real/monthly .lab/runs/replay-m1 --as-of 2026-01-01
docker compose -p $LabProject -f $ComposeFile run --rm --no-deps -T spark experiments/compare_ml.py .lab/runs/replay-v0-real/monthly .lab/runs/replay-m1 .lab/runs/replay-controlled
$SparkPythonPath = 'PYTHONPATH=/work:/work/ingestion:/opt/spark/python/lib/pyspark.zip:/opt/spark/python/lib/py4j-0.10.9.7-src.zip'
docker compose -p $LabProject -f $ComposeFile run --rm --no-deps -T -e $SparkPythonPath --entrypoint python3 spark -m pytest -q experiments/test_spark.py experiments/test_ml.py
~~~

M1 dùng coverage 0,7 trước fill trên train, max predictor gap 1 tháng và macro lag 1 tháng. training_metadata.json có digest bảng median, split, danh sách feature, imputation, fit count và champion. predictions giữ champion, all_predictions giữ từng phương pháp. Lỗi giá có đơn vị USD/MMBtu và baseline direction là N/A. Kiểm as_of và forecast.status trước khi hiển thị dự báo. Controlled run đối soát hash của input và tính lại observed actual/base trên giao tháng có dự báo test.

Để tái lập run bổ sung, dùng lệnh M1 với input `.lab/runs/replay-v2-real/gold/monthly` và output mới. Đọc kết quả như một run native trên target của V2.

## Tích hợp với thành viên khác

| Chủ sở hữu | Hợp đồng bàn giao |
|---|---|
| Kafka/Ingestion | Giữ binary payload, partition/offset và Kafka timestamp. Lưu phạm vi từng partition, replay mapping và topic incarnation |
| HDFS | Tách raw/observations/quarantine/audit/Gold theo phiên bản và snapshot. Xác minh checkpoint namespace, retention và recovery HDFS trước khi chuyển writer |
| MongoDB | Monthly legacy chứa median/min/max/count trên accepted. Dùng collection riêng hoặc writer đã thống nhất cho mean sạch và counts mới. Tránh để ReplaceOne làm rơi field |
| Dashboard | Join theo snapshot và raw identity hoặc series/period tùy bảng. Hiển thị ý nghĩa mean/median, cờ outlier, as_of, forecast status, scope metrics và đơn vị |
| Kubernetes | Đóng gói experiments, ingestion catalog và dependency vào image thử nghiệm. Nhóm xác minh Kafka/HDFS readiness, resources, state migration và regression 6 tab cùng Live News trước cutover |

V2 quarantine toàn conflict trên batch bounded. Nếu áp dụng cho live stream, nhóm cần quyết định retraction/update khi conflict đến sau output đã công bố. V1 production nhiều partition cần offset scope theo partition và bằng chứng state eviction. Các chức năng này chưa được tích hợp vào hạ tầng chung.

Dừng dịch vụ Compose riêng khi cần, giữ các container và dữ liệu để khởi động lại.

~~~powershell
docker compose -p $LabProject -f $ComposeFile stop kafka mongodb
~~~
