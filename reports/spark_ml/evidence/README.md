# Bằng chứng chạy thực tế

| Nhóm | Tệp |
|---|---|
| Input | [D-real](snapshot-real.json), [fixture](snapshot-fixture.json), [đáp án](fixture-labels.json) |
| Baseline | [V0 D-real](v0-real.json), [V0 fixture](v0-fixture.json), [M0](m0.json), [metrics M0](m0-metrics.csv) |
| Streaming | [Progress D-real](v0-real-progress.json), [progress V0 fixture](v0-fixture-progress.json), [progress V1 fixture](v1-fixture-progress.json) |
| Spark batch | [V1](v1-real.json), [V2](v2-real.json), [đối chiếu monthly](monthly-comparison.json), [đánh giá fixture](fixture-evaluation.json) |
| Benchmark | [Sáu lượt và equivalence](benchmark.json), [plan uncached](v2-uncached-plan.txt), [plan persisted](v2-persisted-plan.txt) |
| ML | [M1 metadata](m1-training.json), [metrics M1](m1-metrics.csv), [metadata controlled](ml-controlled.json), [metrics controlled](ml-controlled-metrics.csv), [predictions controlled](ml-controlled-predictions.csv) |
| Nghiệm thu | [Pytest](tests.log), [kiểm tra artifact](artifact-verification.json) |

Bản đầy đủ của raw Parquet, NDJSON, CSV nguồn, event logs, log chương trình, Spark checkpoint và các bảng xuất nằm trong `.lab` ở root checkout. Evidence đã commit gồm manifest, plan, progress, CSV mẫu/metrics và log rút gọn. Run ID trong tuỳ từng manifest trỏ tới thư mục dưới `.lab/runs`. Lần pytest đầu dùng entrypoint Python chưa có PySpark ZIP trong PYTHONPATH và lỗi import. Lệnh đã chạy thành công dùng PYTHONPATH trong runbook.
