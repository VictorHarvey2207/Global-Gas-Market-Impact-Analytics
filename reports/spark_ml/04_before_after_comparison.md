# So sánh trước và sau

## Spark trên D-real và fixture

| Hạng mục D-real | V0 | V1 | V2 |
|---|---:|---:|---:|
| Execution | Kafka streaming | Kafka streaming + audit batch | Bounded raw snapshot |
| Raw | 22.857 | 22.857 | 22.857 |
| Accepted | 20.579 | 20.579 | 20.441 |
| Invalid, kể cả sentinel/domain | 1.483 | 1.483 | 1.427 |
| Exact / conflict / late theo message | N/A / N/A / 0 theo counter | 601 / 194 / 0 | 601 / 388 / N/A |
| Tổng duplicate bị loại | 795 theo counter | 795 | 989 |
| Không đối soát được theo identity | N/A | 0 | 0 |
| Normal / outlier / not evaluated | N/A | 20.432 / 102 / 45 | 20.294 / 102 / 45 |
| Monthly rows | 1.243 | 1.243 | 1.243 |
| Tổng n_used cho mean sạch | N/A | 20.477 | 20.339 |
| Drain streaming, giây | 22,24 | 24,62 | N/A |
| Bounded processing, giây | N/A | 34,97 | 39,70 |
| Output dữ liệu Parquet, file / bytes | 8 / 205.942 | 10 / 524.486 | 14 / 897.814 |

Storage V0 gồm clean, quarantine và MongoDB monthly export. V1/V2 gồm bốn bảng phân tích observations, quarantine, duplicate audit và monthly. Storage trên bảng không cộng raw, checkpoint hoặc bảng báo cáo nhỏ. V1 có thêm bản streaming có metadata, xem manifest nếu cần tính tổng footprint lab. Runtime khác workload và khác stage, nên chỉ phép before/after V2 cùng logic được dùng để đo tối ưu. [Spark chi tiết](02_spark_completion_and_upgrade.md) · [Benchmark](evidence/benchmark.json)

| Hạng mục fixture synthetic | V0 | V1 | V2 |
|---|---:|---:|---:|
| Raw / accepted / quarantine | 77 / 52 / 22 | 77 / 52 / 22 | 77 / 60 / 17 |
| Exact / conflict / late | N/A / N/A / 1 theo counter | 1 / 1 / 1 | 2 / 2 / N/A |
| Normal / outlier / not evaluated | N/A | 35 / 4 / 13 | 34 / 4 / 22 |
| Monthly rows | 7 | 7 | 6 |
| False rejection so với labels | N/A | 12/56 | 1/56 |
| Raw capture restart thêm bản ghi | 0 | 0 | N/A, snapshot batch |

V1 phục hồi tính năng ZIP trong khi giữ monthly legacy bằng digest và đối soát từng hàng. V2 bớt false rejection trong fixture bằng policy theo chuỗi và validation có ngữ cảnh, đổi lại quarantine toàn nhóm conflict. Trên D-real, giảm 56 invalid nhưng loại thêm 194 winner trong các nhóm conflict, ròng mất 138 accepted. Tối ưu cùng logic đạt median 39,04 s thay cho 43,09 s trên lab với cùng output.

## ML trên monthly median Henry Hub cố định

| Mốc | Champion validation | Mẫu test | RMSE test của champion, USD/MMBtu |
|---|---|---:|---:|
| M0 native | Random forest | 16 | 0,5176 |
| M1 native | No-change | 22 | 0,4359 |
| M0 controlled | Linear | 22 | 0,4330 |
| M1 controlled | No-change | 22 | 0,4359 |

Hai kết quả native đến từ hai tập test khác nhau. Controlled giữ cùng cutoff, cùng 22 tháng có giá base và actual thật. M1 có quy trình xử lý thiếu dữ liệu và lựa chọn champion chặt hơn. Linear M0 controlled đạt điểm test thấp hơn một mức nhỏ. [Chi tiết ML](03_ml_upgrade.md)

## Nghiệm thu

| ID | Trạng thái | Bằng chứng chính |
|---|---|---|
| S01 | PASS | SHA, fingerprint, Docker runtime và V0 có Kafka/MongoDB thật |
| S02 | PASS | Compose lab riêng, git diff chỉ có thử nghiệm và tài liệu |
| S03 | PASS | Payload JSON lỗi giữ nguyên bytes, end-offset xác nhận và capture restart thêm 0 |
| S04 | PASS | Fixture có format khác nhau, invalid JSON, missing/unknown ID, NaN, Inf, unit sai và lỗi kết hợp |
| S05 | PASS | Rate 0%, volume 1.000.000, WTI âm đều được giữ ở V2 |
| S06 | PASS | Winner V1 thật, V2 exact/conflict và test transport replay |
| S07 | PASS | Ba microbatch, checkpoint restart, late drop và key reacceptance trong fixture |
| S08 | PASS | Bốn scale/sign outlier, zero reference, causal history và flag giữ observation |
| S09 | PASS | Diff monthly legacy bằng 0; test all-flagged vẫn có row và n_used=0 |
| S10 | PASS | Identity reconciliation, output validation và monthly key checks trong manifest |
| S11 | PASS | Reference độc lập, denominator và tolerance xuất trong evidence |
| S12 | PASS | 3 lượt/config và schema/từng hàng đối chiếu thành công |
| M01 | PASS | S&P 500 dưới coverage train, test về feature leakage |
| M02 | PASS | Chuỗi gas null và lag lịch tháng có unit test |
| M03 | PASS | Test loại tháng mở và mẫu số 0/Inf, forecast đóng tháng 12/2025 |
| M04 | PASS | Champion no-change, 6 lượt fit và scaler theo split |
| M05 | PASS | Output native đăng ký đủ schema, M1 importance empty đúng lý do |
| M06 | PASS | Cùng frozen median, đủ 22/22 tháng observed trong common test |

[Pytest output](evidence/tests.log) · [Fixture evaluation](evidence/fixture-evaluation.json) · [Kiểm tra artifact](evidence/artifact-verification.json) · [Runbook và tích hợp](../../docs/SPARK_ML_RUNBOOK.md)

## Giới hạn và tích hợp

HDFS thật, trigger theo lịch, nhiều Kafka partition, Minikube và hồi quy dashboard production ở trạng thái **NOT RUN**. D-real dùng quan sát công khai qua Messify trong lab và chưa có vintage lịch sử. Precision D-real N/A. V2 batch không mô phỏng state retraction live. Lab đo trên local mode. Bàn giao mã, runbook, schema, offset cutoffs, hướng dẫn tách writer và checkpoint. Branch local chưa merge vào main.
