# Nâng cấp Machine Learning

Cùng monthly median Henry Hub từ V0, cutoff 2026-01-01. Digest riêng của bảng median là `790f1793153163599896eb451e1659f20562c3db42c14c39701c7a4d6d4befb2` cho M1 và phép đối chiếu có kiểm soát. M0 native đọc cùng bảng từ MongoDB sau khi V0 drain, với digest của document đầy đủ trong báo cáo baseline. Target của hai phương pháp là tỷ lệ thay đổi giá từ tháng t đến tháng t+1. RMSE và MAE chấm giá USD/MMBtu. Direction là tỷ lệ và direction baseline N/A. [M0 native](evidence/m0.json) · [M1 metadata](evidence/m1-training.json) · [Controlled metadata](evidence/ml-controlled.json)

## Lịch tháng, feature và nhãn

M0 forward-fill toàn span trước khi đo coverage, kể cả gas, và split theo thứ tự tháng có đủ mẫu. Quy trình cũ có thể tạo actual từ giá điền ở dữ liệu thiếu gas. Trong D-real này gas có giá ở cả 144 tháng. M1 chốt split theo target_month của lịch tháng đóng, đo coverage quan sát trên 100 feature-month train rồi mới fill. Giữ feature set cố định khi validation/test. Chỉ forward-fill predictor tối đa 1 tháng. Lag publication giả định 1 tháng cho CPI và UNRATE. Tháng chưa đóng không tham gia label hoặc làm base. Forecast thiếu vector/base lùi mốc với trạng thái stale hoặc báo skip.

| Chuỗi | M0 available sau fill / 144 | M1 observed train / 100 | M1 available trước → sau fill, sau lag | Imputation M1 toàn lịch | M1 |
|---|---:|---:|---:|---:|---|
| Henry Hub | 144 | 100 | 100 → 100 | 0 | Bắt buộc |
| WTI | 144 | 100 | 100 → 100 | 0 | Giữ |
| Brent | 144 | 100 | 100 → 100 | 0 | Giữ |
| Fed Funds | 144 | 100 | 100 → 100 | 0 | Giữ |
| 10Y yield | 144 | 100 | 100 → 100 | 0 | Giữ |
| 10Y breakeven | 144 | 100 | 100 → 100 | 0 | Giữ |
| UNRATE | 144 | 94 | 93 → 98 | 7 | Giữ |
| CPI | 144 | 94 | 93 → 99 | 10 | Giữ |
| S&P 500 | 109 | 65 | 65 → 65 | 0 | Dưới 70% |

M1 có 29 features từ 8 chuỗi gồm level/chg1/chg3, hai lags của gas return, gas so với MA12 và sin/cos tháng. Giữ gas observed cho label, actual và giá cơ sở. Kiểm thử dãy gas 3, null, 4, 3,5 và tháng kế null cho nhãn null, null, -0,125, null. Lag vẫn theo lịch tháng khi thiếu quan sát. Chặn mẫu số gần 0 và giá không hữu hạn.

| Run | Train | Validation | Test |
|---|---|---|---|
| M0 native | 73, 2017-04→2023-04 | 16, 2023-05→2024-08 | 16, 2024-09→2025-12 |
| M0 controlled | 62, 2017-04→2022-05 | 21, 2022-06→2024-02 | 22, 2024-03→2025-12 |
| M1 native và controlled | 93/100, 2014-06→2022-05 | 21/21, 2022-06→2024-02 | 22/22, 2024-03→2025-12 |

Train M1 dự kiến từ 2014-02. Loại 7 tháng do thiếu feature. Validation/test không mất mẫu. Native M0 và M1 có thời kỳ và tập chấm khác nhau.

## Fit, native metrics và forecast

Spark MLlib giữ LinearRegression regParam=0,1, elasticNet=0,5 với scaler fit theo split, Random Forest 100 cây sâu 4 seed 42 và GBT 60 iterations sâu 3 step size 0,05 seed 42. M1 fit từng model một lần trên train để chấm val, rồi refit cả ba trên train+val để chấm test. M1 cho baseline tham gia chọn bằng validation RMSE. No-change thắng, nên không train model forecast và importance là bảng rỗng có schema. M1 ghi 6 lượt fit ML, so với 8 trên đường chạy M0 native. Runtime đo 46,19 s và 52,47 s với workload khác nhau.

Mỗi ô là RMSE / MAE / directional accuracy.

| Model | M0 val n=16 | M0 test n=16 | M1 val n=21 | M1 test n=22 |
|---|---|---|---|---|
| No-change | 0,3795 / 0,2725 / N/A | 0,4650 / 0,3500 / N/A | 0,9917 / 0,6276 / N/A | 0,4359 / 0,3359 / N/A |
| Linear | 0,3773 / 0,2741 / 0,4375 | 0,4596 / 0,3466 / 0,6250 | 1,0170 / 0,6426 / 0,4286 | 0,4365 / 0,3366 / 0,3636 |
| Random forest | 0,3696 / 0,2783 / 0,5000 | 0,5176 / 0,3876 / 0,5000 | 1,1100 / 0,7254 / 0,4286 | 0,4631 / 0,3589 / 0,5909 |
| GBT | 0,4994 / 0,3961 / 0,3750 | 0,5605 / 0,4107 / 0,5625 | 1,5419 / 0,9522 / 0,5238 | 0,6427 / 0,5036 / 0,4091 |

M0 native chọn random forest. Forecast tháng 01/2026 là 4,4656 USD/MMBtu. M1 chọn no-change và ghi forecast 4,35 USD/MMBtu, base tháng 12/2025 là 4,35, change 0. Đây là dự báo tại cutoff lịch sử 2026-01-01. [M0 metrics](evidence/m0-metrics.csv) · [M1 metrics](evidence/m1-metrics.csv) · [M1 forecast](evidence/m1-forecast.csv)

## Controlled test

M0 Controlled dùng feature, fill và fit gốc, ép cùng ranh giới target_month 2022-05/2024-02. Dự báo train+val giữ test hoàn toàn về sau. Coverage M0 vẫn đo toàn lịch sử theo phương pháp cũ. Chấm lại giá theo observed reference. Giao có đủ base và actual là 22/22 tháng từ 2024-03 đến 2025-12.

| Model | M0 RMSE / MAE / Direction | M1 RMSE / MAE / Direction | Δ RMSE so với no-change M0 / M1 |
|---|---|---|---|
| No-change | 0,4359 / 0,3359 / N/A | 0,4359 / 0,3359 / N/A | 0% / 0% |
| Linear | 0,4330 / 0,3342 / 0,5909 | 0,4365 / 0,3366 / 0,3636 | +0,67% / −0,14% |
| Random forest | 0,4823 / 0,3710 / 0,3636 | 0,4631 / 0,3589 / 0,5909 | −10,66% / −6,24% |
| GBT | 0,4676 / 0,3618 / 0,5455 | 0,6427 / 0,5036 / 0,4091 | −7,29% / −47,44% |

Controlled M0 chọn linear trên validation theo policy cũ, controlled M1 dùng no-change. Linear M0 có RMSE thấp hơn 0,0029 USD/MMBtu trên 22 tháng. M1 cải thiện cách tạo nhãn, coverage và rule chọn champion. Dữ liệu chưa đủ cho kết luận cải thiện điểm dự báo hay backtest point-in-time. Giới hạn chủ yếu là dữ liệu lịch sử đã revise, publication lag giả định và chỉ một split test. [Controlled metrics](evidence/ml-controlled-metrics.csv) · [Controlled predictions](evidence/ml-controlled-predictions.csv)

## Kiểm tra kết hợp trên monthly V2

M1 chạy lại với monthly median V2 và cùng cutoff. Split vẫn 93/21/22. No-change tiếp tục thắng validation. Theo actual native V2, RMSE test của no-change là 0,4358 USD/MMBtu và forecast lịch sử là 4,35 USD/MMBtu. Target theo tháng của V2 có giá trị khác reference V0 ở một số tháng. Run này minh họa tác động kết hợp cleaning và ML, nên để riêng khỏi bảng controlled. [Metadata V2→M1](evidence/m1-v2-training.json) · [Metrics V2→M1](evidence/m1-v2-metrics.csv)
