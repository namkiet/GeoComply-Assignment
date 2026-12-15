# Script Thuyết Trình Theo Nhịp Click — Session Risk Scoring Pipeline (15–20 phút)

> **Quy tắc trình bày:** Mỗi dấu **`[Click X]`** tương ứng đúng **1 lần bấm chuột** trong file `.pptx` — **vừa bấm vừa nói đúng câu của nhịp đó**, không bấm trống không nói, và không bấm dồn nhiều nhịp rồi mới nói.
> **Tổng thời lượng:** ~15 phút cho 12 slide chính (+ phần Q&A cho 6 slide phụ lục 13–18: A1–A6).

---

## Slide 1 — Trang Bìa *(0 click · ~0:45)*
- **Mở slide:** Chào anh chị. Hôm nay em trình bày hệ thống **Session Risk Scoring** chạy theo thời gian thực. Vì đề bài đặt trọng tâm kỹ thuật vào **Part 2 (streaming chịu lỗi)** và **Part 3 (chạy tái lập trên máy sạch)**, nên toàn bộ thiết kế ở phần sau đều được suy ra trực tiếp từ những gì em phát hiện trong dữ liệu ở Part 1. Em sẽ đi nhanh phần dữ liệu và mô hình trong khoảng 4–5 phút đầu, rồi đi sâu vào kiến trúc luồng, cơ chế chịu lỗi và lộ trình mở rộng lên production.

---

## Slide 2 — Executive Overview & Outcomes *(4 clicks · ~1:15)*
- **Mở slide:** Trước khi vào chi tiết, đây là bức tranh kết quả thực tế của hệ thống.
- **`[Click 1]`** *(KPI cards)*: Mô hình đạt **PR-AUC 0.9118** trên kiểm thử chéo theo nhóm account, chấm trọn **4,422 phiên hợp lệ** ở tốc độ gần **5,000 bản ghi/giây**, và đã qua đủ **4 lớp kiểm chứng CI** kể cả bài test giết process đột ngột.
- **`[Click 2]`** *(Part 1)*: Nền tảng ở Part 1 là bộ **52 đặc trưng sạch** — đã loại bỏ 3 cột rò rỉ và đảm bảo 0 trùng lặp account giữa train và stream.
- **`[Click 3]`** *(Part 2)*: Ở Part 2, kiến trúc **Redis Streams** kết hợp 3 cổng kiểm tra mô hình, batch 64 dòng và **DLQ tách riêng 8 bản ghi lỗi** mà không làm gián đoạn luồng.
- **`[Click 4]`** *(Part 3)*: Toàn bộ được đóng gói trên **Docker + Makefile một lệnh**, kiểm soát PSI drift dưới **0.08** và kèm sẵn trang theo dõi trực tiếp.

---

## Slide 3 — Fraud Regimes & Leakage Traps *(4 clicks · ~1:30)*
- **`[Click 1]`** *(Bi-modal fraud)*: Phát hiện lớn nhất khi EDA tập train là gian lận phân cụm cực mạnh: **90.25% ca dương tính nằm ở chỉ 6 persistent accounts**, trong khi **40 accounts ở tập stream hoàn toàn chưa từng xuất hiện lúc train**.
- **`[Click 2]`** *(3 bẫy leakage)*: Nếu chia dữ liệu ngẫu nhiên, mô hình sẽ học thuộc 6 account đó qua **3 cột bẫy**: `ua_version` cố định 100% theo từng account, `noise_a` có 93.8% phương sai nằm giữa các account kèm shift rất mạnh sang stream, và `hour_of_day` bị lệch ngẫu nhiên theo phiên.
- **`[Click 3]`** *(Biểu đồ CV)*: So sánh cho thấy Random CV làm đẹp con số một cách giả tạo và **che mất độ biến thiên giữa các fold lớn gấp 3.5 lần** so với **Account-Grouped CV**.
- **`[Click 4]`** *(Động lực Part 2 & 3)*: Chính hai phát hiện này buộc Part 3 phải có **kiểm tra PSI drift** cho tập stream mới, và gợi ý hướng nâng cấp **stateful theo account** ở phần cuối.

---

## Slide 4 — Raw-Column Feature Engineering *(14 clicks · ~2:15)*
- **Mở slide:** Để đưa 4 cột dữ liệu thô thành **52 đặc trưng sạch**, em xử lý từng cột như sau:
- **`[Click 1]`** *(Hiện Box 1: Sensor JSON Payload)*: Đầu tiên là **Sensor JSON Payload** — thay vì bung 8 cảm biến thành 24 cột thưa thớt thiếu gần một nửa dữ liệu, em rút gọn thành **17 đặc trưng** thống kê và cờ hiện diện.
- **`[Click 2]`** *(Hiện Ví dụ 1)*: Như ví dụ bên phải, một payload JSON lồng nhau chỉ có 3 cảm biến đang hoạt động được nén thành vector số đặc hoàn toàn — không còn bất kỳ giá trị null nào.
- **`[Click 3]`** *(Ẩn Ví dụ 1)*: Nhờ vậy mô hình cây hay tuyến tính đều đọc thẳng được mà không cần xử lý cột thưa.
- **`[Click 4]`** *(Hiện Box 2: Granted Permissions)*: Tiếp theo là **Granted Permissions** — cột này chuyển thành **11 đặc trưng** gồm tổng số quyền và 10 cờ nhị phân, nơi tỷ lệ gian lận tăng dần từ 0.75% lên 23.1%.
- **`[Click 5]`** *(Hiện Ví dụ 2)*: Trên ví dụ, ngay cả khi stream xuất hiện quyền mới như `future.ble` chưa từng có lúc train, `perm_count` vẫn đếm đúng mà **không làm gãy schema** 11 cột.
- **`[Click 6]`** *(Ẩn Ví dụ 2)*: Điều này giúp pipeline an toàn trước các bản cập nhật quyền mới của hệ điều hành.
- **`[Click 7]`** *(Hiện Box 3: Event UTC Timestamp)*: Thứ ba là **Event UTC Timestamp** — em bỏ cột giờ địa phương nhiễu, biến đổi sang **6 đặc trưng** chu kỳ `sin/cos` và cờ ban đêm.
- **`[Click 8]`** *(Hiện Ví dụ 3)*: Ví dụ cho thấy từ chuỗi ISO UTC, hệ thống tách thành cặp `sin/cos` liên tục — giúp mô hình hiểu 23h và 00h nằm sát nhau thay vì đứt gãy tuyến tính.
- **`[Click 9]`** *(Ẩn Ví dụ 3)*: Và cờ `is_night_utc` bắt trực tiếp khung giờ có tỷ lệ gian lận cao gấp đôi ban ngày.
- **`[Click 10]`** *(Hiện Box 4: Client User-Agent)*: Cuối cùng là **Client User-Agent** — rút thành **4 đặc trưng** kiểm tra cấu trúc qua 3 mẫu regex.
- **`[Click 11]`** *(Hiện Ví dụ 4)*: Ví dụ ở đây: chuỗi UA khai là `Android` trong khi `os_family` thực tế là `iOS` $\rightarrow$ cờ `ua_os_mismatch` bật lên ngay, còn số phiên bản `4.2.1` bị loại bỏ để tránh leakage.
- **`[Click 12]`** *(Ẩn Ví dụ 4)*: Nhờ vậy ta bắt được giả mạo thiết bị mà không học thuộc phiên bản app.
- **`[Click 13]`** *(Hiện Zero Train-Serve Skew)*: Điểm mấu chốt là cả lúc huấn luyện lẫn worker trực tuyến đều gọi **cùng một hàm trích xuất đơn lẻ**, khóa cứng đúng 52 cột đầu vào.
- **`[Click 14]`** *(Hiện EDA Stream Audit)*: Và ngay lúc quét thử dữ liệu stream bằng hàm này trong EDA, em phát hiện sớm **8 dòng lỗi** — làm cơ sở cho chính sách cách ly nghiêm ngặt ở Part 2.

---

## Slide 5 — Modeling & Explainability *(3 clicks · ~1:00)*
- **`[Click 1]`** *(Biểu đồ Top Drivers)*: Về mô hình, đây là các yếu tố kéo tăng và giảm rủi ro mạnh nhất — mọi trọng số đều khớp trực giác miền bài toán như bất nhất User-Agent hay số lượng quyền.
- **`[Click 2]`** *(Bảng CV & Calibration)*: Em dùng **Logistic Regression chuẩn hóa L2**, đạt **ROC-AUC 0.9857** và **Brier score 0.0092** — nghĩa là điểm đầu ra đã hiệu chỉnh sẵn thành xác suất thực tế.
- **`[Click 3]`** *(3 lý do cho Part 2)*: Chọn tuyến tính thuần scikit-learn là quyết định phục vụ Part 2: xuất **top-3 lý do rủi ro** tức thì không cần chạy SHAP, artifact chỉ **10.2 KB** không vướng lỗi thư viện C++/OpenMP trên Docker, và đạt gần **5,000 msg/s**.

---

## Slide 6 — Architecture & Design Trade-offs *(6 clicks · ~1:30)*
- **Mở slide:** Chuyển sang Part 2 — đây là luồng xử lý chính của hệ thống streaming.
- **`[Click 1]`** *(Box 1: Replay Producer)*: Đầu vào là **Replay Producer**, phát lại 4,430 phiên theo đúng thứ tự thời gian kèm mốc `ingest_ts`.
- **`[Click 2]`** *(Mũi tên + Box 2: Redis Streams)*: Dữ liệu đi qua **Redis Streams** — đóng vai trò hàng đợi bền vững có Consumer Group và danh sách pending.
- **`[Click 3]`** *(Mũi tên + Box 3: Scorer Worker)*: **Scorer Worker** đọc từng micro-batch **64 dòng**, chấm xác suất và xuất kèm top-3 lý do rủi ro.
- **`[Click 4]`** *(Mũi tên + Box 4: Scored CSV Sink)*: **4,422 phiên hợp lệ** được ghi và xả xuống đĩa trước khi xác nhận ACK.
- **`[Click 5]`** *(Nhánh DLQ)*: Còn **8 dòng lỗi** được tách riêng sang nhánh **DLQ stream + file JSONL**, không bao giờ làm kẹt luồng chính.
- **`[Click 6]`** *(Bảng so sánh trade-off)*: Em chọn **Redis Streams** vì nó nằm đúng điểm cân bằng: tách rời producer–worker như Kafka (điều mà HTTP đồng bộ không làm được), nhưng image chỉ **~35 MB** và khởi động dưới **2 giây** không cần JVM — sẵn sàng đánh đổi multi-node replication cho giai đoạn scale 100×.

---

## Slide 7 — Model Lifecycle & Fail-Fast Safety *(6 clicks · ~1:15)*
- **Mở slide:** Để mô hình không bao giờ làm hỏng dữ liệu khi triển khai, worker phải qua **3 cổng fail-fast** trước khi chạm vào Redis.
- **`[Click 1]`** *(Gate 1: Integrity)*: Cổng 1 kiểm tra file model tồn tại, giải tuần tự sạch và không bị hỏng.
- **`[Click 2]`** *(Gate 2: Parity)*: Cổng 2 đối chiếu **khớp chính xác 52 tên cột đặc trưng** giữa artifact train và code serve — lệch 1 cột là chặn ngay.
- **`[Click 3]`** *(Gate 3: Smoke)*: Cổng 3 chạy thử **1 dòng giả lập** để đảm bảo kết quả là số hữu hạn nằm trong `[0, 1]`.
- **`[Click 4]`** *(Nhánh PASS)*: Qua cả 3 cổng, worker mới đăng ký vào Consumer Group và bắt đầu đọc stream.
- **`[Click 5]`** *(Nhánh FAIL)*: Trượt bất kỳ cổng nào, worker **thoát ngay với mã lỗi**, còn Redis giữ nguyên **100% message** an toàn trong hàng đợi.
- **`[Click 6]`** *(Dải Lineage bên dưới)*: Nhờ gắn sẵn bundle artifact và manifest từ bước train vào container, dòng đời mô hình từ offline sang online được kiểm soát khép kín.

---

## Slide 8 — Fault Isolation & Strict DLQ *(8 clicks · ~1:20)*
- **Mở slide:** Khi có dữ liệu bẩn lọt vào stream, đây là cách pipeline cô lập lỗi.
- **`[Click 1]`** *(1. Stream Envelope)*: Worker nhận payload thô từ Consumer Group theo batch tối đa 64 dòng.
- **`[Click 2]`** *(2. Schema & Type Gate)*: Cổng kiểm tra định dạng lọc ngay các lỗi timestamp rỗng, JSON gãy hoặc chuỗi không ép được sang số.
- **`[Click 3]`** *(3. Batch Scoring)*: Các dòng sạch đi vào chấm **vector hóa theo batch 64**.
- **`[Click 4]`** *(Valid Output)*: Toàn bộ **4,422 phiên hợp lệ** được ghi CSV và ACK.
- **`[Click 5]`** *(Per-Row Fallback)*: Nếu trong batch có lỗi suy luận bất ngờ, worker tự **rơi về chấm từng dòng một** để **63 dòng sạch** cùng batch vẫn sống sót.
- **`[Click 6]`** *(DLQ Quarantine)*: Riêng dòng lỗi được ghi vào DLQ stream + JSONL kèm lý do lỗi và **ACK ngay** để không lặp lại vô tận.
- **`[Click 7]`** *(Why Strict Quarantine)*: Em chọn **cách ly nghiêm ngặt** thay vì tự điền giá trị thay thế, vì tự đoán trên trường lỗi sẽ làm sai lệch điểm rủi ro.
- **`[Click 8]`** *(Measured Audit)*: Kết quả chạy thực tế bắt gọn đúng **8/4,430 dòng lỗi**: 4 lỗi số, 2 JSON gãy và 2 timestamp rỗng — khớp 100% với EDA.

---

## Slide 9 — Operational Resilience *(4 clicks · ~1:20)*
- **`[Click 1]`** *(1. Crash Recovery)*: Để không mất hay trùng dữ liệu khi sập tiến trình, worker luôn **ghi và flush file dưới khóa tiến trình trước khi gửi `XACK`** về Redis; khi khởi động lại sau `SIGKILL`, nó đọc hết **pending list** trước rồi mới đọc tin mới và lọc trùng theo `session_id`.
- **`[Click 2]`** *(2. Lag Protection)*: Để tránh phình RAM mà không làm mất tin của worker chậm, bộ cắt gọn stream luôn kiểm tra **mốc pending sớm nhất** trước khi trim.
- **`[Click 3]`** *(3. Worker Scaling)*: Mỗi container mở rộng tự lấy **hostname làm Consumer ID**, cho phép chạy nhiều worker song song trong cùng một Consumer Group.
- **`[Click 4]`** *(Invariant bar)*: Sau mọi lần chạy và sau mọi bài test giết process đột ngột, hệ thống đều kiểm tra bất biến: **4,422 sạch + 8 DLQ = 4,430, 0 trùng lặp**.

---

## Slide 10 — Clean-Machine Execution & CI *(5 clicks · ~1:15)*
- **`[Click 1]`** *(Setup)*: Sang Part 3, môi trường được ghim cứng **Python 3.11 + Redis 7 trên Docker Compose**, chạy trọn vẹn chỉ bằng **1 lệnh Makefile**.
- **`[Click 2]`** *(Layer 1)*: Trên GitHub Actions (Ubuntu sạch), lớp 1 chạy **20 unit & integration tests** kiểm tra parity 52 features, DLQ và idempotency.
- **`[Click 3]`** *(Layer 2)*: Lớp 2 chạy **Live Redis Smoke Test** phát lại đủ 4,430 dòng thật.
- **`[Click 4]`** *(Layer 3)*: Lớp 3 là **Live Chaos Test** — kiểm tra cổng thiếu model và **bắn `SIGKILL` trực tiếp vào worker đang chạy**, xác nhận phục hồi nguyên vẹn.
- **`[Click 5]`** *(Layer 4)*: Lớp 4 chạy lặp lại lần hai để chứng minh tính **idempotent** và tự động kiểm soát trên mọi lần push code.

---

## Slide 11 — Observability & Drift Monitoring *(3 clicks · ~1:15)*
- **`[Click 1]`** *(Biểu đồ PSI)*: Kiểm chứng giả thuyết drift ở Part 1: chỉ số **PSI của cả 8 đặc trưng dẫn đầu đều dưới 0.08**, nằm sâu trong vùng ổn định `< 0.10`.
- **`[Click 2]`** *(Bảng Unseen Stream)*: Trên 40 account hoàn toàn mới, tỷ lệ gắn cờ ở ngưỡng 0.5 là **4.84%** (rất sát **4.20%** lúc train), và cô lập rõ nhóm rủi ro cao nhất với điểm trung bình **0.931**.
- **`[Click 3]`** *(Dashboard)*: Ngoài CLI, em tích hợp sẵn **Live Operations Dashboard** hiển thị biểu đồ điểm, thông lượng, DLQ theo loại lỗi và lý do rủi ro từng phiên để demo ngay khi cần.

---

## Slide 12 — Kết Thúc & Q&A *(0 click · ~0:30)*
- **Kết slide:** Cảm ơn anh chị đã theo dõi. Em rất sẵn sàng trao đổi sâu hơn về các quyết định thiết kế, hoặc bật trực tiếp **Live Operations Dashboard** và kịch bản **SIGKILL trên Redis thật** để anh chị kiểm chứng, cũng như mở 6 slide phụ lục (từ chọn mô hình, ngưỡng hành động, đến giới hạn và lộ trình mở rộng lên Kafka) nếu anh chị quan tâm.

---

## Phụ Lục Q&A (Slide 13–18 · Mở khi có câu hỏi)
- **Slide 13 · Appendix A1 (Vì sao không dùng XGBoost/LightGBM? · 0 click):** Với chỉ 6 persistent bad accounts, cây quyết định dễ overfit vào ngưỡng riêng của 6 tài khoản đó. Logistic L2 cho xác suất hiệu chỉnh sẵn (`Brier 0.0092`), xuất top-3 lý do rủi ro gần như 0ms, và artifact chỉ `10.2 KB` không vướng lỗi C++/OpenMP trên Docker. Khi có thêm stateful window features, em sẽ benchmark lại GBDT cho nhóm 63 ca lẻ tẻ.
- **Slide 14 · Appendix A2 (Phân tầng ngưỡng hành động · 0 click):** Ngưỡng `0.5` chỉ để đối chiếu tỷ lệ gốc (`4.84%` vs `4.20%`). Vận hành thực tế nên chia 3 tầng: `< 0.30` cho qua nhanh, `0.30–0.70` yêu cầu xác thực thêm hoặc đẩy chuyên viên kèm 3 lý do rủi ro, `>= 0.70` tự động hạn chế.
- **Slide 15 · Appendix A3 (Giới hạn single-host vs. multi-host · 0 click):** Khóa file cục bộ và `seen_sessions` trong RAM là tối giản có chủ đích cho Docker Compose 1 máy chủ; lên đa máy chủ sẽ ánh xạ thẳng sang DB upsert theo `session_id` và `XAUTOCLAIM`/Kafka.
- **Slide 16 · Appendix A4 (Bảng tra cứu 52 features & 8 dòng DLQ · 0 click):** Toàn bộ cấu trúc 48 biến số + 4 biến phân loại (sau khi loại 7 cột ID/rò rỉ) và danh sách chi tiết 8 bản ghi lỗi trong tập stream.

### Slide 17 · Appendix A5 — Honest Boundaries & Assumptions *(6 clicks)*
- **Mở slide:** Nhìn thẳng vào giới hạn của giải pháp hiện tại:
- **`[Click 1]`** *(Least Confident #1)*: Thứ nhất, **90.25% mẫu dương tính** chỉ đến từ **6 persistent accounts**, nên nếu gặp kiểu tấn công hoàn toàn mới, độ phủ có thể giảm.
- **`[Click 2]`** *(Least Confident #2)*: Thứ hai, **63 ca lẻ tẻ** trong nhóm tài khoản bình thường có tín hiệu yếu hơn, ranh giới tuyến tính đơn phiên chưa bắt trọn được hết.
- **`[Click 3]`** *(Least Confident #3)*: Thứ ba, dữ liệu chỉ nằm trong **2 tháng (9–10/2026)** nên chưa kiểm nghiệm được drift dài hạn theo mùa.
- **`[Click 4]`** *(Assumption #1)*: Về giả định vận hành, hệ thống ưu tiên **cách ly DLQ nghiêm ngặt** thay vì tự đoán dữ liệu lỗi.
- **`[Click 5]`** *(Assumption #2)*: Điểm đầu ra là **xác suất đã hiệu chỉnh** để vận hành tự đặt ngưỡng phân tầng, không cứng nhắc ở 0.5.
- **`[Click 6]`** *(Assumption #3)*: Và mặc định worker chạy dạng **rút cạn replay stream rồi thoát sạch**, có cờ chuyển sang daemon nếu chạy liên tục.

### Slide 18 · Appendix A6 — Production Roadmap (100× Scale / Kafka) *(4 clicks)*
- **`[Click 1]`** *(Stage 1: Delivered Now)*: Hiện tại chúng ta đã có bản **stateless baseline** vững chắc, chạy Redis Streams trên một máy chủ và kiểm thử chịu lỗi đầy đủ.
- **`[Click 2]`** *(Stage 2: 100× Scale Infra)*: Khi mở rộng gấp **100 lần**, hạ tầng sẽ nâng cấp theo đúng đường nối: thay Redis bằng **Kafka phân mảnh theo `account_id`**, thay CSV bằng **Postgres/ClickHouse** upsert theo `session_id`, tải model từ **MLflow** kèm canary, thêm `XAUTOCLAIM` thu hồi tin từ pod chết hẳn và giám sát **Prometheus + TLS**.
- **`[Click 3]`** *(Stage 3: Highest-Value ML)*: Về ML, phát hiện **90.25% gian lận lặp lại theo account** ở Part 1 chỉ ra bước nâng giá trị nhất là thêm **stateful sliding-window features theo `account_id`** để bắt trọn cả nhóm lặp lại lẫn ca lẻ tẻ.
- **`[Click 4]`** *(Engineering Judgment)*: Trong bài 3 ngày, em chủ đích trì hoãn phần stateful này để bàn giao một hệ thống stateless chắc chắn, không dính lỗi lệch trạng thái online/offline.
