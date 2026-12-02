# Báo cáo cá nhân — Lab 18

Bản dự thảo có AI hỗ trợ tổng hợp từ code và các lượt chạy thực tế ngày 02/12/2026. Học viên cần đọc lại, tự giải thích và xác nhận nội dung trước khi nộp.

## 1. Thông tin

- Họ và tên: Nguyễn Trung Anh
- MSSV: 2A202603413
- Lớp: L3
- Repo bài nộp: https://github.com/Rising-Apocalypse/K5-L3L4-Track2-DAY18-NguyenTrungAnh-2A202603413-Data-Pipelines
- Commit được nộp: `bdc2c2675ad75cb979e86e378d234bc3c86cf45a` (code M1–M5, log trong `lab/results` và báo cáo). Commit nền của đề: `a48b062756478b15f392eddf489dfef4789abcc8`. Commit sau đó chỉ cập nhật dòng này trong báo cáo.
- Môi trường thực tế: Python 3.15.2, macOS 27.2.1, ARM64, pytest 8.4.2, môi trường ảo `.venv`.
- Thời điểm thu thập bằng chứng: 17:24 GMT+7, ngày 02/12/2026.

## 2. Tóm tắt cách làm

Luồng dữ liệu bắt đầu từ bảng vận đơn và WAL của `SourceDatabase`. CDC đọc lịch sử thay đổi, bao gồm cập nhật trung gian, delete và tombstone. Với transactional outbox, vận đơn và bản ghi sự kiện được ghi trong cùng transaction SQLite; router chuyển payload sang topic theo loại aggregate, dùng mã vận đơn làm key và giữ định danh sự kiện trong headers.

Consumer ghi sink trước khi commit offset theo cơ chế at-least-once. Bốn lượt đối chứng gồm merge không crash (golden), merge crash/replay, append không crash và append crash/replay. M1–M5 đều có kết quả chạy và test tương ứng. Đây là engine mô phỏng SQLite, WAL, broker và schema registry cục bộ; chưa phải kiểm chứng với Postgres/Kafka/Debezium thật.

## 3. Kết quả và bằng chứng

Code được kiểm chứng: [template.py](../../lab/src/template.py). Bằng chứng chạy thực tế:

- [frozen.txt](../../lab/results/frozen.txt): `FROZEN OK: 17/17 protected files match.`
- [pytest-core.txt](../../lab/results/pytest-core.txt): `10 passed in 0.02s`.
- [pytest-edge.txt](../../lab/results/pytest-edge.txt): `18 passed in 0.30s`.
- [milestone-evidence.json](../../lab/results/milestone-evidence.json): đầu ra chi tiết M1–M5, môi trường, commit nền và SHA-256 của code.

Các lệnh đã chạy từ root repo:

```bash
.venv/bin/python lab/tools/check_frozen.py
.venv/bin/python lab/tools/test_lab.py lab/tests/autograder -q
.venv/bin/python lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q
```

SHA-256 của `lab/src/template.py` tại thời điểm chạy:
`1064f640ee63285f8e0225a68d9072e0113069ae8e784c30cfedb378625180e5`.

Các mục dưới dùng chung phiên bản code và log này. JSON được sinh bằng cách gọi các hàm milestone; riêng M2 dùng một database ghi thành công và một database mới để chèn lỗi giữa hai lần ghi.

### M1 — Delete Visibility

`run_delete_visibility_drill()` cho thấy batch còn 9 mã vận đơn, không có `LX-DEL-001`; `batch_saw_delete=False` và `batch_saw_intermediate_failed=False`. Snapshot chỉ giữ trạng thái hiện tại nên không cho biết bản ghi đã bị hard-delete hay từng đi qua trạng thái thất bại.

CDC có đúng 1 delete với `op='d'`, `before.shipment_id='LX-DEL-001'`, `after=None`, và 1 tombstone có cùng key với `value=None`. Các trạng thái của `LX-HOP-001` theo thứ tự là `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`. Hai test M1 trong core log kiểm tra các hành vi này; đầu ra đầy đủ ở mục `M1` của JSON bằng chứng.

### M2 — Transactional Outbox

`write_order_and_outbox_atomic()` đặt hai thao tác ghi trong `with db.transaction()`. Với vận đơn `LX-OBX-01`, kết quả là `committed=True`, 1 dòng vận đơn và 1 dòng outbox. Khi chạy với `fail_after_order=True` trên database mới, hàm ném `RuntimeError` sau khi ghi order; sau rollback cả hai bảng đều có 0 dòng. Điều này tránh vận đơn đã lưu nhưng sự kiện tương ứng bị thiếu.

`route_outbox_event()` tạo topic `logix.outbox.event.Shipment`, key `LX-OBX-01`, payload JSON có COD 620.000 đồng; headers là `event_id=evt-obx-01` và `event_type=ShipmentCreated`. Core còn kiểm tra ba sự kiện cùng aggregate được đưa vào cùng partition, giữ thứ tự trạng thái. Bằng chứng nằm ở ba test M2 và mục `M2` của JSON.

### M3 — Crash-and-Replay Proof

`run_crash_and_replay_proof(crash_after_n=4)` dùng broker và sink mới cho từng lượt. Consumer crash sau thông điệp thứ 4, khi sink đã ghi nhưng offset chưa commit; lượt tiếp theo đọc lại từ offset cũ.

| Lượt đối chứng | Số dòng | Tổng COD (đồng) | SHA-256 |
|---|---:|---:|---|
| Merge không crash — golden | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Merge crash/replay | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Append không crash | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| Append crash/replay | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

Merge khớp golden về cả số dòng, tổng COD và checksum (`merge_matches_golden=True`). Append ngay khi không crash đã nhiều hơn golden 7 dòng và 5.200.000 đồng vì giữ lịch sử c/u/r, không cập nhật đè và không xóa dòng cũ. Replay làm append tăng thêm **4 dòng** và **3.050.000 đồng** so với chính append baseline. Vì vậy, chênh lệch 11 dòng giữa append replay và golden không thể quy hết cho replay. Hai test M3 và mục `M3` của JSON xác nhận kết quả.

### M4 — Replication Slot Hygiene

`run_slot_hygiene_drill(wal_alert_threshold_bytes=32768, noise_writes=12)` tạo slot, dừng connector và sinh WAL ngoài bảng CDC. Lag đo được là **50.918 byte**, lớn hơn 32.768 byte nên `alert_triggered=True`. Sau resume và heartbeat, lag bằng **0 byte**. Sau drop slot và reclaim WAL, retained WAL bằng **0 byte**.

Slot bị bỏ quên vẫn có thể giữ WAL khi connector dừng. Trong mô phỏng, heartbeat tiến vị trí xác nhận; khi không còn nhu cầu CDC, drop slot cho phép thu hồi WAL. Test M4 và mục `M4` của JSON là bằng chứng. Việc drop slot trong hệ thống thật cần cân nhắc khả năng tiếp tục CDC từ vị trí cũ.

### M5 — Schema Evolution BACKWARD

Registry được khởi tạo với chế độ `BACKWARD`, lần lượt kiểm tra schema trong `lab/raw-data/schema_versions.json`:

| Schema ứng viên | Kết quả | Lý do |
|---|---|---|
| v1 | Chấp nhận, registered version 1 | Chưa có schema trước đó, đăng ký baseline. |
| v2 | Chấp nhận, registered version 2 | Thêm `cod_fee_vnd` kiểu int, `required=False`, `default=0`; reader mới có giá trị để đọc dữ liệu cũ. |
| v3 | Từ chối, không đăng ký | `customs_clearance_code` là trường required mới nhưng không có default. |
| v4 | Từ chối, không đăng ký | `cod_amount_vnd` đổi kiểu từ `int` sang `string`. |

Hai schema bị từ chối không thay thế schema mới nhất đã đăng ký. BACKWARD ở đây xét reader mới đọc dữ liệu producer cũ theo các quy tắc đơn giản của lab. Hai test M5 và mục `M5` của JSON ghi kết quả cùng tên trường và lý do.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Bỏ qua phần thực hành Docker/dbt trong lần kiểm chứng này; chưa chạy hạ tầng thật và không có log stretch.

## 4. Quyết định kỹ thuật

Quyết định chính là ghi sink trước rồi mới commit offset, kết hợp merge theo mã vận đơn và LSN thay vì append cho bảng quyết toán. Đầu vào là thông điệp CDC c/u/r/d hoặc tombstone. Với merge, c/u/r gọi `upsert_shipment`, delete gọi `delete_shipment`; tombstone không ghi sink nhưng vẫn được tính khi xử lý offset. Sau khi toàn bộ batch thành công, consumer commit offset kế tiếp cho từng partition đã chạm tới.

Đánh đổi là crash trước commit sẽ khiến thông điệp được phát lại, nên sink cần xử lý lặp an toàn. Merge của engine kiểm tra LSN để tránh áp dụng lại dữ liệu cũ; append đơn giản hơn nhưng không đại diện trạng thái quyết toán hiện tại và bị tăng dòng khi replay. Kết quả chứng minh tính idempotent trong mô phỏng với dữ liệu kiểm thử; không đủ để kết luận bảo đảm exactly-once cho toàn hệ thống production.

## 5. Khó khăn và cách xử lý

Tình huống lỗi được chủ động tái hiện ở M2 bằng `fail_after_order=True`: `RuntimeError` xuất hiện giữa ghi order và ghi outbox, sau đó cả hai bảng rỗng. M3 tái hiện `SimulatedCrashError` sau 4 thông điệp trước commit; chạy lại consumer làm merge khớp golden nhưng append tăng 4 dòng.

Trong lần kiểm chứng hiện tại, không phát hiện test thất bại và không sửa thêm code. Các kết quả trên là lỗi được chèn có chủ đích để kiểm chứng thiết kế, không phải lịch sử lỗi học viên đã gặp. Chưa có thông tin xác nhận về khó khăn cá nhân khi triển khai; học viên cần tự bổ sung nếu có.

## 6. Tự đánh giá và sử dụng AI

| Tiêu chí | Bằng chứng hiện có | Trọng số rubric |
|---|---|---:|
| CP1 / M1 | Batch bỏ lỡ delete/trạng thái trung gian; CDC có delete, tombstone và đủ trạng thái | 15 |
| CP2 / M2 | Commit hai bảng, rollback khi lỗi, router đúng topic/key/headers | 20 |
| CP3 / M3 | Đủ bốn lượt; merge khớp golden, append tăng 12 → 16 do replay | 35 |
| CP4 / M4 | Lag vượt ngưỡng; heartbeat và drop/reclaim cho kết quả 0 | 15 |
| CP5 / M5 | v1/v2 được chấp nhận, v3/v4 bị từ chối đúng trường | 15 |

Bằng chứng tự động hiện đáp ứng các hành vi của năm CP, tương ứng phạm vi 100 điểm chính trong rubric; điểm chính thức do TA đánh giá cùng khả năng giải thích/vấn đáp. FROZEN đạt 17/17 và hai bộ kiểm thử đạt tổng cộng 28 test. Chưa có commit nộp cuối cùng, xác nhận push/LMS hay kiểm chứng production.

AI sử dụng trong lần hỗ trợ này: Codex. Phạm vi hỗ trợ gồm đọc code hiện có, chạy lại checker/test, thu thập đầu ra milestone và soạn dự thảo báo cáo từ kết quả thật. Các lệnh kiểm chứng do công cụ thực thi; chưa có xác nhận học viên đã tự chạy lại hoặc tự giải thích toàn bộ. Không quy nguồn tác giả của code đã có sẵn khi chưa có thông tin. Học viên cần đọc, chỉnh lại phần tự đánh giá theo hiểu biết thực tế và tuân thủ quy định AI của lớp trước khi nộp.

## 7. Tài liệu tham khảo

- [README](../../README.md): luồng thực hành, môi trường và giới hạn mô phỏng.
- [Rubric](../../docs/RUBRIC.md): tiêu chí và trọng số CP1–CP5.
- [Hướng dẫn nộp bài](../../docs/SUBMISSION.md) và [quy định](../../docs/RULES.md): sản phẩm, bằng chứng và khai báo AI.
- [Code học viên](../../lab/src/template.py), `lab/src/pipeline_engine.py`, `lab/raw-data/schema_versions.json` và các test được cấp: đối chiếu hành vi engine, schema và kiểm thử.
- Không dùng nguồn ngoài repo để viết nội dung kỹ thuật của bản dự thảo này.
