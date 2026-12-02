# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- **Họ và tên:** Nguyễn Tuấn Dũng
- **MSSV:** `2A202603559`
- **Lớp:** K5 · L3/L4 · Track 2 · Day 18
- **Repo bài nộp:** `https://github.com/Ntd1411/K5-L3L4-Track2-DAY18-NguyenTuanDung-2A202603559-Data-Pipelines`
- **Các đợt commit theo milestone:**
  - CP0 (`0423ab5`): đổi tên báo cáo cá nhân và khởi tạo thông tin học viên
  - M1 (`6efdbe8`): `run_delete_visibility_drill` (Delete Visibility)
  - M2 (`a29b7a9`): `write_order_and_outbox_atomic`, `route_outbox_event` (Transactional Outbox)
  - M3 (`e7ee35d`): `consume_batch_with_sink`, `run_crash_and_replay_proof` (Crash-and-Replay Proof)
  - M4 (`d6eda4e`): `run_slot_hygiene_drill` (Replication Slot Hygiene)
  - M5 (`bcc5c9d`): `check_schema_evolution_backward` (Schema Evolution `BACKWARD`, commit code hoàn chỉnh cuối cùng; theo sau bởi commit log & báo cáo)
- **Python, hệ điều hành và phiên bản dependency thực tế:** Python `3.14.10`, Linux `7.3.4-1-cachyos`, `pytest 8.4.2` (chạy trong `.venv`)

---

## 2. Tóm tắt cách làm

Lab 18 mô phỏng trọn vẹn luồng **CDC → Transactional Outbox → Partitioned Kafka → Analytical Sink** trên dữ liệu vận đơn tổng hợp LogiX-VN tại [`../../lab/src/template.py`](../../lab/src/template.py):

1. **M1 (Delete Visibility):** Đối chiếu truy vấn batch theo trạng thái hiện tại (`extract_nightly_batch`) với luồng đọc WAL từ replication slot (`read_cdc_events(..., include_tombstones=True)`).
2. **M2 (Transactional Outbox & Keyed Routing):** Gói ghi nghiệp vụ `cod_shipments` và ghi sự kiện `outbox_events` trong cùng một transaction ACID của SQLite (`with db.transaction():`) để loại bỏ lỗi Dual Write, sau đó định tuyến qua `LocalKafkaBroker` theo topic `logix.outbox.event.<aggregatetype>` với key `aggregateid`.
3. **M3 (Crash-and-Replay Proof — trọng tâm chấm điểm):** Thiết lập consumer `at-least-once` ghi xuống sink trước khi commit offset (`highest_offset + 1` trên mỗi partition) và chạy **bốn lượt đối chứng** độc lập trên cùng dữ liệu `logix_cod_events.jsonl` (14 dòng):
   - Lượt 1: Merge Sink không crash (Golden Run)
   - Lượt 2: Merge Sink có crash sau 4 thông điệp trước khi commit offset, sau đó replay
   - Lượt 3: Append Sink không crash (Append Baseline)
   - Lượt 4: Append Sink có crash sau 4 thông điệp, sau đó replay
4. **M4 (Replication Slot Hygiene):** Tạm dừng connector khiến slot ngừng tiến `confirmed_flush_lsn` trong khi tải ghi non-CDC vẫn sinh WAL, kích hoạt cảnh báo vượt ngưỡng, sau đó phục hồi bằng `emit_heartbeat` và giải phóng WAL dài hạn bằng `drop_replication_slot` + `reclaim_wal`.
5. **M5 (Schema Evolution `BACKWARD`):** Kiểm duyệt schema ứng viên theo tập quy tắc `BACKWARD` cục bộ trước khi gọi `register_raw`.

**Giới hạn mô phỏng:** Engine [`../../lab/src/pipeline_engine.py`](../../lab/src/pipeline_engine.py) dùng SQLite `:memory:`, bảng `wal_log`, broker bộ nhớ với MD5 partitioning và registry cục bộ để mô phỏng có tính tất định (deterministic), không thay thế hành vi thực tế của `pgoutput`, cơ chế vacuum/checkpoint WAL của PostgreSQL, consumer group rebalance/ISR của Kafka hay toàn bộ quy tắc Avro/Schema Registry production.

---

## 3. Kết quả và bằng chứng

- Mã nguồn bài làm: [`../../lab/src/template.py`](../../lab/src/template.py)
- Log autograder M1–M5: [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt) (`10 passed in 0.03s`)
- Log kiểm tra biên & FROZEN: [`../../lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt) (`18 passed in 0.43s`)
- Kiểm tra khóa tệp: `.venv/bin/python lab/tools/check_frozen.py` → `FROZEN OK: 17/17 protected files match.`
- Toàn bộ bộ test (`test_lab.py -v`): `33 passed in 0.50s` (gồm 10 autograder, 5 content scope, 5 edge cases, 13 frozen tests).

### M1 — Delete Visibility

- **Code & Commit:** `run_delete_visibility_drill` trong [`../../lab/src/template.py`](../../lab/src/template.py), commit `6efdbe8`.
- **Lệnh kiểm tra & Log:** `.venv/bin/python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m1" -v` (`2/2 PASSED`); nằm trong [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt).
- **Hành vi quan sát được:**
  - Tạo replication slot `logix_m1_slot` tại `start_lsn=0` trước khi nạp 10 vận đơn seed, cập nhật `LX-HOP-001` qua `IN_TRANSIT` → `DELIVERY_FAILED` → `COD_COLLECTED`, và xóa cứng `LX-DEL-001`.
  - **Nightly Batch (`extract_nightly_batch`):** Chỉ trả về 9 ID (`LX-1001`..`LX-1008`, `LX-HOP-001`); `batch_saw_delete = False` (không còn `LX-DEL-001`) và `batch_saw_intermediate_failed = False` (chỉ thấy trạng thái cuối `COD_COLLECTED`).
  - **Log-based CDC (`read_cdc_events`):** Ghi nhận đủ 1 sự kiện `op="d"` (`lsn=14`, `before.shipment_id="LX-DEL-001"`, `after=None`), 1 tombstone (`{"key": "LX-DEL-001", "value": null}`), và đủ chuỗi 4 trạng thái của `LX-HOP-001`: `["CREATED", "IN_TRANSIT", "DELIVERY_FAILED", "COD_COLLECTED"]`.

### M2 — Transactional Outbox

- **Code & Commit:** `write_order_and_outbox_atomic` và `route_outbox_event` trong [`../../lab/src/template.py`](../../lab/src/template.py), commit `a29b7a9`.
- **Lệnh kiểm tra & Log:** `.venv/bin/python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m2" -v` (`3/3 PASSED`); nằm trong [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt).
- **Hành vi quan sát được:**
  - Khi `fail_after_order=False`: ghi `LX-OBX-01` thành công và trả về `True`; cả `cod_shipments` (`1` dòng) và `outbox_events` (`1` dòng, `aggregateid="LX-OBX-01"`) đều được commit nguyên tử.
  - Khi `fail_after_order=True`: ném `RuntimeError("Simulated mid-tx failure after order insert")` giữa hai lệnh ghi; context manager `db.transaction()` tự động `ROLLBACK`, khiến cả `cod_shipments` (`0` dòng) và `outbox_events` (`0` dòng) đều rỗng, triệt tiêu hoàn toàn trạng thái Dual Write mồ côi.
  - Định tuyến `route_outbox_event`: phát vào topic `logix.outbox.event.Shipment`, `key="LX-OBX-01"` (giúp mọi sự kiện của cùng `aggregateid` vào cùng 1 partition — kiểm chứng 3 trạng thái của `LX-KEY-99` rơi vào đúng 1 partition duy nhất và giữ đúng thứ tự FIFO), `headers={"event_id": ..., "event_type": ...}`.

### M3 — Crash-and-Replay Proof

- **Code & Commit:** `consume_batch_with_sink` và `run_crash_and_replay_proof` trong [`../../lab/src/template.py`](../../lab/src/template.py), commit `e7ee35d`.
- **Lệnh kiểm tra & Log:** `.venv/bin/python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m3" -v` (`2/2 PASSED`) và `.venv/bin/python lab/tools/test_lab.py lab/tests/test_edge_cases.py -v` (`5/5 PASSED`); nằm trong [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt) và [`../../lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt).
- **Bảng đối chứng 4 lượt trên `logix_cod_events.jsonl` (`crash_after_n=4`):**

| Lượt chạy | Kiểu Sink | Crash/Replay | Số dòng (`row_count`) | Tổng COD (VND) | SHA-256 checksum |
|---|---|---|---:|---:|---|
| 1. Golden Run | `merge` | Không crash | `5` | `2,650,000` | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| 2. Merge Crash & Replay | `merge` | Crash sau 4 msg → replay | `5` | `2,650,000` | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| 3. Append Baseline | `append` | Không crash | `12` | `7,850,000` | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| 4. Append Crash & Replay | `append` | Crash sau 4 msg → replay | `16` | `10,900,000` | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

- **Phân tách sai số do bản chất `append` với sai số tăng thêm do `replay`:**
  - `logix_cod_events.jsonl` có 14 dòng: 12 sự kiện `c`/`u` (gồm cả 1 retry trùng `LX-2002` ở `lsn=109`), 1 sự kiện `op="d"` của `LX-2003` và 1 tombstone `value=None`.
  - **Sai số vốn có của Append Sink (không crash):** Dù không hề crash, Append Baseline đã tạo ra **12 dòng** và **7.850.000 đồng** (cao hơn Golden Run 7 dòng và 5.200.000 đồng) vì mọi bản cập nhật `u` đều bị `INSERT` thành dòng mới và lệnh `d` của `LX-2003` (`1.200.000 đồng`) không bị xóa khỏi sink.
  - **Sai số tăng thêm do Replay (sau crash ở thông điệp thứ 4):** Vì crash xảy ra trước khi `commit_offset`, lần replay đọc lại 4 thông điệp đầu (`LX-2001 c 500k`, `LX-2002 c 850k`, `LX-2003 c 1.200k`, `LX-2001 u 500k`), làm Append Sink phình thêm đúng `replay_extra_rows = 16 - 12 = 4` dòng và tổng COD tăng thêm `10.900.000 - 7.850.000 = 3.050.000 đồng`.
  - **Độ bền vững của Merge Sink:** Nhờ `ON CONFLICT(shipment_id) DO UPDATE ... WHERE excluded.last_lsn >= cod_settlement.last_lsn` kết hợp `_delete_lsn` watermark, `merge_matches_golden = True` (`5` dòng, `2.650.000 đồng`, trùng SHA-256 tuyệt đối cả ở `crash_after_n=2`, `4`, và `8`).

### M4 — Replication Slot Hygiene

- **Code & Commit:** `run_slot_hygiene_drill` trong [`../../lab/src/template.py`](../../lab/src/template.py), commit `d6eda4e`.
- **Lệnh kiểm tra & Log:** `.venv/bin/python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m4" -v` (`1/1 PASSED`); nằm trong [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt).
- **Hành vi quan sát được:**
  - Khi pause slot `logix_cod_slot` và ghi `12` bản ghi `audit_noise` (mỗi bản ghi +4.096 byte), `lag_while_paused_bytes = 50918` byte, vượt ngưỡng `32768` byte (`alert_triggered = True`).
  - **Phục hồi A (Heartbeat):** Sau `resume_connector` và `emit_heartbeat`, `confirmed_flush_lsn` tiến qua các bản ghi non-publication nên `lag_after_heartbeat_bytes = 0`.
  - **Phục hồi B (Drop Slot + Reclaim):** Sau `drop_replication_slot` và `reclaim_wal`, toàn bộ WAL không còn bị slot giữ được thu hồi: `retained_wal_after_drop_bytes = 0`.

### M5 — Schema Evolution BACKWARD

- **Code & Commit:** `check_schema_evolution_backward` trong [`../../lab/src/template.py`](../../lab/src/template.py), commit `bcc5c9d`.
- **Lệnh kiểm tra & Log:** `.venv/bin/python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m5" -v` (`2/2 PASSED`); nằm trong [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt).
- **Hành vi quan sát được trên [`../../lab/raw-data/schema_versions.json`](../../lab/raw-data/schema_versions.json):**
  - `v1_baseline`: chấp nhận (`compatible = True`, `registered_version = 1`).
  - `v2_additive_with_default` (thêm `cod_fee_vnd` với `required=false`, `default=0`): chấp nhận (`compatible = True`, `registered_version = 2`, `breaking_fields = []`).
  - `v3_breaking_required_no_default`: bị từ chối (`compatible = False`, `registered_version = None`), `breaking_fields = ["customs_clearance_code"]`, lý do: `"New required field 'customs_clearance_code' has no default value (breaks BACKWARD read of older records)"`.
  - `v4_breaking_type_change`: bị từ chối (`compatible = False`, `registered_version = None`), `breaking_fields = ["cod_amount_vnd"]`, lý do: `"Field 'cod_amount_vnd' changed type from 'int' to 'string' (incompatible under BACKWARD)"`.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

- [`../../docs/references/docker/docker-compose.yml`](../../docs/references/docker/docker-compose.yml): Dùng **PostgreSQL 18** (`wal_level=logical`, `max_wal_senders=10`, `max_replication_slots=10`, `max_slot_wal_keep_size=2GB` để chặn WAL phình vô hạn như M4), **Apache Kafka 4.3.0** chạy **KRaft-only** (`broker,controller`, không còn ZooKeeper), và **Debezium Connect 3.7.0.Final**.
- [`../../docs/references/docker/debezium-postgres-connector.json`](../../docs/references/docker/debezium-postgres-connector.json): Khai báo `plugin.name: pgoutput`, `publication.name: logix_pub` (chỉ gồm `cod_shipments`, `outbox_events`, `debezium_heartbeat` — tương ứng `PUBLICATION_TABLES` trong `SourceDatabase`), `tombstones.on.delete: true` (M1), `heartbeat.action.query` (M4), `signal.data.collection: public.debezium_signal` cho incremental snapshot, và SMT `io.debezium.transforms.outbox.EventRouter` có điều kiện `isOutboxTable` định tuyến theo `aggregatetype` với key `aggregateid` (M2).
- [`../../docs/references/docker/dbt_fct_cod_settlement.sql`](../../docs/references/docker/dbt_fct_cod_settlement.sql): Cấu hình `incremental_strategy='merge'`, `unique_key='shipment_id'` để chống trùng lặp khi replay (tương ứng `CodSinkTable(mode="merge")`), `on_schema_change='append_new_columns'` để nhận các cột mới tương thích như `v2` (M5) mà không gãy pipeline, và lọc `where op is not null` trước `row_number() over (partition by shipment_id order by lsn desc, ts_ms desc)` nhằm loại bỏ bản ghi tombstone (`value IS NULL`) trước khi xếp hạng LSN mới nhất.

---

## 4. Quyết định kỹ thuật

- **Quyết định chọn lọc thứ tự xử lý & commit offset trong `consume_batch_with_sink`:** Consumer đọc thông điệp theo thứ tự `poll_ordered_by_lsn`, ghi xuống sink trước rồi mới commit `highest_offset + 1` cho từng partition ở cuối batch (tuyệt đối không đặt `commit_offset` trong `finally`).
  - **Đầu vào / đầu ra:** Đầu vào là luồng message chưa commit từ nhiều partition; đầu ra là số message đã xử lý (`int`) và offset được đẩy lên khi cả batch thành công.
  - **Đánh đổi:** Mô hình `at-least-once` chấp nhận việc thông điệp đã ghi xuống sink bị xử lý lại khi crash trước bước commit offset, đòi hỏi sink phải có cơ chế idempotent (`merge` theo `shipment_id` + guard `excluded.last_lsn >= cod_settlement.last_lsn` + delete watermark `_delete_lsn`). Ngược lại, nếu commit offset trước khi ghi sink (`at-most-once`), crash sẽ gây mất dữ liệu âm thầm.
  - **Phân biệt production và mô phỏng:** Trong production, Kafka đảm bảo thứ tự FIFO trong nội bộ từng partition chứ không sắp xếp `lsn` xuyên partition tại broker như hàm `poll_ordered_by_lsn` của mô phỏng; nhờ đặt key là `shipment_id` / `aggregateid`, mọi sự kiện của cùng một vận đơn luôn đi vào cùng một partition nên việc giữ đúng thứ tự LSN theo từng khóa vẫn được bảo toàn trên Kafka thật.

---

## 5. Khó khăn và cách xử lý

1. **Tombstone record (`value=None`) gây `TypeError` khi truy cập `op`/`after`:**
   - **Cách tái hiện:** Khi đọc `logix_cod_events.jsonl` (dòng 9: `{"key": "LX-2003", "value": null}`) hoặc `read_cdc_events(..., include_tombstones=True)` ở M1.
   - **Xử lý:** Luôn kiểm tra `isinstance(e["value"], dict)` (M1) và `if msg.value is not None:` (M3) trước khi đọc `"op"` hoặc `"after"`, nhưng vẫn tăng `processed` và cập nhật `max_offset_by_partition` cho tombstone để tránh lặp vô hạn (được kiểm bởi `test_tombstone_only_batch_does_not_crash_consumer`).
2. **Tách biệt phình dữ liệu do Append Sink và phình thêm do Replay ở M3:**
   - **Xử lý:** Chạy riêng 4 broker + 4 sink độc lập (không dùng chung broker/group_id giữa các lượt) để đo chính xác `append_baseline_count = 12` vs. `append_count = 16`, chứng minh `replay_extra_rows = 4` hoàn toàn tách bạch khỏi 7 dòng chênh lệch vốn có của mô hình `append`.
3. **Môi trường Python hệ thống không cài sẵn `pytest`:**
   - **Xử lý:** Tạo `.venv` cục bộ (đã nằm trong `.gitignore`), cài đúng `pytest==8.4.2` từ `lab/config/requirements.txt` và chạy toàn bộ lệnh kiểm thử bằng `.venv/bin/python`.

---

## 6. Tự đánh giá và sử dụng AI

### Tự đánh giá đối chiếu [`../../docs/RUBRIC.md`](../../docs/RUBRIC.md)

| Tiêu chí | Điểm tối đa | Tự đánh giá | Bằng chứng xác nhận |
|---|---:|---:|---|
| CP1 / M1 — Delete Visibility | 15 | 15 | 2/2 test M1 đạt; batch không thấy `LX-DEL-001` & `DELIVERY_FAILED`; CDC có đủ `op="d"`, tombstone & 4 hop |
| CP2 / M2 — Transactional Outbox | 20 | 20 | 3/3 test M2 đạt; rollback sạch khi tiêm lỗi; router giữ cùng partition cho cùng `aggregateid` |
| CP3 / M3 — Crash-and-Replay Proof | 35 | 35 | 2/2 test M3 + 5/5 edge tests đạt; Merge khớp Golden (`5` dòng, `2.650.000 VND`, cùng SHA-256); Append tách đúng baseline `12` vs replay `16` (`+4`) |
| CP4 / M4 — Replication Slot Hygiene | 15 | 15 | 1/1 test M4 đạt; lag `50.918 > 32.768`; heartbeat đưa lag về `0`; drop+reclaim đưa retained WAL về `0` |
| CP5 / M5 — Schema Evolution `BACKWARD` | 15 | 15 | 2/2 test M5 đạt; v1/v2 chấp nhận; v3/v4 từ chối đúng tên trường và lý do |
| **Tổng điểm tự đánh giá** | **100** | **100** | `FROZEN OK (17/17)`, `33 passed in 0.50s` |

### Sử dụng AI và tự kiểm chứng (theo [`../../docs/RULES.md`](../../docs/RULES.md))

- **Công cụ sử dụng:** Trợ lý lập trình AI hỗ trợ rà soát yêu cầu bài tập, viết mã triển khai các hàm TODO 1–7 trong `lab/src/template.py`, chạy kiểm thử từng milestone và tổng hợp cấu trúc báo cáo.
- **Tự kiểm chứng:** Toàn bộ số liệu, checksum `SHA-256`, kết quả test trong [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt), [`../../lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt) và `check_frozen.py` đều do chạy trực tiếp mã nguồn thật trong `.venv` tạo ra; không chỉnh sửa bất kỳ file khóa nào trong `FROZEN.sha256` và hiểu rõ cơ chế của từng milestone để giải thích khi vấn đáp.

---

## 7. Tài liệu tham khảo

- Tài liệu nội bộ repo: [`../../README.md`](../../README.md), [`../../docs/student_guide.md`](../../docs/student_guide.md), [`../../docs/CHECKPOINTS.md`](../../docs/CHECKPOINTS.md), [`../../docs/RUBRIC.md`](../../docs/RUBRIC.md), [`../../docs/RULES.md`](../../docs/RULES.md), [`../../docs/SUBMISSION.md`](../../docs/SUBMISSION.md).
- Tham khảo kiến trúc production trong repo: [`../../docs/references/README.md`](../../docs/references/README.md) và thư mục `docs/references/docker/`.
- Khái niệm chuẩn tham chiếu: Debezium Outbox Event Router & PostgreSQL Logical Replication (`pgoutput`, replication slots, heartbeats), Confluent Schema Registry `BACKWARD` compatibility rules, dbt incremental `merge` & `on_schema_change`.
