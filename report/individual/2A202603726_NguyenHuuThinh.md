# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Nguyen Huu Thinh
- MSSV: 2A202603726
- Lớp: L3/L4
- Repo bài nộp: https://github.com/huuthinh812/K5-L3L4-Track2-DAY18-NguyenHuuThinh-2A202603726-Data-Pipelines
- Commit mã nguồn làm mốc nộp (`git rev-parse HEAD`): `f10acdd67b8d872cb0f6dbd0637c7b1548ca85c1`
- Môi trường: Windows 11 Home Single Language (build 26300), Python 3.14.3 trong `.venv`, pytest 8.4.2

## 2. Tóm tắt cách làm

Tôi mở replication slot trước khi ghi dữ liệu để CDC đọc được lịch sử thay đổi theo LSN, rồi đối chiếu với ảnh chụp cuối kỳ của batch. Khi tạo đơn, tôi ghi vận đơn và sự kiện outbox trong cùng một transaction. Bộ định tuyến lấy loại aggregate để chọn topic và dùng mã vận đơn làm key để các sự kiện của cùng vận đơn vào cùng partition.

Bài kiểm tra consumer nạp trực tiếp bộ sự kiện CDC mẫu vào broker. Consumer ghi từng sự kiện vào sink rồi commit offset khi xử lý xong batch. Tôi so sánh hai sink (`merge` và `append`) trong hai tình huống, chạy liền mạch và crash trước khi commit rồi replay. Hai milestone cuối kiểm tra WAL bị giữ khi connector dừng và khả năng consumer dùng schema mới đọc bản ghi cũ.

Lab chạy trong một tiến trình với SQLite trong RAM. WAL, replication slot, Kafka broker và schema registry đều do engine mô phỏng. PostgreSQL và Debezium là tài liệu đối chiếu cho logical decoding, heartbeat và Outbox Event Router. [Phạm vi mô phỏng của Lab 18](../../docs/references/README.md)

## 3. Kết quả và bằng chứng

- [Mã nguồn](../../lab/src/template.py)
- [Log core M1–M5](../../lab/results/pytest-core.txt) — `10 passed in 0.06s`
- [Log edge và FROZEN](../../lab/results/pytest-edge.txt) — `18 passed in 3.60s`

### M1 — Delete Visibility

- **Commit** `a12b34ade50b10bac0f85699179d486f1571eb03`
- **Lệnh đối chiếu** `python lab/tools/test_lab.py lab/tests/autograder -k m1 -v`
- **Bằng chứng** [Log core](../../lab/results/pytest-core.txt)

Batch cuối kỳ chỉ thấy các dòng còn tồn tại. `LX-DEL-001` đã bị xóa, còn `LX-HOP-001` đã chuyển sang `COD_COLLECTED` nên lần đọc batch bỏ lỡ trạng thái trung gian `DELIVERY_FAILED`. CDC ghi được chuỗi `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED` của `LX-HOP-001`. Với `LX-DEL-001`, CDC trả về một sự kiện delete có `op=d`, `before` chứa dòng cũ và `after=null`, rồi một tombstone cùng key có `value=null`.

### M2 — Transactional Outbox

- **Commit** `965267b3e71663f6f5dac577e6ceb12f7dfca387`
- **Lệnh đối chiếu** `python lab/tools/test_lab.py lab/tests/autograder -k m2 -v`
- **Bằng chứng** [Log core](../../lab/results/pytest-core.txt)

Khi transaction thành công, `cod_shipments` và `outbox_events` mỗi bảng có một dòng. Khi tiêm lỗi ngay sau khi ghi vận đơn, rollback đưa cả hai bảng về 0 dòng trong ca kiểm thử. Vì vậy lỗi giữa hai thao tác ghi không để lại đơn thiếu sự kiện outbox.

Router gửi đến `logix.outbox.event.Shipment`, lấy `aggregateid` làm key và gửi payload đã giải mã JSON làm value. Hai header `event_id` và `event_type` lấy từ `id` và `type` của bản ghi outbox. Test routing gửi ba sự kiện với key `LX-KEY-99` và kiểm tra chúng đến cùng topic, cùng partition và giữ thứ tự trạng thái `CREATED → IN_TRANSIT → COD_COLLECTED`. [Hàm định tuyến](../../lab/src/template.py#L144) · [Test routing](../../lab/tests/autograder/test_lab.py#L59)

### M3 — Crash-and-Replay Proof

- **Commit** `4746d517095920506997c51369ac10c438006072`
- **Lệnh đối chiếu** `python lab/tools/test_lab.py lab/tests/autograder -k m3 -v` và `python lab/tools/test_lab.py lab/tests/test_edge_cases.py -k append_control -v`
- **Bằng chứng** [Log core](../../lab/results/pytest-core.txt), [log edge](../../lab/results/pytest-edge.txt)

Mỗi lượt bắt đầu với broker và sink mới. Hai lượt crash dừng sau khi xử lý bốn thông điệp và trước khi commit offset. Lượt replay tiếp tục với cùng sink và consumer group. Các kiểm định đạt trong hai log xác nhận số dòng của bốn lượt, tổng COD của golden và append baseline, cùng việc merge replay khớp checksum golden. Tổng COD append replay và các mã SHA-256 đầy đủ được tính đối chiếu từ [dữ liệu CDC](../../lab/raw-data/logix_cod_events.jsonl) theo quy tắc ghi và tính checksum của [engine](../../lab/src/pipeline_engine.py#L555).

| Lượt đối chứng               | Số dòng | Tổng COD (VND) | SHA-256                                                            |
| ---------------------------- | ------: | -------------: | ------------------------------------------------------------------ |
| Merge golden, không crash    |       5 |      2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Merge crash rồi replay       |       5 |      2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Append baseline, không crash |      12 |      7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| Append crash rồi replay      |      16 |     10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

So hai lượt chạy liền mạch, **kiểu sink append** làm tăng 7 dòng và 5.200.000 VND so với merge. Append tạo một dòng cho mỗi sự kiện có dữ liệu cập nhật, kể cả sự kiện trùng có sẵn trong đầu vào, và giữ các dòng của vận đơn đã bị xóa. Vì vậy tổng tiền đã lệch ngay ở lượt baseline.

So hai lượt append, **replay sau crash** làm tăng thêm 4 dòng và 3.050.000 VND. Bốn thông điệp đầu đã ghi vào sink trước khi crash nhưng offset vẫn ở vị trí cũ, nên chúng được ghi thêm lần nữa. Ở merge, cùng kịch bản replay vẫn cho 5 dòng, tổng COD 2.650.000 VND và checksum trùng golden.

Lệnh in toàn bộ số đo M3 từ thư mục gốc với `.venv` đã kích hoạt.

```powershell
python -c "import sys; from pprint import pprint; sys.path.insert(0, 'lab/src'); from template import run_crash_and_replay_proof; pprint(run_crash_and_replay_proof(crash_after_n=4))"
```

### M4 — Replication Slot Hygiene

- **Commit** `48746ef341eb3e9bf26688d60472c97ff1f61913`
- **Lệnh đối chiếu** `python lab/tools/test_lab.py lab/tests/autograder -k m4 -v`
- **Bằng chứng** [Log core](../../lab/results/pytest-core.txt)

Khi connector tạm dừng, 12 lượt ghi vào bảng ngoài publication vẫn sinh WAL. Lag vượt ngưỡng cảnh báo 32.768 byte. Theo cách engine cộng kích thước payload, overhead và tải mô phỏng, lag lúc pause là 50.918 byte. Sau `resume_connector` và `emit_heartbeat`, `confirmed_flush_lsn` tiến đến LSN của heartbeat nên lag về 0 byte. Khi bỏ slot rồi gọi `reclaim_wal`, WAL được giữ lại cũng về 0 byte. [Cách tính WAL trong engine](../../lab/src/pipeline_engine.py#L117)

### M5 — Schema Evolution BACKWARD

- **Commit** `f10acdd67b8d872cb0f6dbd0637c7b1548ca85c1`
- **Lệnh đối chiếu** `python lab/tools/test_lab.py lab/tests/autograder -k m5 -v`
- **Bằng chứng** [Log core](../../lab/results/pytest-core.txt)

Tôi so từng schema mới với phiên bản gần nhất đã đăng ký của subject `logix.public.cod_shipments-value`. Trong chế độ `BACKWARD`, consumer dùng schema mới cần đọc được dữ liệu theo schema cũ. [Dữ liệu schema](../../lab/raw-data/schema_versions.json)

| Schema | Kết quả             | Giải thích                                                                                         |
| ------ | ------------------- | -------------------------------------------------------------------------------------------------- |
| v1     | Đăng ký phiên bản 1 | Schema đầu tiên của subject.                                                                       |
| v2     | Đăng ký phiên bản 2 | Thêm `cod_fee_vnd` kiểu `int` với mặc định `0`, nên consumer đọc được bản ghi cũ thiếu trường này. |
| v3     | Từ chối             | `customs_clearance_code` là trường mới bắt buộc và thiếu giá trị mặc định.                         |
| v4     | Từ chối             | `cod_amount_vnd` đổi kiểu từ `int` sang `string`.                                                  |

Hai lần từ chối trả về `registered_version=None` cùng trường vi phạm và lý do. Schema mới nhất đã đăng ký vẫn là phiên bản 2.

## 4. Quyết định kỹ thuật

Tôi commit offset sau khi xử lý thành công toàn bộ batch. Vì consumer đọc theo LSN, offset của thông điệp xử lý cuối chưa chắc là offset lớn nhất trong partition. Tôi giữ offset lớn nhất của từng partition rồi commit `offset + 1` để lần đọc tiếp theo bắt đầu đúng vị trí. Nếu đặt commit trong `finally`, crash có thể xác nhận tới một offset cao trong khi một thông điệp có offset thấp hơn vẫn chưa được ghi vào sink. Consumer có thể bỏ qua thông điệp đó khi đọc lại.

Ghi sink trước khi commit offset tạo ra khả năng nhận lại sự kiện theo cơ chế at-least-once. Merge dùng khóa `shipment_id` để giữ một dòng cho mỗi vận đơn. Điều kiện LSN chặn bản cập nhật cũ ghi đè trạng thái mới. Sau delete, engine vẫn giữ LSN của lần xóa để một sự kiện cũ đọc lại không tạo lại dòng đã xóa. Dấu xóa và offset trong bài nằm trong bộ nhớ của mô phỏng, nên kết quả áp dụng cho ca khởi động lại consumer với cùng broker và sink trong bài.

## 5. Khó khăn và cách xử lý

Hướng dẫn làm bài ghi nhận một lỗi môi trường khi lệnh `python lab/tools/test_lab.py lab/tests/autograder -q` chạy bằng Python toàn cục. Pytest tự nạp plugin của `web3` rồi dừng với `ModuleNotFoundError: No module named 'pkg_resources'` trước khi chạy test. Cách xử lý là kích hoạt `.venv` để dùng pytest 8.4.2 trong môi trường riêng. Nếu plugin toàn cục vẫn được nạp, có thể đặt `$env:PYTEST_DISABLE_PLUGIN_AUTOLOAD = "1"` trước khi chạy lại. Hai log đính kèm ghi nhận 10 test core và 18 test edge/FROZEN đạt. [Log core](../../lab/results/pytest-core.txt) · [Log edge/FROZEN](../../lab/results/pytest-edge.txt)

## 6. Tự đánh giá và sử dụng AI

Đối chiếu [rubric](../../docs/RUBRIC.md), tôi đánh giá phần core có bằng chứng cho cả năm checkpoint trong phạm vi mô phỏng.

| Tiêu chí | Căn cứ tự đánh giá                                                                                            |
| -------- | ------------------------------------------------------------------------------------------------------------- |
| CP1      | Hai test M1 kiểm tra batch bỏ lỡ hard delete và trạng thái trung gian, trong khi CDC có delete và tombstone.  |
| CP2      | Ba test M2 kiểm tra commit, rollback và routing theo key. Header được đối chiếu thêm trong mã nguồn router.   |
| CP3      | Core kiểm tra merge replay khớp golden. Edge kiểm tra append baseline và xác nhận thêm đúng 4 dòng do replay. |
| CP4      | Core kiểm tra vượt ngưỡng lag, lag sau heartbeat và WAL sau drop slot.                                        |
| CP5      | Core kiểm tra v1, v2 được đăng ký và hai trường gây lỗi ở v3, v4.                                             |

Tôi dùng Codex, Claude để đối chiếu commit, mã nguồn và log có sẵn, đồng thời tôi đã tính lại số liệu M3 từ dữ liệu mẫu theo quy tắc trong engine. Phần kiểm chứng dựa trên [log core](../../lab/results/pytest-core.txt), [log edge/FROZEN](../../lab/results/pytest-edge.txt) và các assertion trong bộ test. Riêng M3, cách kiểm tra lại bảng là chạy lệnh in kết quả ở mục 3 và đối chiếu số dòng, tổng COD và SHA-256 cho từng lượt.

## 7. Tài liệu tham khảo

- [Tài liệu PostgreSQL về logical decoding và replication slots](https://www.postgresql.org/docs/current/logicaldecoding-explanation.html)
- [Tài liệu Debezium về Outbox Event Router](https://github.com/debezium/debezium/blob/main/documentation/modules/ROOT/pages/transformations/outbox-event-router.adoc)
- [Phạm vi mô phỏng và tài liệu tham khảo của Lab 18](../../docs/references/README.md)
