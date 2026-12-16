## Giải thích runtime từ benchmark AML đã có

Phần này phân tích **run ngày 22/10/2026**, không phải output chạy từ code đồ chơi của notebook.
Số liệu được tính lại từ `raw_trials.csv`, đối chiếu `summary.csv`; **median của 3 timed trials sau 1 warmup**, không phải mean.
Đây là dữ liệu dự án hiện có, không là benchmark mới ngày 27/10/2026.

| Tác vụ 100% | GraphX median s | GraphFrames median s | Bên nhanh hơn trong run này |
| --- | ---: | ---: | --- |
| In degree | 5.933 | 0.788 | GraphFrames 7.53 lần |
| Out degree | 6.075 | 0.694 | GraphFrames 8.75 lần |
| Total degree | 5.951 | 1.165 | GraphFrames 5.11 lần |
| PageRank | 3.996 | 7.183 | GraphX 1.80 lần |
| Connected Components | 6.684 | 44.492 | GraphX 6.66 lần |
| Motif 3 cycle | 6.281 | 1.479 | GraphFrames 4.25 lần |
| Label Propagation | 34.036 | 15.042 | GraphFrames 2.26 lần |

### Timer thực sự bao gồm những gì

Input là DataFrames đã cache/warm. Timer bao gồm representation mới -> thuật toán -> chuẩn hóa output -> persist và checksum.
PageRank tiêu thụ cả vertex ranks và output edge weights. Startup, đọc input ban đầu, sampling, correctness audit, export và cleanup nằm ngoài.
GraphX được dựng mới từng metric/trial; không tái sử dụng một graph đã warm cho cả ba degree metrics.
Điều kiện: Spark 4.2.0, GraphFrames 0.12.3, local[2], heap 4 GiB, 4 partitions, AQE=false.
V=422734 ở mọi scale; E=4487124 cho degree/motif, E=647939 cho PR/CC/LPA tại 100%.

### Degree

Plan GraphFrames ghi `InMemoryTableScan[dst] -> partial HashAggregate -> Exchange -> final HashAggregate`, rồi left join zero-fill.
Plan GraphX có `Scan[obj] -> SerializeFromObject -> Exchange` rồi left join tương ứng; tính graph/RDD phía trong không được SQL plan này mô tả đầy đủ.
Code xác nhận GraphX đổi bảng sang typed RDD và dựng graph trước khi gọi degree, sau đó chuyển kết quả về DataFrame.
Vì timer bao gồm các bước đó, kết quả phù hợp với chi phí representation/conversion và đường thực thi khác nhau.
Chưa có breakdown để nói bao nhiêu giây do dựng graph, boxing, serializer hoặc shuffle. Không nói AQE làm GF nhanh hơn vì AQE đang tắt.

### Motif

Hai bên cùng ngưỡng >10000 USD, cùng ba ID distinct và cách gộp rotations; correctness không có dòng khác biệt.
GraphFrames plan lưu có filter amount, projection, BroadcastHashJoin, SortMergeJoin và ReusedExchange.
GraphX dùng keyed RDD joins, đi qua graph edge representation rồi đổi output về DataFrame.
Đây là cơ chế optimizer/representation có bằng chứng; không kết luận GF có ít physical joins hơn hoặc GraphX không shuffle chỉ vì SQL plan GraphX ngắn.

### PageRank

GraphFrames gọi bundled GraphX 0.12.3, còn phía GraphX gọi Spark GraphX 4.2.0. Source GF còn chuyển graph, ghép attributes, persist và count vertices/edges trong run().
Pipeline có các hành động/chuyển đổi bổ sung; chưa đo riêng phần nào gây chênh lệch. Output ranks 100% có max_abs_error=0 và top100_overlap=1.
Không dùng số này để kết luận RDD nhanh hơn DataFrame: cả hai builtin đang chạy họ GraphX.

### CC và LPA

CC đối chiếu GraphX CC với GF two_phase, local checkpoints mỗi 2 vòng và broadcastThreshold=1000000.
Backend/thuật toán khác nhau nên đây là end-to-end API benchmark. Control JVM mới vẫn giữ hướng GraphX nhanh hơn nhưng số control phải báo riêng.
LPA của GF cũng dùng bundled GraphX, không phải native DataFrame. Hai phía trả 112518 và 107672 communities;
`canonical_membership_difference_rows=531770` là số dòng symmetric difference, không phải số vertex sai. LPA không có một nhãn ground truth bắt buộc.

### GC và giới hạn kết luận

Raw trials có driver_gc_ms, nhưng không có per-stage shuffle/spill/task/allocation metrics trong bộ bằng chứng đã lưu.
GC delta của JVM là bằng chứng quan sát; không cộng/trừ vào wall time để tạo phân rã nguyên nhân.
Plan lưu là plan output của timed repetition cuối, không phải trace đầy đủ mọi action, đặc biệt khi core RDD hoặc vòng lặp đã chạy trước.
FileScan trong cây cha của InMemoryRelation không chứng minh benchmark đọc lại Parquet trong timer.
Không suy kích thước SQL plan thành số Spark stages hoặc bytes shuffle.

Muốn lượng hóa nguyên nhân: cần một run instrumented riêng, lưu event log và gắn job group từng trial; tách build+algorithm khỏi algorithm-only có representation đã materialize.
Thay backend/AQE/partition từng yếu tố một và giữ correctness. Các run mới đó chưa được thực hiện trong đợt bổ sung tài liệu này.

### Nguồn đối chiếu

- Bằng chứng đóng gói: `sources/runtime_evidence/`, thống kê `sources/runtime_analysis.json` và `sources/runtime_full_scale.csv`.
- [GraphFrames PageRank source v0.12.3](https://github.com/graphframes/graphframes/blob/v0.12.3/core/src/main/scala/org/graphframes/lib/PageRank.scala)
- [GraphFrames CC source v0.12.3](https://github.com/graphframes/graphframes/blob/v0.12.3/core/src/main/scala/org/graphframes/lib/ConnectedComponents.scala)
- [Spark SQL tuning](https://spark.apache.org/docs/4.2.0/sql-performance-tuning.html)
- [Spark monitoring](https://spark.apache.org/docs/4.2.0/monitoring.html)
