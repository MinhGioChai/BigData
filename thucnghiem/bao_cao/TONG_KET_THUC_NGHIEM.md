# Tổng kết thực nghiệm AML — GraphX và GraphFrames

Báo cáo đối chiếu đầu ra, runtime và API Scala trên IBM AML HI-Small. Biểu đồ và bảng được dựng từ các CSV/JSON của study ngày 22/10/2026; số đếm trong bảng có thể truy về file nguồn.

## 1. Điều kiện so sánh

- Spark 4.2.0, Scala 2.13.18, GraphFrames 0.12.3, Java 17.
- local[2], heap JVM 4 GiB, 4 partitions, AQE=false.
- Cùng input và mapping số; giữ V=422.734 ở tất cả mức lấy mẫu.
- Degree/motif dùng transaction edges; PageRank/CC/LPA dùng aggregate pairs.
- Mỗi cấu hình có 1 warmup và 3 timed trials; báo median, vùng min–max.
- Timer gồm dựng representation từ input DataFrames đã cache, thuật toán, chuẩn hóa, persist và checksum output. Đây là phạm vi pipeline/API được dùng để đối chiếu các số giây bên dưới.

Nguồn: [main metadata](../ket_qua/benchmark_main_v1/run_metadata.json), [main raw trials](../ket_qua/benchmark_main_v1/raw_trials.csv), [LPA raw trials](../ket_qua/benchmark_lpa_v1/raw_trials.csv).

## 2. Bảng tổng kết ở mức dữ liệu 100%

| Tác vụ | E tại 100% | GX median s | GF median s | Nhanh hơn trong run |
| --- | --- | --- | --- | --- |
| In-degree | 4,487,124 | 5.933 | 0.788 | GraphFrames 7.53 lần |
| Out-degree | 4,487,124 | 6.075 | 0.694 | GraphFrames 8.75 lần |
| Total degree | 4,487,124 | 5.951 | 1.165 | GraphFrames 5.11 lần |
| PageRank | 647,939 | 3.996 | 7.183 | GraphX 1.80 lần |
| Connected Components | 647,939 | 6.684 | 44.492 | GraphX 6.66 lần |
| Motif 3-cycle | 4,487,124 | 6.281 | 1.479 | GraphFrames 4.25 lần |
| Label Propagation | 647,939 | 34.036 | 15.042 | GraphFrames 2.26 lần |

![Runtime ở mức 100%](hinh/runtime_100_phan_tram.png)

LPA lấy từ study riêng tại 100%. Tỷ số dùng median chưa làm tròn; ví dụ in-degree là khoảng 7,53 lần theo đúng phạm vi timer và cấu hình trên.

Bảng máy đọc được: [tong_ket_100.csv](tong_ket_100.csv).

## 3. Runtime theo kích thước graph

![Runtime theo số cạnh](hinh/runtime_theo_so_canh.png)

Trục X là số cạnh thực tế, kèm tỷ lệ mẫu 10/25/50/75/100%; trục Y là giây. Hai framework dùng đúng cùng số vertices/edges trong mỗi tác vụ và mức mẫu. V được giữ cố định nên đây là thực nghiệm mở rộng số cạnh/topology trên máy local.

Đường biểu diễn là median; vùng màu là min–max của 3 timed trials. Biểu đồ có 6 tác vụ thuộc main study. LPA có số đo 100% được trình bày ở mục 2.

Dữ liệu từng điểm, gồm backend và phạm vi run: [runtime_theo_quy_mo.csv](runtime_theo_quy_mo.csv). CC control giữ riêng:

| CC tại 100% | GraphX median s | GraphFrames median s |
| --- | --- | --- |
| Main | 6.684 | 44.492 |
| Control JVM riêng | 6.975 | 49.478 |

## 4. Đối chiếu kết quả đầu ra

| Tác vụ | Kết quả đầu ra/correctness tại 100% |
| --- | --- |
| In-degree | Bằng nhau từng ID; tổng in = 4.487.124. |
| Out-degree | Bằng nhau từng ID; tổng out = 4.487.124. |
| Total degree | Bằng nhau từng ID; tổng degree = 8.974.248. |
| PageRank | Max abs error = 0; top-100 overlap = 100%; Spearman = 1. |
| Connected Components | Partition tương đương; 21.785 components, lớn nhất 372.089 vertices. |
| Motif 3-cycle | Bằng nhau: 16 directed cycles; 196 transaction triplets đã gộp rotations. |
| Label Propagation | PASS theo harness; communities GX/GF = 112.518/107.672; partition khác nhau. |

Các giá trị đối chiếu trên lấy từ file correctness.json tại scale_100 của từng study. LPA là heuristic; khác communities được trình bày cùng số đo runtime, không dùng nhãn community làm classification accuracy.

Với motif, 196 là số tổ hợp giao dịch sau gộp rotations; số raw triplets gồm ba rotations là 588. Không đồng nhất số giao dịch khớp motif với 16 vòng tài khoản khác nhau.

## 5. So sánh API từ mã Scala thực nghiệm

| Tác vụ | SLOC GX | SLOC GF | Explicit joins GX/GF |
| --- | --- | --- | --- |
| Total degree | 12 | 9 | 0/0 |
| PageRank | 9 | 7 | 0/0 |
| Connected Components | 8 | 10 | 0/0 |
| Motif 3-cycle | 15 | 9 | 2/0 |
| Label Propagation | 9 | 9 | 0/0 |

![Độ dài code API](hinh/so_sanh_sloc.png)

SLOC đếm vùng API-BEGIN/API-END trong GraphXWorkloads.scala và GraphFramesWorkloads.scala, bỏ dòng trống và comment; tính cả định nghĩa hàm, braces và cleanup trong vùng. Imports/helper bên ngoài không được cộng vào từng method. Explicit joins đếm lời gọi .join trong đoạn code, không phải số physical joins hay Spark stages.

- Degree: GraphFrames thao tác trên bảng; GraphX có chuyển representation và chuyển output về bảng.
- PageRank: builder GraphFrames ngắn hơn ở implementation này, đồng thời gọi bundled GraphX.
- CC: GraphFrames có thêm các dòng chọn backend và cấu hình checkpoint/broadcast.
- Motif: DSL thể hiện trực tiếp vòng; GraphX tự rekey và ghép hai RDD joins để đóng vòng.
- LPA: số dòng bằng nhau ở hai đoạn; backend và phân bố communities vẫn cần được đối chiếu.

Bảng chi tiết: [so_sanh_api.csv](so_sanh_api.csv). Mã nguồn: [GraphX](../src/main/scala/algorithms/GraphXWorkloads.scala), [GraphFrames](../src/main/scala/algorithms/GraphFramesWorkloads.scala).

## 6. Minh họa một vòng giao dịch AML

![Vòng AML 3 node](hinh/cycle_aml_3_node.png)

Nguồn hình là [results/task3_cycles.csv của nhóm](../../results/task3_cycles.csv), được tạo bởi phần phân tích GraphFrames trong [src/graph_analysis.py](../../src/graph_analysis.py). Bản ghi dùng để vẽ được lưu tại [cycle_minh_hoa.csv](cycle_minh_hoa.csv).

| Node | Account ID | Account type |
| --- | --- | --- |
| A | 119_811C597B0 | Partnership |
| B | 48309_811C599A0 | Sole Proprietorship |
| C | 150240_812D22980 | Corporation |

Ba mũi tên giữ đúng chiều A → B → C → A. CSV có motif_rows=36, fully_laundering=1, time_ordered=1. Trong code nguồn, motif_rows bao gồm rotations và các lựa chọn cạnh song song; fully_laundering=1 nghĩa là có ít nhất một bộ ba giao dịch của vòng có cả ba nhãn bằng 1.

max_cycle_usd là tổng ba amount lớn nhất theo cách tổng hợp của source, không phải amount của mỗi cạnh. Hình chỉ biểu diễn topology và account IDs. Đây là minh họa từ kết quả phân tích GraphFrames của nhóm; bảng runtime phía trên dùng study Scala.

## 7. Nhận xét để trình bày

Ở cấu hình này, GraphFrames có median thấp hơn cho ba degree metrics và motif; GraphX thấp hơn cho PageRank và CC. LPA có GraphFrames thấp hơn nhưng phân bố communities khác. Các nhận xét này gắn với input, backend và phạm vi timer đã công khai.

Degree/motif có thể được giải thích cùng đường aggregation/joins trong plan và chi phí representation/conversion trong code. PageRank và LPA của GraphFrames dùng bundled GraphX; CC dùng two_phase khác GraphX CC. Vì vậy kết luận tập trung vào pipeline, API và workload cụ thể.

Các chi tiết cơ chế và bằng chứng plan: [GIAI_THICH_RUNTIME.md](../nguon_tham_khao/GIAI_THICH_RUNTIME.md). Raw trials và correctness là dữ liệu đầu vào của báo cáo này; script chỉ tổng hợp và vẽ, không gọi Spark.

## 8. Tệp dữ liệu và cách tạo lại biểu đồ

- [tong_ket_100.csv](tong_ket_100.csv): tổng kết runtime, backend và correctness.
- [runtime_theo_quy_mo.csv](runtime_theo_quy_mo.csv): 64 dòng summary của main/LPA/control, phân biệt bằng cột study.
- [so_sanh_api.csv](so_sanh_api.csv): 10 đoạn API Scala của 5 tác vụ.
- [cycle_minh_hoa.csv](cycle_minh_hoa.csv): bản ghi cycle dùng để vẽ.
- [nguon_va_kiem_tra.json](nguon_va_kiem_tra.json): SHA256 các file nguồn và kiểm tra số liệu.
- [tao_tong_ket.py](tao_tong_ket.py): hậu xử lý CSV/JSON bằng Matplotlib.

Chạy script bằng Python có Matplotlib để tạo lại bảng/hình từ các file có sẵn; không cần thực thi lại thuật toán Scala.
