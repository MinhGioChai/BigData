# Thực nghiệm AML và so sánh API GraphX với GraphFrames

Tài liệu thực nghiệm bằng Scala trên IBM AML HI-Small để so sánh **kết quả đầu ra, correctness, thời gian chạy và cách viết API** của GraphX và GraphFrames. Đây là phần thực nghiệm bổ sung trong cùng dự án.

Bản tổng kết để trình bày: [Tổng kết thực nghiệm, biểu đồ runtime, so sánh API và minh họa cycle](bao_cao/TONG_KET_THUC_NGHIEM.md). Các bảng CSV và hình PNG/SVG đi kèm nằm trong bao_cao/.
## Nội dung

- Degree, In-degree, Out-degree trên transaction graph.
- Built-in PageRank, Connected Components và Label Propagation trên graph đã gộp cặp tài khoản.
- Motif giao dịch A → B → C → A: ba tài khoản khác nhau, mỗi giao dịch > 10.000 USD.
- So sánh API Scala với Scala, chi phí chuyển representation và giới hạn diễn giải runtime.
- Kết quả theo các mức lấy mẫu cạnh 10%, 25%, 50%, 75%, 100% với cùng tập vertices.

## Cách đọc

1. Đọc `00_Shared_Input_Mapping_Loader.ipynb` để hiểu input, ID mapping và adapters chung.
2. Đọc notebook `01` đến `05` để đối chiếu code GraphX/GraphFrames và kết quả đã lưu của từng tác vụ.
3. Đọc `06_Correctness_Scalability_API_Audit.ipynb` để xem protocol, correctness và metric API.
4. `02_Notebook_tong_hop_GraphX_GraphFrames_Scala.ipynb` và `04_Ma_Scala_tong_hop.scala` là bộ ví dụ API tổng hợp; có graph đồ chơi, tách biệt với dữ liệu thực nghiệm AML.

## Cấu trúc

| Đường dẫn | Nội dung |
| --- | --- |
| bao_cao/ | Báo cáo tổng kết, bảng số liệu và biểu đồ từ kết quả đã lưu |
| Các file `.ipynb` tại thư mục này | Notebook giải thích và đối chiếu Scala |
| `src/main/scala/` | Mã nguồn workload, loader và harness benchmark |
| `ket_qua/benchmark_main_v1/` | Main study: raw trials, summary, graph sizes, plans và correctness đã lưu |
| `ket_qua/benchmark_lpa_v1/` | Kết quả LPA riêng |
| `ket_qua/benchmark_cc_control_v1/` | CC control trong JVM mới, giữ riêng với main |
| `ket_qua/thong_tin_may/` | Cấu hình máy và chẩn đoán của lần chạy |
| `nguon_tham_khao/` | Nguồn chính thức, giải thích runtime và metadata kiểm tra |
| `05_So_lieu_nguon_va_bang_chung.json` | Bản lưu tổng hợp code, số liệu và bằng chứng |
| `danh_sach_tep.json` | Nguồn gốc và vị trí các file thực nghiệm |

## Điều kiện và phạm vi số liệu

Số liệu được lưu từ các lần chạy ngày **22/10/2026**: Spark 4.2.0, Scala 2.13.18, GraphFrames 0.12.3, Java 17, `local[2]`, heap 4 GiB, 4 partitions, AQE tắt. Tập đầy đủ có 422.734 vertices, 4.487.124 transaction edges và 647.939 aggregate-pair edges.

Báo **median của 3 timed trials sau 1 warmup**. Timer bao gồm dựng representation từ input DataFrames đã cache, chạy thuật toán, chuẩn hóa và materialize output/checksum. Đây là so sánh pipeline/API; chưa tách riêng algorithm-only.

GraphFrames PageRank và LPA trong study dùng bundled GraphX; CC dùng `two_phase` và local checkpoints. Không dùng riêng kết quả này để kết luận RDD hoặc DataFrame luôn nhanh hơn. Code toy, bảng tính tay và số runtime AML được ghi rõ trong notebook.

## Kết quả và tài liệu đi kèm

Các bảng trong notebook trình bày kết quả của study ngày 22/10/2026. Raw trials, summary, correctness và execution plans được lưu trong `ket_qua/`; nguồn chính thức và phần giải thích runtime nằm trong `nguon_tham_khao/`.

Các đường dẫn `results/...` trong metadata là đường dẫn của lần đo ban đầu; các thư mục study tương ứng hiện nằm tại `ket_qua/`.
