# -*- coding: utf-8 -*-
"""Dựng bảng và biểu đồ từ kết quả có sẵn; không gọi Spark hay benchmark."""
from pathlib import Path
import csv
import hashlib
import json
import re
import statistics
import sys
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import Circle, FancyArrowPatch
from matplotlib.ticker import MaxNLocator

OUT = Path(__file__).resolve().parent
EXP = OUT.parent
ROOT = EXP.parent
FIG = OUT / "hinh"
FIG.mkdir(exist_ok=True)
LABELS = {
    "in_degree": "In-degree", "out_degree": "Out-degree", "degree": "Total degree",
    "pagerank": "PageRank", "cc": "Connected Components",
    "motif": "Motif 3-cycle", "lpa": "Label Propagation",
}
ORDER = list(LABELS)
COLORS = {"GraphX": "#2563eb", "GraphFrames": "#ea580c"}
INPUTS = {}
GENERATED = []
plt.rcParams.update({
    "font.family": "DejaVu Sans", "font.size": 10.5,
    "axes.spines.top": False, "axes.spines.right": False,
    "axes.titleweight": "bold", "axes.labelcolor": "#273444",
    "text.color": "#17212b", "axes.edgecolor": "#a3aab3",
    "svg.fonttype": "none", "savefig.facecolor": "white",
})

def note_input(path):
    INPUTS[path.relative_to(ROOT).as_posix()] = hashlib.sha256(path.read_bytes()).hexdigest()
    return path

def read_csv(path):
    note_input(path)
    with path.open(encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))

def read_json(path):
    note_input(path)
    return json.loads(path.read_text(encoding="utf-8-sig"))

def write_csv(name, rows):
    path = OUT / name
    with path.open("w", encoding="utf-8-sig", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    GENERATED.append(path)

def save_figure(fig, stem):
    for extension in ("png", "svg"):
        path = FIG / (stem + "." + extension)
        fig.savefig(path, dpi=175, bbox_inches="tight", pad_inches=0.18)
        GENERATED.append(path)
    plt.close(fig)

def format_seconds(value):
    return f"{float(value):.3f}"

def table(headers, rows):
    def safe(value):
        return str(value).replace("|", "/").replace("\n", " ")
    return "\n".join(
        ["| " + " | ".join(headers) + " |",
         "| " + " | ".join("---" for _ in headers) + " |"]
        + ["| " + " | ".join(safe(v) for v in row) + " |" for row in rows]
    )

def load_studies():
    all_rows = []
    study_rows = {}
    phases = {"timed": 0, "warmup": 0}
    for study in ("benchmark_main_v1", "benchmark_lpa_v1", "benchmark_cc_control_v1"):
        base = EXP / "ket_qua" / study
        rows = read_csv(base / "summary.csv")
        trials = read_csv(base / "raw_trials.csv")
        sizes = read_csv(base / "graph_sizes.csv")
        metadata = read_json(base / "run_metadata.json")
        assert metadata["status"] == "PASS"
        assert metadata["master"] == "local[2]" and metadata["aqe"] == "false"
        for trial in trials:
            assert trial["status"] == "PASS"
            if trial["phase"] in phases:
                phases[trial["phase"]] += 1
        for row in rows:
            subset = [t for t in trials if t["phase"] == "timed" and
                      (t["task"], t["framework"], t["scale_percent"]) ==
                      (row["task"], row["framework"], row["scale_percent"])]
            values = [float(t["elapsed_seconds"]) for t in subset]
            assert len(values) == 3
            assert abs(statistics.median(values) - float(row["median_seconds"])) < 1e-10
            assert abs(min(values) - float(row["min_seconds"])) < 1e-10
            assert abs(max(values) - float(row["max_seconds"])) < 1e-10
            row = dict(row)
            row["study"] = study
            row["input_kind"] = "aggregate_pairs" if row["task"] in ("pagerank", "cc", "lpa") else "transfers"
            row["source_summary"] = (base / "summary.csv").relative_to(EXP).as_posix()
            all_rows.append(row)
        study_rows[study] = [r for r in all_rows if r["study"] == study]
        assert sizes
    assert phases == {"timed": 192, "warmup": 64}
    return all_rows, study_rows, phases

def runtime_curves(main):
    tasks = ORDER[:6]
    fig, axes = plt.subplots(2, 3, figsize=(15.8, 9.8))
    for ax, task in zip(axes.flat, tasks):
        for fw, marker in (("GraphX", "o"), ("GraphFrames", "s")):
            rows = sorted([r for r in main if r["task"] == task and r["framework"] == fw],
                          key=lambda r: int(r["scale_percent"]))
            assert [int(r["scale_percent"]) for r in rows] == [10, 25, 50, 75, 100]
            xs = [int(r["edges"]) / 1e6 for r in rows]
            ys = [float(r["median_seconds"]) for r in rows]
            lo = [float(r["min_seconds"]) for r in rows]
            hi = [float(r["max_seconds"]) for r in rows]
            ax.fill_between(xs, lo, hi, color=COLORS[fw], alpha=0.12)
            ax.plot(xs, ys, color=COLORS[fw], marker=marker, linewidth=2.1,
                    markersize=5.3, label=fw)
        ax.set_title(LABELS[task], fontsize=12.5, pad=10)
        ax.set_xticks(xs)
        ax.set_xticklabels([f"{x:.3f}\n({int(r['scale_percent'])}%)" for x, r in zip(xs, rows)],
                           fontsize=8.5)
        ax.set_xlabel("Số cạnh (triệu); tỷ lệ mẫu trong ngoặc", fontsize=9)
        ax.set_ylabel("Runtime (giây)")
        ax.set_ylim(bottom=0)
        ax.grid(axis="y", color="#e2e7ec", linewidth=0.8)
        ax.set_axisbelow(True)
    handles, labels = axes.flat[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper center", bbox_to_anchor=(0.5, 0.955),
               ncol=2, frameon=False)
    fig.suptitle("GraphX và GraphFrames — runtime theo số cạnh", fontsize=18, fontweight="bold", y=1.01)
    fig.text(0.5, 0.004,
             "Median 3 timed trials; vùng màu = min–max. V = 422.734 cố định; 4 partitions; local[2].\n"
             "Nguồn: benchmark_main_v1/summary.csv, run 22/10/2026. CC: GF two_phase; PageRank: GF bundled GraphX.",
             ha="center", fontsize=9, color="#4b5563")
    fig.subplots_adjust(top=0.89, bottom=0.10, hspace=0.43, wspace=0.27)
    save_figure(fig, "runtime_theo_so_canh")

def full_scale_bars(summary):
    fig, ax = plt.subplots(figsize=(12.6, 7.1))
    ys = list(range(len(summary)))
    for fw, offset in (("GraphX", -0.18), ("GraphFrames", 0.18)):
        key = "graphx_median_s" if fw == "GraphX" else "graphframes_median_s"
        values = [r[key] for r in summary]
        bars = ax.barh([y + offset for y in ys], values, height=0.32, color=COLORS[fw], label=fw)
        for bar, value in zip(bars, values):
            ax.text(value + 0.30, bar.get_y() + bar.get_height() / 2,
                    f"{value:.3f}", va="center", fontsize=9.3)
    ax.set_yticks(ys)
    ax.set_yticklabels([r["tac_vu"] for r in summary])
    ax.invert_yaxis()
    ax.set_xlim(0, max(max(r["graphx_median_s"], r["graphframes_median_s"]) for r in summary) * 1.19)
    ax.set_xlabel("Median runtime (giây)")
    ax.set_title("Runtime tại mức dữ liệu 100%", fontsize=17, pad=18)
    ax.legend(loc="lower right", frameon=False)
    ax.grid(axis="x", color="#e2e7ec")
    ax.set_axisbelow(True)
    fig.text(0.5, 0.015,
             "Main study cho 6 tác vụ; LPA từ study riêng. Median 3 timed trials sau 1 warmup.\n"
             "PageRank/LPA: GF dùng bundled GraphX; CC: GF two_phase. Nguồn: các summary.csv ngày 22/10/2026.",
             ha="center", fontsize=9, color="#4b5563")
    fig.tight_layout(rect=(0, 0.08, 1, 1))
    save_figure(fig, "runtime_100_phan_tram")

def api_metrics():
    result = []
    for fw in ("GraphX", "GraphFrames"):
        source = EXP / "src/main/scala/algorithms" / (fw + "Workloads.scala")
        lines = note_input(source).read_text(encoding="utf-8").splitlines()
        for task in ("degree", "pagerank", "cc", "motif", "lpa"):
            begin = next(i for i, s in enumerate(lines) if f"API-BEGIN {task}" in s)
            end = next(i for i, s in enumerate(lines) if f"API-END {task}" in s)
            body = [s for s in lines[begin + 1:end] if s.strip() and not s.strip().startswith("//")]
            text = "\n".join(body)
            result.append({
                "framework": fw, "task": task, "SLOC": len(body),
                "explicit_join_calls": len(re.findall(r"\.join\(", text)),
                "val_bindings": len(re.findall(r"\bval\s+", text)),
                "source": source.relative_to(EXP).as_posix(),
            })
    fig, ax = plt.subplots(figsize=(10, 5.8))
    tasks = ("degree", "pagerank", "cc", "motif", "lpa")
    for fw, offset in (("GraphX", -0.18), ("GraphFrames", 0.18)):
        values = [next(r["SLOC"] for r in result if r["framework"] == fw and r["task"] == t) for t in tasks]
        bars = ax.bar([i + offset for i in range(5)], values, width=0.33, color=COLORS[fw], label=fw)
        ax.bar_label(bars, padding=4, fontsize=10)
    ax.set_xticks(range(5))
    ax.set_xticklabels(["Degree\n(3 metrics)", "PageRank", "CC", "Motif", "LPA"])
    ax.set_ylim(0, max(r["SLOC"] for r in result) + 3)
    ax.yaxis.set_major_locator(MaxNLocator(integer=True))
    ax.set_ylabel("Số dòng code (SLOC)")
    ax.set_title("Độ dài code của implementation thực nghiệm", fontsize=16, pad=18)
    ax.grid(axis="y", color="#e2e7ec")
    ax.set_axisbelow(True)
    ax.legend(frameon=False)
    fig.text(0.5, 0.014,
             "Đếm vùng API-BEGIN/API-END, bỏ comment và dòng trống; không tính helper bên ngoài.\n"
             "SLOC và số join tường minh không phải độ phức tạp thuật toán hoặc số physical joins.",
             ha="center", fontsize=9, color="#4b5563")
    fig.tight_layout(rect=(0, 0.10, 1, 1))
    save_figure(fig, "so_sanh_sloc")
    return result

def cycle_figure():
    rows = read_csv(ROOT / "results/task3_cycles.csv")
    source = note_input(ROOT / "src/graph_analysis.py").read_text(encoding="utf-8")
    assert "F.array(a, b, c)" in source and "max_cycle_usd" in source
    chosen = next((r for r in rows if r["fully_laundering"] == "1"), rows[0])
    assert len({chosen[k] for k in ("A", "B", "C")}) == 3
    write_csv("cycle_minh_hoa.csv", [chosen])
    fig, ax = plt.subplots(figsize=(10.2, 7.0))
    positions = {"A": (0.0, 0.77), "B": (-0.82, -0.52), "C": (0.82, -0.52)}
    for a, b in (("A", "B"), ("B", "C"), ("C", "A")):
        ax.add_patch(FancyArrowPatch(
            positions[a], positions[b], arrowstyle="-|>", mutation_scale=22,
            linewidth=2.8, color="#2563eb", shrinkA=66, shrinkB=66,
            connectionstyle="arc3,rad=0.05", zorder=1))
    for name, (x, y) in positions.items():
        ax.add_patch(Circle((x, y), 0.34, facecolor="#eef5ff", edgecolor="#2563eb", linewidth=2, zorder=2))
        ax.text(x, y + 0.18, name, ha="center", va="center", fontsize=16, fontweight="bold", zorder=3)
        ax.text(x, y - 0.005, chosen[name], ha="center", va="center", fontsize=9.6, zorder=3)
        ax.text(x, y - 0.18, chosen["type_" + name], ha="center", va="center", fontsize=8.7, zorder=3)
    ax.set_aspect("equal")
    ax.set_xlim(-1.43, 1.43)
    ax.set_ylim(-1.07, 1.37)
    ax.axis("off")
    ax.set_title("Một vòng giao dịch A → B → C → A trong kết quả AML", fontsize=15, pad=16)
    fig.text(0.5, 0.045,
             "Nguồn: results/task3_cycles.csv, phân tích GraphFrames của nhóm.\n"
             f"motif_rows={chosen['motif_rows']}; fully_laundering={chosen['fully_laundering']}; "
             f"time_ordered={chosen['time_ordered']}. Mũi tên biểu diễn hướng giao dịch.\n"
             "Hình minh họa topology; không gán số tiền từng cạnh từ giá trị tổng hợp của vòng.",
             ha="center", fontsize=9, color="#4b5563")
    fig.tight_layout(rect=(0, 0.12, 1, 1))
    save_figure(fig, "cycle_aml_3_node")
    return chosen

def main():
    all_rows, studies, phases = load_studies()
    combined = []
    for row in all_rows:
        combined.append({k: row[k] for k in [
            "study", "task", "framework", "scale_percent", "vertices", "edges",
            "input_kind", "backend", "repetitions", "median_seconds", "min_seconds",
            "max_seconds", "mean_seconds", "sd_seconds", "source_summary"]})
    write_csv("runtime_theo_quy_mo.csv", combined)
    correct = {}
    summary = []
    descriptions = {
        "in_degree": "Bằng nhau từng ID; tổng in = 4.487.124.",
        "out_degree": "Bằng nhau từng ID; tổng out = 4.487.124.",
        "degree": "Bằng nhau từng ID; tổng degree = 8.974.248.",
        "pagerank": "Max abs error = 0; top-100 overlap = 100%; Spearman = 1.",
        "cc": "Partition tương đương; 21.785 components, lớn nhất 372.089 vertices.",
        "motif": "Bằng nhau: 16 directed cycles; 196 transaction triplets đã gộp rotations.",
        "lpa": "PASS theo harness; communities GX/GF = 112.518/107.672; partition khác nhau.",
    }
    for task in ORDER:
        study = "benchmark_lpa_v1" if task == "lpa" else "benchmark_main_v1"
        rows = [r for r in studies[study] if r["task"] == task and int(r["scale_percent"]) == 100]
        pair = {r["framework"]: r for r in rows}
        assert set(pair) == {"GraphX", "GraphFrames"}
        gx, gf = pair["GraphX"], pair["GraphFrames"]
        assert (gx["vertices"], gx["edges"]) == (gf["vertices"], gf["edges"])
        correct_path = EXP / "ket_qua" / study / "scale_100" / task / "correctness.json"
        checked = read_json(correct_path)
        assert checked["status"] == "PASS"
        correct[task] = checked
        a, b = float(gx["median_seconds"]), float(gf["median_seconds"])
        faster = "GraphFrames" if a > b else "GraphX"
        summary.append({
            "task": task, "tac_vu": LABELS[task], "study": study,
            "vertices": int(gx["vertices"]), "edges": int(gx["edges"]),
            "input_kind": gx["input_kind"],
            "graphx_backend": gx["backend"], "graphframes_backend": gf["backend"],
            "graphx_median_s": a, "graphframes_median_s": b,
            "ben_nhanh_hon_trong_run": faster,
            "ti_so_cham_tren_nhanh": max(a, b) / min(a, b),
            "correctness_status": checked["status"],
            "ket_qua_doi_chieu": descriptions[task],
            "source_correctness": correct_path.relative_to(EXP).as_posix(),
        })
    write_csv("tong_ket_100.csv", summary)
    runtime_curves(studies["benchmark_main_v1"])
    full_scale_bars(summary)
    metrics = api_metrics()
    write_csv("so_sanh_api.csv", metrics)
    cycle = cycle_figure()

    runtime_table = table(
        ["Tác vụ", "E tại 100%", "GX median s", "GF median s", "Nhanh hơn trong run"],
        [[r["tac_vu"], f'{r["edges"]:,}', format_seconds(r["graphx_median_s"]),
          format_seconds(r["graphframes_median_s"]),
          f'{r["ben_nhanh_hon_trong_run"]} {r["ti_so_cham_tren_nhanh"]:.2f} lần'] for r in summary])
    correctness_table = table(
        ["Tác vụ", "Kết quả đầu ra/correctness tại 100%"],
        [[r["tac_vu"], r["ket_qua_doi_chieu"]] for r in summary])
    api_pair = {(r["framework"], r["task"]): r for r in metrics}
    api_table = table(
        ["Tác vụ", "SLOC GX", "SLOC GF", "Explicit joins GX/GF"],
        [[LABELS[t], api_pair[("GraphX", t)]["SLOC"], api_pair[("GraphFrames", t)]["SLOC"],
          f'{api_pair[("GraphX", t)]["explicit_join_calls"]}/{api_pair[("GraphFrames", t)]["explicit_join_calls"]}']
         for t in ("degree", "pagerank", "cc", "motif", "lpa")])
    controls = {r["framework"]: r for r in studies["benchmark_cc_control_v1"]}
    control_check = read_json(EXP / "ket_qua/benchmark_cc_control_v1/comparison_with_main.json")
    assert control_check["status"] == "PASS"
    control_table = table(
        ["CC tại 100%", "GraphX median s", "GraphFrames median s"],
        [["Main", format_seconds(next(r["graphx_median_s"] for r in summary if r["task"] == "cc")),
          format_seconds(next(r["graphframes_median_s"] for r in summary if r["task"] == "cc"))],
         ["Control JVM riêng", format_seconds(controls["GraphX"]["median_seconds"]),
          format_seconds(controls["GraphFrames"]["median_seconds"])]])
    report = f"""# Tổng kết thực nghiệm AML — GraphX và GraphFrames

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

{runtime_table}

![Runtime ở mức 100%](hinh/runtime_100_phan_tram.png)

LPA lấy từ study riêng tại 100%. Tỷ số dùng median chưa làm tròn; ví dụ in-degree là khoảng 7,53 lần theo đúng phạm vi timer và cấu hình trên.

Bảng máy đọc được: [tong_ket_100.csv](tong_ket_100.csv).

## 3. Runtime theo kích thước graph

![Runtime theo số cạnh](hinh/runtime_theo_so_canh.png)

Trục X là số cạnh thực tế, kèm tỷ lệ mẫu 10/25/50/75/100%; trục Y là giây. Hai framework dùng đúng cùng số vertices/edges trong mỗi tác vụ và mức mẫu. V được giữ cố định nên đây là thực nghiệm mở rộng số cạnh/topology trên máy local.

Đường biểu diễn là median; vùng màu là min–max của 3 timed trials. Biểu đồ có 6 tác vụ thuộc main study. LPA có số đo 100% được trình bày ở mục 2.

Dữ liệu từng điểm, gồm backend và phạm vi run: [runtime_theo_quy_mo.csv](runtime_theo_quy_mo.csv). CC control giữ riêng:

{control_table}

## 4. Đối chiếu kết quả đầu ra

{correctness_table}

Các giá trị đối chiếu trên lấy từ file correctness.json tại scale_100 của từng study. LPA là heuristic; khác communities được trình bày cùng số đo runtime, không dùng nhãn community làm classification accuracy.

Với motif, 196 là số tổ hợp giao dịch sau gộp rotations; số raw triplets gồm ba rotations là 588. Không đồng nhất số giao dịch khớp motif với 16 vòng tài khoản khác nhau.

## 5. So sánh API từ mã Scala thực nghiệm

{api_table}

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
| A | {cycle["A"]} | {cycle["type_A"]} |
| B | {cycle["B"]} | {cycle["type_B"]} |
| C | {cycle["C"]} | {cycle["type_C"]} |

Ba mũi tên giữ đúng chiều A → B → C → A. CSV có motif_rows={cycle["motif_rows"]}, fully_laundering={cycle["fully_laundering"]}, time_ordered={cycle["time_ordered"]}. Trong code nguồn, motif_rows bao gồm rotations và các lựa chọn cạnh song song; fully_laundering=1 nghĩa là có ít nhất một bộ ba giao dịch của vòng có cả ba nhãn bằng 1.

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
"""
    report_path = OUT / "TONG_KET_THUC_NGHIEM.md"
    report_path.write_text(report, encoding="utf-8")
    GENERATED.append(report_path)
    note_input(Path(__file__))
    audit = {
        "source_run_date": "2026-10-22",
        "new_spark_jobs": 0, "new_benchmarks": 0,
        "summary_median_min_max_verified_against_raw_trials": True,
        "existing_trial_counts": phases,
        "source_files_sha256": INPUTS,
        "full_scale_correctness": correct,
        "curve_tasks": ORDER[:6], "curve_scales": [10, 25, 50, 75, 100],
        "full_scale_tasks": ORDER, "fixed_vertex_count": 422734,
        "cycle_source": "results/task3_cycles.csv",
        "cycle_csv_rows": 1, "synthetic_per_edge_amounts": False,
        "output_files_sha256": {p.relative_to(OUT).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest() for p in GENERATED},
        "python_version": sys.version.split()[0], "matplotlib_version": matplotlib.__version__,
    }
    (OUT / "nguon_va_kiem_tra.json").write_text(json.dumps(audit, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    for key, expected in INPUTS.items():
        assert hashlib.sha256((ROOT / key).read_bytes()).hexdigest() == expected
    print(json.dumps({
        "source_data_checks": "PASS", "existing_timed_trials": phases["timed"],
        "runtime_summary_rows": len(combined), "full_scale_tasks": len(summary),
        "api_blocks": len(metrics), "cycle_source": "results/task3_cycles.csv",
        "figures": 4, "new_benchmarks": 0, "report": str(report_path),
    }, ensure_ascii=False))

if __name__ == "__main__":
    main()
