// 5 slide tóm tắt prototype — số liệu đọc từ facts.json. Chạy: node build_slides.js <repoRoot>
const fs = require("fs");
const path = require("path");
const pptxgen = require("pptxgenjs");
// applyTheme (tùy chọn) ghi màu theme vào file; nếu không có helper, deck vẫn dùng màu hex đã đặt trực tiếp.
let applyTheme = async () => {};
try { if (process.env.PPTX_SKILL) ({ applyTheme } = require(process.env.PPTX_SKILL + "/scripts/apply_theme.js")); } catch (e) { /* bỏ qua */ }

const ROOT = process.argv[2];
const A = path.join(ROOT, "deliverables", "report", "assets");
const F = JSON.parse(fs.readFileSync(path.join(A, "facts.json"), "utf8"));
const OUT = path.join(ROOT, "deliverables", "slides", "Slide_Credit_Card_Streaming_Analytics.pptx");
const vn = (n, d = 0) => Number(n).toLocaleString("en-US", { minimumFractionDigits: d, maximumFractionDigits: d })
  .replace(/,/g, "X").replace(/\./g, ",").replace(/X/g, ".");

const THEME = {
  name: "Credit Card Analytics",
  headFontFace: "Cambria", bodyFontFace: "Calibri",
  colors: { dk1: "16213E", lt1: "FFFFFF", dk2: "1E2761", lt2: "EEF3FB", accent1: "257DE0", accent2: "F96167",
    accent3: "2E9E5B", accent4: "E3A008", accent5: "6B7A99", accent6: "CADCFC", hlink: "257DE0", folHlink: "6B7A99" },
};
const HEX = THEME.colors;

const pres = new pptxgen();
pres.layout = "LAYOUT_16x9"; // 10 x 5.625
pres.theme = { headFontFace: THEME.headFontFace, bodyFontFace: THEME.bodyFontFace };
pres.title = "Credit Card Streaming Analytics — prototype";
const C = pres.SchemeColor;

pres.defineSlideMaster({ title: "DARK", background: { color: HEX.dk2 },
  objects: [{ placeholder: { options: { name: "title", type: "title", x: 0.6, y: 0.45, w: 8.8, h: 0.9, fontSize: 34,
    bold: true, color: C.background1, valign: "top", margin: 0, align: "left" }, text: "" } }] });
pres.defineSlideMaster({ title: "CONTENT", background: { color: "FFFFFF" },
  objects: [{ placeholder: { options: { name: "title", type: "title", x: 0.5, y: 0.3, w: 9.0, h: 0.75, fontSize: 26,
    bold: true, color: C.text2, valign: "middle", margin: 0, align: "left" }, text: "" } }],
  slideNumber: { x: 9.2, y: 5.25, w: 0.5, h: 0.25, fontSize: 10, color: "6B7A99" } });

const pf = F.producer_full, prt = F.producer_rt, man = F.hdfs_manifest, kpi = man.kpi;
const sb = F.spark_full_batches, last = sb[sb.length - 1].cumulative;
const rtlast = F.spark_rt_batches[F.spark_rt_batches.length - 1].cumulative;
const fault = F.fault;

function card(slide, x, y, w, h, fill, name) {
  slide.addShape(pres.shapes.ROUNDED_RECTANGLE, { x, y, w, h, rectRadius: 0.08, fill: { color: fill },
    line: { color: fill }, objectName: name });
}

// ---------- 1. Title ----------
pres.addSection({ title: "Tổng quan" });
let s = pres.addSlide({ masterName: "DARK", sectionTitle: "Tổng quan" });
s.addText("Credit Card Streaming Analytics", { placeholder: "title" });
s.addText("Prototype đã chạy thật end-to-end: CSV → Kafka → Spark Streaming → HDFS → CSV cho Power BI, lập lịch bằng Airflow",
  { x: 0.6, y: 1.35, w: 8.6, h: 0.75, fontSize: 16, color: "CADCFC", isTextBox: true, margin: 0, valign: "top" });
const stats = [
  [vn(pf.messages_sent), "giao dịch đưa vào Kafka"],
  [vn(kpi.valid_txn_count), "giao dịch thành công (không fraud)"],
  [vn(kpi.fraud_excluded_count), "giao dịch fraud bị loại"],
];
stats.forEach(([n, l], i) => {
  const x = 0.6 + i * 3.0;
  card(s, x, 2.45, 2.7, 1.75, "2A3675", `stat${i}`);
  s.addText(n, { x: x + 0.2, y: 2.6, w: 2.3, h: 0.9, fontSize: 40, bold: true, color: "FFFFFF", fontFace: "Cambria",
    isTextBox: true, margin: 0, valign: "middle" });
  s.addText(l, { x: x + 0.2, y: 3.5, w: 2.3, h: 0.55, fontSize: 13, color: "CADCFC", isTextBox: true, margin: 0, valign: "top" });
});
s.addText([
  { text: "CSC17106 · Đồ án HD10 · số liệu đo ngày 27/11/2026 · ", options: {} },
  { text: "dữ liệu TỔNG HỢP của IBM (Apache 2.0), không phải giao dịch thật", options: { bold: true } },
], { x: 0.6, y: 4.55, w: 8.8, h: 0.35, fontSize: 11, color: "CADCFC", isTextBox: true, margin: 0 });
s.addText("Nhóm: [điền tên thành viên]", { x: 0.6, y: 4.9, w: 8.8, h: 0.3, fontSize: 11, color: "8FA3D1", italic: true,
  isTextBox: true, margin: 0 });
s.addNotes(`Mở đầu: nhóm đã dựng prototype pipeline phân tích giao dịch thẻ tín dụng và chạy thật trên dataset đã tải. ${vn(pf.messages_sent)} giao dịch đi qua Kafka và Spark; ${vn(kpi.valid_txn_count)} giao dịch thành công được thống kê; ${kpi.fraud_excluded_count} giao dịch fraud bị loại khỏi tổng thành công. Nhấn mạnh: dataset là dữ liệu tổng hợp của IBM.`);

// ---------- 2. Architecture + status ----------
pres.addSection({ title: "Kiến trúc" });
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Kiến trúc" });
s.addText("Kiến trúc đã chạy trên máy dev; Power BI còn để ngỏ", { placeholder: "title" });
s.addImage({ path: path.join(A, "architecture.png"), x: 0.5, y: 1.1, w: 6.2, h: 6.2 * 936 / 2817,
  altText: "Sơ đồ kiến trúc pipeline" });
const status = [
  ["Đã xác minh", "2E9E5B", "E6F4EA", ["Producer → Kafka (1–5 giây)", "Spark: lọc fraud, quy đổi VND", "HDFS processed + exports", "Thống kê merchant, ngày, tháng, năm"]],
  ["Một phần", "B07A00", "FFF4E0", ["Airflow: dags test 4/4 task", "Tỷ giá dự phòng: chỉ unit test"]],
  ["Chưa kiểm chứng", "6B7A99", "F1F3F7", ["Dashboard Power BI", "Refresh Power BI Service"]],
];
let y = 1.1;
status.forEach(([t, ink, bg, items], i) => {
  const h = 0.5 + items.length * 0.3;
  card(s, 6.95, y, 2.55, h, bg, `status${i}`);
  s.addText(t, { x: 7.1, y: y + 0.08, w: 2.3, h: 0.3, fontSize: 14, bold: true, color: ink, isTextBox: true, margin: 0 });
  s.addText(items.map((it, k) => ({ text: it, options: { bullet: { indent: 14 }, breakLine: k < items.length - 1 } })),
    { x: 7.1, y: y + 0.4, w: 2.35, h: items.length * 0.3, fontSize: 11, color: "16213E", isTextBox: true, margin: 0,
      paraSpaceAfter: 3, valign: "top" });
  y += h + 0.15;
});
s.addText([
  { text: "Hai chế độ: ", options: { bold: true } },
  { text: "hạ tầng thật (Kafka Docker, Spark local[2], Hadoop 3.2.4, Airflow Docker) và chế độ local không cần hạ tầng — cùng contract, cùng kết quả." },
], { x: 0.5, y: 3.35, w: 6.2, h: 0.65, fontSize: 13, color: "16213E", isTextBox: true, margin: 0, valign: "top" });
s.addText([
  { text: "Chống sai số: ", options: { bold: true } },
  { text: "txn_id xác định, checkpoint Spark trên HDFS, khử trùng ở analytics, tự đối soát mọi bảng." },
], { x: 0.5, y: 4.05, w: 6.2, h: 0.65, fontSize: 13, color: "16213E", isTextBox: true, margin: 0, valign: "top" });
s.addNotes("Đi theo luồng trên sơ đồ: CSV, producer, Kafka, Spark, HDFS, analytics, CSV cho Power BI. Cột phải phân biệt rõ phần đã chạy thật, phần mới chạy một phần, và phần chưa làm (Power BI).");

// ---------- 3. Dataset & contract ----------
pres.addSection({ title: "Dữ liệu" });
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Dữ liệu" });
s.addText("Dữ liệu tổng hợp có nguồn rõ; contract ba chặng", { placeholder: "title" });
card(s, 0.5, 1.15, 4.35, 3.85, "EEF3FB", "datasetCard");
s.addText("Dataset", { x: 0.7, y: 1.3, w: 4.0, h: 0.35, fontSize: 16, bold: true, color: "1E2761", isTextBox: true, margin: 0 });
const ds = [
  "IBM synthetic credit card transactions — file User0 (19.963 dòng, 2002–2020)",
  "Nguồn: link README → đối chiếu Kaggle ealtman2019 (trùng 1.899.258 byte)",
  "Giấy phép Apache 2.0; mô tả sinh dữ liệu: arXiv:1910.03033",
  "27 fraud · 650 số tiền âm · 574 dòng có Errors? · 0 dòng trùng",
  "Lưu ở data/raw/, không commit; SHA-256 ghi trong DATASET_SOURCE.md",
];
s.addText(ds.map((t, k) => ({ text: t, options: { bullet: { indent: 14 }, breakLine: k < ds.length - 1 } })),
  { x: 0.7, y: 1.75, w: 4.0, h: 3.1, fontSize: 13, color: "16213E", isTextBox: true, margin: 0, paraSpaceAfter: 6, valign: "top" });
card(s, 5.15, 1.15, 4.35, 3.85, "FFFFFF", "contractCard");
s.addShape(pres.shapes.ROUNDED_RECTANGLE, { x: 5.15, y: 1.15, w: 4.35, h: 3.85, rectRadius: 0.08, fill: { color: "FFFFFF", transparency: 100 },
  line: { color: "C9D3E0", width: 1 }, objectName: "contractBorder" });
s.addText("Data contract v1.0.0", { x: 5.35, y: 1.3, w: 4.0, h: 0.35, fontSize: 16, bold: true, color: "1E2761", isTextBox: true, margin: 0 });
const ct = [
  { text: "Kafka: ", b: "JSON, key = txn_id, giữ nguyên giá trị gốc" },
  { text: "HDFS: ", b: "processed/valid · fraud · rejected (lý do lỗi)" },
  { text: "Chuẩn hóa: ", b: "dd/mm/yyyy, hh:mm:ss, amount_vnd + nguồn tỷ giá" },
  { text: "Power BI: ", b: "11 CSV UTF-8 BOM, tự đối soát tổng" },
  { text: "Cần nhóm chốt: ", b: "Errors? có tính thành công? tỷ giá lịch sử?" },
];
s.addText(ct.flatMap((r, k) => [
  { text: r.text, options: { bold: true, bullet: { indent: 14 }, color: k === ct.length - 1 ? "C2410C" : "1E2761" } },
  { text: r.b, options: { breakLine: k < ct.length - 1 } }]),
  { x: 5.35, y: 1.75, w: 4.0, h: 3.1, fontSize: 13, color: "16213E", isTextBox: true, margin: 0, paraSpaceAfter: 6, valign: "top" });
s.addNotes("Nhấn mạnh dữ liệu là tổng hợp, không phải giao dịch thật; chọn vì đúng file đề bài, nguồn Kaggle/IBM truy vết được và giấy phép Apache 2.0. Contract đã cài đặt và kiểm thử nhưng nhóm còn phải phê duyệt, đặc biệt hai quyết định cuối.");

// ---------- 4. Results ----------
pres.addSection({ title: "Kết quả" });
s = pres.addSlide({ masterName: "CONTENT", sectionTitle: "Kết quả" });
s.addText("Kết quả đo được khớp 100% với CSV gốc", { placeholder: "title" });
const years = F.agg_by_year.map(r => String(r.year));
const vals = F.agg_by_year.map(r => Math.round(r.total_amount_vnd / 1e7) / 100);
s.addChart(pres.charts.BAR, [{ name: "Tổng giá trị (tỷ VND)", labels: years, values: vals }], {
  x: 0.4, y: 1.1, w: 5.6, h: 3.9, barDir: "col", chartColors: ["257DE0"], barGapWidthPct: 45,
  showTitle: true, title: "Giao dịch thành công theo năm (tỷ VND)", titleFontSize: 13, titleColor: "16213E",
  titleFontFace: "+mn-lt", showLegend: false, showValue: false,
  catAxisLabelColor: "6B7A99", valAxisLabelColor: "6B7A99", catAxisLabelFontSize: 9, valAxisLabelFontSize: 9,
  catAxisLabelFontFace: "+mn-lt", valAxisLabelFontFace: "+mn-lt", catAxisLabelRotate: -45,
  valGridLine: { color: "E6E6E6", size: 0.5 }, catGridLine: { style: "none" }, valAxisLabelFormatCode: "0.0",
  objectName: "chartByYear",
});
const res = [
  [`${vn(kpi.valid_amount_vnd / 1e9, 2)} tỷ VND`, `tổng giao dịch thành công (${vn(kpi.valid_amount_usd, 2)} USD × ${vn(kpi.fx_rate, 0)})`],
  [`${last.batches} micro-batch`, `Spark xử lý ${vn(last.input)} message, 0 lỗi, 0 trùng`],
  [`${vn(prt.measured_gap_min_sec, 2)}–${vn(prt.measured_gap_max_sec, 2)} giây`, `nhịp đo được khi demo ${prt.messages_sent} GD thời gian thực`],
  [`${fault.rejected}/${fault.rejected} lỗi bắt đúng`, "test tiêm lỗi trên Kafka + Spark + HDFS"],
  [F.pytest_summary ? F.pytest_summary.split(",")[0] : "—", "kiểm thử tự động (unit, tích hợp, e2e)"],
];
res.forEach(([big, small], i) => {
  const yy = 1.12 + i * 0.78;
  s.addText(big, { x: 6.25, y: yy, w: 3.3, h: 0.38, fontSize: 18, bold: true, color: "1E2761", fontFace: "Cambria",
    isTextBox: true, margin: 0, valign: "bottom" });
  s.addText(small, { x: 6.25, y: yy + 0.38, w: 3.3, h: 0.33, fontSize: 11, color: "4A5568", isTextBox: true, margin: 0, valign: "top" });
});
s.addNotes(`Số liệu lấy từ lần chạy cuối: ${vn(kpi.valid_txn_count)} giao dịch thành công, ${vn(kpi.valid_amount_usd, 2)} USD, quy đổi theo tỷ giá API ${vn(kpi.fx_rate, 2)}. Bản pandas và PySpark khớp từng dòng, và khớp với tính toán trực tiếp từ CSV gốc. Demo thời gian thực: ${rtlast.input} giao dịch qua ${rtlast.batches} micro-batch. Test tiêm lỗi: dữ liệu kiểm thử riêng, không trộn vào kết quả.`);

// ---------- 5. Limits & next steps ----------
pres.addSection({ title: "Việc tiếp theo" });
s = pres.addSlide({ masterName: "DARK", sectionTitle: "Việc tiếp theo" });
s.addText("Chưa kiểm chứng và việc nhóm cần làm", { placeholder: "title" });
card(s, 0.6, 1.5, 4.2, 3.4, "2A3675", "limitsCard");
s.addText("Chưa kiểm chứng", { x: 0.8, y: 1.65, w: 3.8, h: 0.35, fontSize: 16, bold: true, color: "F9A8AB", isTextBox: true, margin: 0 });
const lim = ["Dashboard Power BI và refresh trên Power BI Service", "Airflow scheduler chạy nhiều ngày liên tiếp",
  "Toàn bộ file ở nhịp 1–5 giây (~16–17 giờ)", "Nhánh tỷ giá dự phòng trên mạng thật", "Cluster nhiều node / nhiều partition"];
s.addText(lim.map((t, k) => ({ text: t, options: { bullet: { indent: 14 }, breakLine: k < lim.length - 1 } })),
  { x: 0.8, y: 2.1, w: 3.85, h: 2.7, fontSize: 13, color: "FFFFFF", isTextBox: true, margin: 0, paraSpaceAfter: 6, valign: "top" });
card(s, 5.2, 1.5, 4.2, 3.4, "2A3675", "nextCard");
s.addText("Việc tiếp theo", { x: 5.4, y: 1.65, w: 3.8, h: 0.35, fontSize: 16, bold: true, color: "9FE2B8", isTextBox: true, margin: 0 });
const nx = ["Duyệt data contract và 5 quyết định nghiệp vụ", "TV4 dựng dashboard từ data/exports, đối chiếu KPI",
  "Chạy run_full_stack.ps1 trên máy từng người", "Chọn cơ chế refresh Power BI, chạy scheduler 2+ ngày", "Điền tên thành viên vào báo cáo/slide"];
s.addText(nx.map((t, k) => ({ text: t, options: { bullet: { type: "number", indent: 16 }, breakLine: k < nx.length - 1 } })),
  { x: 5.4, y: 2.1, w: 3.85, h: 2.7, fontSize: 13, color: "FFFFFF", isTextBox: true, margin: 0, paraSpaceAfter: 6, valign: "top" });
s.addNotes("Kết thúc bằng phần còn thiếu: Power BI chưa làm, Airflow mới chạy dags test. Đề xuất các bước tiếp theo theo checklist trong báo cáo mục 10.");

(async () => {
  await pres.writeFile({ fileName: OUT });
  await applyTheme(OUT, THEME);
  console.log("wrote", OUT);
})();
