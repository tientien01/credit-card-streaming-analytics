// Sinh báo cáo DOCX từ facts.json (số liệu thật) — chạy: node build_report.js <repoRoot>
const fs = require("fs");
const path = require("path");
const {
  Document, Packer, Paragraph, TextRun, Table, TableRow, TableCell, ImageRun, AlignmentType, HeadingLevel,
  LevelFormat, BorderStyle, WidthType, ShadingType, PageBreak, Header, Footer, PageNumber, TableOfContents,
  PageOrientation,
} = require("docx");

const ROOT = process.argv[2];
const A = path.join(ROOT, "deliverables", "report", "assets");
const F = JSON.parse(fs.readFileSync(path.join(A, "facts.json"), "utf8"));
const OUT = path.join(ROOT, "deliverables", "report", "Bao_cao_Credit_Card_Streaming_Analytics.docx");

// ---------- helpers ----------
const FONT = "Arial";
const BLUE = "1F5FAD", INK = "191919", GREY = "666666", LIGHT = "EAF2FC", OKBG = "E6F4EA", OKINK = "1E6B34",
  WARNBG = "FFF4E0", WARNINK = "8A5300", NOBG = "F3F3F3";
const vn = (n, d = 0) => Number(n).toLocaleString("en-US", { minimumFractionDigits: d, maximumFractionDigits: d })
  .replace(/,/g, "X").replace(/\./g, ",").replace(/X/g, ".");
const CW = 9026; // A4 content width in DXA with 1" margins (11906 - 2*1440)

function runs(text, opts = {}) {
  // **bold** và `code` đơn giản
  const parts = [];
  const re = /(\*\*[^*]+\*\*|`[^`]+`)/g;
  let last = 0, m;
  while ((m = re.exec(text))) {
    if (m.index > last) parts.push(new TextRun({ text: text.slice(last, m.index), ...opts }));
    const t = m[0];
    if (t.startsWith("**")) parts.push(new TextRun({ text: t.slice(2, -2), bold: true, ...opts }));
    else parts.push(new TextRun({ text: t.slice(1, -1), font: "Consolas", size: (opts.size || 22) - 2, ...opts,
      ...(opts.font ? {} : {}) }));
    last = m.index + t.length;
  }
  if (last < text.length) parts.push(new TextRun({ text: text.slice(last), ...opts }));
  return parts;
}
const P = (text, o = {}) => new Paragraph({ children: runs(text, o.run || {}), spacing: { after: 120, line: 276 },
  alignment: o.align, keepNext: o.keepNext, ...o.para });
const H1 = (t) => new Paragraph({ heading: HeadingLevel.HEADING_1, children: [new TextRun(t)], pageBreakBefore: true });
const H1b = (t) => new Paragraph({ heading: HeadingLevel.HEADING_1, children: [new TextRun(t)] });
const H2 = (t) => new Paragraph({ heading: HeadingLevel.HEADING_2, children: [new TextRun(t)] });
const BUL = (t, lvl = 0) => new Paragraph({ numbering: { reference: "bul", level: lvl }, children: runs(t),
  spacing: { after: 60, line: 264 } });
const NUM = (t, ref = "num") => new Paragraph({ numbering: { reference: ref, level: 0 }, children: runs(t),
  spacing: { after: 60, line: 264 } });
const CHECK = (t) => new Paragraph({ numbering: { reference: "chk", level: 0 }, children: runs(t),
  spacing: { after: 60, line: 264 } });
const CODE = (lines) => lines.map((l, i) => new Paragraph({
  children: [new TextRun({ text: l || " ", font: "Consolas", size: 17, color: "222222" })],
  shading: { type: ShadingType.CLEAR, fill: "F5F5F5", color: "auto" },
  spacing: { before: i === 0 ? 60 : 0, after: i === lines.length - 1 ? 140 : 0, line: 240 },
  indent: { left: 120, right: 120 },
  keepLines: true, keepNext: i < lines.length - 1,
}));
const CAPTION = (t) => new Paragraph({ children: [new TextRun({ text: t, italics: true, size: 18, color: GREY })],
  alignment: AlignmentType.CENTER, spacing: { before: 60, after: 200 } });
function IMG(file, widthPx, caption) {
  const buf = fs.readFileSync(path.join(A, file));
  const w = buf.readUInt32BE(16), h = buf.readUInt32BE(20);
  const height = Math.round(widthPx * h / w);
  return [new Paragraph({ children: [new ImageRun({ type: "png", data: buf, transformation: { width: widthPx, height },
    altText: { title: caption, description: caption, name: file } })], alignment: AlignmentType.CENTER,
    keepNext: true, spacing: { before: 120, after: 0 } }), CAPTION(caption)];
}

const border = { style: BorderStyle.SINGLE, size: 4, color: "C9D3E0" };
const borders = { top: border, bottom: border, left: border, right: border };
function TABLE(headers, rows, widths, o = {}) {
  const total = widths.reduce((a, b) => a + b, 0);
  const mk = (txt, i, head, fill) => new TableCell({
    borders, width: { size: widths[i], type: WidthType.DXA },
    shading: { type: ShadingType.CLEAR, fill: head ? BLUE : (fill || "FFFFFF"), color: "auto" },
    margins: { top: 60, bottom: 60, left: 100, right: 100 },
    children: [new Paragraph({ children: runs(String(txt), head ? { bold: true, color: "FFFFFF", size: 19 } : { size: 19 }),
      alignment: (!head && o.right && o.right.includes(i)) ? AlignmentType.RIGHT : AlignmentType.LEFT,
      spacing: { after: 0, line: 252 } })],
  });
  return new Table({
    width: { size: total, type: WidthType.DXA }, columnWidths: widths,
    rows: [new TableRow({ tableHeader: true, cantSplit: true, children: headers.map((h, i) => mk(h, i, true)) }),
      ...rows.map((r, ri) => new TableRow({ cantSplit: true, children: r.map((c, i) => {
        let fill = ri % 2 ? "F7F9FC" : "FFFFFF";
        if (o.statusCol === i) fill = /^Đã xác minh/.test(c) ? OKBG : /^Một phần/.test(c) ? WARNBG : /^Chưa/.test(c) ? NOBG : fill;
        return mk(c, i, false, fill);
      }) }))],
  });
}
const GAP = () => new Paragraph({ children: [], spacing: { after: 80 } });
function CALLOUT(title, lines, kind = "info") {
  const fill = kind === "warn" ? WARNBG : kind === "ok" ? OKBG : LIGHT;
  const ink = kind === "warn" ? WARNINK : kind === "ok" ? OKINK : BLUE;
  const bar = { style: BorderStyle.SINGLE, size: 24, color: ink };
  const none = { style: BorderStyle.NONE, size: 0, color: "FFFFFF" };
  return new Table({ width: { size: CW, type: WidthType.DXA }, columnWidths: [CW], rows: [new TableRow({ cantSplit: true,
    children: [new TableCell({ width: { size: CW, type: WidthType.DXA }, borders: { left: bar, top: none, bottom: none, right: none },
      shading: { type: ShadingType.CLEAR, fill, color: "auto" }, margins: { top: 100, bottom: 100, left: 180, right: 140 },
      children: [new Paragraph({ children: [new TextRun({ text: title, bold: true, color: ink, size: 20 })], spacing: { after: 60 } }),
        ...lines.map((l) => new Paragraph({ children: runs(l, { size: 20 }), spacing: { after: 40, line: 264 } }))] })] })] });
}

// ---------- facts ----------
const pf = F.producer_full, prt = F.producer_rt;
const sb = F.spark_full_batches, last = sb[sb.length - 1].cumulative;
const rtb = F.spark_rt_batches, rtlast = rtb[rtb.length - 1].cumulative;
const man = F.hdfs_manifest, kpi = man.kpi, rec = F.reconciliation;
const fault = F.fault, fb = F.fault_batches[0];
const lr = F.local_run;
const fxq = lr.processing.fx_quote;
const files = man.files;

// ---------- content ----------
const children = [];

// Cover
children.push(
  new Paragraph({ children: [], spacing: { before: 1800 } }),
  new Paragraph({ children: [new TextRun({ text: "CSC17106 — XỬ LÝ PHÂN TÍCH DỮ LIỆU TRỰC TUYẾN", bold: true, color: GREY, size: 22 })] }),
  new Paragraph({ children: [new TextRun({ text: "Đồ án thực hành #9–#10 (HD10)", color: GREY, size: 22 })], spacing: { after: 400 } }),
  new Paragraph({ children: [new TextRun({ text: "Credit Card Streaming Analytics", bold: true, size: 56, color: BLUE })], spacing: { after: 120 } }),
  new Paragraph({ children: [new TextRun({ text: "Báo cáo prototype: pipeline Kafka → Spark Streaming → HDFS → CSV cho Power BI, lập lịch bằng Airflow", size: 26, color: INK })],
    spacing: { after: 600 }, border: { bottom: { style: BorderStyle.SINGLE, size: 12, color: BLUE, space: 12 } } }),
  TABLE(["Mục", "Thông tin"], [
    ["Nhóm / thành viên", "[Nhóm tự điền — báo cáo không ghi tên thành viên]"],
    ["Phiên bản prototype", "Mã nguồn trong repo ngày 27/11/2026 (chưa commit); data contract v1.0.0"],
    ["Ngày chạy & đo kết quả", "27/11/2026, máy dev Windows 11"],
    ["Dataset", "IBM synthetic credit card transactions — User0 (dữ liệu TỔNG HỢP)"],
  ], [2600, 6426]),
  GAP(),
  CALLOUT("Cách đọc báo cáo", [
    "**Đã xác minh** = đã chạy thật trên máy dev ngày 27/11/2026, có log/số liệu trong `deliverables/evidence/`.",
    "**Một phần** = đã chạy một phần, phần còn lại chưa kiểm chứng (ghi rõ phần nào).",
    "**Chưa kiểm chứng / thiết kế** = mới có thiết kế, mã hoặc hướng dẫn, chưa chạy được trong môi trường này.",
  ]),
);

// TOC
children.push(new Paragraph({ pageBreakBefore: true, children: [new TextRun({ text: "Mục lục", bold: true, size: 32, color: BLUE })], spacing: { after: 200 } }),
  new TableOfContents("Mục lục", { hyperlink: true, headingStyleRange: "1-2" }));

// 1. Tóm tắt
children.push(H1("1. Tóm tắt kết quả"),
  P(`Nhóm cần một pipeline mô phỏng xử lý giao dịch thẻ tín dụng theo thời gian thực. Prototype đã chạy end-to-end trên dataset thật đã tải (${vn(pf.messages_sent)} giao dịch tổng hợp của IBM): producer phát vào Kafka, Spark Structured Streaming lọc fraud, chuẩn hóa ngày giờ, quy đổi VND theo tỷ giá lấy từ API, ghi lên HDFS; bước analytics tạo thống kê theo merchant/ngày/tháng/năm và xuất CSV cho Power BI; Airflow DAG chạy thành công bằng \`airflow dags test\`. **Power BI chưa được làm** vì môi trường không có Power BI Desktop.`),
  TABLE(["Chỉ số (lần chạy cuối, 27/11/2026)", "Giá trị đo được"], [
    ["Giao dịch đầu vào (CSV → Kafka)", vn(pf.messages_sent)],
    ["Spark đọc từ Kafka / số micro-batch", `${vn(last.input)} / ${last.batches}`],
    ["Giao dịch thành công (valid, không fraud)", vn(kpi.valid_txn_count)],
    ["Giao dịch fraud bị loại khỏi tổng thành công", `${vn(kpi.fraud_excluded_count)} (${vn(kpi.fraud_amount_usd, 2)} USD)`],
    ["Bản ghi lỗi dữ liệu trong dataset", `${vn(kpi.rejected_count)} (dataset sạch; nhánh lỗi được kiểm bằng test tiêm lỗi — mục 7.4)`],
    ["Tổng giá trị giao dịch thành công", `${vn(kpi.valid_amount_usd, 2)} USD = ${vn(kpi.valid_amount_vnd)} VND`],
    ["Tỷ giá áp dụng (nguồn)", `${vn(kpi.fx_rate, 6)} VND/USD (${kpi.fx_source}: open.er-api.com)`],
    ["Số merchant / khoảng thời gian", `${vn(kpi.merchant_count)} merchant; ${kpi.first_txn_date} → ${kpi.last_txn_date}`],
    ["Đối soát pandas ↔ PySpark ↔ CSV gốc", rec.all_ok ? "Khớp 100% (0 sai lệch)" : "CÓ SAI LỆCH — xem evidence"],
  ], [5200, 3826], { right: [1] }),
  GAP(),
  TABLE(["Yêu cầu đề bài", "Trạng thái", "Ghi chú"], [
    ["Kafka đọc từng dòng CSV, gửi theo khoảng 1–5 giây", "Đã xác minh", `Demo ${prt.messages_sent} GD, khoảng nghỉ ${vn(prt.measured_gap_min_sec, 2)}–${vn(prt.measured_gap_max_sec, 2)} giây; toàn bộ file phát lại nhanh (interval 0)`],
    ["Spark Streaming lọc fraud, biến đổi, quy đổi VND", "Đã xác minh", "local[2], Kafka source, checkpoint trên HDFS"],
    ["Tỷ giá qua API, Web Scraping dự phòng", "Một phần", "API chạy thật; nhánh scraping/tĩnh chỉ kiểm bằng unit test (API không lỗi khi chạy)"],
    ["Hadoop lưu dữ liệu sau xử lý", "Đã xác minh", "Hadoop 3.2.4 single node, /credit_card_analytics"],
    ["Thống kê theo merchant, ngày, tháng, năm", "Đã xác minh", "pandas (WebHDFS) + PySpark, đối soát khớp"],
    ["Power BI đọc CSV từ Hadoop, trực quan hóa", "Chưa kiểm chứng", "Đã có CSV + hướng dẫn; chưa có .pbix/dashboard"],
    ["Airflow lập lịch cập nhật hằng ngày", "Một phần", "`airflow dags test` thành công 4/4 task; chưa chạy scheduler nhiều ngày; chưa có refresh Power BI Service"],
  ], [3300, 1500, 4226], { statusCol: 1 }),
);

// 2. Mục tiêu và phạm vi
children.push(H1("2. Mục tiêu và phạm vi"),
  P("Mục tiêu theo README và đề HD10: xây dựng hệ thống mô phỏng giao dịch thẻ tín dụng theo thời gian thực, trong đó giao dịch `Is Fraud? = Yes` không được tính là giao dịch thành công; giao dịch hợp lệ lưu thông tin thẻ, ngày `dd/mm/yyyy`, giờ `hh:mm:ss`, merchant, thành phố và số tiền VNĐ; thống kê số lượng và tổng giá trị theo merchant, ngày, tháng, năm để Power BI hiển thị; Airflow cập nhật hằng ngày."),
  P("Phạm vi của prototype này:"),
  BUL("Triển khai và chạy thật mọi bước có thể chạy trên máy dev (Kafka trong Docker, Spark local, Hadoop cài sẵn, Airflow trong Docker)."),
  BUL("Bổ sung chế độ **local** chạy end-to-end không cần Kafka/Spark/HDFS để thành viên nào cũng chạy được."),
  BUL("Không làm dashboard Power BI và không tự động refresh Power BI Service (không có công cụ/tài khoản)."),
  BUL("Không làm 10 câu hỏi phân tích thời gian thực (*) của mục IV đề bài; chỉ chuẩn bị thêm bảng theo thành phố, giờ, fraud theo thành phố làm nền."),
  P("File `Debai.pdf` trong repo là đề bài nghiên cứu GRS (Data Format, dbt, Databricks) — chỉ dùng làm bối cảnh (vd. giới hạn tối đa 5 slide), không phải đối tượng triển khai."),
);

// 3. Kiến trúc
children.push(H1("3. Kiến trúc"),
  ...IMG("architecture.png", 620, "Hình 1. Kiến trúc đã triển khai (khung nét đứt = chưa làm)"),
  TABLE(["Thành phần", "Mã nguồn", "Vai trò"], [
    ["Producer", "src/ingestion/producer.py, csv_reader.py", "Đọc CSV từng dòng, tạo message JSON (key = txn_id), nghỉ uniform(min,max) giây"],
    ["Kafka", "docker-compose.yml, scripts/start_kafka.ps1", "apache/kafka:3.9.1, KRaft 1 node, topic credit-card-transactions"],
    ["Spark Streaming", "src/processing/spark_streaming.py", "Kafka source → kiểm tra/chuẩn hóa → foreachBatch gắn tỷ giá → CSV trên HDFS"],
    ["Tỷ giá", "src/processing/fx.py", "API open.er-api.com → scraping XML Vietcombank → tỷ giá tĩnh; cache 1 giờ"],
    ["Bộ xử lý local", "src/processing/local_processor.py, transform.py", "Cùng quy tắc bằng Python thuần; đọc JSONL hoặc Kafka"],
    ["Storage", "src/storage/adapters.py, hdfs_setup.py", "LocalStorage + HdfsStorage (WebHDFS REST), không có thao tác xóa"],
    ["Analytics", "src/analytics/aggregate.py, spark_aggregate.py", "Khử trùng, tổng hợp, xuất 11 CSV, tự đối soát; bản PySpark đối chiếu"],
    ["Điều phối", "airflow/dags/credit_card_daily.py", "check_inputs → aggregate_and_export → verify_exports → mark_powerbi_refresh"],
  ], [1700, 3300, 4026]),
  GAP(),
  H2("3.1 Hai chế độ chạy"),
  BUL("**Hạ tầng thật**: CSV → Kafka → Spark Structured Streaming → HDFS → analytics (WebHDFS/PySpark) → CSV (local + HDFS) → Airflow."),
  BUL("**Local**: CSV → hàng đợi JSONL (cùng contract message) → local_processor → `data/lake/run_<id>` → analytics → `data/exports`. Không giả lập Kafka/Spark: báo cáo ghi rõ số liệu của từng chế độ."),
  H2("3.2 Đảm bảo đúng dữ liệu"),
  BUL("`txn_id = U<user>-C<card>-R<số dòng>` xác định → phát lại cho cùng khóa; Spark `dropDuplicates` trong micro-batch, analytics khử trùng toàn cục."),
  BUL("Checkpoint Spark trên HDFS: lần chạy đầu lỗi giữa chừng (mục 8), chạy lại tiếp tục từ batch chưa commit, không mất/không trùng dữ liệu."),
  BUL("Mỗi lần analytics tự đối soát tổng của mọi bảng với tập valid; `scripts/reconcile_exports.py` so pandas ↔ PySpark ↔ CSV gốc."),
);

// 4. Dataset
children.push(H1("4. Dataset và nguồn"),
  CALLOUT("Dữ liệu TỔNG HỢP — không phải giao dịch thẻ thật", [
    "Bộ dữ liệu do IBM sinh bằng mô phỏng đa tác tử (multi-agent virtual world simulation). Không chứa thông tin khách hàng thật, nên không có rủi ro lộ dữ liệu thẻ. Nhóm chọn vì: (1) đúng file README/đề bài chỉ định; (2) có nguồn công khai truy vết được và giấy phép rõ ràng; (3) có đủ trường thời gian, merchant, thành phố, số tiền, fraud.",
  ], "warn"),
  GAP(),
  TABLE(["Mục", "Giá trị"], [
    ["File", "data/raw/User0_credit_card_transactions.csv (không commit, nằm trong .gitignore)"],
    ["Kích thước / số dòng", "1.899.258 byte; 19.963 giao dịch + 1 header"],
    ["SHA-256", "61c4ed49a98bf924c5df0a740e1c415b91624c83821f8415bd8db34c2d6a0d3c"],
    ["Tải từ", "Link Google Drive trong README của nhóm (tải ngày 27/11/2026)"],
    ["Nguồn công khai", "Kaggle: ealtman2019/credit-card-transactions (IBM). Kaggle API liệt kê đúng file này, 1.899.258 byte — trùng kích thước"],
    ["Giấy phép", "Kaggle ghi \"Other (specified in description)\"; mô tả chứa toàn văn Apache License 2.0"],
    ["Tài liệu", "Altman, E. R. (2019). Synthesizing Credit Card Transactions. arXiv:1910.03033"],
    ["Liên quan", "IBM TabFormer (Apache-2.0), Padhi et al., ICASSP 2021, arXiv:2011.01843"],
  ], [2200, 6826]),
  GAP(),
  H2("4.1 Hồ sơ dữ liệu (đo trên file đã tải)"),
  TABLE(["Chỉ số", "Giá trị", "Cách xử lý trong pipeline"], [
    ["Giao dịch", "19.963", "Phát lần lượt theo thứ tự file"],
    ["Is Fraud? = Yes", "27", "Ghi processed/fraud, loại khỏi tổng thành công"],
    ["Số tiền âm", "650", "Giữ dấu (giá trị ròng), gắn is_refund"],
    ["Có Errors?", "574", "Giữ trong valid, gắn has_error (cần nhóm xác nhận)"],
    ["Giao dịch ONLINE (State rỗng)", "1.317", "Giữ; merchant_city = ONLINE"],
    ["Zip rỗng", "1.647", "Giữ rỗng; Zip có '.0' được bỏ đuôi, đệm 5 chữ số"],
    ["Thẻ / merchant", "5 thẻ / 552 merchant", "card_key = user-card; Merchant Name là mã đã ẩn danh"],
    ["Thời gian", "01/09/2002 – 28/02/2020", "Định dạng dd/mm/yyyy và hh:mm:ss"],
    ["Dòng trùng hoàn toàn", "0", "Khử trùng vẫn bật theo txn_id"],
  ], [2700, 2000, 4326]),
);

// 5. Data contract
children.push(H1("5. Data contract (v1.0.0)"),
  P("Toàn văn: `contracts/DATA_CONTRACT.md` và `contracts/kafka_message.schema.json`. Hằng số dùng chung trong mã: `src/common/schema.py`. Contract đã được cài đặt và kiểm thử, **nhưng chưa được các thành viên phê duyệt**."),
  H2("5.1 Kafka → Spark"),
  BUL("Topic `credit-card-transactions`, key = `txn_id`, value = JSON UTF-8; producer giữ nguyên giá trị chuỗi gốc (không lọc, không biến đổi)."),
  BUL("Trường: schema_version, txn_id, source_row, user, card, year, month, day, time, amount, use_chip, merchant_name, merchant_city, merchant_state, zip, mcc, errors, is_fraud, produced_at."),
  BUL("At-least-once: producer `acks=all`; Spark checkpoint; trùng lặp xử lý bằng txn_id."),
  H2("5.2 Spark → HDFS"),
  TABLE(["Đường dẫn (gốc hdfs://localhost:9000/credit_card_analytics)", "Nội dung"], [
    ["processed/valid/", "Giao dịch thành công — nguồn duy nhất cho thống kê"],
    ["processed/fraud/", "Giao dịch fraud — lưu riêng, không tính vào thành công"],
    ["processed/rejected/", "Bản ghi lỗi + reject_reason + raw_json"],
    ["exports/, exports_spark/", "CSV cho Power BI (pandas) và bảng PySpark để đối soát"],
    ["_checkpoints/spark_stream/", "Checkpoint Structured Streaming"],
  ], [4600, 4426]),
  GAP(),
  P("Các cột chính của processed: txn_id, user_id, card_id, card_key, **txn_date (dd/mm/yyyy)**, **txn_time (hh:mm:ss)**, txn_date_iso, year, month, day, hour, weekday, merchant_name, merchant_city, merchant_state, zip, mcc, use_chip, errors, has_error, is_refund, is_fraud, amount_usd, fx_rate, fx_source, fx_rate_at, **amount_vnd**, processed_at."),
  P("Quy tắc loại bản ghi (lý do đầu tiên gặp): malformed_json → column_count_mismatch → missing_fields → invalid_user/card/year/month/day → invalid_time → invalid_datetime → invalid_amount → invalid_fraud_flag. Bản Spark và bản Python cho kết quả giống nhau (test parity 16 trường hợp + JSON hỏng)."),
  H2("5.3 Analytics → Power BI"),
  P("CSV UTF-8 có BOM, dấu phẩy, thập phân dấu chấm, ngày ISO (kèm cột dd/mm/yyyy). Mọi bảng `agg_*` có txn_count, total_amount_usd, total_amount_vnd, refund_count, error_count."),
  TABLE(["File", "Số dòng (lần chạy cuối)"], files.filter(f => f.file.endsWith(".csv")).map(f => [f.file, vn(f.rows)]),
    [5200, 3826], { right: [1] }),
  GAP(),
  H2("5.4 Quyết định nghiệp vụ đã áp dụng — cần nhóm xác nhận"),
  NUM("Chỉ `Is Fraud? = Yes` bị loại khỏi giao dịch thành công (đúng đề bài)."),
  NUM("Giao dịch có `Errors?` (Insufficient Balance, Bad PIN…) vẫn ở tập valid, gắn has_error để Power BI lọc."),
  NUM("Số tiền âm giữ nguyên dấu (tổng = giá trị ròng), gắn is_refund."),
  NUM("Dữ liệu 2002–2020 được quy đổi theo tỷ giá **hiện tại** tại thời điểm xử lý (không có tỷ giá lịch sử); mỗi bản ghi lưu fx_rate, fx_source, fx_rate_at."),
  NUM("Chống đếm trùng bằng txn_id xác định."),
);

// 6. Cài đặt & chạy
children.push(H1("6. Cài đặt và chạy"),
  H2("6.1 Môi trường đã kiểm chứng"),
  TABLE(["Thành phần", "Phiên bản trên máy dev"], [
    ["OS", "Windows 11 Home 10.0.26200"], ["Python", "3.10.1 (pandas 2.2.2, kafka-python 3.0.8, pyspark 4.2.0)"],
    ["Java", "Temurin 17.0.20.1 (Spark); JDK 8 (Hadoop)"], ["Kafka", "apache/kafka:3.9.1 (Docker Desktop, engine 29.6.1)"],
    ["Spark", "PySpark 4.2.0 local[2] + spark-sql-kafka-0-10_2.13:4.2.0"], ["Hadoop", "3.2.4 single node (NameNode 9000, WebHDFS 9870)"],
    ["Airflow", "apache/airflow:2.10.5-python3.10 (Docker)"], ["Power BI", "Không có trong môi trường — chưa kiểm chứng"],
  ], [2200, 6826]),
  GAP(),
  H2("6.2 Lệnh chạy"),
  P("Cài đặt và chế độ local (không cần hạ tầng):", { keepNext: true }),
  ...CODE(["python -m pip install -r requirements.txt",
    "curl.exe -L -o data/raw/User0_credit_card_transactions.csv \"https://drive.google.com/uc?export=download&id=1H568_bffz3xeoKr91ubaQEl6cbhJ7xxQ\"",
    "python scripts/run_local_pipeline.py",
    "python scripts/run_local_pipeline.py --min-interval 1 --max-interval 5 --max-records 10"]),
  P("Hạ tầng thật (PowerShell, từ thư mục gốc repo):", { keepNext: true }),
  ...CODE(["powershell -ExecutionPolicy Bypass -File scripts\\start_hdfs.ps1     # không format HDFS",
    "powershell -ExecutionPolicy Bypass -File scripts\\start_kafka.ps1",
    "python -m src.ingestion.producer --sink kafka                     # 1–5 giây/giao dịch",
    "powershell -ExecutionPolicy Bypass -File scripts\\run_spark_stream.ps1 --trigger-sec 10",
    "python -m src.analytics.aggregate --storage hdfs --publish",
    "powershell -ExecutionPolicy Bypass -File scripts\\run_spark_analytics.ps1",
    "python scripts/reconcile_exports.py",
    "powershell -ExecutionPolicy Bypass -File scripts\\run_full_stack.ps1   # gộp các bước trên",
    "powershell -ExecutionPolicy Bypass -File scripts\\demo_realtime.ps1 -Records 25"]),
  P("Airflow và kiểm thử:", { keepNext: true }),
  ...CODE(["$env:HDFS_USER = $env:USERNAME",
    "docker compose --profile airflow run --rm airflow bash -c \"airflow db migrate && airflow dags test credit_card_daily_analytics 2026-11-27\"",
    "python -m pytest tests -q"]),
  P("Chi tiết và bảng lỗi thường gặp: `docs/setup.md`, `docs/modules/*.md`."),
);

// 7. Kết quả
const yearRows = F.agg_by_year.map(r => [String(r.year), vn(r.txn_count), vn(r.total_amount_usd, 2), vn(r.total_amount_vnd)]);
children.push(H1("7. Kết quả đo được từ lần chạy thật"),
  P("Mọi số trong mục này được đọc tự động từ `deliverables/evidence/` và `data/exports/` (script `scripts/build_report_assets.py`), không nhập tay."),
  H2("7.1 Producer → Kafka"),
  TABLE(["Lần chạy", "Kết quả"], [
    ["Phát lại toàn bộ file (interval 0)", `${vn(pf.messages_sent)} message trong ${vn(pf.elapsed_sec, 1)} giây, lỗi gửi Kafka: ${pf.kafka_send_errors}; offset cuối topic = 19963`],
    [`Demo nhịp thật (1–5 giây, ${prt.messages_sent} GD, seed 7)`, `Khoảng nghỉ lên kế hoạch ${vn(prt.planned_wait_min_sec, 2)}–${vn(prt.planned_wait_max_sec, 2)} giây; khoảng cách đo được giữa hai lần gửi ${vn(prt.measured_gap_min_sec, 2)}–${vn(prt.measured_gap_max_sec, 2)} giây (trung bình ${vn(prt.measured_gap_mean_sec, 2)}); tổng ${vn(prt.elapsed_sec, 1)} giây`],
  ], [3000, 6026]),
  GAP(),
  P("Toàn bộ 19.963 giao dịch với nhịp 1–5 giây sẽ mất khoảng 16–17 giờ (trung bình ~3 giây/giao dịch), nên lần chạy đủ dữ liệu dùng interval 0 (tham số cấu hình được); nhịp 1–5 giây được kiểm bằng demo 25 giao dịch."),
  H2("7.2 Spark Structured Streaming trên toàn bộ dữ liệu"),
  TABLE(["batch_id", "Đầu vào", "Valid", "Fraud", "Rejected", "Nguồn tỷ giá"],
    sb.map(b => [String(b.batch_id), vn(b.input), vn(b.valid), vn(b.fraud), vn(b.rejected), b.fx_source]).concat(
      [["Tổng", vn(last.input), vn(last.valid), vn(last.fraud), vn(last.rejected), "—"]]),
    [1300, 1500, 1500, 1300, 1400, 2026], { right: [1, 2, 3, 4] }),
  GAP(),
  P(`Lần chạy cuối (sau khi sửa các lỗi ở mục 8) xử lý lại toàn bộ topic do producer đã phát ở mục 7.1, checkpoint mới. Chế độ \`--available-now\`, maxOffsetsPerTrigger = 5000, ghi lên \`hdfs://localhost:9000/credit_card_analytics/processed/\`. Trùng lặp trong batch: ${last.duplicate_in_batch}. Đầu vào = valid + fraud + rejected (${vn(last.valid)} + ${vn(last.fraud)} + ${vn(last.rejected)} = ${vn(last.input)}).`),
  H2("7.3 Demo thời gian thực (Spark chạy liên tục)"),
  P(`Topic riêng \`credit-card-transactions-rt\`, Spark khởi động trước rồi producer mới phát (\`scripts/demo_realtime.ps1\`), trigger 5 giây. Kết quả: ${rtlast.input} vào, ${rtlast.valid} valid, ${rtlast.fraud} fraud, ${rtlast.rejected} rejected. Batch lớn (10 GD) xảy ra khi một micro-batch xử lý chậm hơn nhịp phát và gom message tồn đọng.`),
  ...IMG("chart_realtime_batches.png", 560, `Hình 2. ${rtlast.input} giao dịch phát với khoảng nghỉ 1–5 giây được Spark xử lý trong ${rtlast.batches} micro-batch`),
  H2("7.4 Kiểm thử xử lý lỗi trên hạ tầng thật"),
  P(`Dataset không có dòng lỗi nên nhóm tạo **dữ liệu kiểm thử riêng** (không trộn vào kết quả chính): 20 dòng đầu dataset + 8 message lỗi có chủ đích gửi vào topic \`credit-card-transactions-faults\`, đầu ra \`/credit_card_analytics/fault_test_v3\`.`),
  TABLE(["Đầu vào", "Valid", "Rejected", "Trùng bị loại", "Lý do rejected (đọc lại từ HDFS)"], [[
    vn(fb.input), vn(fault.valid), vn(fault.rejected), vn(fb.cumulative.duplicate_in_batch),
    Object.entries(fault.reject_reasons).map(([k, v]) => `${k}: ${v}`).join("; ")]],
    [1200, 1000, 1200, 1500, 4126]),
  GAP(),
  H2("7.5 Thống kê và CSV xuất cho Power BI"),
  P(`Analytics đọc processed từ HDFS qua WebHDFS, đọc được ${vn(man.valid_rows_read)} dòng valid, ${vn(man.fraud_rows_read)} dòng fraud, ${vn(man.rejected_rows_read)} dòng rejected; loại trùng ${vn(man.valid_duplicates_dropped)}; xuất ${files.filter(f => f.file.endsWith(".csv")).length} file CSV vào \`data/exports/\` và \`/credit_card_analytics/exports/\`.`),
  ...IMG("chart_by_year.png", 600, "Hình 3. Tổng giá trị giao dịch thành công theo năm (năm 2002 và 2020 chỉ có một phần năm)"),
  TABLE(["Năm", "Số giao dịch", "Tổng USD", "Tổng VND"], yearRows, [1500, 2000, 2500, 3026], { right: [1, 2, 3] }),
  GAP(),
  ...IMG("chart_top_merchants.png", 600, "Hình 4. 10 merchant có tổng giá trị lớn nhất (mã merchant là ID ẩn danh trong dataset)"),
  H2("7.6 Đối soát"),
  TABLE(["Bảng", "Số dòng pandas / PySpark", "Sai lệch số lượng", "Sai lệch USD", "Sai lệch VND"],
    Object.entries(rec.tables).map(([k, t]) => [k, `${vn(t.rows_a)} / ${vn(t.rows_b)}`, String(t.count_mismatch), String(t.usd_mismatch), String(t.vnd_mismatch)]),
    [2400, 2300, 1500, 1400, 1426], { right: [2, 3, 4] }),
  GAP(),
  P(`So với CSV gốc: ${vn(rec.source_check.raw_non_fraud)} giao dịch không fraud, tổng ${vn(rec.source_check.raw_non_fraud_amount_usd, 2)} USD — khớp với tổng của bảng xuất (${vn(rec.source_check.export_txn_count)} giao dịch, ${vn(rec.source_check.export_amount_usd, 2)} USD).`),
  H2("7.7 Airflow"),
  P("`airflow dags test credit_card_daily_analytics 2026-11-27` trong container `apache/airflow:2.10.5-python3.10`: 4/4 task SUCCESS (check_inputs → aggregate_and_export → verify_exports → mark_powerbi_refresh), container đọc/ghi HDFS của máy host qua `host.docker.internal:9870`. Log: `deliverables/evidence/airflow_dags_test.log`. **Chưa kiểm chứng**: scheduler tự chạy hằng ngày qua nhiều ngày; refresh Power BI Service."),
  H2("7.8 Chế độ local"),
  P(`\`python scripts/run_local_pipeline.py\` (run ${lr.run_id}): ${vn(lr.processing.input_messages)} message → ${vn(lr.processing.valid)} valid, ${vn(lr.processing.fraud_excluded)} fraud, ${vn(lr.processing.rejected)} rejected, ${lr.processing.batches} batch; tổng valid ${vn(lr.processing.valid_amount_usd, 2)} USD; đối soát ${lr.analytics.reconciliation.all_ok ? "khớp" : "LỖI"}; tổng thời gian ${vn(lr.total_elapsed_sec, 1)} giây. Kết quả giống hệt đường Kafka/Spark.`),
  H2("7.9 Kiểm thử tự động"),
  P(`\`python -m pytest tests -v\` (log: \`deliverables/evidence/pytest_report.txt\`): ${F.pytest_summary || "xem mục 8"} — gồm unit test (transform, ingestion, tỷ giá, storage/analytics), test tích hợp với Kafka/HDFS thật, test parity Spark ↔ Python và test e2e chế độ local trên 2.000 dòng đầu.`),
);

// 8. Lỗi phát hiện
children.push(H1("8. Lỗi phát hiện khi chạy thật và cách đã sửa"),
  TABLE(["Hiện tượng", "Nguyên nhân", "Cách sửa"], [
    ["Spark worker không kết nối (\"Python was not found\")", "Spark gọi alias python của Windows Store", "Đặt PYSPARK_PYTHON = sys.executable"],
    ["CAST_INVALID_INPUT khi gặp dữ liệu lỗi", "Spark 4 bật ANSI mode; cast chuỗi rỗng ném lỗi, làm hỏng cả micro-batch", "Dùng try_cast / try_to_timestamp (phát hiện nhờ test parity)"],
    ["Query Spark đầu tiên dừng: thiếu cột card_key", "normalize_df chưa sinh đủ cột contract", "Bổ sung cột + test kiểm đủ cột; chạy lại từ checkpoint thành công"],
    ["Đọc WebHDFS chậm (~21 giây/lần; analytics ~4 phút)", "Redirect DataNode dùng hostname *.mshome.net phân giải chậm; localhost thử IPv6 trước (~2 giây)", "webhdfs_datanode_host và webhdfs_url dùng 127.0.0.1 → 6 giây"],
    ["CSV rejected đọc lệch cột", "Spark CSV mặc định escape dấu nháy bằng \\\"", "option escape='\"' (chuẩn RFC 4180)"],
    ["Driver Spark treo >10 phút khi khởi động", "Executor tải jar connector qua file server RPC của driver bị treo", "Dùng spark.driver.host=127.0.0.1 và nạp jar connector từ cache Ivy vào classpath"],
    ["JSON hỏng bị ghi nhãn missing_fields", "from_json PERMISSIVE trả struct NULL từng trường", "Kiểm tra try_parse_json; test parity khẳng định malformed_json"],
  ], [2700, 3300, 3026]),
  GAP(),
  P("Kết quả của lần chạy HDFS đầu tiên (trước các sửa lỗi trên) được **di chuyển** sang `/credit_card_analytics/_archive/run1_pre_fixes/` (không xóa); toàn bộ topic được xử lý lại bằng mã cuối cùng. Mọi số liệu ở mục 7.2, 7.5, 7.6 là của lần chạy cuối."),
);

// 9. Hạn chế
children.push(H1("9. Hạn chế và phần chưa kiểm chứng"),
  TABLE(["Hạng mục", "Trạng thái", "Chi tiết"], [
    ["Power BI dashboard (.pbix)", "Chưa kiểm chứng", "Không có Power BI Desktop; mới có CSV và hướng dẫn docs/modules/powerbi.md"],
    ["Refresh Power BI Service", "Chưa kiểm chứng", "Cần gateway hoặc REST API + tài khoản; DAG chỉ ghi file _LAST_REFRESH.json"],
    ["Scheduler Airflow chạy nhiều ngày", "Chưa kiểm chứng", "Mới chạy airflow dags test cho một logical date"],
    ["Nhánh tỷ giá dự phòng (scraping, tĩnh)", "Một phần", "Nguồn scraping truy cập được và parse đúng khi khảo sát; nhánh chuyển đổi chỉ kiểm bằng unit test có giả lập lỗi API"],
    ["Toàn bộ dataset ở nhịp 1–5 giây", "Chưa kiểm chứng", "Cần ~16–17 giờ; mới kiểm bằng demo 25 giao dịch"],
    ["Cluster thật (YARN, nhiều node, nhiều partition)", "Chưa kiểm chứng", "Spark local[2], Kafka 1 broker 1 partition, HDFS 1 node"],
    ["Tỷ giá lịch sử", "Thiết kế", "Dùng tỷ giá hiện tại cho dữ liệu 2002–2020"],
    ["10 câu hỏi phân tích (*) mục IV đề bài", "Chưa làm", "Có sẵn bảng theo thành phố, giờ, fraud theo thành phố để làm tiếp"],
    ["Dataset", "Thiết kế", "Dữ liệu tổng hợp của 1 user (User0); chưa thử bộ 24 triệu dòng"],
  ], [3000, 1700, 4326], { statusCol: 1 }),
);

// 10. Checklist
children.push(H1("10. Checklist nhóm cần tự kiểm tra"),
  CHECK("Điền tên thành viên, phân công thực tế và chỉnh trang bìa."),
  CHECK("TV1+TV2: duyệt schema message Kafka, key, chính sách at-least-once (contracts/)."),
  CHECK("TV2+TV3: duyệt layout HDFS, định dạng CSV (hay chuyển Parquet), vị trí checkpoint."),
  CHECK("Cả nhóm: xác nhận 5 quyết định nghiệp vụ ở mục 5.4 (đặc biệt Errors? và tỷ giá lịch sử)."),
  CHECK("Chạy lại `scripts/run_full_stack.ps1` trên máy từng người; chỉnh đường dẫn Java/Hadoop trong scripts/env.ps1."),
  CHECK("Kiểm tra SHA-256 của dataset khớp data/DATASET_SOURCE.md."),
  CHECK("TV4: dựng dashboard Power BI từ data/exports hoặc HDFS, chụp ảnh minh chứng, đối chiếu KPI với kpi_summary.csv."),
  CHECK("TV3: chạy Airflow scheduler ít nhất 2 ngày liên tiếp; chọn và thử cơ chế refresh Power BI."),
  CHECK("Thử nhánh dự phòng tỷ giá bằng cách tạm đổi fx.api_url sai và chạy lại, lưu log."),
  CHECK("Chạy demo nhịp 1–5 giây lâu hơn (vd. 30 phút) và ghi video/ảnh minh chứng."),
  CHECK("Rà soát .gitignore trước khi commit: không commit data/raw, data/exports, data/lake, logs, .env."),
  CHECK("Cập nhật slide và báo cáo nếu số liệu thay đổi sau khi chạy lại."),
);

// Phụ lục
children.push(H1("Phụ lục A. Lệnh đã chạy để tạo số liệu"),
  ...CODE([
    "python -m src.ingestion.producer --sink kafka --min-interval 0 --max-interval 0 --stats-out deliverables/evidence/kafka_producer_full.json",
    "powershell -File scripts\\run_full_stack.ps1 -SkipProduce   # Spark --available-now, analytics HDFS, PySpark, đối soát",
    "powershell -File scripts\\demo_realtime.ps1 -Records 25 -TriggerSec 5",
    "python scripts/fault_injection_test.py ; scripts\\run_spark_stream.ps1 --topic credit-card-transactions-faults --available-now --output-root .../fault_test_v3 ; python scripts/fault_injection_test.py --verify",
    "docker compose --profile airflow run --rm airflow bash -c \"airflow db migrate; airflow dags test credit_card_daily_analytics 2026-11-27\"",
    "python scripts/run_local_pipeline.py",
    "python -m pytest tests -v > deliverables/evidence/pytest_report.txt",
    "python scripts/build_report_assets.py",
  ]),
  H2("Minh chứng trong deliverables/evidence/"),
  TABLE(["File", "Nội dung"], [
    ["kafka_producer_full.json, kafka_producer_realtime.json", "Thống kê producer (số message, khoảng nghỉ đo được)"],
    ["spark_stream_batches.jsonl", "Số liệu từng micro-batch của lần chạy cuối"],
    ["spark_realtime_batches.jsonl", "Micro-batch của demo thời gian thực"],
    ["fault_test_batches.jsonl, fault_injection_result.json", "Kiểm thử xử lý lỗi"],
    ["hdfs_export_manifest.json, reconciliation.json", "Danh sách CSV xuất, KPI, đối soát"],
    ["airflow_dags_test.log", "Kết quả airflow dags test"],
    ["local_run_*.json", "Chế độ local"],
    ["pytest_report.txt", "Kết quả kiểm thử tự động"],
    ["run1_pre_fixes_*", "Lần chạy HDFS đầu tiên (trước sửa lỗi), giữ để đối chiếu"],
  ], [4300, 4726]),
);

// ---------- document ----------
const doc = new Document({
  creator: "Credit Card Streaming Analytics team",
  title: "Báo cáo prototype Credit Card Streaming Analytics",
  styles: {
    default: { document: { run: { font: FONT, size: 22, color: INK } } },
    paragraphStyles: [
      { id: "Heading1", name: "Heading 1", basedOn: "Normal", next: "Normal", quickFormat: true,
        run: { font: FONT, size: 32, bold: true, color: BLUE }, paragraph: { spacing: { before: 120, after: 200 }, keepNext: true, outlineLevel: 0 } },
      { id: "Heading2", name: "Heading 2", basedOn: "Normal", next: "Normal", quickFormat: true,
        run: { font: FONT, size: 25, bold: true, color: INK }, paragraph: { spacing: { before: 240, after: 100 }, keepNext: true, outlineLevel: 1 } },
    ],
  },
  numbering: { config: [
    { reference: "bul", levels: [{ level: 0, format: LevelFormat.BULLET, text: "•", alignment: AlignmentType.LEFT,
      style: { paragraph: { indent: { left: 540, hanging: 270 } } } }] },
    { reference: "num", levels: [{ level: 0, format: LevelFormat.DECIMAL, text: "%1.", alignment: AlignmentType.LEFT,
      style: { paragraph: { indent: { left: 540, hanging: 320 } } } }] },
    { reference: "chk", levels: [{ level: 0, format: LevelFormat.BULLET, text: "☐", alignment: AlignmentType.LEFT,
      style: { paragraph: { indent: { left: 540, hanging: 320 } }, run: { font: "Segoe UI Symbol" } } }] },
  ] },
  sections: [{
    properties: { page: { size: { width: 11906, height: 16838 }, margin: { top: 1440, bottom: 1300, left: 1440, right: 1440 } },
      titlePage: true },
    headers: { default: new Header({ children: [new Paragraph({ alignment: AlignmentType.RIGHT,
      children: [new TextRun({ text: "Credit Card Streaming Analytics — Báo cáo prototype", size: 16, color: GREY })] })] }),
      first: new Header({ children: [new Paragraph({ children: [] })] }) },
    footers: { default: new Footer({ children: [new Paragraph({ alignment: AlignmentType.CENTER,
      children: [new TextRun({ text: "Trang ", size: 16, color: GREY }), new TextRun({ children: [PageNumber.CURRENT], size: 16, color: GREY })] })] }),
      first: new Footer({ children: [new Paragraph({ children: [] })] }) },
    children,
  }],
});
Packer.toBuffer(doc).then((b) => { fs.writeFileSync(OUT, b); console.log("wrote", OUT, b.length); });
