// Sinh báo cáo DOCX phần Kafka & tích hợp (TV1) từ minh chứng thật — chạy: node build_kafka_report.js <repoRoot>
// Số liệu đọc từ deliverables/evidence/kafka_local/*.json (Kafka trên máy, 12/12/2026) và
// deliverables/evidence/*.json(l) (lần chạy end-to-end 27/11/2026 trên Kafka Docker).
const fs = require("fs");
const path = require("path");
const {
  Document, Packer, Paragraph, TextRun, Table, TableRow, TableCell, ImageRun, AlignmentType, HeadingLevel,
  LevelFormat, BorderStyle, WidthType, ShadingType, Header, Footer, PageNumber, TableOfContents,
} = require("docx");

const ROOT = process.argv[2] || path.resolve(__dirname, "..", "..");
const EV = path.join(ROOT, "deliverables", "evidence");
const KL = path.join(EV, "kafka_local");
const ASSETS = path.join(ROOT, "deliverables", "report", "assets");
const OUT = path.join(ROOT, "deliverables", "report", "Bao_cao_Kafka_TV1_Vo_Ngoc_Tien.docx");
const J = (p) => JSON.parse(fs.readFileSync(p, "utf8"));
const JL = (p) => fs.readFileSync(p, "utf8").trim().split(/\r?\n/).map((l) => JSON.parse(l));

// ---------- evidence ----------
const s20 = J(path.join(KL, "sample20_test.json"));
const full = J(path.join(KL, "producer_full_replay.json"));
const offsets = fs.readFileSync(path.join(KL, "full_replay_offsets.txt"), "utf8").trim();
const pytestTxt = fs.readFileSync(path.join(KL, "pytest_kafka.txt"), "utf8");
const pytestSummary = (pytestTxt.match(/=+ (\d+ passed[^=]*?) =+/) || [, "?"])[1].trim();
const pm = pytestSummary.match(/(\d+) passed(?:, (\d+) warnings?)?(?:.* in ([\d.]+)s)?/) || [];
const pytestVn = `${pm[1]} test đạt, 0 lỗi${pm[2] ? `, ${pm[2]} cảnh báo` : ""}${pm[3] ? ` (${String(Number(pm[3]).toFixed(1)).replace(".", ",")} giây)` : ""}`;
const sparkFull = JL(path.join(EV, "spark_stream_batches.jsonl"));
const sparkFullLast = sparkFull[sparkFull.length - 1].cumulative;
const sparkRt = JL(path.join(EV, "spark_realtime_batches.jsonl"));
const sparkRtLast = sparkRt[sparkRt.length - 1].cumulative;
const prodRtOld = J(path.join(EV, "kafka_producer_realtime.json"));
const rec = J(path.join(EV, "reconciliation.json"));

// ---------- helpers (cùng phong cách scripts/report/build_report.js) ----------
const FONT = "Arial";
const BLUE = "1F5FAD", INK = "191919", GREY = "666666", LIGHT = "EAF2FC", OKBG = "E6F4EA", OKINK = "1E6B34",
  WARNBG = "FFF4E0", WARNINK = "8A5300", NOBG = "F3F3F3";
const vn = (n, d = 0) => Number(n).toLocaleString("en-US", { minimumFractionDigits: d, maximumFractionDigits: d })
  .replace(/,/g, "X").replace(/\./g, ",").replace(/X/g, ".");
const CW = 9026; // A4, lề 1"

function runs(text, opts = {}) {
  const parts = [];
  const re = /(\*\*[^*]+\*\*|`[^`]+`)/g;
  let last = 0, m;
  while ((m = re.exec(text))) {
    if (m.index > last) parts.push(new TextRun({ text: text.slice(last, m.index), ...opts }));
    const t = m[0];
    if (t.startsWith("**")) parts.push(new TextRun({ text: t.slice(2, -2), bold: true, ...opts }));
    else parts.push(new TextRun({ text: t.slice(1, -1), font: "Consolas", ...opts, size: (opts.size || 22) - 2 }));
    last = m.index + t.length;
  }
  if (last < text.length) parts.push(new TextRun({ text: text.slice(last), ...opts }));
  return parts;
}
const P = (text, o = {}) => new Paragraph({ children: runs(text, o.run || {}), spacing: { after: 120, line: 276 },
  alignment: o.align ?? AlignmentType.JUSTIFIED, keepNext: o.keepNext });
const H1 = (t, brk = true) => new Paragraph({ heading: HeadingLevel.HEADING_1, children: [new TextRun(t)], pageBreakBefore: brk });
const H2 = (t) => new Paragraph({ heading: HeadingLevel.HEADING_2, children: [new TextRun(t)] });
const BUL = (t) => new Paragraph({ numbering: { reference: "bul", level: 0 }, children: runs(t), spacing: { after: 60, line: 264 } });
const NUM_REFS = [];
const NUMS = (items) => { const ref = `num${NUM_REFS.length}`; NUM_REFS.push(ref);
  return items.map((t) => new Paragraph({ numbering: { reference: ref, level: 0 }, children: runs(t), spacing: { after: 60, line: 264 } })); };
const CODE = (lines) => lines.map((l, i) => new Paragraph({
  children: [new TextRun({ text: l || " ", font: "Consolas", size: 17, color: "222222" })],
  shading: { type: ShadingType.CLEAR, fill: "F5F5F5", color: "auto" },
  spacing: { before: i === 0 ? 60 : 0, after: i === lines.length - 1 ? 140 : 0, line: 240 },
  indent: { left: 120, right: 120 }, keepLines: true, keepNext: i < lines.length - 1,
}));
const CAPTION = (t) => new Paragraph({ children: [new TextRun({ text: t, italics: true, size: 18, color: GREY })],
  alignment: AlignmentType.CENTER, spacing: { before: 60, after: 200 } });
function IMG(file, widthPx, caption) {
  const buf = fs.readFileSync(path.join(ASSETS, file));
  const w = buf.readUInt32BE(16), h = buf.readUInt32BE(20);
  return [new Paragraph({ children: [new ImageRun({ type: "png", data: buf,
    transformation: { width: widthPx, height: Math.round(widthPx * h / w) },
    altText: { title: caption, description: caption, name: file } })], alignment: AlignmentType.CENTER,
    keepNext: true, spacing: { before: 120, after: 0 } }), CAPTION(caption)];
}
const border = { style: BorderStyle.SINGLE, size: 4, color: "C9D3E0" };
const borders = { top: border, bottom: border, left: border, right: border };
function TABLE(headers, rows, widths, o = {}) {
  const total = widths.reduce((a, b) => a + b, 0);
  const size = o.size || 19;
  const mk = (txt, i, head, fill) => new TableCell({
    borders, width: { size: widths[i], type: WidthType.DXA },
    shading: { type: ShadingType.CLEAR, fill: head ? BLUE : (fill || "FFFFFF"), color: "auto" },
    margins: { top: 50, bottom: 50, left: 90, right: 90 },
    children: [new Paragraph({ children: runs(String(txt), head ? { bold: true, color: "FFFFFF", size } : { size }),
      alignment: (!head && o.right && o.right.includes(i)) ? AlignmentType.RIGHT : AlignmentType.LEFT,
      spacing: { after: 0, line: 252 } })],
  });
  return new Table({
    width: { size: total, type: WidthType.DXA }, columnWidths: widths,
    rows: [new TableRow({ tableHeader: true, cantSplit: true, children: headers.map((h, i) => mk(h, i, true)) }),
      ...rows.map((r, ri) => new TableRow({ cantSplit: true, children: r.map((c, i) => {
        let fill = ri % 2 ? "F7F9FC" : "FFFFFF";
        if (o.statusCol === i) fill = /^(Hoàn thành|Đạt)/.test(c) ? OKBG : /^Một phần/.test(c) ? WARNBG : /^Chưa/.test(c) ? NOBG : fill;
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
// Khung chờ ảnh chụp màn hình: thành viên tự chụp trên máy rồi chèn vào.
let figNo = 1;
function SHOT(desc, how) {
  const n = figNo++;
  const dash = { style: BorderStyle.DASHED, size: 8, color: "9AA9BD" };
  return [new Table({ width: { size: CW, type: WidthType.DXA }, columnWidths: [CW], rows: [new TableRow({ cantSplit: true,
    children: [new TableCell({ width: { size: CW, type: WidthType.DXA }, borders: { top: dash, bottom: dash, left: dash, right: dash },
      shading: { type: ShadingType.CLEAR, fill: "FAFBFD", color: "auto" }, margins: { top: 260, bottom: 260, left: 200, right: 200 },
      children: [new Paragraph({ alignment: AlignmentType.CENTER, children: [new TextRun({ text: `[CHÈN ẢNH CHỤP MÀN HÌNH — Hình ${n}]`, bold: true, color: GREY, size: 20 })], spacing: { after: 80 } }),
        new Paragraph({ alignment: AlignmentType.CENTER, children: runs(`Cách chụp: ${how}`, { size: 18, color: GREY }) })] })] })] }),
    CAPTION(`Hình ${n}. ${desc}`)];
}
const IMGN = (file, w, desc) => IMG(file, w, `Hình ${figNo++}. ${desc}`);

// ---------- nội dung ----------
const C = [];
const today = "12/12/2026";

// Bìa
C.push(
  new Paragraph({ children: [], spacing: { before: 1500 } }),
  new Paragraph({ children: [new TextRun({ text: "CSC17106 — XỬ LÝ PHÂN TÍCH DỮ LIỆU TRỰC TUYẾN", bold: true, color: GREY, size: 22 })] }),
  new Paragraph({ children: [new TextRun({ text: "Đồ án HD10 — Hệ thống phân tích giao dịch thẻ tín dụng", color: GREY, size: 22 })], spacing: { after: 400 } }),
  new Paragraph({ children: [new TextRun({ text: "Báo cáo phân hệ Kafka & tích hợp", bold: true, size: 52, color: BLUE })], spacing: { after: 120 } }),
  new Paragraph({ children: [new TextRun({ text: "Cài đặt Kafka trên Windows, Producer phát giao dịch từ CSV, kiểm thử và bàn giao cho Spark Streaming", size: 26, color: INK })],
    spacing: { after: 600 }, border: { bottom: { style: BorderStyle.SINGLE, size: 12, color: BLUE, space: 12 } } }),
  TABLE(["Mục", "Thông tin"], [
    ["Người thực hiện", "Võ Ngọc Tiến — TV1, phụ trách phân hệ Kafka & tích hợp"],
    ["Task được giao", "K01–K06 (sheet 02_Phan cong), checklist T01 và N01"],
    ["Phối hợp", "TV2 (Quy) — Spark Streaming đọc topic; TV4 (Quỳnh) — tổng hợp báo cáo chung"],
    ["Môi trường", "Windows 11; Apache Kafka 4.3.1 (Scala 2.13) cài tại C:\\Kafka; JDK 17; Python 3.10, kafka-python 3.0.8"],
    ["Ngày chạy minh chứng", `${today} (Kafka trên máy); 27/11/2026 (end-to-end trên Kafka Docker)`],
  ], [2400, 6626]),
  GAP(),
  CALLOUT("Cách đọc trạng thái", [
    "**Hoàn thành / Đạt** = đã chạy thật, có số liệu trong `deliverables/evidence/kafka_local/` (Kafka trên máy) hoặc `deliverables/evidence/`.",
    "**Một phần** = phần Kafka đã kiểm chứng; phần còn lại phụ thuộc phân hệ khác hoặc mới chạy trên Kafka Docker — ghi rõ ở từng mục.",
    "Các khung **[CHÈN ẢNH CHỤP MÀN HÌNH]** là chỗ để chèn ảnh tự chụp trên máy theo hướng dẫn trong khung.",
  ]),
);

// Mục lục
C.push(new Paragraph({ pageBreakBefore: true, children: [new TextRun({ text: "Mục lục", bold: true, size: 32, color: BLUE })], spacing: { after: 200 } }),
  new TableOfContents("Mục lục", { hyperlink: true, headingStyleRange: "1-2" }));

// 1. Vai trò và phạm vi
C.push(H1("1. Vai trò và phạm vi"),
  P("Đề bài yêu cầu: “Sử dụng Kafka để đọc dữ liệu csv từng dòng và gửi thông tin này đến topic định nghĩa trước theo chu kì thời gian ngẫu nhiên trong phạm vi từ 1s đến 5s”. Kafka là cửa vào của toàn bộ pipeline: mỗi dòng CSV mô phỏng một lần quẹt thẻ tại máy POS, được gửi thành một message vào topic `credit-card-transactions`; Spark Structured Streaming (TV2) đọc topic này để lọc fraud, chuẩn hóa và quy đổi VNĐ, sau đó ghi xuống HDFS (TV3) cho Power BI (TV4)."),
  ...IMGN("architecture.png", 520, "Kiến trúc pipeline; phân hệ Kafka gồm CSV → Producer → topic Kafka → bàn giao cho Spark"),
  P("Bảng dưới tóm tắt các task được giao trong file phân công và trạng thái thực tế tại ngày báo cáo:", { keepNext: true }),
  TABLE(["Task", "Nội dung", "Sản phẩm bàn giao", "Trạng thái"], [
    ["K01", "Repository và môi trường chung", "Repo, README, `docker-compose.yml`, `scripts/start_kafka.ps1` (Docker), `scripts/start_kafka_local.ps1` (Kafka trên máy)", "Hoàn thành"],
    ["K02", "Kiểm tra CSV và schema message", "`contracts/DATA_CONTRACT.md`, `contracts/kafka_message.schema.json`, `data/samples/sample_20.csv`", "Hoàn thành (chờ nhóm xác nhận contract)"],
    ["K03", "Kafka Producer", "`src/ingestion/csv_reader.py`, `src/ingestion/producer.py`", `Hoàn thành — nhận ${s20.received}/${s20.expected} message`],
    ["K04", "Kiểm thử và bàn giao Kafka → Spark", "Biên bản kiểm thử (mục 5), `scripts/kafka_sample_test.py`", "Một phần — Kafka đạt; Spark đã parse được trên Kafka Docker (27/11)"],
    ["K05", "Tích hợp và hướng dẫn demo tổng thể", "`docs/setup.md`, `scripts/run_full_stack.ps1`, mục 6", "Một phần — end-to-end đạt trên Kafka Docker (27/11)"],
    ["K06", "Kiểm thử chạy lại, hỗ trợ video", "Checklist tích hợp (mục 6.3)", "Một phần — chưa diễn tập lại trên Kafka trên máy"],
    ["T01", "Kafka gửi CSV mỗi 1–5 giây", "`deliverables/evidence/kafka_local/sample20_test.json`", s20.passed ? "Đạt" : "Chưa đạt"],
  ], [600, 2000, 4026, 2400], { statusCol: 3 }),
);

// 2. Cài đặt Kafka
C.push(H1("2. Cài đặt và cấu hình Kafka trên Windows (K01)"),
  P("Kafka được cài theo hướng dẫn thực hành Lab 3 (“Kafka cơ bản”) của môn học, dùng bản Kafka cài trực tiếp trên máy thay cho container Docker. Repo vẫn giữ `docker-compose.yml` làm phương án dự phòng cho thành viên không cài được Kafka."),
  H2("2.1 Các bước cài đặt"),
  TABLE(["Bước", "Hướng dẫn Lab 3", "Thực hiện trên máy"], [
    ["1", "Cài JDK", "JDK 17 (Eclipse Adoptium), biến `JAVA_HOME`. Kafka 4.x bắt buộc Java 17 trở lên"],
    ["2", "Tải Apache Kafka bản mới nhất", "`kafka_2.13-4.3.1` (Kafka 4.3.1, Scala 2.13)"],
    ["3", "Giải nén, ví dụ vào `C:\\kafka`", "`C:\\Kafka\\kafka_2.13-4.3.1` (gọi là KAFKA_HOME)"],
    ["4", "Cấu hình `config\\server.properties`", "Giữ cổng 9092, `log.retention.hours=168`; chế độ KRaft (mục 2.2)"],
    ["5", "Khởi động ZooKeeper", "**Không áp dụng**: Kafka 4.0 trở đi đã bỏ ZooKeeper, thư mục `bin\\windows` không còn `zookeeper-server-start.bat`. Thay bằng một lần format storage KRaft"],
    ["6", "`kafka-server-start.bat config\\server.properties`", "Chạy qua `scripts\\start_kafka_local.ps1` (mục 2.4)"],
    ["—", "`kafka-topics.bat --create ... --replication-factor 1 --partitions 1`", "Tạo topic `credit-card-transactions`, 1 partition, replication factor 1"],
  ], [600, 3400, 5026]),
  H2("2.2 Chế độ KRaft thay cho ZooKeeper"),
  P("Ở Kafka 4.x, chính broker đảm nhận vai trò controller quản lý metadata cụm (KRaft — Kafka Raft). Một node vừa là broker vừa là controller là đủ cho môi trường học tập. Các dòng cấu hình liên quan trong `server.properties`:"),
  ...CODE([
    "process.roles=broker,controller          # node vừa là broker vừa là controller",
    "node.id=1",
    "controller.quorum.bootstrap.servers=localhost:9093",
    "listeners=PLAINTEXT://:9092,CONTROLLER://:9093",
    "advertised.listeners=PLAINTEXT://localhost:9092,CONTROLLER://localhost:9093",
    "controller.listener.names=CONTROLLER",
    "log.dirs=C:/Kafka/kafka_2.13-4.3.1/logs",
    "num.partitions=1",
    "log.retention.hours=168",
  ]),
  P("Trước lần khởi động đầu tiên, thư mục log phải được format một lần (đã làm từ Lab 3 trên máy này; script tự làm nếu chưa có `meta.properties`):"),
  ...CODE([
    "bin\\windows\\kafka-storage.bat random-uuid",
    "bin\\windows\\kafka-storage.bat format --standalone -t <cluster-id> -c config\\server.properties",
  ]),
  H2("2.3 Lỗi gặp phải khi chạy Kafka trên Windows và cách xử lý"),
  P("Quá trình đưa Kafka vào dự án gặp năm lỗi đặc thù của Windows. Mỗi lỗi được xác định nguyên nhân từ log trước khi sửa:"),
  TABLE(["#", "Hiện tượng", "Nguyên nhân", "Cách xử lý"], [
    ["1", "`kafka-server-start.bat` báo hàng loạt lỗi `'ons' is not recognized...`, broker không chạy", "Các file `.bat` có ký tự xuống dòng kiểu Unix (LF); `cmd.exe` đọc sai từng dòng", "Chuyển 36 file trong `bin\\windows` sang CRLF (bản gốc lưu ở `bin\\windows_backup_LF`)"],
    ["2", "`ERROR Reconfiguration failed: No configuration found`, cửa sổ broker không có log", "Đường dẫn file log4j2 mặc định ghép bằng dấu `\\`, log4j không đọc được", "Script đặt `KAFKA_LOG4J_OPTS=-Dlog4j2.configurationFile=file:///C:/.../log4j2.yaml`"],
    ["3", "Mở cửa sổ broker nhưng không có tiến trình Java", "`cmd /k` bỏ cặp dấu ngoặc kép ngoài cùng khi lệnh có nhiều cặp `\"...\"`", "Đặt thư mục làm việc = KAFKA_HOME và gọi bằng đường dẫn tương đối"],
    ["4", "Broker tự tắt khoảng 20 giây sau khi khởi động: `Shutdown broker because all log dirs ... have failed`", "Tác vụ dọn dữ liệu quá hạn (168 giờ) xóa segment của topic Lab 3 cũ; Windows không cho đổi tên/xóa file đang mở (lỗi đã biết KAFKA-1194)", "Khởi động với `--override log.retention.ms=-1` (chỉ cho phiên chạy, không sửa `server.properties`)"],
    ["5", "Broker tự tắt sau khi xóa topic; lần khởi động sau báo `AccessDeniedException ... -stray`", "Cùng nguyên nhân KAFKA-1194: xóa topic cần đổi tên thư mục segment", "Không xóa topic khi chạy trên Windows (test tích hợp và script kiểm thử giữ lại topic tạm); thư mục topic đã xóa dở được dọn tay khi broker dừng"],
  ], [400, 2500, 3000, 3126], { size: 18 }),
  GAP(),
  CALLOUT("Lưu ý khi vấn đáp", [
    "Lỗi 4 và 5 là giới hạn đã biết của Kafka trên Windows, không phải lỗi của mã nguồn dự án. Trên Linux/Docker, retention và xóa topic hoạt động bình thường.",
    "Tắt retention chỉ phù hợp môi trường học tập (dữ liệu nhỏ); môi trường thật nên chạy Kafka trên Linux.",
  ], "warn"),
  H2("2.4 Script khởi động start_kafka_local.ps1"),
  P("Script gom toàn bộ các bước trên thành một lệnh, thay cho `scripts/start_kafka.ps1` (bản Docker):"),
  ...NUMS([
    "Xác định `KAFKA_HOME` (mặc định `C:\\Kafka\\kafka_2.13-4.3.1`) và JDK 17 (`KAFKA_JAVA_HOME` hoặc `JAVA_HOME`).",
    "Kiểm tra cổng 9092 bằng kết nối TCP — không dùng mã thoát của `kafka-topics.bat` vì lệnh này trả về 0 ngay cả khi không có broker.",
    "Nếu chưa format storage thì chạy `kafka-storage.bat format`.",
    "Mở broker trong cửa sổ riêng tên “Kafka broker” (đóng cửa sổ = dừng Kafka), chờ tối đa 120 giây đến khi cổng 9092 mở.",
    "Tạo topic `credit-card-transactions` nếu chưa có (`--if-not-exists`) và in mô tả topic.",
  ]),
  ...CODE([
    "powershell -ExecutionPolicy Bypass -File scripts\\start_kafka_local.ps1",
    "# Kết quả (rút gọn):",
    "Topic: credit-card-transactions  PartitionCount: 1  ReplicationFactor: 1",
    "    Partition: 0  Leader: 1  Replicas: 1  Isr: 1",
  ]),
  ...SHOT("Cửa sổ “Kafka broker” sau khi khởi động thành công", "chạy `scripts\\start_kafka_local.ps1`, chụp cửa sổ Kafka broker có dòng `Kafka Server started` và cửa sổ PowerShell có kết quả mô tả topic."),
);

// 3. Dữ liệu nguồn và schema
C.push(H1("3. Dữ liệu nguồn và schema message (K02)", false),
  H2("3.1 Khảo sát file CSV"),
  P("File `data/raw/User0_credit_card_transactions.csv` (bộ dữ liệu giao dịch thẻ tổng hợp của IBM, người dùng User0) có **19.963 dòng dữ liệu, 15 cột**, khớp cấu trúc trong đề bài: `User, Card, Year, Month, Day, Time, Amount, Use Chip, Merchant Name, Merchant City, Merchant State, Zip, MCC, Errors?, Is Fraud?`. Kết quả khảo sát toàn bộ file:"),
  TABLE(["Đặc điểm", "Số dòng", "Ảnh hưởng tới thiết kế"], [
    ["`Is Fraud? = Yes`", "27", "Producer vẫn gửi; Spark (TV2) tách riêng, không tính vào giao dịch thành công"],
    ["`Amount` âm (vd. `$-473.00`) — hoàn tiền/đảo giao dịch", "650", "Giữ nguyên chuỗi gốc có ký hiệu `$`; xử lý ở Spark"],
    ["`Merchant City = ONLINE` (State rỗng)", "1.317", "State/Zip có thể rỗng — không coi là lỗi"],
    ["`Zip` rỗng; Zip dạng số thực (`91750.0`)", "1.647", "Giữ chuỗi; Spark bỏ `.0` và đệm 5 chữ số"],
    ["`Errors?` khác rỗng (Insufficient Balance 469, Technical Glitch 46, Bad PIN 42, …)", "574", "Không mặc định là fraud; chỉ gắn cờ `has_error`"],
    ["`Time` chỉ có giờ:phút (`HH:MM`)", "19.963", "Spark thêm `:00` để ra định dạng `hh:mm:ss` theo đề"],
    ["Năm giao dịch", "2002–2020", "5 thẻ (Card 0–4), `Merchant Name` là mã số đã ẩn danh"],
  ], [3900, 1100, 4026], { right: [1] }),
  H2("3.2 Định dạng message Kafka"),
  P("Mỗi dòng CSV thành **một message JSON UTF-8**, khóa (key) là `txn_id`. Producer **không lọc, không biến đổi giá trị** (giữ nguyên dạng chuỗi như CSV) để tách bạch trách nhiệm: mọi kiểm tra và chuẩn hóa thuộc về Spark. Schema đầy đủ nằm trong `contracts/kafka_message.schema.json`; ví dụ message thật đọc lại từ topic:"),
  ...CODE([
    "{",
    "  \"schema_version\": \"1.0.0\", \"source_row\": 1, \"txn_id\": \"U0-C0-R000001\",",
    "  \"user\": \"0\", \"card\": \"0\", \"year\": \"2002\", \"month\": \"9\", \"day\": \"1\", \"time\": \"06:21\",",
    "  \"amount\": \"$134.09\", \"use_chip\": \"Swipe Transaction\", \"merchant_name\": \"3527213246127876953\",",
    "  \"merchant_city\": \"La Verne\", \"merchant_state\": \"CA\", \"zip\": \"91750.0\", \"mcc\": \"5300\",",
    "  \"errors\": \"\", \"is_fraud\": \"No\", \"produced_at\": \"2026-12-12T06:20:17.624+00:00\"",
    "}",
  ]),
  TABLE(["Quyết định thiết kế", "Lý do"], [
    ["`txn_id = U<user>-C<card>-R<số dòng 6 chữ số>`", "Khóa xác định: phát lại cùng file cho cùng khóa → Spark và bước thống kê khử trùng được, không đếm đôi"],
    ["Tên trường dạng snake_case (`merchant_city`, `is_fraud`, …)", "Tránh dấu cách và dấu `?` trong tên cột (`Is Fraud?`) khi parse ở Spark"],
    ["Thêm `schema_version`, `source_row`, `produced_at`", "Theo dõi phiên bản contract, truy vết về dòng CSV, đo độ trễ"],
    ["Header CSV thiếu cột → dừng ngay (`SourceSchemaError`)", "Phát hiện sai file nguồn trước khi gửi bất kỳ message nào"],
    ["Dòng thừa cột → gắn `_extra_fields`", "Không âm thầm bỏ dữ liệu; Spark đưa vào nhánh `rejected`"],
  ], [3800, 5226]),
  H2("3.3 Bộ dữ liệu mẫu sample_20.csv"),
  P("`data/samples/sample_20.csv` gồm header và 20 dòng dữ liệu đầu tiên của file gốc (giữ nguyên định dạng), dùng cho biên bản kiểm thử ở mục 5 và để TV2 thử Spark mà không cần phát toàn bộ file. Bộ mẫu có ba thành phố (La Verne, Monterey Park, Mira Loma) và một giao dịch trực tuyến `ONLINE` (dòng 12)."),
);

// 4. Producer
C.push(H1("4. Thiết kế và cài đặt Producer (K03)", false),
  P("Producer gồm hai module trong `src/ingestion/`. Thư viện client là `kafka-python` (khai báo trong `requirements.txt`); hướng dẫn Lab 3 dùng `confluent-kafka` — cả hai đều nói chuyện với broker qua cùng giao thức Kafka nên topic và message không phụ thuộc thư viện."),
  TABLE(["Module", "Vai trò"], [
    ["`csv_reader.py`", "Đọc CSV bằng `csv.DictReader` từng dòng (không nạp cả file vào bộ nhớ), kiểm tra header, ánh xạ 15 cột sang trường message, sinh `txn_id` và `produced_at`"],
    ["`producer.py`", "`KafkaSink` gửi message tới Kafka; `JsonlSink` ghi file JSONL cho chế độ chạy không cần Kafka; `stream_messages` điều nhịp gửi và đo thống kê; `main` xử lý tham số dòng lệnh"],
  ], [1800, 7226]),
  H2("4.1 Gửi message với độ tin cậy cao"),
  ...CODE([
    "self.producer = KafkaProducer(",
    "    bootstrap_servers=bootstrap_servers,                      # localhost:9092",
    "    key_serializer=lambda k: k.encode(\"utf-8\"),               # key = txn_id",
    "    value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode(\"utf-8\"),",
    "    acks=\"all\",        # chỉ coi là gửi xong khi broker ghi nhận",
    "    retries=5,         # tự gửi lại khi lỗi tạm thời",
    "    linger_ms=5,",
    ")",
    "self.producer.send(self.topic, key=msg[\"txn_id\"], value=msg).add_errback(self._on_error)",
  ]),
  BUL("`acks=\"all\"` và `retries=5` cho đảm bảo **at-least-once**; trùng lặp (nếu có) được khử nhờ `txn_id` xác định."),
  BUL("Lỗi gửi không bị nuốt: callback `_on_error` ghi log và đếm vào `kafka_send_errors` trong thống kê cuối."),
  BUL("Kết thúc luôn `flush()` rồi `close()` (trong `finally`) để không mất message còn trong bộ đệm."),
  H2("4.2 Điều nhịp 1–5 giây"),
  ...CODE([
    "for msg in messages:",
    "    if count > 0 and max_interval > 0:",
    "        wait = rng.uniform(min_interval, max_interval)   # ngẫu nhiên trong [1, 5] giây",
    "        sleep(wait)",
    "    sink.send(msg)",
    "    count += 1",
  ]),
  P("Khoảng nghỉ lấy từ `configs/pipeline.yaml` (`min_interval_sec: 1.0`, `max_interval_sec: 5.0`), ghi đè được bằng tham số hoặc biến môi trường. `--seed` cố định bộ sinh số ngẫu nhiên để tái lập đúng chuỗi khoảng nghỉ khi demo. Chạy với `--min-interval 0 --max-interval 0` để phát lại nhanh toàn bộ file khi cần nạp dữ liệu cho bước thống kê."),
  H2("4.3 Cách chạy"),
  TABLE(["Lệnh", "Mục đích"], [
    ["`python -m src.ingestion.producer --sink kafka`", "Mô phỏng thời gian thực theo đề (1–5 giây/giao dịch)"],
    ["`... --min-interval 0 --max-interval 0`", "Phát lại nhanh toàn bộ 19.963 giao dịch"],
    ["`... --max-records 25 --seed 7 --stats-out <file>.json`", "Demo có giới hạn số giao dịch, tái lập được, lưu thống kê"],
    ["`... --topic <tên> --bootstrap-servers host:port`", "Gửi tới topic/broker khác"],
    ["`... --sink jsonl --output data/stream/messages.jsonl`", "Chạy không cần Kafka (chế độ local)"],
  ], [4500, 4526]),
  ...SHOT("Producer gửi giao dịch vào Kafka theo nhịp 1–5 giây", "chạy `python -m src.ingestion.producer --sink kafka --max-records 10 --seed 7` và chụp log producer cùng cửa sổ `kafka-console-consumer.bat --bootstrap-server localhost:9092 --topic credit-card-transactions` đang nhận message."),
);

// 5. Kiểm thử
const gaps = [null, ...s20.gaps_sec];
const msgRows = s20.messages.map((m, i) => [String(m.offset), m.key, m.time, m.amount, m.merchant_city, m.is_fraud,
  gaps[i] == null ? "—" : vn(gaps[i], 3)]);
C.push(H1("5. Kiểm thử Kafka và bàn giao cho Spark (K04, T01)"),
  P(`Toàn bộ kiểm thử ở mục 5.1–5.3 chạy ngày ${today} trên Kafka 4.3.1 cài trên máy (\`localhost:9092\`). Kết quả lưu trong \`deliverables/evidence/kafka_local/\`.`),
  H2("5.1 Kiểm thử tự động (pytest)"),
  TABLE(["Test", "Kiểm tra điều gì", "Kết quả"], [
    ["`test_iter_messages_maps_fields`", "Một dòng CSV → message đúng tên trường, đúng giá trị, đúng `txn_id`", "Đạt"],
    ["`test_iter_messages_start_and_limit`", "Tham số `--start-row` và `--max-records`", "Đạt"],
    ["`test_missing_column_fails_fast`", "Header thiếu cột → dừng với `SourceSchemaError`", "Đạt"],
    ["`test_extra_columns_flagged`", "Dòng thừa cột được gắn `_extra_fields`", "Đạt"],
    ["`test_interval_within_bounds`", "Mọi khoảng nghỉ nằm trong [min, max]", "Đạt"],
    ["`test_zero_interval_and_validation`", "Chế độ không nghỉ; từ chối tham số sai", "Đạt"],
    ["`test_kafka_produce_consume`", "Kafka thật: gửi 5 message qua `KafkaSink`, consumer nhận đúng thứ tự key và nội dung", "Đạt"],
  ], [3200, 4626, 1200], { statusCol: 2 }),
  GAP(),
  P(`Tổng kết pytest: **${pytestVn}** (\`deliverables/evidence/kafka_local/pytest_kafka.txt\`). Hai cảnh báo là DeprecationWarning của kafka-python về cách khai báo serializer, không ảnh hưởng kết quả. Test tích hợp tự bỏ qua (SKIP) nếu cổng 9092 không mở, không giả lập kết quả thành công.`, { align: AlignmentType.LEFT }),
  H2("5.2 Biên bản kiểm thử 20 message mẫu (tiêu chí K03, checklist T01)"),
  P("Script `scripts/kafka_sample_test.py` tạo một topic kiểm thử riêng, chạy chính producer của dự án trên `sample_20.csv` với khoảng nghỉ 1–5 giây, rồi dùng consumer đọc lại toàn bộ topic từ đầu và đối chiếu tự động. Khoảng cách giữa hai message được tính từ **timestamp do broker Kafka ghi**, không phải đồng hồ của producer."),
  TABLE(["Tiêu chí", "Kỳ vọng", "Thực tế", "Kết quả"], [
    ["Số message consumer nhận", `${s20.expected}`, `${s20.received}`, s20.checks.count_ok ? "Đạt" : "Chưa đạt"],
    ["Thứ tự (offset liên tục từ 0)", "0 → 19", `${s20.messages[0].offset} → ${s20.messages[s20.messages.length - 1].offset}`, s20.checks.order_ok ? "Đạt" : "Chưa đạt"],
    ["Nội dung 15 trường khớp CSV; key = `txn_id`", "0 sai lệch", `${s20.field_mismatches.length} sai lệch`, s20.checks.fields_ok ? "Đạt" : "Chưa đạt"],
    ["Khoảng cách giữa hai message", "1–5 giây", `${vn(s20.kafka_gap_min_sec, 3)}–${vn(s20.kafka_gap_max_sec, 3)} giây (TB ${vn(s20.kafka_gap_mean_sec, 3)})`, s20.checks.interval_ok ? "Đạt" : "Chưa đạt"],
    ["Lỗi gửi của producer", "0", `${s20.producer_stats.kafka_send_errors}`, s20.checks.producer_errors_ok ? "Đạt" : "Chưa đạt"],
  ], [3300, 1500, 2826, 1400], { statusCol: 3 }),
  GAP(),
  P(`Chi tiết 20 message đọc lại từ topic \`${s20.topic}\`:`, { keepNext: true }),
  TABLE(["Offset", "Key (txn_id)", "Time", "Amount", "Merchant City", "Fraud", "Cách msg trước (s)"],
    msgRows, [800, 1900, 900, 1200, 1800, 900, 1526], { size: 17, right: [0, 6] }),
  ...SHOT("Consumer đọc lại 20 message của biên bản kiểm thử", `chạy \`C:\\Kafka\\kafka_2.13-4.3.1\\bin\\windows\\kafka-console-consumer.bat --bootstrap-server localhost:9092 --topic ${s20.topic} --from-beginning --property print.key=true --property print.timestamp=true\` và chụp màn hình.`),
  H2("5.3 Phát lại toàn bộ dữ liệu"),
  P(`Phát toàn bộ file gốc vào topic \`${full.topic}\` với khoảng nghỉ 0: producer gửi **${vn(full.messages_sent)}** message trong ${vn(full.elapsed_sec, 1)} giây, **${full.kafka_send_errors} lỗi gửi**. Offset cuối của partition trên broker (\`kafka-get-offsets.bat\`) là \`${offsets}\`, tức broker đã lưu đúng ${vn(full.messages_sent)} message — bằng số dòng dữ liệu của CSV.`),
  H2("5.4 Bàn giao cho Spark Streaming"),
  P("Giao diện bàn giao giữa TV1 và TV2 gồm: broker `localhost:9092`, topic `credit-card-transactions`, key `txn_id`, value JSON theo `contracts/kafka_message.schema.json`. Spark đọc bằng Structured Streaming (`subscribe`, `startingOffsets=earliest`) và parse value bằng `from_json` với schema tương ứng."),
  TABLE(["Lần chạy Spark (minh chứng ngày 27/11/2026, Kafka Docker)", "Kết quả"], [
    ["Phát lại toàn bộ file, Spark `availableNow`", `${sparkFull.length} micro-batch, đọc ${vn(sparkFullLast.input)} message: ${vn(sparkFullLast.valid)} hợp lệ, ${vn(sparkFullLast.fraud)} fraud, ${sparkFullLast.rejected} lỗi parse`],
    ["Demo thời gian thực (producer 1–5 giây, Spark trigger 5 giây)", `Producer gửi ${prodRtOld.messages_sent} message (khoảng nghỉ ${vn(prodRtOld.measured_gap_min_sec, 2)}–${vn(prodRtOld.measured_gap_max_sec, 2)} s); Spark nhận đủ ${sparkRtLast.input} qua ${sparkRtLast.batches} micro-batch, 0 lỗi parse`],
  ], [4200, 4826]),
  GAP(),
  CALLOUT("Trạng thái K04 trên Kafka cài trên máy", [
    "Phía Kafka đã kiểm chứng trên máy: message có cùng định dạng, cùng key, nội dung khớp CSV từng trường (mục 5.2) — đây chính là đầu vào Spark đã parse thành công ngày 27/11 (0 lỗi parse trên 19.963 message).",
    "Lần chạy lại Spark trên Kafka trên máy (12/12) chưa hoàn tất do lỗi môi trường Spark, không liên quan Kafka: tải connector qua `spark.jars.packages` bị treo; dùng jar local thì JVM báo `NoClassDefFoundError: scala/collection/IterableOnce`. Cần phối hợp TV2 xử lý classpath rồi chạy lại bước này.",
  ], "warn"),
);

// 6. Tích hợp
const recTables = Object.entries(rec.tables).map(([k, v]) => `${k} (${vn(v.rows_a)} dòng)`).join(", ");
C.push(H1("6. Tích hợp end-to-end và hướng dẫn chạy (K05, K06)", false),
  H2("6.1 Thứ tự khởi động"),
  TABLE(["#", "Thành phần", "Lệnh", "Phụ trách"], [
    ["1", "HDFS", "`powershell -ExecutionPolicy Bypass -File scripts\\start_hdfs.ps1`", "TV3"],
    ["2", "Kafka + topic", "`powershell -ExecutionPolicy Bypass -File scripts\\start_kafka_local.ps1`", "TV1"],
    ["3", "Spark Streaming", "`python -m src.processing.spark_streaming` (chạy trước để đón message)", "TV2"],
    ["4", "Producer", "`python -m src.ingestion.producer --sink kafka`", "TV1"],
    ["5", "Thống kê + xuất CSV", "`python -m src.analytics.aggregate --storage hdfs --publish`", "TV3"],
    ["6", "Đối soát", "`python scripts/reconcile_exports.py`", "TV1/TV3"],
    ["7", "Airflow, Power BI", "DAG `credit_card_daily_analytics`; Power BI nạp CSV đã xuất", "TV3/TV4"],
  ], [400, 1800, 5226, 1600]),
  P("`scripts/run_full_stack.ps1` chạy tuần tự các bước 1–6 trong một lệnh. Script này và `scripts/demo_realtime.ps1` hiện vẫn gọi Kafka qua Docker (`docker exec cc-kafka`), cần chuyển sang lệnh của Kafka trên máy trước buổi demo."),
  H2("6.2 Kết quả tích hợp đã đạt (27/11/2026, Kafka Docker)"),
  BUL(`Luồng CSV → Kafka → Spark → HDFS → thống kê chạy trọn vẹn: ${vn(rec.source_check.raw_rows)} dòng nguồn, ${vn(rec.source_check.export_txn_count)} giao dịch thành công sau khi loại ${rec.source_check.raw_fraud} fraud; tổng ${vn(rec.source_check.export_amount_usd, 2)} USD khớp CSV gốc.`),
  BUL(`Đối soát hai đường thống kê (pandas và PySpark) trên các bảng ${recTables}: ${rec.all_ok ? "khớp 100%, 0 sai lệch" : "CÓ sai lệch"} (\`deliverables/evidence/reconciliation.json\`).`),
  BUL("Spark dùng checkpoint: chạy lại chỉ xử lý offset mới, kết hợp `txn_id` xác định nên không đếm đôi."),
  H2("6.3 Checklist tích hợp cho buổi demo/quay video"),
  TABLE(["#", "Bước kiểm tra", "Cách xác nhận", "Trạng thái"], [
    ["1", "Kafka chạy, topic tồn tại", "`start_kafka_local.ps1` in mô tả topic, Leader = 1", "Đạt"],
    ["2", "Producer gửi đúng nhịp 1–5 giây", "`scripts/kafka_sample_test.py` → ĐẠT", "Đạt"],
    ["3", "Consumer đọc đủ và đúng nội dung", "Biên bản mục 5.2; `kafka-console-consumer.bat`", "Đạt"],
    ["4", "Spark đọc và parse message từ topic", "Log micro-batch `rejected = 0`", "Một phần (đạt trên Kafka Docker)"],
    ["5", "Dữ liệu sau xử lý có trên HDFS", "`hdfs dfs -ls /credit_card_analytics/processed`", "Một phần (đạt trên Kafka Docker)"],
    ["6", "CSV thống kê khớp nguồn", "`reconcile_exports.py` → `all_ok: true`", "Một phần (đạt trên Kafka Docker)"],
    ["7", "Script tổng chạy không cần bước thủ công", "`run_full_stack.ps1` dùng Kafka trên máy", "Chưa — script còn gọi Docker"],
  ], [400, 3100, 3526, 2000], { statusCol: 3 }),
  H2("6.4 Lỗi thường gặp"),
  TABLE(["Triệu chứng", "Cách xử lý"], [
    ["`NoBrokersAvailable` / `Unable to bootstrap from localhost:9092`", "Kafka chưa chạy hoặc đã tự tắt: xem cửa sổ “Kafka broker”, chạy lại `start_kafka_local.ps1`"],
    ["Broker tắt sau ~20 giây, log `all log dirs ... have failed`", "Khởi động bằng `start_kafka_local.ps1` (đã có `--override log.retention.ms=-1`), không chạy tay `kafka-server-start.bat`"],
    ["Broker tắt sau khi xóa topic", "Trên Windows không xóa topic; nếu lỡ xóa: dừng broker, xóa thư mục `<topic>-<partition>` trong `logs`, khởi động lại"],
    ["`UnsupportedClassVersionError` khi chạy Kafka", "`JAVA_HOME` đang trỏ JDK 8; Kafka 4.x cần JDK 17+"],
    ["Spark không nhận message mới", "Kiểm tra `--starting-offsets` và checkpoint: checkpoint cũ trỏ offset của topic khác cần đổi thư mục checkpoint"],
  ], [4000, 5026]),
);

// 7. Hạn chế
C.push(H1("7. Hạn chế và hướng cải tiến", false),
  BUL("**Một broker, một partition, replication factor 1**: đủ cho bài toán mô phỏng một người dùng, nhưng không có dự phòng khi broker lỗi và không song song hóa được consumer. Hướng cải tiến: 3 broker, `replication.factor=3`, `min.insync.replicas=2`; tăng partition và partition theo `card` để giữ thứ tự giao dịch của từng thẻ."),
  BUL("**At-least-once**: có thể trùng message khi producer gửi lại; hiện khử trùng ở phía xử lý nhờ `txn_id`. Có thể bật idempotent producer/transaction để tiến tới exactly-once."),
  BUL("**Kafka trên Windows** phải tắt retention và tránh xóa topic (KAFKA-1194); môi trường thật nên chạy trên Linux/Docker."),
  BUL("**Chưa có Schema Registry**: contract JSON được kiểm bằng test và tài liệu, chưa ép buộc ở broker. Có thể chuyển sang Avro + Schema Registry."),
  BUL("**Thư viện client** khác Lab 3 (`kafka-python` thay vì `confluent-kafka`); không ảnh hưởng chức năng, có thể đổi nếu cần đồng bộ với bài giảng."),
  BUL("**Chưa diễn tập lại toàn luồng trên Kafka cài trên máy** (K05/K06): cần sửa `run_full_stack.ps1`, `demo_realtime.ps1` sang Kafka trên máy và phối hợp TV2 xử lý lỗi classpath Spark trước buổi quay video."),
);

// Phụ lục
C.push(H1("Phụ lục A. Tệp minh chứng và lệnh tái lập", false),
  TABLE(["Tệp", "Nội dung"], [
    ["`deliverables/evidence/kafka_local/sample20_test.json`", "Biên bản kiểm thử 20 message (mục 5.2), gồm từng khoảng cách và từng message"],
    ["`deliverables/evidence/kafka_local/sample20_test_producer.json`", "Thống kê producer của lần kiểm thử 20 message"],
    ["`deliverables/evidence/kafka_local/pytest_kafka.txt`", "Kết quả pytest phần ingestion và Kafka (mục 5.1)"],
    ["`deliverables/evidence/kafka_local/producer_full_replay.json`", "Thống kê phát lại 19.963 message (mục 5.3)"],
    ["`deliverables/evidence/kafka_local/full_replay_offsets.txt`", "Offset cuối của topic phát lại"],
    ["`deliverables/evidence/kafka_local/topics_list.txt`", "Danh sách topic trên broker"],
    ["`deliverables/evidence/spark_stream_batches.jsonl`, `spark_realtime_batches.jsonl`", "Spark đọc Kafka (27/11/2026, Kafka Docker)"],
    ["`deliverables/evidence/reconciliation.json`", "Đối soát end-to-end (27/11/2026)"],
  ], [4600, 4426], { size: 18 }),
  GAP(),
  P("Lệnh tái lập toàn bộ minh chứng của báo cáo này:", { keepNext: true }),
  ...CODE([
    "powershell -ExecutionPolicy Bypass -File scripts\\start_kafka_local.ps1",
    "python -m pytest tests/unit/test_ingestion.py `",
    "       tests/integration/test_services.py::test_kafka_produce_consume -v",
    "python scripts/kafka_sample_test.py",
    "python -m src.ingestion.producer --sink kafka --topic cc-full-replay `",
    "       --min-interval 0 --max-interval 0 `",
    "       --stats-out deliverables/evidence/kafka_local/producer_full_replay.json",
    "& \"$env:KAFKA_HOME\\bin\\windows\\kafka-get-offsets.bat\" --bootstrap-server localhost:9092 `",
    "       --topic cc-full-replay",
    "node scripts/report/build_kafka_report.js .      # sinh lại file báo cáo này",
  ]),
);

// ---------- document ----------
const numbering = { config: [
  { reference: "bul", levels: [{ level: 0, format: LevelFormat.BULLET, text: "•", alignment: AlignmentType.LEFT,
    style: { paragraph: { indent: { left: 540, hanging: 270 } } } }] },
  ...NUM_REFS.map((ref) => ({ reference: ref, levels: [{ level: 0, format: LevelFormat.DECIMAL, text: "%1.",
    alignment: AlignmentType.LEFT, style: { paragraph: { indent: { left: 540, hanging: 320 } } } }] })),
] };
const heading = (id, name, size, color, before, after, lvl) => ({ id, name, basedOn: "Normal", next: "Normal", quickFormat: true,
  run: { font: FONT, size, bold: true, color }, paragraph: { spacing: { before, after }, keepNext: true, outlineLevel: lvl } });
const doc = new Document({
  creator: "Võ Ngọc Tiến",
  title: "Báo cáo phân hệ Kafka & tích hợp — HD10",
  styles: {
    default: { document: { run: { font: FONT, size: 22, color: INK } } },
    paragraphStyles: [
      heading("Heading1", "Heading 1", 32, BLUE, 120, 200, 0),
      heading("Heading2", "Heading 2", 25, INK, 240, 100, 1),
    ],
  },
  numbering,
  sections: [{
    properties: { page: { size: { width: 11906, height: 16838 }, margin: { top: 1440, bottom: 1300, left: 1440, right: 1440 } },
      titlePage: true },
    headers: { default: new Header({ children: [new Paragraph({ alignment: AlignmentType.RIGHT,
      children: [new TextRun({ text: "HD10 — Báo cáo phân hệ Kafka & tích hợp (TV1)", size: 16, color: GREY })] })] }),
      first: new Header({ children: [new Paragraph({ children: [] })] }) },
    footers: { default: new Footer({ children: [new Paragraph({ alignment: AlignmentType.CENTER,
      children: [new TextRun({ text: "Trang ", size: 16, color: GREY }), new TextRun({ children: [PageNumber.CURRENT], size: 16, color: GREY })] })] }),
      first: new Footer({ children: [new Paragraph({ children: [] })] }) },
    children: C,
  }],
});
Packer.toBuffer(doc).then((b) => { fs.writeFileSync(OUT, b); console.log("wrote", OUT, b.length); });
