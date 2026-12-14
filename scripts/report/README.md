# Sinh báo cáo và slide

Mọi số liệu lấy từ `deliverables/report/assets/facts.json` (do `scripts/build_report_assets.py` tạo từ `deliverables/evidence/` và `data/exports/`).

```powershell
python scripts/build_report_assets.py                 # hình + facts.json
cd scripts/report; npm install                        # docx, pptxgenjs
node build_report.js ../..                            # -> deliverables/report/*.docx
node build_slides.js ../..                            # -> deliverables/slides/*.pptx
# Kiểm tra hiển thị bằng Microsoft Word/PowerPoint (COM): cập nhật mục lục, xuất PDF/ảnh
powershell -File render_docx.ps1 -Docx <đường dẫn tuyệt đối .docx> -Pdf <đường dẫn .pdf>
powershell -File render_pptx.ps1 -Pptx <đường dẫn tuyệt đối .pptx> -OutDir <thư mục ảnh>
```
Lưu ý: chạy `render_docx.ps1` sau `build_report.js` để Word điền số trang vào mục lục.
