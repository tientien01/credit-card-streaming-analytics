param([string]$Pptx, [string]$OutDir)
New-Item -ItemType Directory -Force $OutDir | Out-Null
$pp = New-Object -ComObject PowerPoint.Application
try {
  $pres = $pp.Presentations.Open($Pptx, $true, $false, $false)   # ReadOnly, Untitled=false, WithWindow=false
  $i = 1
  foreach ($sl in $pres.Slides) { $sl.Export((Join-Path $OutDir ("slide-{0}.png" -f $i)), "PNG", 1600, 900); $i++ }
  "slides=" + $pres.Slides.Count
  $pres.Close()
} finally {
  $pp.Quit()
  [System.Runtime.InteropServices.Marshal]::ReleaseComObject($pp) | Out-Null
}
