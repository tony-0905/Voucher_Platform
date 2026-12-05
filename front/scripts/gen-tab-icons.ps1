# 用 Windows 自带的 Segoe MDL2 Assets 字体生成 tabBar 图标
# 输出: src/static/tabbar/*.png (81x81)
Add-Type -AssemblyName System.Drawing

$root = Split-Path -Parent $PSScriptRoot
$outDir = Join-Path $root "src\static\tabbar"
New-Item -ItemType Directory -Force -Path $outDir | Out-Null

$fontFamily = "Segoe MDL2 Assets"
$installed = (New-Object System.Drawing.Text.InstalledFontCollection).Families | ForEach-Object { $_.Name }
if ($installed -notcontains $fontFamily) {
    Write-Error "未找到字体 $fontFamily，请手动准备图标"
    exit 1
}

$icons = [ordered]@{
    "home" = [char]0xE80F
    "map"  = [char]0xE707
    "chat" = [char]0xE8BD
    "user" = [char]0xE77B
}
$colors = [ordered]@{
    ""        = "#919191"
    "-active" = "#FF6633"
}

foreach ($icon in $icons.GetEnumerator()) {
    foreach ($color in $colors.GetEnumerator()) {
        $bmp = New-Object System.Drawing.Bitmap 81, 81
        $g = [System.Drawing.Graphics]::FromImage($bmp)
        $g.SmoothingMode = [System.Drawing.Drawing2D.SmoothingMode]::AntiAlias
        $g.TextRenderingHint = [System.Drawing.Text.TextRenderingHint]::AntiAlias
        $g.Clear([System.Drawing.Color]::Transparent)

        $font = New-Object System.Drawing.Font($fontFamily, 46, [System.Drawing.FontStyle]::Regular, [System.Drawing.GraphicsUnit]::Pixel)
        $brush = New-Object System.Drawing.SolidBrush([System.Drawing.ColorTranslator]::FromHtml($color.Value))
        $format = New-Object System.Drawing.StringFormat
        $format.Alignment = [System.Drawing.StringAlignment]::Center
        $format.LineAlignment = [System.Drawing.StringAlignment]::Center
        $rect = New-Object System.Drawing.RectangleF(0, 0, 81, 81)
        $g.DrawString($icon.Value, $font, $brush, $rect, $format)

        $file = Join-Path $outDir ($icon.Key + $color.Key + ".png")
        $bmp.Save($file, [System.Drawing.Imaging.ImageFormat]::Png)

        $font.Dispose(); $brush.Dispose(); $g.Dispose(); $bmp.Dispose()
    }
}

Write-Output "图标生成完毕:"
Get-ChildItem $outDir | ForEach-Object { "  $($_.Name)  $($_.Length) bytes" }
