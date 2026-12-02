# Construit l'archive du rapport LaTeX à importer dans TeXPage (ou Overleaf).
# Usage : powershell -ExecutionPolicy Bypass -File scripts\make_texpage_zip.ps1
# Résultat : rapport_texpage.zip à la racine du projet.
#   TeXPage : ouvrir le projet -> Upload -> choisir le zip -> compiler main.tex (pdfLaTeX, 2 passages).
$root = Split-Path -Parent $PSScriptRoot
$zip = Join-Path $root "rapport_texpage.zip"
$src = Join-Path $root "rapport"
if (Test-Path $zip) { Remove-Item $zip -Force }
# Seuls les sources et figures sont emportés (pas les fichiers de compilation .aux, .log, .pdf)
$files = Get-ChildItem $src -Recurse -File | Where-Object { $_.Extension -in ".tex", ".png", ".jpg", ".pdf", ".bib" -and $_.Name -ne "main.pdf" }
Compress-Archive -Path ($files | ForEach-Object { $_.FullName }) -DestinationPath $zip -CompressionLevel Optimal
# Compress-Archive aplatit l'arborescence : on refait l'archive avec les dossiers chapitres/ et figures/
Remove-Item $zip -Force
Add-Type -AssemblyName System.IO.Compression.FileSystem
$archive = [System.IO.Compression.ZipFile]::Open($zip, "Create")
foreach ($f in $files) {
    $rel = $f.FullName.Substring($src.Length + 1).Replace("\", "/")
    [System.IO.Compression.ZipFileExtensions]::CreateEntryFromFile($archive, $f.FullName, $rel) | Out-Null
}
$archive.Dispose()
Write-Host "Archive créée : $zip ($([math]::Round((Get-Item $zip).Length / 1KB)) Ko, $($files.Count) fichiers)"
$files | ForEach-Object { "  " + $_.FullName.Substring($src.Length + 1) }
