# ==============================================================================
# PHASE B: Hoàn tất BigQuery Views + Backfill + 2 Scheduled Queries cho Tube Hub
# Chạy 1 lệnh này NGAY SAU KHI GA4 đã xuất bảng events_YYYYMMDD đầu tiên vào
# tube-hub-video-downloader:analytics_563743979
# ==============================================================================
$ErrorActionPreference = "Stop"
$env:PATH = "C:\Program Files (x86)\Google\Cloud SDK\google-cloud-sdk\bin;" + $env:PATH

$PROJECT = "tube-hub-video-downloader"
$GA4_DS  = "analytics_563743979"
$ACCOUNT = "applecat1991@gmail.com"
$ROOT    = Split-Path -Parent $MyInvocation.MyCommand.Path

gcloud.cmd config set account $ACCOUNT --quiet | Out-Null
gcloud.cmd config set project $PROJECT --quiet | Out-Null

Write-Host "1. Kiểm tra dataset GA4 $PROJECT`:$GA4_DS và vùng lưu trữ..." -ForegroundColor Cyan
$dsInfo = bq.cmd show --format=prettyjson "$PROJECT`:$GA4_DS" | ConvertFrom-Json
if (-not $dsInfo -or -not $dsInfo.location) {
  throw "Chưa thấy dataset $PROJECT`:$GA4_DS. Hãy bật Google Analytics Daily Export trong Firebase Console -> Integrations -> BigQuery -> Manage trước!"
}
$BQ_LOC = $dsInfo.location
$BQ_REG = "region-" + $BQ_LOC.ToLower()
Write-Host "   -> Phát hiện vùng GA4 thực tế: $BQ_LOC ($BQ_REG)" -ForegroundColor Green

Write-Host "2. Kiểm tra bảng ngày events_YYYYMMDD trong $GA4_DS..." -ForegroundColor Cyan
$tables = bq.cmd ls --max_results=1000 --format=prettyjson "$PROJECT`:$GA4_DS" | ConvertFrom-Json
$evDays = $tables | ForEach-Object { $_.tableReference.tableId } | Where-Object { $_ -match '^events_\d{8}$' } | Sort-Object
if (-not $evDays -or $evDays.Count -eq 0) {
  throw "Dataset $GA4_DS đã tồn tại ($BQ_LOC) nhưng CHƯA có bảng events_YYYYMMDD nào. Vui lòng đợi GA4 export đợt đầu (thường trong 24h) rồi chạy lại script này."
}
$firstDayRaw = $evDays[0].Substring(7, 8)
$firstDayIso = "$($firstDayRaw.Substring(0,4))-$($firstDayRaw.Substring(4,2))-$($firstDayRaw.Substring(6,2))"
Write-Host "   -> Có $($evDays.Count) bảng ngày. Sớm nhất: $($evDays[0]) ($firstDayIso) | Mới nhất: $($evDays[-1])" -ForegroundColor Green

Write-Host "3. Kiểm tra đồng bộ vùng vm_analytics với $BQ_LOC..." -ForegroundColor Cyan
$vmInfo = $null
try { $vmInfo = bq.cmd show --format=prettyjson "$PROJECT`:vm_analytics" 2>$null | ConvertFrom-Json } catch {}
if ($vmInfo -and $vmInfo.location -ne $BQ_LOC) {
  Write-Host "   -> Cảnh báo: vm_analytics đang ở $($vmInfo.location), lệch vùng GA4 ($BQ_LOC). Đang đồng bộ lại sang $BQ_LOC..." -ForegroundColor Yellow
  bq.cmd rm -r -f -d "$PROJECT`:vm_analytics"
  Get-ChildItem "$ROOT\bigquery-sql\*.sql","$ROOT\dashboard\app.py","$ROOT\dashboard\sql\*.sql","$ROOT\dashboard\sql\bi\*.sql" | ForEach-Object {
    $c = Get-Content $_.FullName -Raw -Encoding UTF8
    $c = $c -replace "location = '[^']+'", "location = '$BQ_LOC'"
    $c = $c -replace "region-[a-z0-9-]+", $BQ_REG
    $c = $c -replace "BQ_LOCATION', '[^']+'", "BQ_LOCATION', '$BQ_LOC'"
    [System.IO.File]::WriteAllText($_.FullName, $c, [System.Text.UTF8Encoding]::new($false))
  }
  cmd /c "bq.cmd query --use_legacy_sql=false --location=$BQ_LOC < `"$ROOT\bigquery-sql\01_khoi_tao_dataset_va_bang.sql`""
  if ($LASTEXITCODE -ne 0) { throw "Lỗi chạy File 01" }
  cmd /c "bq.cmd query --use_legacy_sql=false --location=$BQ_LOC < `"$ROOT\bigquery-sql\02_tao_4_stored_procedures.sql`""
  if ($LASTEXITCODE -ne 0) { throw "Lỗi chạy File 02" }
  gcloud.cmd run services update tubehub-analytics-dashboard --region=asia-southeast1 --project=$PROJECT --update-env-vars="BQ_LOCATION=$BQ_LOC" --quiet
}

Write-Host "4. Cập nhật measurement_valid_from = $firstDayIso..." -ForegroundColor Cyan
$sqlUpd = "UPDATE ``$PROJECT.vm_analytics.pipeline_settings`` SET measurement_valid_from = DATE '$firstDayIso', updated_at = CURRENT_TIMESTAMP() WHERE config_id = 'default';"
$sqlUpd | bq.cmd query --use_legacy_sql=false --location=$BQ_LOC
if ($LASTEXITCODE -ne 0) { throw "Lỗi cập nhật pipeline_settings" }

Write-Host "5. Chạy File 03 (tạo 7 Views GA4)..." -ForegroundColor Cyan
cmd /c "bq.cmd query --use_legacy_sql=false --location=$BQ_LOC < `"$ROOT\bigquery-sql\03_tao_7_views_sau_khi_co_ga4.sql`""
if ($LASTEXITCODE -ne 0) { throw "Lỗi chạy File 03" }

Write-Host "6. Chạy backfill lần đầu 3 Stored Procedures..." -ForegroundColor Cyan
"CALL ``$PROJECT.vm_analytics.sp_daily_refresh_v2``();" | bq.cmd query --use_legacy_sql=false --location=$BQ_LOC
if ($LASTEXITCODE -ne 0) { throw "Lỗi sp_daily_refresh_v2" }
"CALL ``$PROJECT.vm_analytics.sp_bi_refresh_v1``(TRUE);" | bq.cmd query --use_legacy_sql=false --location=$BQ_LOC
if ($LASTEXITCODE -ne 0) { throw "Lỗi sp_bi_refresh_v1(TRUE)" }
"CALL ``$PROJECT.vm_analytics.sp_bi_intel_v1``();" | bq.cmd query --use_legacy_sql=false --location=$BQ_LOC
if ($LASTEXITCODE -ne 0) { throw "Lỗi sp_bi_intel_v1" }

Write-Host "7. Tạo 2 Scheduled Queries (01:30 VN & 02:15 VN) tại vùng $BQ_LOC qua Service Account tối thiểu..." -ForegroundColor Cyan
$SCHED_SA = "tubehub-bq-scheduler@$PROJECT.iam.gserviceaccount.com"
$PNUM = (gcloud.cmd projects describe $PROJECT --format="value(projectNumber)").Trim()
$DTS_P4SA = "service-$PNUM@gcp-sa-bigquerydatatransfer.iam.gserviceaccount.com"
if (-not (gcloud.cmd iam service-accounts list --project=$PROJECT --filter="email=$SCHED_SA" --format="value(email)")) {
  gcloud.cmd iam service-accounts create tubehub-bq-scheduler --project=$PROJECT --display-name="Tube Hub BigQuery Scheduled Queries (Least Privilege)" --quiet | Out-Null
}
gcloud.cmd projects add-iam-policy-binding $PROJECT --member="serviceAccount:$SCHED_SA" --role="roles/bigquery.jobUser" --quiet | Out-Null
gcloud.cmd projects add-iam-policy-binding $PROJECT --member="serviceAccount:$SCHED_SA" --role="roles/bigquery.resourceViewer" --quiet | Out-Null
gcloud.cmd iam service-accounts add-iam-policy-binding $SCHED_SA --project=$PROJECT --member="serviceAccount:$DTS_P4SA" --role="roles/iam.serviceAccountShortTermTokenMinter" --quiet | Out-Null
gcloud.cmd iam service-accounts add-iam-policy-binding $SCHED_SA --project=$PROJECT --member="serviceAccount:$DTS_P4SA" --role="roles/iam.serviceAccountTokenCreator" --quiet | Out-Null

$tok = (gcloud.cmd auth print-access-token --account=$ACCOUNT).Trim()
$hdr = @{ Authorization = "Bearer $tok"; "Content-Type" = "application/json"; "x-goog-user-project" = $PROJECT }
# Cấp quyền mức dataset cho Scheduler SA: READER trên GA4 raw, WRITER trên vm_analytics
foreach ($pair in @(@($GA4_DS, "READER"), @("vm_analytics", "WRITER"))) {
  $dsUrl = "https://bigquery.googleapis.com/bigquery/v2/projects/$PROJECT/datasets/$($pair[0])"
  $dsMeta = Invoke-RestMethod -Uri $dsUrl -Headers $hdr
  $hasRole = $dsMeta.access | Where-Object { $_.userByEmail -eq $SCHED_SA -and $_.role -eq $pair[1] }
  if (-not $hasRole) {
    $acc = @($dsMeta.access) + @(@{ role = $pair[1]; userByEmail = $SCHED_SA })
    $patchBody = @{ access = $acc } | ConvertTo-Json -Depth 6
    Invoke-RestMethod -Method Patch -Uri $dsUrl -Headers $hdr -Body ([System.Text.Encoding]::UTF8.GetBytes($patchBody)) | Out-Null
  }
}
$existing = Invoke-RestMethod -Uri "https://bigquerydatatransfer.googleapis.com/v1/projects/$PROJECT/locations/$BQ_LOC/transferConfigs" -Headers $hdr
$existingNames = @()
if ($existing.transferConfigs) { $existingNames = $existing.transferConfigs | ForEach-Object { $_.displayName } }

$q04 = Get-Content "$ROOT\bigquery-sql\04_scheduled_query_1_daily_refresh.sql" -Raw -Encoding UTF8
$q05 = Get-Content "$ROOT\bigquery-sql\05_scheduled_query_2_retention_v2.sql" -Raw -Encoding UTF8
$saParam = [uri]::EscapeDataString($SCHED_SA)

if ($existingNames -notcontains "Tube Hub Analytics Daily Refresh") {
  $body1 = @{
    displayName = "Tube Hub Analytics Daily Refresh"
    dataSourceId = "scheduled_query"
    schedule = "every day 18:30"
    emailPreferences = @{ enableFailureEmail = $true }
    params = @{ query = $q04 }
  } | ConvertTo-Json -Depth 5
  Invoke-RestMethod -Method Post -Uri "https://bigquerydatatransfer.googleapis.com/v1/projects/$PROJECT/locations/$BQ_LOC/transferConfigs?serviceAccountName=$saParam" -Headers $hdr -Body ([System.Text.Encoding]::UTF8.GetBytes($body1)) | Out-Null
  Write-Host "   -> Đã tạo Scheduled Query #1 (18:30 UTC = 01:30 VN)" -ForegroundColor Green
} else { Write-Host "   -> Scheduled Query #1 đã tồn tại, bỏ qua." }

if ($existingNames -notcontains "Tube Hub Retention V2 Daily Refresh") {
  $body2 = @{
    displayName = "Tube Hub Retention V2 Daily Refresh"
    dataSourceId = "scheduled_query"
    schedule = "every day 19:15"
    emailPreferences = @{ enableFailureEmail = $true }
    params = @{ query = $q05 }
  } | ConvertTo-Json -Depth 5
  Invoke-RestMethod -Method Post -Uri "https://bigquerydatatransfer.googleapis.com/v1/projects/$PROJECT/locations/$BQ_LOC/transferConfigs?serviceAccountName=$saParam" -Headers $hdr -Body ([System.Text.Encoding]::UTF8.GetBytes($body2)) | Out-Null
  Write-Host "   -> Đã tạo Scheduled Query #2 (19:15 UTC = 02:15 VN)" -ForegroundColor Green
} else { Write-Host "   -> Scheduled Query #2 đã tồn tại, bỏ qua." }

Write-Host "8. Chạy lần đầu Retention V2..." -ForegroundColor Cyan
cmd /c "bq.cmd query --use_legacy_sql=false --location=$BQ_LOC < `"$ROOT\bigquery-sql\05_scheduled_query_2_retention_v2.sql`""
if ($LASTEXITCODE -ne 0) { Write-Host "Lưu ý: Retention V2 cần ít nhất vài ngày cohort (bình thường nếu ngày đầu mới có 1 ngày dữ liệu)." -ForegroundColor Yellow }

Write-Host "`nHOÀN TẤT PHASE B! Mở Dashboard Tube Hub để kiểm tra số liệu." -ForegroundColor Green
