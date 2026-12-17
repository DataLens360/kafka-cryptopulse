# Test, commit and push in one step.
# Usage:  .\scripts\ship.ps1 -Ticket CRYPTO-25 -Message "consumer group demo"
param(
    [Parameter(Mandatory = $true)][string]$Ticket,
    [Parameter(Mandatory = $true)][string]$Message
)

Write-Host "1/4 Running tests..." -ForegroundColor Cyan
pytest -q
if ($LASTEXITCODE -ne 0) {
    Write-Host "Tests failed. Nothing was committed." -ForegroundColor Red
    exit 1
}

Write-Host "2/4 Staging changes..." -ForegroundColor Cyan
git add -A
$staged = git diff --cached --name-only
if ($staged -match '(^|/)\.env$') {
    Write-Host "STOP: .env is staged. Unstaging it and aborting." -ForegroundColor Red
    git reset -q .env
    exit 1
}
if (-not $staged) {
    Write-Host "Nothing to commit." -ForegroundColor Yellow
    exit 0
}
Write-Host ($staged -join "`n")

Write-Host "3/4 Committing..." -ForegroundColor Cyan
git commit -m "feat($Ticket): $Message"
if ($LASTEXITCODE -ne 0) { Write-Host "Commit failed." -ForegroundColor Red; exit 1 }

Write-Host "4/4 Pushing..." -ForegroundColor Cyan
git push
if ($LASTEXITCODE -ne 0) { Write-Host "Push failed. Your commit is saved locally." -ForegroundColor Red; exit 1 }

git log --oneline -3
Write-Host "Done." -ForegroundColor Green
