# Запуск лабораторної роботи 4 у Docker
Set-Location $PSScriptRoot

Write-Host "=== Збірка Docker-образу ===" -ForegroundColor Cyan
docker compose build

Write-Host "`n=== Запуск ETL (365 днів) ===" -ForegroundColor Cyan
docker compose run --rm etl

Write-Host "`n=== Запуск завдань 4-6 (365 + 730 днів) ===" -ForegroundColor Cyan
docker compose run --rm lab

Write-Host "`n=== Запуск перегляду БД у браузері ===" -ForegroundColor Cyan
docker compose up -d db-viewer

Write-Host "`nГотово!" -ForegroundColor Green
Write-Host "  БД:        financial_data.db"
Write-Host "  Лог:       etl_pipeline.log"
Write-Host "  Звіт:      lab_results.txt"
Write-Host "  Браузер:   http://localhost:8080"
Write-Host ""
Write-Host "Команди:"
Write-Host "  docker compose run --rm etl          # тільки ETL"
Write-Host "  docker compose run --rm lab          # завдання 4-6"
Write-Host "  docker compose run --rm shell        # консоль у контейнері"
Write-Host "  docker compose logs -f db-viewer     # логи перегляду БД"
Write-Host "  docker compose down                  # зупинити db-viewer"
