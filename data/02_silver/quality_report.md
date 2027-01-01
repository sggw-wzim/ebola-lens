# Raport zgodności źródeł – Ebola, DR Konga

Ostatnia data w danych: 2026-12-30

## Użyte pliki (bronze)
- HDX: `hdx_pinned_20261128_062d3900.csv`
- INRB przypadki: `inrb_cases_20270101_ecb9b321.csv`
- INRB zgony: `inrb_deaths_20270101_a47d232b.csv`

## Przypadki potwierdzone: HDX kontra INRB-UMIE
- Dni wspólne: **165**; zgodne co do wartości: **164**, różne: **1**.
- Dni tylko w HDX: 2; tylko w INRB: 35.
- Największa różnica: **85** (HDX minus INRB).

| data | HDX | INRB | różnica |
|---|---:|---:|---:|
| 2026-08-08 | 4294 | 4209 | 85 |
- Spadki wartości skumulowanej – HDX: brak; INRB: brak.
- Dni bez wpisu w zakresie serii – HDX: 29; INRB: 31.

## Zgony potwierdzone: HDX kontra INRB-UMIE
- Dni wspólne: **165**; zgodne co do wartości: **164**, różne: **1**.
- Dni tylko w HDX: 2; tylko w INRB: 35.
- Największa różnica: **44** (HDX minus INRB).

| data | HDX | INRB | różnica |
|---|---:|---:|---:|
| 2026-08-08 | 1960 | 1916 | 44 |
- Spadki wartości skumulowanej – HDX: brak; INRB: brak.
- Dni bez wpisu w zakresie serii – HDX: 29; INRB: 31.

## Czy strefy sumują się do wartości krajowej? (tylko HDX)
- Przypadki: dni z niezgodnością **31** z 158. Ostatni dzień (2026-11-25): kraj 12089, suma stref 12089, brak przypisania **0**.
- Zgony: dni z niezgodnością **107** z 155. Ostatni dzień (2026-11-25): kraj 5943, suma stref 5450, brak przypisania **493**.

## Jak to czytać
- Różnica zero w dniu wspólnym oznacza zgodność źródeł, ale nie dowodzi prawdziwości (HDX częściowo opiera się na danych INRB).
- Niezgodność stref z krajem to sygnał niepełnego przypisania geograficznego, a nie błąd arytmetyki.
- Żadnych wartości nie poprawiano; to raport pomiarowy.
