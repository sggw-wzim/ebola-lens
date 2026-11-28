#!/usr/bin/env python3
"""
silver_compare.py — raport (nie)zgodności źródeł danych o Ebola w DR Konga.

CO ROBI
-------
Bierze NAJNOWSZE pliki z warstwy bronze (data/01_bronze_raw/) i porównuje je
dzień po dniu:

  * krajowe skumulowane sumy POTWIERDZONYCH przypadków i zgonów
        z HDX (plik "hdx_pinned_*") oraz z INRB-UMIE ("inrb_cases_*",
        "inrb_deaths_*"),
  * sumę po strefach zdrowotnych z HDX z wartością krajową z tego samego
        pliku (czy "części dają całość?"),
  * jakość każdej serii: braki dni, spadki wartości skumulowanych.

WYNIK trafia do warstwy silver (data/02_silver/):
  * source_comparison.csv  – tabela dzień po dniu (do dalszej analizy),
  * quality_report.md      – czytelne podsumowanie dla człowieka.

ZASADA: niczego nie poprawiamy po cichu. Skrypt tylko MIERZY i OPISUJE
rozbieżności; decyzję, której liczbie ufać, podejmuje człowiek.

URUCHOMIENIE
------------
    python scripts/silver_compare.py
"""

from __future__ import annotations

from pathlib import Path

import pandas as pd

BRONZE = Path("data/01_bronze_raw")
SILVER = Path("data/02_silver")


# =============================================================================
# WCZYTYWANIE (z warstwy bronze)
# =============================================================================

def latest_file(prefix: str) -> Path:
    """Najnowszy plik o danym przedrostku.

    Nazwy mają postać <źródło>_<RRRRMMDD>_<hash>.csv, więc zwykłe sortowanie
    alfabetyczne ustawia je chronologicznie.
    """
    files = sorted(BRONZE.glob(f"{prefix}_*.csv"))
    if not files:
        raise FileNotFoundError(f"brak plików {prefix}_*.csv w {BRONZE}")
    return files[-1]


def load_hdx(path: Path) -> pd.DataFrame:
    """Wczytaj plik HDX (format "długi") i zostaw tylko potrzebne wiersze.

    Zwraca tabelę z kolumnami: date, level, code, measure, value — wyłącznie
    dla wartości POTWIERDZONYCH przypadków i zgonów.
    """
    df = pd.read_csv(path)
    df["reference_date"] = pd.to_datetime(df["reference_date"], errors="coerce")
    df = df[(df["measure"].isin(["cases", "deaths"]))
            & (df["case_classification"] == "confirmed")]
    return df.rename(columns={"reference_date": "date",
                              "location_level": "level",
                              "location_code": "code"}
                     )[["date", "level", "code", "measure", "value"]]


def load_inrb(path: Path, value_column: str) -> pd.Series:
    """Wczytaj plik INRB-UMIE (format "szeroki": nom, date, <wartość>)."""
    df = pd.read_csv(path)
    df["date"] = pd.to_datetime(df["date"], errors="coerce")
    return df.dropna(subset=["date"]).set_index("date")[value_column]


# =============================================================================
# NARZĘDZIA DO OCENY JAKOŚCI SERII
# =============================================================================

def missing_days(series: pd.Series) -> list[str]:
    """Dni w zakresie serii, dla których nie ma żadnej wartości."""
    full = pd.date_range(series.index.min(), series.index.max())
    return [d.strftime("%Y-%m-%d") for d in full.difference(series.index)]


def decreases(series: pd.Series) -> list[str]:
    """Dni, w których wartość SKUMULOWANA spadła względem poprzedniego wpisu.

    Suma skumulowana nie powinna maleć. Spadek oznacza korektę wsteczną albo
    błąd w danych – jedno i drugie trzeba znać przed liczeniem przyrostów.
    """
    drop = series.sort_index().diff() < 0
    return [d.strftime("%Y-%m-%d") for d in drop[drop].index]


# =============================================================================
# PORÓWNANIE
# =============================================================================

def compare_sources(hdx: pd.DataFrame, inrb_cases: pd.Series,
                    inrb_deaths: pd.Series) -> pd.DataFrame:
    """Tabela dzień po dniu: HDX (poziom krajowy) kontra INRB.

    Używamy outer join: dzień obecny tylko w jednym źródle też trafia do
    tabeli (z brakiem w drugim), bo właśnie takie dni chcemy zobaczyć.
    """
    national = hdx[hdx["level"].astype(str) == "0"]
    out = pd.DataFrame(index=sorted(set(national["date"]) | set(inrb_cases.index)
                                    | set(inrb_deaths.index)))
    out.index.name = "date"

    for measure, inrb in (("cases", inrb_cases), ("deaths", inrb_deaths)):
        h = (national[national["measure"] == measure]
             .drop_duplicates("date", keep="last").set_index("date")["value"])
        out[f"hdx_{measure}"] = h
        out[f"inrb_{measure}"] = inrb
        out[f"diff_{measure}"] = out[f"hdx_{measure}"] - out[f"inrb_{measure}"]
    return out


def zone_sum_check(hdx: pd.DataFrame) -> pd.DataFrame:
    """Czy suma po strefach zdrowotnych (poziom 3) równa się wartości krajowej?

    Oba poziomy są w TYM SAMYM pliku, więc rozbieżność nie jest sporem między
    źródłami, tylko sygnałem, że część wartości nie ma przypisanej strefy.
    """
    national = (hdx[hdx["level"].astype(str) == "0"]
                .drop_duplicates(["date", "measure"], keep="last")
                .set_index(["date", "measure"])["value"].rename("national"))
    zones = (hdx[hdx["level"].astype(str) == "3"]
             .groupby(["date", "measure"])["value"].sum().rename("zone_sum"))
    both = pd.concat([national, zones], axis=1).dropna()
    both["gap"] = both["national"] - both["zone_sum"]
    return both.reset_index()


# =============================================================================
# RAPORT
# =============================================================================

def build_report(comp: pd.DataFrame, zones: pd.DataFrame,
                 hdx_nat: dict[str, pd.Series], inrb: dict[str, pd.Series],
                 files: dict[str, Path]) -> str:
    """Złóż raport w formacie Markdown (czytelny też na GitHubie)."""
    L: list[str] = []
    # Celowo NIE wpisujemy tu bieżącego czasu. Gdyby raport zawierał godzinę
    # wygenerowania, jego treść zmieniałaby się przy każdym uruchomieniu,
    # a Git zapisywałby nowy commit nawet wtedy, gdy dane się nie zmieniły.
    # Zamiast tego podajemy ostatnią datę w danych: raport jest identyczny,
    # dopóki dane są te same (to własność zwana "idempotentnością").
    last_date = comp.index.max().strftime("%Y-%m-%d")
    L += ["# Raport zgodności źródeł – Ebola, DR Konga",
          f"\nOstatnia data w danych: {last_date}\n", "## Użyte pliki (bronze)"]
    L += [f"- {name}: `{p.name}`" for name, p in files.items()]

    for measure, label in (("cases", "przypadki potwierdzone"),
                           ("deaths", "zgony potwierdzone")):
        h, i = hdx_nat[measure], inrb[measure]
        both = comp[[f"hdx_{measure}", f"inrb_{measure}",
                     f"diff_{measure}"]].dropna()
        differ = both[both[f"diff_{measure}"] != 0]
        only_h = comp[comp[f"hdx_{measure}"].notna()
                      & comp[f"inrb_{measure}"].isna()].index
        only_i = comp[comp[f"inrb_{measure}"].notna()
                      & comp[f"hdx_{measure}"].isna()].index

        L += [f"\n## {label.capitalize()}: HDX kontra INRB-UMIE",
              f"- Dni wspólne: **{len(both)}**; zgodne co do wartości: "
              f"**{len(both) - len(differ)}**, różne: **{len(differ)}**.",
              f"- Dni tylko w HDX: {len(only_h)}; tylko w INRB: {len(only_i)}."]
        if len(differ):
            L.append(f"- Największa różnica: **{int(differ[f'diff_{measure}'].abs().max())}** "
                     "(HDX minus INRB).")
            L.append("\n| data | HDX | INRB | różnica |\n|---|---:|---:|---:|")
            for d, row in differ.head(25).iterrows():
                L.append(f"| {d:%Y-%m-%d} | {int(row[f'hdx_{measure}'])} | "
                         f"{int(row[f'inrb_{measure}'])} | "
                         f"{int(row[f'diff_{measure}'])} |")
            if len(differ) > 25:
                L.append(f"\n(pokazano 25 z {len(differ)}; reszta w CSV)")
        L += [f"- Spadki wartości skumulowanej – HDX: {decreases(h) or 'brak'}; "
              f"INRB: {decreases(i) or 'brak'}.",
              f"- Dni bez wpisu w zakresie serii – HDX: {len(missing_days(h))}; "
              f"INRB: {len(missing_days(i))}."]

    L += ["\n## Czy strefy sumują się do wartości krajowej? (tylko HDX)"]
    for measure, label in (("cases", "przypadki"), ("deaths", "zgony")):
        z = zones[zones["measure"] == measure].sort_values("date")
        bad = z[z["gap"] != 0]
        last = z.iloc[-1]
        L += [f"- {label.capitalize()}: dni z niezgodnością **{len(bad)}** z {len(z)}. "
              f"Ostatni dzień ({last['date']:%Y-%m-%d}): kraj {int(last['national'])}, "
              f"suma stref {int(last['zone_sum'])}, brak przypisania **{int(last['gap'])}**."]

    L += ["\n## Jak to czytać",
          "- Różnica zero w dniu wspólnym oznacza zgodność źródeł, ale nie dowodzi "
          "prawdziwości (HDX częściowo opiera się na danych INRB).",
          "- Niezgodność stref z krajem to sygnał niepełnego przypisania "
          "geograficznego, a nie błąd arytmetyki.",
          "- Żadnych wartości nie poprawiano; to raport pomiarowy."]
    return "\n".join(L) + "\n"


def main() -> None:
    SILVER.mkdir(parents=True, exist_ok=True)

    files = {"HDX": latest_file("hdx_pinned"),
             "INRB przypadki": latest_file("inrb_cases"),
             "INRB zgony": latest_file("inrb_deaths")}
    hdx = load_hdx(files["HDX"])
    inrb = {"cases": load_inrb(files["INRB przypadki"],
                               "national_cumulative_confirmed_cases"),
            "deaths": load_inrb(files["INRB zgony"],
                                "national_cumulative_confirmed_deaths")}

    comp = compare_sources(hdx, inrb["cases"], inrb["deaths"])
    zones = zone_sum_check(hdx)

    nat = hdx[hdx["level"].astype(str) == "0"]
    hdx_nat = {m: nat[nat["measure"] == m].drop_duplicates("date", keep="last")
               .set_index("date")["value"] for m in ("cases", "deaths")}

    comp.to_csv(SILVER / "source_comparison.csv")
    report = build_report(comp, zones, hdx_nat, inrb, files)
    (SILVER / "quality_report.md").write_text(report, encoding="utf-8")
    print(report)


if __name__ == "__main__":
    main()
