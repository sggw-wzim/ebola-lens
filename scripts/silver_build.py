#!/usr/bin/env python3
"""
silver_build.py — warstwa SILVER: oczyszczone dane o Eboli w DR Konga.

PO CO JEST WARSTWA SILVER?
--------------------------
Bronze to surowe pliki dokładnie takie, jakie wysłał serwer. Są trudne w użyciu:
dane w formacie "długim", różne poziomy geograficzne w jednej tabeli, braki
dni, kilka nazw dla jednego miejsca. Silver porządkuje to w kilka czytelnych
tabel, NIE ukrywając przy tym niczego: każda wartość uzupełniona albo
podejrzana jest oznaczona flagą.

WEJŚCIE : najnowszy plik hdx_pinned_*.csv z data/01_bronze_raw/
WYJŚCIE : data/02_silver/
    zone_dim.csv        słownik stref zdrowotnych (kod, nazwa, prowincja)
    zone_daily.csv      strefa x dzień: sumy skumulowane, przyrosty, flagi
    province_daily.csv  prowincja x dzień (suma stref)
    national_daily.csv  kraj x dzień + porównanie z sumą stref
    silver_summary.md   krótkie podsumowanie jakości do przeczytania

ZASADY PRZYJĘTE W TYM SKRYPCIE (warto je omówić ze studentami)
--------------------------------------------------------------
1. TYLKO POTWIERDZONE przypadki i zgony. Wartości "podejrzane" (suspected)
   bywają reklasyfikowane i spadają, więc nie nadają się do sum ani przyrostów.
2. DANE SKUMULOWANE zostają skumulowane. Przyrost to różnica między kolejnymi
   dniami raportowania, liczona od razu i opisana.
3. BRAKI NIE SĄ WYMYŚLANE. Gdy strefa nie ma wpisu w danym dniu raportowania:
     - po jej pierwszym wpisie: przenosimy ostatnią znaną wartość
       (status "carried_forward"),
     - przed pierwszym wpisem: przyjmujemy 0 ("assumed_zero"), bo strefa nie
       figurowała jeszcze w tabeli potwierdzonych przypadków.
   Każdy wiersz ma status, więc zawsze widać, co było zmierzone, a co założone.
   Jeden wyjątek: "strefa nieznana" (wiersze bez kodu strefy, tylko do 20 lipca)
   po swoim ostatnim wpisie dostaje 0, bo jej zawartość została później
   przypisana do konkretnych stref ("closed_assumed_zero").
4. SPADKI wartości skumulowanej (korekty wsteczne) nie są kasowane ani
   wygładzane. Dostają flagę, a przyrost zostaje ujemny.
5. PRZYROSTY LICZYMY MIĘDZY DNIAMI RAPORTOWANIA, a nie między dniami
   kalendarzowymi. Dni bez raportu nie dostają zmyślonego "zera".
6. Wynik NIE zawiera znaczników czasu, więc ten sam wsad daje bajt w bajt
   ten sam wynik (idempotentność; brak zbędnych commitów).

URUCHOMIENIE (z głównego katalogu repozytorium)
-----------------------------------------------
    python scripts/silver_build.py
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd

BRONZE = Path("data/01_bronze_raw")
SILVER = Path("data/02_silver")

# Prowincja to pierwsze 4 znaki kodu strefy (np. CD54 z CD540510).
# Nazwy prowincji sprawdziłem na nazwach stref zawartych w danych (patrz
# SENTINELS niżej). Wpis CD10 (Kinshasa) nie występuje w danych stref
# i nie był w ten sposób potwierdzony.
PROVINCES = {
    "CD10": "Kinshasa",
    "CD42": "Sud-Ubangi",
    "CD43": "Nord-Ubangi",
    "CD51": "Tshopo",
    "CD52": "Bas-Uélé",
    "CD53": "Haut-Uélé",
    "CD54": "Ituri",
    "CD61": "Nord-Kivu",
    "CD62": "Sud-Kivu",
}

# Kod zastępczy dla wierszy, w których źródło nie podało strefy.
UNKNOWN_CODE = "UNKNOWN"

# "Strażnicy": znane miasta/strefy i prowincje, w których leżą. Skrypt sprawdza,
# czy dane zgadzają się z tabelą PROVINCES. Gdyby kiedyś kody się zmieniły,
# dostaniemy ostrzeżenie zamiast cichego błędu.
SENTINELS = {
    "Bunia": "CD54", "Butembo": "CD61", "Goma": "CD61", "Isiro": "CD53",
    "Buta": "CD52", "Makiso-Kisangani": "CD51", "Miti-Murhesa": "CD62",
}


# =============================================================================
# WCZYTYWANIE
# =============================================================================

def latest_file(prefix: str) -> Path:
    """Najnowszy plik o danym przedrostku (nazwy zawierają datę RRRRMMDD)."""
    files = sorted(BRONZE.glob(f"{prefix}_*.csv"))
    if not files:
        raise FileNotFoundError(f"brak plików {prefix}_*.csv w {BRONZE}")
    return files[-1]


def load_confirmed(path: Path) -> pd.DataFrame:
    """Wczytaj plik HDX i zostaw potwierdzone przypadki i zgony.

    Kolumny wynikowe: date, level, zone_code, zone_name, zone_name_source,
    measure, value.
    """
    df = pd.read_csv(path)
    df["date"] = pd.to_datetime(df["reference_date"], errors="coerce")
    df["value"] = pd.to_numeric(df["value"], errors="coerce")
    keep = (df["measure"].isin(["cases", "deaths"])
            & (df["case_classification"] == "confirmed")
            & df["date"].notna() & df["value"].notna())
    # W danych są wiersze poziomu 3 BEZ kodu i nazwy strefy (w czerwcu i lipcu
    # 2026; źródło nie wiedziało, do której strefy je przypisać). Mają realne
    # wartości, więc ich NIE wyrzucamy: zbieramy je w jedną "strefę
    # nieznaną" o kodzie UNKNOWN, żeby sumy się zgadzały i było je widać.
    no_code = df["location_code"].isna() & (df["location_level"].astype(str) == "3")
    df.loc[no_code, "location_code"] = UNKNOWN_CODE
    df.loc[no_code, "location_name"] = "(strefa nieznana w źródle)"
    df.loc[no_code, "location_name_source"] = "(brak)"
    return (df[keep]
            .rename(columns={"location_level": "level",
                             "location_code": "zone_code",
                             "location_name": "zone_name",
                             "location_name_source": "zone_name_source"})
            [["date", "level", "zone_code", "zone_name",
              "zone_name_source", "measure", "value"]])


# =============================================================================
# SŁOWNIK STREF
# =============================================================================

def province_name(code: str) -> str:
    if code[:4] == UNKNOWN_CODE[:4]:
        return "NIEPRZYPISANE (brak kodu strefy)"
    return PROVINCES.get(code[:4], f"NIEZNANA ({code[:4]})")


def build_zone_dim(zones: pd.DataFrame) -> pd.DataFrame:
    """Jedna linia na strefę: kod, nazwa, prowincja, warianty nazw, pierwszy raport.

    Za nazwę kanoniczną bierzemy `location_name` (spójną z kodem), a nazwy
    z sprawozdań (`location_name_source`, np. "Mongbwalu") zachowujemy jako
    warianty, żeby dało się je odszukać.
    """
    g = zones.groupby("zone_code")
    dim = pd.DataFrame({
        "zone_name": g["zone_name"].agg(lambda s: s.mode().iat[0]),
        "name_variants": g["zone_name_source"].agg(
            lambda s: " | ".join(sorted(set(s.dropna().astype(str))))),
        "first_report_date": g["date"].min().dt.strftime("%Y-%m-%d"),
    }).reset_index()
    dim["province_code"] = dim["zone_code"].str[:4]
    dim["province_name"] = dim["province_code"].map(province_name)
    return dim[["zone_code", "zone_name", "province_code", "province_name",
                "first_report_date", "name_variants"]]


def check_sentinels(dim: pd.DataFrame) -> list[str]:
    """Sprawdź zgodność kodów prowincji ze znanymi miastami (ostrzeżenia)."""
    warnings = []
    for zone_name, expected in SENTINELS.items():
        found = dim[dim["zone_name"] == zone_name]
        if found.empty:
            continue   # strefy nie ma w danych – nie ma czego sprawdzać
        actual = found["province_code"].iat[0]
        if actual != expected:
            warnings.append(f"{zone_name}: oczekiwano {expected}, jest {actual}")
    return warnings


# =============================================================================
# STREFA x DZIEŃ
# =============================================================================

def fill_measure(zones: pd.DataFrame, measure: str,
                 calendar: list[pd.Timestamp], codes: list[str]):
    """Zbuduj tabele strefa x dzień dla jednej miary (przypadki albo zgony).

    Zwraca trzy tabele o tym samym kształcie (dni x strefy):
      cum    – wartość skumulowana (po uzupełnieniu braków),
      status – "observed" / "carried_forward" / "assumed_zero",
      new    – przyrost od poprzedniego dnia raportowania.
    """
    wide = (zones[zones["measure"] == measure]
            .pivot_table(index="date", columns="zone_code", values="value",
                         aggfunc="last")          # "last": na wypadek duplikatu
            .reindex(index=calendar, columns=codes))
    wide.index.name = "date"

    observed = wide.notna()
    carried = wide.ffill()                        # przenieś ostatnią znaną wartość
    # Status każdej komórki: zmierzona, przeniesiona z poprzedniego dnia albo
    # założone zero. np.where działa jak "jeśli... to... w przeciwnym razie".
    status = pd.DataFrame(
        np.where(observed, "observed",
                 np.where(carried.notna(), "carried_forward", "assumed_zero")),
        index=wide.index, columns=wide.columns)

    # WYJĄTEK dla "strefy nieznanej". Źródło zbierało w niej wartości
    # niemożliwe do przypisania tylko w czerwcu i lipcu (ostatni wpis 20 lipca).
    # Gdybyśmy przenosili jej ostatnią wartość dalej, liczylibyśmy te
    # przypadki drugi raz: po przypisaniu do konkretnych stref suma stref
    # zgadza się z krajową BEZ tej wartości. Dlatego po jej ostatnim wpisie
    # zakładamy 0 (status "closed_assumed_zero"). Powstały w ten sposób
    # ujemny przyrost jest poprawną korektą i dostaje flagę spadku.
    if UNKNOWN_CODE in wide.columns:
        last_obs = wide[UNKNOWN_CODE].last_valid_index()
        if last_obs is not None:
            after = wide.index > last_obs
            carried.loc[after, UNKNOWN_CODE] = 0
            status.loc[after, UNKNOWN_CODE] = "closed_assumed_zero"

    cum = carried.fillna(0).astype("int64")       # przed 1. wpisem zakładamy 0
    # Przyrost: różnica względem poprzedniego dnia; dla pierwszego dnia serii
    # poprzednia wartość to 0, więc przyrost = wartość.
    new = cum.diff().fillna(cum).astype("int64")
    return cum, status, new


def to_long(frame: pd.DataFrame, name: str) -> pd.DataFrame:
    """Zamień tabelę dni x strefy na format długi (date, zone_code, wartość)."""
    return frame.reset_index().melt(id_vars="date", var_name="zone_code",
                                    value_name=name)


def build_zone_daily(zones: pd.DataFrame, dim: pd.DataFrame) -> pd.DataFrame:
    # Kalendarz stref: dni, w które istnieje JAKIKOLWIEK wpis na poziomie stref.
    # Nie dokładamy dni, które mają tylko liczby krajowe – nie mielibyśmy czym
    # ich wypełnić poza zmyślaniem.
    calendar = sorted(zones["date"].unique())
    codes = sorted(zones["zone_code"].unique())

    cases_cum, cases_status, cases_new = fill_measure(zones, "cases", calendar, codes)
    deaths_cum, deaths_status, deaths_new = fill_measure(zones, "deaths", calendar, codes)

    out = to_long(cases_cum, "cases_cum")
    for frame, name in ((deaths_cum, "deaths_cum"), (cases_new, "cases_new"),
                        (deaths_new, "deaths_new"),
                        (cases_status, "cases_status"),
                        (deaths_status, "deaths_status")):
        out = out.merge(to_long(frame, name), on=["date", "zone_code"])

    # Flagi: wartość skumulowana nie powinna maleć.
    out["flag_cases_decrease"] = out["cases_new"] < 0
    out["flag_deaths_decrease"] = out["deaths_new"] < 0

    out = out.merge(dim[["zone_code", "zone_name", "province_code",
                         "province_name"]], on="zone_code", how="left")
    out = out.sort_values(["date", "zone_code"]).reset_index(drop=True)
    out["date"] = out["date"].dt.strftime("%Y-%m-%d")
    return out[["date", "province_code", "province_name", "zone_code",
                "zone_name", "cases_cum", "deaths_cum", "cases_new",
                "deaths_new", "cases_status", "deaths_status",
                "flag_cases_decrease", "flag_deaths_decrease"]]


# =============================================================================
# PROWINCJA x DZIEŃ
# =============================================================================

def build_province_daily(zone_daily: pd.DataFrame) -> pd.DataFrame:
    """Sumy po prowincjach. Przyrost prowincji to suma przyrostów jej stref."""
    cols = ["cases_cum", "deaths_cum", "cases_new", "deaths_new"]
    g = zone_daily.groupby(["date", "province_code", "province_name"])
    out = g[cols].sum().reset_index()
    out["zones_reporting"] = g["zone_code"].nunique().values
    return out


# =============================================================================
# KRAJ x DZIEŃ
# =============================================================================

def seven_day_avg(df: pd.DataFrame, col: str) -> pd.Series:
    """Średni dzienny przyrost w oknie około 7 dni.

    Bierzemy ostatni raport z dnia (t - 7 dni) lub wcześniejszego i dzielimy
    różnicę przez FAKTYCZNĄ liczbę dni między raportami (>= 7). Dzięki temu
    luki w raportowaniu nie fałszują wyniku. Dla pierwszych 7 dni serii: brak.
    """
    left = df[["date", col]].copy()
    left["t7"] = left["date"] - pd.Timedelta(days=7)
    right = df[["date", col]].rename(columns={"date": "d7", col: "v7"})
    m = pd.merge_asof(left.sort_values("t7"), right.sort_values("d7"),
                      left_on="t7", right_on="d7")
    span = (m["date"] - m["d7"]).dt.days
    m["avg"] = (m[col] - m["v7"]) / span
    return m.set_index("date")["avg"].reindex(df["date"]).round(1).values


def build_national_daily(df: pd.DataFrame, zone_daily: pd.DataFrame) -> pd.DataFrame:
    nat = (df[df["level"].astype(str) == "0"]
           .pivot_table(index="date", columns="measure", values="value",
                        aggfunc="last").sort_index()
           .rename(columns={"cases": "cases_cum", "deaths": "deaths_cum"})
           .reset_index())
    # Kraj NIE jest uzupełniany: dni bez raportu krajowego po prostu nie ma.
    nat["days_since_prev_report"] = nat["date"].diff().dt.days
    for m in ("cases", "deaths"):
        cum = f"{m}_cum"
        nat[f"{m}_new_since_prev"] = nat[cum].diff()
        nat[f"{m}_avg_daily_7d"] = seven_day_avg(nat, cum)
        nat[f"flag_{m}_decrease"] = nat[f"{m}_new_since_prev"] < 0

    # Porównanie z sumą stref w tych dniach, w które istnieją dane stref.
    z = zone_daily.copy()
    z["date"] = pd.to_datetime(z["date"])
    zsum = z.groupby("date")[["cases_cum", "deaths_cum"]].sum().rename(
        columns={"cases_cum": "zone_sum_cases", "deaths_cum": "zone_sum_deaths"})
    nat = nat.merge(zsum, on="date", how="left")
    nat["unassigned_cases"] = nat["cases_cum"] - nat["zone_sum_cases"]
    nat["unassigned_deaths"] = nat["deaths_cum"] - nat["zone_sum_deaths"]

    nat["date"] = nat["date"].dt.strftime("%Y-%m-%d")
    return nat


# =============================================================================
# PODSUMOWANIE
# =============================================================================

def build_summary(zone_daily: pd.DataFrame, prov: pd.DataFrame,
                  nat: pd.DataFrame, dim: pd.DataFrame,
                  warnings: list[str], source: Path) -> str:
    last = zone_daily["date"].max()
    L = ["# Podsumowanie warstwy silver", "",
         f"Plik źródłowy (bronze): `{source.name}`",
         f"Ostatnia data stref: {last}", "",
         f"- Stref w słowniku: **{len(dim)}**; prowincji: "
         f"**{dim['province_code'].nunique()}**.",
         f"- Wierszy w zone_daily: **{len(zone_daily)}**."]

    for m, label in (("cases", "przypadki"), ("deaths", "zgony")):
        st = zone_daily[f"{m}_status"].value_counts()
        total = int(st.sum())
        L.append(f"- Status wartości ({label}): " + ", ".join(
            f"{k} {v} ({v / total:.0%})" for k, v in st.items()) + ".")
        L.append(f"- Spadki wartości skumulowanej w strefach ({label}): "
                 f"**{int(zone_daily[f'flag_{m}_decrease'].sum())}** wierszy.")

    L += ["", f"## Prowincje, stan na {last}", "",
          "| prowincja | przypadki | zgony | stref |", "|---|---:|---:|---:|"]
    p = prov[prov["date"] == last].sort_values("cases_cum", ascending=False)
    for _, r in p.iterrows():
        L.append(f"| {r['province_name']} | {int(r['cases_cum'])} | "
                 f"{int(r['deaths_cum'])} | {int(r['zones_reporting'])} |")

    n = nat[nat["date"] == last]
    if len(n):
        r = n.iloc[0]
        L += ["", f"## Kraj kontra suma stref, {last}", "",
              f"- Przypadki: kraj {int(r['cases_cum'])}, strefy "
              f"{int(r['zone_sum_cases'])}, nieprzypisane **{int(r['unassigned_cases'])}**.",
              f"- Zgony: kraj {int(r['deaths_cum'])}, strefy "
              f"{int(r['zone_sum_deaths'])}, nieprzypisane **{int(r['unassigned_deaths'])}**."]

    L += ["", "## Kontrola słownika prowincji"]
    L += ([f"- OSTRZEŻENIE: {w}" for w in warnings] if warnings
          else ["- Znani \"strażnicy\" (np. Bunia, Butembo, Goma) leżą w "
                "oczekiwanych prowincjach."])
    return "\n".join(L) + "\n"


def main() -> None:
    SILVER.mkdir(parents=True, exist_ok=True)
    source = latest_file("hdx_pinned")
    df = load_confirmed(source)
    zones = df[df["level"].astype(str) == "3"]

    dim = build_zone_dim(zones)
    warnings = check_sentinels(dim)
    zone_daily = build_zone_daily(zones, dim)
    prov = build_province_daily(zone_daily)
    nat = build_national_daily(df, zone_daily)

    dim.to_csv(SILVER / "zone_dim.csv", index=False)
    zone_daily.to_csv(SILVER / "zone_daily.csv", index=False)
    prov.to_csv(SILVER / "province_daily.csv", index=False)
    nat.to_csv(SILVER / "national_daily.csv", index=False)
    summary = build_summary(zone_daily, prov, nat, dim, warnings, source)
    (SILVER / "silver_summary.md").write_text(summary, encoding="utf-8")
    print(summary)


if __name__ == "__main__":
    main()
