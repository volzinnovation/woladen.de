# woladen.de

# About woladen.de
Purpose: **Find charging stations in Europe where charging your EV is fun.** Fun is defined as: Stations should be reliable and available and humans have someting to do in the vicinity of the charger. Chargers are classified into Gold/Silver/Bronce depending on the number of amenities nearby-

[woladen.de](https://woladen.de/) helps drivers find charging stations in all 27 EU countries, Switzerland, Norway and parts of the United Kingdom. Coverage varies by country and operator.

This repository contains the public web frontend, native app source trees, and frontend/app assets. Backend ingestion, deployment, provider configuration, open-static bundle generation, analytics, and management reporting live in the private sister repository `volzinnovation/Woladen.de-analytics` (and is not open source).

## Current data coverage

The **22 December 2026** catalog contains **368,997 stations** and **1,240,501 charging points** across [30 countries](#data-sources).

![Charging station locations across Europe, including the Azores, Madeira and the Canary Islands](web/img/chargers_naturalearth_purple.png)

The map shows 368,497 stations. Purple dots overlap where a station has multiple charging points. Stations without individual point records get one dot each.

The [country table](#data-sources) includes 500 stations omitted from the map. Of these, 404 have missing coordinates or fall outside the map area. The other 96 plot at least 20 km offshore based on [Natural Earth’s coastline data](https://www.naturalearthdata.com/downloads/10m-physical-vectors/10m-land/).

## What This Repo Does

- Finds European recharging stations depending on user criteria
- Augments stations with nearby amenities, e.h. Restaurants, etc., such that humans have something to do while charging the car.
- The commercial backend provides AFIR live status data from the various NAP in the EU and national open data providers.
- Displays live occupancy from `https://live-eu.woladen.de`, where available.
- Includes a web charging-stop planner that matches visible stations to a planned stop duration and needed kWh.
- Ships an installable PWA shell with conservative static caching; live, API, and data feeds remain network-first.
- Provides web, iPhone and Android app source and assets. Web site works perfectly fine, e.g. on a Tesla or NIO in-car browser.

## Project Structure

- `scripts/build_site.py`: Creates deployable `site/` bundle.
- `web/`: Frontend app (Leaflet + vanilla JS/CSS/HTML).
- `iphone/`: Native iPhone app (SwiftUI + MapKit).
- `android/`: Native Android app (Jetpack Compose + OSMDroid).
- `docs/`: Technical plans, native app notes, audits, and historical project docs.
- `site/`: Generated locally by `scripts/build_site.py` and deployed by GitHub
  Pages; it is intentionally ignored by git.
- `output/` and `test-results/`: Local generated screenshots, release assets,
  reports, and test artifacts; they are intentionally ignored by git.
- `.github/workflows/pages-deploy.yml`: GitHub Pages build + deploy.

## Data Sources

The catalog combines national registers, operator feeds and OpenStreetMap data. Where available, the app also displays live occupancy from AFIR feeds.

The [public catalog summary](https://live-eu.woladen.de/data/open_static_summary.json) lists the sources and snapshot dates for each country. The December 2026 catalog combines snapshots from 25 August (Belgium) through 22 December.

A station can have several charging points. The table counts only points with individual records. The sources for Bulgaria, Romania and Slovakia list locations only, as do the records for 732 of Croatia’s 739 stations.

| Code | Country | Stations | Charging points | Static data sources |
| --- | --- | ---: | ---: | --- |
| AT | Austria | 15,402 | 41,182 | E-Control DATEX II infrastructure table |
| BE | Belgium | 17,955 | 64,430 | Eco-Movement, EnergyVision, Group INDIGO, Monta and Road |
| BG | Bulgaria | 441 | 0 | Fines Charging locations |
| CH | Switzerland | 9,296 | 20,333 | BFE Ladestationen (OICP) |
| CY | Cyprus | 100 | 171 | Traffic4Cyprus / FixCyprus DATEX II |
| CZ | Czechia | 3,671 | 6,410 | MPO public charging station register |
| DE | Germany | 101,759 | 403,518 | Mobilithek AFIR feeds and Bundesnetzagentur |
| DK | Denmark | 2,989 | 12,418 | Monta AFIR charging points |
| EE | Estonia | 3 | 23 | Tesla DATEX II locations (partial network) |
| ES | Spain | 12,074 | 35,684 | DGT Electrolineras DATEX II |
| FI | Finland | 3,832 | 20,168 | Digitraffic AFIR DATEX II locations |
| FR | France | 40,351 | 181,601 | National access point (PAN), consolidated IRVE register |
| GB | United Kingdom | 684 | 2,406 | Monta UK (selected operators) |
| GR | Greece | 4,278 | 9,975 | Electrokinisi IDRO register |
| HR | Croatia | 739 | 13 | CRO IDRO, City of Zagreb and OpenStreetMap |
| HU | Hungary | 2,353 | 4,755 | Eco-Movement, E.ON Drive Infrastructure and MVM Mobiliti |
| IE | Ireland | 1,288 | 4,131 | Transport Infrastructure Ireland (TII) DXP |
| IT | Italy | 32,034 | 79,819 | PUN public charging API |
| LT | Lithuania | 3,681 | 18,381 | Via Lietuva DATEX II infrastructure table |
| LU | Luxembourg | 212 | 1,133 | Multi-operator DATEX II locations on data.public.lu |
| LV | Latvia | 1,137 | 3,308 | Transportdata DATEX II feeds from Eco-Movement and LVC |
| MT | Malta | 185 | 185 | Transport Malta eGIS charging points |
| NL | Netherlands | 80,659 | 198,370 | NDW / DOT-NL OCPI locations |
| NO | Norway | 5,340 | 32,462 | NOBIL API v3 |
| PL | Poland | 7,151 | 14,223 | EIPA charging point register |
| PT | Portugal | 8,741 | 19,331 | MOBI.E DATEX II infrastructure table |
| RO | Romania | 726 | 0 | OpenStreetMap charging locations |
| SE | Sweden | 9,532 | 61,572 | NOBIL API v3 |
| SI | Slovenia | 1,496 | 4,499 | Prometej IDACS infrastructure table |
| SK | Slovakia | 888 | 0 | OpenStreetMap charging locations |
| | **Total** | **368,997** | **1,240,501** | |

[© OpenStreetMap contributors](https://www.openstreetmap.org/copyright) supply charging locations and nearby amenities via Geofabrik extracts. The map uses [Natural Earth](https://www.naturalearthdata.com/) shaded relief and coastlines.

## Live Data

The web, iPhone, and Android clients obtain catalog data, station details, live
status, ratings, routing, geocoding, and bundle statistics from
`https://live-eu.woladen.de`. Bundle production and data-quality reporting are
owned by `Woladen.de-analytics`; this repository does not publish or package
catalog snapshots.

## GitHub Setup

1. In repository settings, set GitHub Pages source to `GitHub Actions`.
2. Ensure the default branch allows `github-actions[bot]` pushes (for generated artifacts).
3. Keep DNS for `woladen.de` pointed to GitHub Pages.

Provider credentials, source credentials, raw private payloads, live deployment
material, and backend deploy secrets belong in `Woladen.de-analytics`.

## Backend Boundary

The static frontend and live backends are deployed separately:

- `https://woladen.de`: static frontend from this repository
- `https://live-eu.woladen.de`: EU catalog/routing and Germany/Mobilithek
  live backend from `Woladen.de-analytics`

Useful backend smoke endpoints:

- `GET https://live-eu.woladen.de/healthz`

## Local Usage

Use Python 3.12. Create an isolated environment and install the base dependencies:

```bash
python3 -m venv .venv
source .venv/bin/activate
python3 -m pip install -r requirements.txt
```

Build site bundle:

```bash
python3 scripts/build_site.py
```

Test the built web app locally against `https://live-eu.woladen.de`:

```bash
python3 scripts/build_site.py
python3 -m http.server 4173 --directory site
```

Then open `http://localhost:4173/`.

Run the focused frontend checks after web changes:

```bash
node --test web/filtering.test.mjs web/location.test.mjs
```

## Workflow Notes

- `pages-deploy.yml` builds and deploys only the static GitHub Pages site.
- Backend/data/bundle/deploy workflows live in private `Woladen.de-analytics`.
- Native app notes live in `docs/android.md` and `docs/iphone.md`.

## Notes

- Rebuild and smoke-test generated `site/` after web changes, but do not commit
  the generated bundle.
- Keep user-facing docs/help in German and technical docs in English.
- Keep any local analytics checkout or generated data under ignored paths; do
  not commit it to this repository.
- This project has nothing to do with the older [woladen.autos](https://woladen.autos/) project.
