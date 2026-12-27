# OpenSky airport arrivals downloader (Trino)

`download_arrivals_trino.py` downloads every flight that arrived at New York JFK (`KJFK`)
from the [OpenSky Trino database](https://openskynetwork.github.io/opensky-api/trino.html)
and saves it as CSV files. It uses the [pyopensky](https://mode-s.org/pyopensky/) library.

It replaces the old REST API downloader (`download_arrivals.py`). The files have the same
columns and names, and the content is the same (checked flight by flight on all
519,814 flights both versions had). Trino has no daily credit limit, so all of 2023 to now
downloads in about 4 minutes instead of days.

## Setup

You need Python 3.10 or newer and an OpenSky account **with Trino access**: an account at
<https://opensky-network.org>, then a data access request at
<https://opensky-network.org/my-opensky/request-data> (it's for research use, so give your
university and the course).

1. **Install the dependency** (`pyopensky`). From the repo root, in PowerShell:

   ```powershell
   py -m venv .venv
   .\.venv\Scripts\Activate.ps1
   pip install -r pipeline/download_flight_data/requirements.txt
   ```

   Linux / macOS: `python -m venv .venv`, `source .venv/bin/activate`, same `pip install`.
   On Windows use `py` to create the venv: `python` can point to another installation
   (MSYS2, for example) that doesn't create a `Scripts` folder.

2. **Put your login in pyopensky's settings file.** Find where it is:

   ```powershell
   python -c "from pyopensky.config import opensky_config_dir; print(opensky_config_dir)"
   ```

   On Windows that's `C:\Users\<you>\AppData\Local\pyopensky\pyopensky\settings.conf`
   (created on the first import). Fill in the `[default]` section:

   ```ini
   [default]
   username = your_username_in_lowercase
   password = your_password
   ```

   Usernames are stored in lowercase by OpenSky, so write it in lowercase. The file is
   outside the repo, so the password can't get committed by accident. Instead of the file
   you can also set the environment variables `OPENSKY_USERNAME` and `OPENSKY_PASSWORD`.
   If neither is set, pyopensky opens a browser login, which doesn't work in a pod.

## Usage

Run it from this folder:

```bash
python download_arrivals_trino.py                                # 2023-01-01 to yesterday
python download_arrivals_trino.py --start 2026-11-01 --end 2026-11-30
```

| Option             | Meaning                                                  | Default                       |
| ------------------ | -------------------------------------------------------- | ----------------------------- |
| `--airport`        | ICAO airport code (`KJFK`, not `JFK`)                    | `KJFK`                        |
| `--start`, `--end` | First and last day, `YYYY-MM-DD`, in UTC. Both included. | `2023-01-01` / yesterday      |
| `--out`            | Output folder                                            | `data/opensky_trino_arrivals` |

The files end up in folders like
`data/opensky_trino_arrivals/airport=KJFK/year=2025/month=01/2025-01-01_2025-01-02.csv`
(one file per 2 days, never crossing a month). A file holds the flights whose `lastSeen`
is in its two days, sorted by `lastSeen`.

**Running it again** only downloads the months that are missing files, so it's safe to
rerun any time. To refresh a month (for example the last one, see below), delete its
files first.

## What we have (checked 2026-12-01)

- **2023-01-01 to 2026-11-30: 892,729 arrivals at KJFK in 728 files (94 MB).**
- **Nothing before 2023.** OpenSky's docs say the flights table goes back to 2016, and
  the days are there, but for our accounts every day before 2023-01-01 returns no rows.
  OpenSky confirmed that they only have data from 2023 at the moment.
- **Known outages** (OpenSky lost the data, listed in their docs): days with fewer
  flights than normal, and one missing file.
  - 2023-12-03..04 has no flights, so there's no file for it (the files before and after
    are short as well; the outage was 2 Dec 08:00 to 5 Dec 03:00 UTC).
  - Shorter days: 2023-01-02/03, 2023-01-18 to 23, 2023-06-21, 2023-11-15/16,
    2023-11-20, 2024-05-20/21, 2026-01-02/03, 2026-01-24.
- **The newest days can be incomplete** for a few days after the date (OpenSky processes
  them in batches). Delete the last few files and run the script again a few days later.

## How the script uses Trino

OpenSky has strict performance rules for the shared database (users who ignore them get
banned), and the script follows them:

- **Always filter on the partition column.** `flights_data4` is split into days (`day` =
  the UTC day of `lastseen`), and every query has `day >= ... AND day < ...`, so Trino
  only reads those days.
- **Small queries, one at a time.** One query per month (~47 queries for 2023 to now),
  never in parallel. Each user may run 2 queries at a time, and queries that would scan
  more than 100 GB are rejected.
- **Only the small columns.** The `track` column (whole trajectories) is never read.
- `cached=False`: pyopensky would otherwise keep a second copy of every result in its
  cache folder.

You can watch your queries (and kill one) on <https://trino.opensky-network.org/ui/>.

## The CSV columns

| Column                                      | Meaning                                                                                   |
| ------------------------------------------- | ----------------------------------------------------------------------------------------- |
| `icao24`                                    | Aircraft transponder address (identifies the plane)                                       |
| `callsign`                                  | Flight callsign, e.g. `DAL9889`. The first 3 letters are the airline (DAL = Delta)        |
| `estDepartureAirport`                       | Where the flight most likely came from. Empty if OpenSky couldn't tell (about 18% at JFK) |
| `estArrivalAirport`                         | The airport you asked for                                                                 |
| `firstSeen`, `lastSeen`                     | First and last time OpenSky saw the plane, Unix seconds, UTC                              |
| `firstSeen_utc`, `lastSeen_utc`             | The same times as readable UTC dates                                                      |
| `est...HorizDistance`, `est...VertDistance` | Distance in metres from the airport at first/last sighting                                |
| `...CandidatesCount`                        | How many airports OpenSky considered                                                      |

## Things to know

- **Times are UTC, not New York time.** New York is 5 hours behind UTC in winter and
  4 hours behind in summer (daylight saving). So a plane that lands at JFK at
  **21:00 on 1 January, New York time**, is stored as **02:00 on 2 January** in
  `lastSeen_utc`, and it is in the file for 2 January. If you count "arrivals per day"
  straight from the UTC dates, every evening flight after 19:00 (20:00 in summer) gets
  counted on the next day. Convert to New York time first, for example in Spark:
  ```python
  from pyspark.sql import functions as F
  df = df.withColumn("lastSeen_ny",
                     F.from_utc_timestamp(F.to_timestamp("lastSeen_utc"), "America/New_York"))
  ```
  Then group by the date of `lastSeen_ny`.
- **`lastSeen` is close to, but not exactly, the landing time.** It's the last time a
  receiver picked the plane up.
- **Flights with an unknown arrival airport are missing.** OpenSky guesses the airports
  from the positions it received; if it can't tell, `estarrivalairport` is empty and the
  flight doesn't match `KJFK`.
- **Where the files go next:** `pipeline/converter/convert_to_avro.py` and `pipeline/streaming/` read this
  folder (`FLIGHTS_DATA_DIR`).
