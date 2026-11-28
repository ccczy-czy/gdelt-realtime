# GDELT 2.0 realtime events pipeline

Poll GDELT 2.0’s 15-minute event export, publish each row to Kafka, process with Spark Streaming, and upsert into MongoDB.

## How realtime fetch works

GDELT 2.0 publishes a new events file every 15 minutes. This project uses the [`gdelt`](https://pypi.org/project/gdelt/) package:

1. `producer.py` calls `gdelt` and download the **latest** 15-minute interval for the day.
2. The producer polls at minutes `:05`, `:20`, `:35`, and `:50` UTC so the new file has time to appear, skips a slice whose `DATEADDED` was already published, and sends each row as JSON to Kafka topic `gdelt.events`.
3. Spark reads that topic and upserts into MongoDB `gdelt.events` with `_id = GLOBALEVENTID`.

## Run

```bash
./run.sh              # Kafka + Mongo + producer + Spark
./run.sh cleanup      # stop containers, remove volumes and local state
```

Requirements: Docker and Python 3.9+.

Browse documents at [http://localhost:8081](http://localhost:8081) (Mongo Express) or:

```bash
docker compose exec -T mongo mongosh --quiet --eval \
  'db.getSiblingDB("gdelt").events.countDocuments()'
```

## Sample document

One stored event:

```json
{
  "_id": "1335382161",
  "GLOBALEVENTID": "1335382161",
  "SQLDATE": "20251127",
  "MonthYear": "202511",
  "Year": "2025",
  "FractionDate": "2025.8959",
  "Actor1Code": "CHN",
  "Actor1Name": "SHANGHAI",
  "Actor1CountryCode": "CHN",
  "Actor1Geo_FullName": "Shanghai, Shanghai, China",
  "Actor2Code": "BUS",
  "Actor2Name": "SERVER",
  "Actor2Type1Code": "BUS",
  "Actor2Geo_FullName": "Washington, District of Columbia, United States",
  "IsRootEvent": "0",
  "EventCode": "010",
  "EventBaseCode": "010",
  "EventRootCode": "01",
  "CAMEOCodeDescription": "Make statement, not specified below",
  "QuadClass": "1",
  "GoldsteinScale": "0",
  "NumMentions": "2",
  "NumSources": "1",
  "NumArticles": "2",
  "AvgTone": "-0.48611111111111",
  "ActionGeo_FullName": "Washington, District of Columbia, United States",
  "ActionGeo_CountryCode": "US",
  "ActionGeo_Lat": "38.8951",
  "ActionGeo_Long": "-77.0364",
  "DATEADDED": "20261127220000",
  "SOURCEURL": "https://www.pilotonline.com/2026/11/27/nvidia-blackwell-processors-china/"
}
```

### What this record means

GDELT Event rows are dyadic CAMEO events: **Actor1** did something to **Actor2**. Definitions below follow the [GDELT Event Codebook V2.0](https://data.gdeltproject.org/documentation/GDELT-Event_Codebook-V2.0.pdf).

| Field | Meaning in this sample |
| --- | --- |
| `GLOBALEVENTID` | Unique event id in the GDELT master set (`1335382161`). Do not sort by this for time; use date fields. |
| `SQLDATE` / `MonthYear` / `Year` / `FractionDate` | Day-level date of the reported event (`2025-11-27`). Even though GDELT updates every 15 minutes, these stay daily; use `DATEADDED` for 15-minute timing. |
| `Actor1Code` / `Actor1Name` / `Actor1CountryCode` | First actor: China / Shanghai (`CHN`). Empty ethnic/religion/type fields mean those attributes were not coded. |
| `Actor1Geo_*` | Where Actor1 is geographically placed (Shanghai). |
| `Actor2Code` / `Actor2Name` / `Actor2Type1Code` | Second actor: business role (`BUS`), name coded as `SERVER`. |
| `Actor2Geo_*` | Where Actor2 is placed (Washington, DC). |
| `IsRootEvent` | `0` = not marked as a lead-paragraph “root” event in the first report that mentioned it. |
| `EventCode` / `EventBaseCode` / `EventRootCode` | CAMEO action code `010` (“Make statement, not specified below”): Actor1 made a statement involving Actor2. Hierarchy: root `01`, base/full `010`. |
| `QuadClass` | High-level CAMEO bucket. `1` = Verbal Cooperation. |
| `GoldsteinScale` | Theoretical conflict/cooperation score for that CAMEO code, about −10 to +10. `0` here is neutral for this statement class. |
| `NumMentions` / `NumSources` / `NumArticles` | Coverage counts when the event was first seen in this 15-minute update (`2` / `1` / `2`). Prefer the Mentions table for finer media tracking. |
| `AvgTone` | Average tone of documents that mentioned the event (roughly −100 to +100). Slightly negative here (`≈ -0.49`). |
| `ActionGeo_*` | Estimated location of the **action** (Washington, DC, US). Type `3` is a US city. |
| `DATEADDED` | When GDELT added the event: `2026-11-27 22:00:00` UTC (15-minute resolution). |
| `SOURCEURL` | First news URL GDELT found for this event (Pilot Online article on Nvidia Blackwell processors and China). |

In plain language: GDELT coded a news mention as **Shanghai/China making a statement involving a business actor**, geographically tied to **Washington, DC**, first ingested in the **22:00 UTC** update on 2026-11-27, from the linked article.

Empty strings (for example `Actor1EthnicCode`) mean GDELT did not fill that attribute for this row.

## Layout

| Path | Role |
| --- | --- |
| `producer.py` | Fetch latest GDELT events and publish to Kafka |
| `stream.py` | Spark job: Kafka → MongoDB |
| `docker-compose.yml` | Kafka, MongoDB, Spark |
| `Dockerfile` | Spark 3.5.3 image with `pymongo` |
| `run.sh` | Start or `cleanup` the stack |
