# NYC Traffic Monitor

Homework 1 — Stream Processing with Apache Flink  

A traffic monitoring system that replays historical New York City road measurements through Apache Kafka and processes them using Apache Flink. It implements event-time window analytics, stateful traffic notifications and a live Streamlit dashboard.

## Architecture

```mermaid
flowchart TD
    D[NYC DOT Traffic Speeds API] --> C[CSV dataset]
    C --> P[Python producer]
    P --> I[Kafka: traffic-input]
    I --> F[Flink: event timestamps and watermarks]
    F --> A[Keyed 15-minute window analytics]
    F --> M[Keyed state and event-time timers]
    A --> O[Kafka: traffic-analytics]
    M --> N[Kafka: traffic-alerts]
    A --> L[Kafka: traffic-late]
    O --> S[Streamlit dashboard]
    N --> S
```

Kafka runs in Docker; the Python programs and Java Flink application run on the host. The supplied standalone Compose configuration uses a single Kafka 3.9.0 broker/controller, compatible with the course's localhost:9092 setup. Each topic has three partitions and replication factor one. Flink runs locally with source parallelism one and default downstream parallelism two.

## Dataset and preprocessing

- **Source:** [NYC DOT Traffic Speeds — NYC Open Data](https://data.cityofnewyork.us/Transportation/DOT-Traffic-Speeds/i4gi-tjb9).
- **Selected period:** October 1, 2026, 06:00–08:00, New York local time (end exclusive).
- **Partitioning key:** `link_id`, identifying a road segment. The same identifier is used as the actual Kafka record key and as Flink's `keyBy` key.
- **Event time:** `data_as_of`, converted to Unix epoch milliseconds, interpreting timezone-naive values in `America/New_York`.
- **Measurements:** speed in mph and travel time in seconds; road name and borough are retained for display.

The producer rejects invalid identifiers/timestamps, nonnumeric or non-finite measurements, speeds outside [0, 120] mph and nonpositive travel times. Duplicate `(link_id, timestamp)` pairs are removed, and accepted events are sorted chronologically before delay simulation.

| Data quality metric | Observed value |
|---|---:|
| Downloaded rows | 3,000 |
| Original road segments | 125 |
| Accepted rows | 1,916 |
| Rejected rows | 1,084 (36.13%) |
| Duplicate accepted identifiers/timestamps | 0 |
| Accepted road segments | 83 |

All rejected rows had zero travel time and status `-101`. Of the accepted records, 1,801 had status `0` and 115 had status `-101`. The status field is not used as a validity flag: the [NYC DOT metadata](https://www.nyc.gov/html/dot/downloads/pdf/metadata-trafficspeeds.pdf) describes it as an artifact. Numerically plausible measurements are retained without assuming a meaning for undocumented status codes. Numerical validation does not guarantee physical measurement accuracy. The accepted stream contains approximately 16 observations per original minute across all roads.

The dataset is not included in the repository; `download_data.py` retrieves it from the public API.

### Example input message

Kafka key: `4620314`

```json
{
  "link_id": "4620314",
  "link_name": "MDE S HARLEM RIVER PARK - GWB W AMSTERDAM AVENUE UPPER LEVEL",
  "borough": "Bronx",
  "timestamp": 1790848806000,
  "speed_mph": 6.83,
  "travel_time_s": 618.0
}
```

## Processing logic

### Producer

The Python producer simulates historical traffic arriving in real time. The default acceleration is 120×, so two historical hours are replayed in about one actual minute. A seeded random generator selects events for simulated delays (probability 0.20, maximum 120 historical seconds). A min-heap schedules delivery, allowing later observations to overtake delayed ones without changing their original event timestamps. Kafka acknowledgements and idempotent production are enabled; rerunning the producer still appends another copy of the input unless the topic is reset.

### Analytical module

`StatsAggregate` and `WindowResult` calculate per-road statistics in nonoverlapping 15-minute event-time windows using incremental aggregation:

- Measurement count, average/minimum/maximum speed.
- Average travel time.
- Fraction of observations with speed below 20 mph.

Results include the road identifier and window boundaries and are published as JSON to `traffic-analytics`. Events arriving after their analytical windows expire are routed to `traffic-late`.

### Event-driven module

`Monitor` uses Flink managed `MapState`, `ValueState` and event-time timers independently for each road. Accepted observations are buffered and processed in timestamp order when their timers become due.

| Notification | Condition |
|---|---|
| `CONGESTION_START` | At least three consecutive observations below 20 mph spanning at least eight event-time minutes |
| `CONGESTION_END` | Active congestion followed by a reading at or above the speed threshold |
| `MISSING_DATA` | No newer valid observation by the 15-minute event-time inactivity deadline |
| `DATA_RESUMED` | Valid observations resume after a missing-data notification |
| `LATE_EVENT` | Observation arrives at or behind the monitor's current watermark and is ignored by this branch |

A reading exactly at the inactivity deadline takes precedence if it was accepted in time. Missing data resets the congestion sequence without asserting traffic recovery. These rules are demonstration heuristics, not official NYC congestion or sensor-failure definitions. Notifications are published as keyed JSON to `traffic-alerts`.

### Watermarks and delivery

The bounded-out-of-orderness watermark tolerance is 150 event-time seconds: 30 seconds above the configured maximum simulated delay of 120 seconds. The largest observed producer disorder was 119 seconds. The margin accommodates the tested disorder; it is not a guarantee against arbitrary network delays or partition interleavings. No idleness timeout is configured, so inactive partitions can hold back progress. Checkpointing is enabled every two seconds and Kafka sinks use at-least-once delivery.

## Prerequisites

- Docker Desktop (or Docker Engine with Compose v2).
- Java 17 (JDK), Maven, Python 3.10+ and Git.
- Internet access for dependency and dataset downloads.
- Available local ports 9092 (Kafka) and 8501 (dashboard).

On macOS with Homebrew, install Java and Maven if needed:

```bash
brew install openjdk@17 maven
export JAVA_HOME="$(brew --prefix openjdk@17)/libexec/openjdk.jdk/Contents/Home"
export PATH="$JAVA_HOME/bin:$PATH"
java -version
mvn -version
```

Ensure Java 17 is active in every terminal used for building or launching Flink. Start Docker Desktop before proceeding. If the course starter Kafka container already occupies the name `kafka` or port 9092, stop/remove it from its own Compose directory before starting this project's infrastructure.

## Setup

Run all commands from the root of this repository, using Bash or a compatible shell. Activate the virtual environment in each terminal that runs Python.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m unittest discover -s tests -v
python download_data.py
./start.sh
mvn -f flink-app/pom.xml clean package
```

`start.sh` waits for Kafka readiness and creates the four topics. The Maven build creates `flink-app/target/traffic-stream-1.0.0.jar` (Flink 2.3.0, Kafka connector 5.1.0-2.3, Java 17).

To download a different historical interval:

```bash
python download_data.py --start 2026-10-01T09:00:00 --end 2026-10-01T12:00:00
```

Use the same CSV for both offset experiments. Counts may differ if the public API data changes or a different interval is selected.

## Experiment 1 — Latest offset (live replay)

Start with empty traffic topics and a fresh consumer group. For a repeated experiment, stop all traffic applications and reset all four topics first (see **Resetting and stopping** below). Choose fresh group names for repeated runs and adjust the commands consistently.

**Terminal A — Flink:**

```bash
java -Xmx1536m -jar flink-app/target/traffic-stream-1.0.0.jar \
  --offset latest --group traffic-latest-demo
```

**Terminal B — readiness:**

```bash
source .venv/bin/activate
python wait_ready.py --group traffic-latest-demo
```

Wait for `Checkpointed offsets for traffic-latest-demo: [0, 0, 0]` before producing records. Otherwise, a latest source could skip records sent before its starting offsets are initialized.

**Terminal C — timing monitor:**

```bash
source .venv/bin/activate
# Fresh manifest required; back up previous results before reusing filenames.
rm -f runs/latest-producer.json
python measure_run.py --group traffic-latest-demo \
  --manifest runs/latest-producer.json --output runs/latest.json
```

**Terminal B — producer (immediately after starting the monitor):**

```bash
python producer.py --speed 120 --seed 42 \
  --delay-probability 0.2 --max-delay-seconds 120 \
  --manifest runs/latest-producer.json
```

**Optional Terminal D — live dashboard:**

```bash
source .venv/bin/activate
streamlit run dashboard.py
```

Open [http://localhost:8501](http://localhost:8501). Start before the producer if you want to watch the stream develop. The dashboard also reads retained results when started later. It shows speed and travel-time charts per road, latest window summaries, and notification-type filters. Chart times are New York local time. Buffers are capped and displayed records are deduplicated; Kafka retains the underlying output records according to its retention settings.

The monitor terminates automatically after the producer finishes, all input offsets are checkpoint-committed and output offsets are stable for five seconds. It writes `runs/latest.json` and `runs/latest.metrics.json`. Flink remains running because the source is unbounded.

## Experiment 2 — Earliest offset (historical backlog)

Stop Flink and the dashboard with Ctrl+C. **Keep Kafka running and preserve `traffic-input`.** Delete only output topics so results do not mix:

```bash
for t in traffic-analytics traffic-alerts traffic-late; do
  docker exec kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 --delete --topic "$t"
done
docker exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --list
```

Confirm the three output topics have disappeared, then recreate them:

```bash
./topics.sh
```

**Terminal C — timing monitor:**

```bash
source .venv/bin/activate
python measure_run.py --group traffic-earliest-demo \
  --manifest runs/latest-producer.json --output runs/earliest.json
```

**Terminal A — Flink (immediately after starting the monitor):**

```bash
java -Xmx1536m -jar flink-app/target/traffic-stream-1.0.0.jar \
  --offset earliest --group traffic-earliest-demo
```

Do not rerun the producer. Flink reads the same retained input. Once the monitor finishes, compare results in a Python terminal:

```bash
python compare_runs.py runs/latest.json runs/earliest.json
cat runs/latest.metrics.json
cat runs/earliest.metrics.json
```

The comparison checks complete JSON record multisets (including duplicate counts), ignoring differences in output order. The timing monitor requires fresh topics with offsets starting at zero and fresh group identifiers.

## Experiment 3 — Bounded source (additional diagnostic)

Stop the earliest Flink job and dashboard, reset only the output topics as in Experiment 2 and keep the input intact. Run:

```bash
java -Xmx1536m -jar flink-app/target/traffic-stream-1.0.0.jar \
  --offset earliest --group traffic-bounded-demo --bounded true
```

Wait for the Java process to finish normally, then run:

```bash
python inspect_topics.py --output runs/bounded.json
python compare_runs.py runs/earliest.json runs/bounded.json
```

The comparison script labels its first and second arguments `latest` and `earliest` regardless of their actual execution mode. In this comparison they represent unbounded earliest and bounded earliest, respectively.

## Experimental results

Observed locally using the selected dataset, 120× replay, seed 42, 120-second maximum delay, 150-second watermark tolerance and the default Flink processing parameters.

| Metric | Latest (timed repeat) | Earliest | Bounded earliest |
|---|---:|---:|---:|
| Input records | 1,916 | 1,916 | 1,916 |
| Finalized analytical windows | 566 | 566 | 649 |
| Notifications | 73 | 73 | 157 |
| Late analytical records | 0 | 0 | 0 |
| Unfinished nonempty windows | 83 | 83 | 0 |
| Last finalized window end (NY time) | 07:45 | 07:45 | 08:00 |
| Monitored duration | 89.631 s | 25.168 s | Not measured |

The original latest run and its timed repeat produced identical captured JSON records. Both producer runs reported 280 out-of-order events (14.61%) and maximum disorder of 119 seconds; producer durations were 59.885 s and 59.889 s, respectively. The latest and earliest snapshots also matched exactly. No `LATE_EVENT` notifications were observed.

Earliest reached the operational completion condition sooner because all historical records were immediately available. The measured times include manual launch delays, checkpoints and a five-second stabilization period; earliest includes Flink startup, while latest starts monitoring after Flink readiness and includes the accelerated replay. These durations are not an isolated engine-throughput benchmark.

The last observation occurred at 07:58:12 NYC time. With a 150-second tolerance, the ordinary watermark cannot exceed approximately 07:55:42 (the combined partition watermark can be lower). Therefore, the unbounded jobs cannot close the final 07:45–08:00 windows merely by waiting after production stops. Zero Kafka lag does not imply all event-time operations are complete.

Bounded execution advances event time to a terminal watermark and finalizes all 649 nonempty windows, adding 83 window results and 84 notifications (one congestion recovery and 83 inactivity notifications). The latter are associated with the final observations of road segments and reflect the replay boundary, not proven physical sensor failures.

## Configuration

Producer arguments are available through `python producer.py --help`.

| Producer argument | Default |
|---|---|
| `--input` | `data/traffic.csv` |
| `--speed` | `120` |
| `--delay-probability` | `0.2` |
| `--max-delay-seconds` | `120` |
| `--seed` | `42` |
| `--manifest` | `runs/producer.json` |

Pass Flink arguments after the JAR filename:

| Flink argument | Default |
|---|---|
| `--offset` | `earliest` |
| `--watermark-seconds` | `150` |
| `--window-minutes` | `15` |
| `--gap-minutes` | `15` |
| `--slow-mph` | `20` |
| `--parallelism` | `2` (source fixed at 1) |
| `--bounded` | `false` (true requires earliest) |
| `--bootstrap` | `localhost:9092` |

Use `--group` to select a fresh consumer group. Keep processing settings constant when comparing offsets. If increasing producer delays, reconsider the watermark tolerance. Changing the analytical window duration does not change the event-driven congestion rule.

## Diagnostics and resetting

Inspect raw Kafka records or checkpoint-committed consumer offsets:

```bash
python consume_messages.py traffic-analytics
# Alternatively: traffic-input, traffic-alerts or traffic-late
```

```bash
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group traffic-latest-demo
python inspect_topics.py --output runs/snapshot.json
```

To repeat the **entire** experiment, stop Flink, producer and dashboard, back up run files, and delete all four traffic topics:

```bash
for t in traffic-input traffic-analytics traffic-alerts traffic-late; do
  docker exec kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 --delete --topic "$t"
done
docker exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --list
```

After confirming deletion, run `./topics.sh`. This destroys the previous Kafka traffic records; never delete `traffic-input` between latest and earliest comparisons.

Stop applications with Ctrl+C. `docker stop kafka` stops the existing container without removing it. `./stop.sh` removes the Compose infrastructure and associated removable volumes; do not use it between experiments. No explicit persistent named Kafka data volume is configured. Local CSV and run snapshots are unaffected by these Docker commands.

If the dashboard is empty, check Kafka readiness, input/output topics and whether latest mode was initialized before production. Reconnect/reset the dashboard after recreating output topics. SLF4J binding warnings were observed during local Java execution; they did not prevent the tested jobs from completing their processing.

## Project structure

```text
nyc-traffic-stream/
├── docker-compose.yml
├── start.sh / stop.sh / topics.sh
├── requirements.txt
├── download_data.py
├── producer.py
├── dashboard.py
├── consume_messages.py
├── wait_ready.py
├── inspect_topics.py
├── measure_run.py
├── compare_runs.py
├── flink-app/
│   ├── pom.xml
│   └── src/main/java/traffic/
│       ├── TrafficEvent.java
│       └── TrafficJob.java
├── tests/test_producer.py
├── data/                  # downloaded CSV (excluded from Git)
└── runs/                  # generated experiment files (excluded from Git)
```

## Verification and scope

Three Python unit tests passed locally, covering cleaning, timestamp conversion, deduplication and reproducible bounded-delay scheduling. Maven compilation, Kafka/Flink integration, both offset modes, the repeated latest run, bounded completion and the dashboard were successfully exercised locally on macOS. The analytical outputs were additionally checked against independent calculations from the input observations.

This is a local educational implementation, not a production traffic service. It does not claim end-to-end exactly-once delivery, multi-broker redundancy, tested crash recovery or exhaustive Java unit-test coverage. Producer preprocessing loads the selected interval into memory. The dashboard visualizes historical replay rather than current NYC traffic.
