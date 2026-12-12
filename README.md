# Twitter Sentiment Analysis

Real-time tweet sentiment analysis with Apache Spark Streaming and Kafka — count positive and negative words as tweets flow through the pipeline, and watch the totals build up batch by batch.

> **Important — file-based stream, not the live Twitter API:** this project does **not** call the Twitter API and needs no Twitter credentials. `twitter_to_kafka.py` reads tweets line by line from a local file (`16M.txt`) and pushes them into Kafka. The "real-time" part is the streaming pipeline (Kafka → Spark Streaming), replaying stored tweets.

## What it is

A small end-to-end streaming pipeline that answers a simple question: as tweets arrive, how many positive words and how many negative words have we seen so far?

It does that by:

1. Reading stored tweets from a file and publishing them to a Kafka topic.
2. Consuming that topic with Spark Streaming in 10-second batches.
3. Matching each word against positive and negative word lists.
4. Keeping a running total of positive and negative word counts, printing it to the console, and plotting the per-batch counts over time.

## Why it matters

It is a compact, working example of the core pattern behind real-time analytics: a producer feeding a message queue, a stream processor doing the counting, and a live view of the result. The sentiment method itself is deliberately simple — dictionary/lexicon matching, no machine-learning model — so the streaming architecture, not the classifier, is the point.

## Results

No benchmark numbers, accuracy scores, or sample outputs are included in this repo, so none are claimed here. What the program produces when it runs:

- **Console output:** the running total of positive and negative words, printed after each 10-second batch (`totalCount.pprint()` in `twitterStream.py`).
- **Plot:** a Matplotlib line chart of positive vs. negative word counts per time step — positive in blue (`bo-`), negative in green (`go-`), with "Time Step" on the x-axis and "Word count" on the y-axis. The chart pops up with `plt.show()` when the 100-second run finishes.

## How it works

```
16M.txt  ──>  twitter_to_kafka.py  ──>  Kafka topic "twitterstream"
                                              (localhost:9092, ZooKeeper localhost:2181)
                                                        │
                                                        ▼
                                              twitterStream.py
                                              (Spark Streaming, 10-second batches,
                                               runs for 100 seconds)
                                                        │
                                                        ▼
                                      Console: running positive/negative totals
                                      Plot: per-batch counts over time
```

1. **Produce — `twitter_to_kafka.py`.** Opens `16M.txt`, reads it line by line, and sends each line as a message to the Kafka topic `twitterstream` via `kafka-python` (`KafkaClient("localhost:9092")`, `SimpleProducer`, async, batched every 1,000 messages or 10 seconds). It prints progress every 10,000 messages pushed.
2. **Consume and count — `twitterStream.py`.** Creates a Spark Streaming context with a 10-second batch interval and a `checkpoint` directory, then reads the `twitterstream` topic with `KafkaUtils.createDirectStream` (`metadata.broker.list: localhost:9092`). Each tweet is split on spaces, each word is checked against the positive and negative word lists, and the counts are aggregated with `reduceByKey` and kept as a running total with `updateStateByKey`.
3. **Show the result.** The running totals are printed to the console each batch, the per-batch counts are collected, and `make_plot()` draws the positive-vs.-negative line chart.

## Repo layout

| File | What it is |
| --- | --- |
| `twitter_to_kafka.py` (1,254 bytes) | Producer: reads `16M.txt` and pushes each line to the Kafka topic `twitterstream`. |
| `twitterStream.py` (2,553 bytes) | Spark Streaming consumer: counts positive/negative words, prints running totals, plots per-batch counts. |
| `positive.txt` (21,492 bytes) | Positive word list, one word per line. |
| `negative.txt` (38,078 bytes) | Negative word list, one word per line. |
| `README.md` | This file. |
| `.gitignore` | Ignores `*.pdf` files. |

Not in the repo: the tweet data file `16M.txt` (download it separately — see below), and the `checkpoint` directory, which Spark Streaming creates at run time.

## How to run

### Prerequisites

- Python with PySpark, `kafka-python`, Matplotlib, and NumPy
- Apache Kafka and ZooKeeper, with `$KAFKA_HOME` set
- Apache Spark, with `$SPARK_HOME` set

### 1. Get the tweet data

Download and extract the Twitter data zip file [here](https://drive.google.com/file/d/1K1ub__1yKOMTSNAp7f_NGiCefT6KjxXM/view?usp=sharing) and run:

```bash
unzip 16M.txt.zip
```

This should leave a file named `16M.txt` in the repo directory — that is the file `twitter_to_kafka.py` reads.

### 2. Start ZooKeeper

```bash
$KAFKA_HOME/bin/zookeeper-server-start.sh $KAFKA_HOME/config/zookeeper.properties
```

### 3. Start Kafka

```bash
$KAFKA_HOME/bin/kafka-server-start.sh $KAFKA_HOME/config/server.properties
```

### 4. Create the topic

```bash
$KAFKA_HOME/bin/kafka-topics.sh --create --zookeeper localhost:2181 --replication-factor 1 --partitions 1 --topic twitterstream
```

Check what topics you have:

```bash
$KAFKA_HOME/bin/kafka-topics.sh --list --zookeeper localhost:2181
```

### 5. Stream tweets into Kafka

```bash
python twitter_to_kafka.py
```

> Note: this program must be running when you run the analysis, otherwise you will not get any tweets.

To check that data is landing in Kafka:

```bash
$KAFKA_HOME/bin/kafka-console-consumer.sh --zookeeper localhost:2181 --topic twitterstream --from-beginning
```

### 6. Run the stream analysis

In a separate terminal, with the producer running:

```bash
$SPARK_HOME/bin/spark-submit --packages org.apache.spark:spark-streaming-kafka-0-8_2.11:2.0.0 twitterStream.py
```

The job runs for 100 seconds, prints the running positive/negative totals to the console, then shows the plot.

### The word lists

- `positive.txt` and `negative.txt` are plain text files with one word per line.
- `load_wordlist(filename)` in `twitterStream.py` loads each file into a list.
- `stream(ssc, pwords, nwords, duration)` is the main streaming function that counts the positive and negative words.
- `make_plot(counts)` plots the positive and negative word counts at each time step.

## Tech stack

- **Python** — both scripts
- **Apache Spark Streaming (PySpark)** — `SparkConf` / `StreamingContext`, app name `Streamer`, master `local[2]`, 10-second batch interval
- **Apache Kafka + ZooKeeper** — topic `twitterstream`, broker `localhost:9092`, ZooKeeper `localhost:2181`
- **kafka-python** — `KafkaClient` / `SimpleProducer` in the producer
- **Matplotlib** — the positive-vs.-negative line chart (`numpy` is also imported in `twitterStream.py`)

## Status and limitations

- **Status:** a completed small project (created 2020, 3 commits). It is presented as-is.
- **Not the live Twitter API:** the input is a stored file (`16M.txt`) replayed into Kafka. There is no Twitter API key, streaming connection, or live tweet fetching anywhere in the code.
- **Lexicon matching only:** sentiment is exact word-list membership. Words are split on single spaces with no lower-casing or punctuation stripping, so e.g. `great` matches but `Great` or `great!` does not. There is no stemming, negation handling, or ML model.
- **Word lists contain duplicates and blank lines**, and `load_wordlist()` does not de-duplicate them.
- **Older stack:** the `spark-submit` command pins the Spark 2.0.0 / Scala 2.11 Kafka 0.8 streaming package (`org.apache.spark:spark-streaming-kafka-0-8_2.11:2.0.0`), and the producer uses the older `kafka-python` `SimpleProducer` API. It may need matching older Spark/Kafka versions rather than current ones.
- **Local-only, single broker:** everything runs on `localhost` with replication factor 1 and 1 partition.
- **No license file** is included in the repo.
- **No sample data or expected output** is included in the repo — the `16M.txt` data file must be downloaded separately (step 1 above).

## More about the author

See Shraddha Dhyade's portfolio at <https://shraddha-d-dev.github.io/>.
