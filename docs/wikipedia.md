# Wikipedia pipeline history

The original pipeline tracked observed Vietnamese Wikipedia article edits by finalized UTC minute. Its live observation on December 12, 2026 captured 31 Kafka acknowledgments, all matched in ClickHouse. Grafana matched SQL for 30 finalized edits across 19 minutes, with a peak of four edits at 17:29 UTC.

![Grafana dashboard for the 30-minute Wikipedia observation](images/grafana-live-30min.png)

Synthetic verification covered [the pipeline](images/pipeline-architecture.gif), [PyFlink job submission](images/flink-job-submission.gif), [the KPI before and after a late edit](images/grafana-kpi-verification.gif), and [checkpoint restore](images/flink-restored-checkpoint.png). The project also verified [a Wikipedia Kafka output experiment](kafka-output.md).

Use the Wikipedia revision and its original Compose project to reopen its existing data. The NYC default uses different event fields, tables, and checkpoint state. The source for the previous project is retained at commit `9e84b20`.
