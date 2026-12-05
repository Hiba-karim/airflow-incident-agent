# Design decisions 

## D1. Real Airflow logs instead of synthetic or public logs

I chose to run Airflow locally and create controlled failures rather than use public datasets or AI-generated logs.

This gives me two advantages: I work with real Airflow logs, and I know the actual cause of each failure, which makes evaluation easier.

**Success criterion:** I can automatically evaluate the system against the known causes of the failures.

## D2. CeleryExecutor instead of LocalExecutor

I chose CeleryExecutor to experiment with a distributed task-execution architecture in Airflow, where tasks can be executed by separate workers.

Although this introduces additional infrastructure and operational complexity, it provides an opportunity to understand how Airflow workloads can be distributed.

**Success criterion:** The complete stack runs reliably using `docker compose up`, and Airflow tasks are successfully executed by Celery workers.

## D3.DAG run as the unit of analysis

I chose to analyse complete DAG runs rather than individual log lines or tasks.

A failure may appear in one task but be caused by an earlier task. Looking at the whole run helps the agent understand these dependencies.

**Success criterion:** The agent can identify root causes in upstream tasks.

## D4. Keeping all task attempts instead of only the last one 

I chose to keep every attempt because a task can fail and then succeed after a retry.

Keeping only the last attempt would hide the initial failure and potentially important evidence.

The trade-off is storing more log data. To manage this, the agent will retrieve attempts only when needed.

## D5.[TO TEST] Embeddings and clustering for log compression 

I chose embeddings and clustering instead of relying on fixed log templates because log formats may change or contain previously unseen patterns.

I plan to mask irrelevant information such as timestamps, IDs and hostnames, while preserving meaningful details such as error codes and row counts.

This masking approach is still a hypothesis.

## D6. Unsupervised anomaly detection

I chose unsupervised detection because real production incidents usually do not come with labelled examples.

I will use the labels from my controlled failures only to evaluate the system, not to train it.

**Success criterion:** The detector performs better than a simple baseline that flags the first log line containing ERROR.

## D7.[TO TEST] One tool-using agent instead of multiple agents 

I chose to start with one agent that can use tools to investigate failures.

I do not yet have a strong reason to split the investigation into multiple agents, so I want to avoid unnecessary complexity.

I will compare this approach with a simpler baseline using a single LLM call.

**Success criterion:** The tool-using agent achieves better root-cause accuracy at an acceptable cost per incident.

##  D8. Collecting task states from saved files containing tasks status provided by Aiflow API 

I chose this intermediate step to provide the agent with ground-truth task states  collected directly from Airflow. This gives the LLM factual execution metadata to rely on during its investigation, reducing the risk of hallucinations.  Additionally, saving the results to files makes investigations reproducible, even when the local Airflow instance is no longer running.

**Success criterion:**  The saved task states match Airflow's API responses, and the agent can investigate using these files without requiring an active Airflow instance.
