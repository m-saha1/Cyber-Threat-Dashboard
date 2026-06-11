# Cloud-Native Cyber Threat Intelligence Dashboard & ML Pipeline

An end-to-end, cost-effective big data pipeline and interactive threat intelligence dashboard powered by machine learning. This architecture processes massive network logging telemetry using a serverless, decoupled framework across AWS, identifying complex and stealthy cyber threat vectors with a high-sensitivity classification engine.

You will have to download the raw dataset from the CICIDS2017 website!

![AWS_Architecture](https://git.arts.ac.uk/user-attachments/assets/1c310b00-1247-48e2-933f-4579ede3edc3)

# Cloud-Native Cyber Threat Intelligence Dashboard & ML Pipeline

An end-to-end, cost-effective big data pipeline and interactive threat intelligence dashboard powered by machine learning. This architecture processes massive network logging telemetry using a serverless, decoupled framework across AWS, identifying complex and stealthy cyber threat vectors with a high-sensitivity classification engine.

---
```text
## Repository Structure

 repository-root
├── Model Metrics/                      # ML evaluation outputs
│   ├── metrics_random_forest.json         # Random Forest performance matrix
│   └── metrics_random_forest.json               
├──  Prediction Results/                 # Final model inference outputs
│   └──  ×17 Parquet files               # Distributed Spark prediction output shards
├──  Processed Data/                     # Cleaned & feature-engineered data
│   └──  ×37 Parquet files               # Normalised Spark ETL output shards
├──  Project_Scripts/                    # Core pipeline & application scripts
│   ├── GlueXSpark-Preprocessing-Pipeline.py                     # AWS Glue Apache Spark ETL: cleaning & normalisation
│   ├── RandomForest-FeatureSelection-Pipeline.py                     # AWS Glue Apache Spark: model execution & cascade routing
│   └── dashboard.py                             # Streamlit front-end dashboard application
├──  Resources/                          # Supporting documentation & configuration
│   ├── cloud_architecture.png             # System deployment blueprint
│   └── requirements.txt                   # Python dependency configuration
├──  Video/                              # Media presentation assets
│   └── Placeholder.txt                    # Video demo placeholder (see notes below)
└──  README.md
```
---

## Dataset Requirements & Ingestion

### Core Dataset (Too Large for GitHub)

This project evaluates big data network infrastructure using the benchmark **CICIDS2017** dataset. Because the complete multi-protocol dataset spans multiple gigabytes of raw network captures and exceeded version-control storage limits, it is not hosted directly within this repository.

To run or evaluate the full production pipeline, please download the raw CSV profiles directly from the official repository hosted by the Canadian Institute for Cybersecurity:

🔗 [Official CICIDS2017 Dataset Download Link](https://www.unb.ca/cic/datasets/ids-2017.html)

### Local Testing Alternative

For immediate local testing and debugging of the dashboard interface, a `data/raw_sample.csv` file is included. This file represents a lightweight, stratified sample that maintains structural multi-class threat distributions without consuming heavy storage overhead.

---

##  Cloud Architecture Overview

![AWS_Architecture](https://git.arts.ac.uk/user-attachments/assets/1c310b00-1247-48e2-933f-4579ede3edc3)

The system is fully decoupled into functional cloud layers to optimise financial overhead and computational scale:

- **Three-Zone Storage Lake (Amazon S3):** Organises operational data boundaries cleanly into `raw-ingestion-zone`, `processed-data-zone`, and `results-prediction-zone`.
- **Serverless Big Data ETL & Learning (AWS Glue):** Orchestrates serverless Apache Spark instances (`GlueXSpark-Preprocessing-Pipeline.py` and `RandomForest-FeatureSelection-Pipeline.py`) to process millions of log entries dynamically, removing resource idle-time expenses.
- **Resource-Constrained Hosting (Amazon EC2):** Deploys the presentation layer (`dashboard.py`) on a low-cost `t3.medium` instance. A custom 2GB Linux swap partition was engineered on the host disk to act as a memory buffer, preventing Out-of-Memory (OOM) crashes during heavy visual rendering.
- **IAM Least-Privilege Security:** No hardcoded credentials are stored in code. The EC2 server securely pulls real-time prediction data via an attached AWS IAM role.

---

##  Machine Learning Implementation & Performance

The core pipeline evaluates network telemetry using PySpark's native `MulticlassMetrics` framework, addressing severe class imbalances via cost-sensitive class-weighted loss functions rather than data-heavy oversampling (SMOTE).

### Model Comparison

| Model | Overall Accuracy | Weighted F₁-Score | Bot Detection | Web Attack - XSS | Notes |
|---|---|---|---|---|---|
| **Random Forest** | 99.74% | 0.9972 | 45.45% | 4.55% | Near-perfect on BENIGN traffic; blind spot on rare anomalies |
| **Two-Layer Cascade** | 59.09% | — | 81.82% | — | Elevated Bot & Brute Force detection; macro accuracy dragged by skew |
| **Logistic Regression** | 54.35% | — | — | — | Unviable; collapses on overlapping features; misses SSH-Patator entirely |

> The Two-Layer Cascade was engineered as a strategic compromise to mitigate data skew, elevating the catch rate for **Bot traffic to 81.82%** and **Web Attack - Brute Force to 85.71%** at the cost of overall macro accuracy.

---

## Step-by-Step Setup & Execution Guide

### 1. AWS S3 Data Lake Provisioning

1. Create a globally unique Amazon S3 bucket (e.g., `ids-cyber-threat-lake`).
2. Inside that bucket, create three directories:
   - `raw-ingestion-zone/` → Target for downloaded raw CICIDS2017 CSV files
   - `processed-data-zone/` → Target for cleaned Spark parquet/CSV outputs
   - `results-prediction-zone/` → Target for final JSON performance matrices (`prediction_results.json`)

### 2. Serverless AWS Glue Spark Execution

1. Navigate to **AWS Glue Console → Jobs → Script Job**.
2. Upload and deploy `project_files/GlueXSpark-Preprocessing-Pipeline.py`. Configure the script to read from `s3://your-bucket-name/raw-ingestion-zone/` and write to `s3://your-bucket-name/processed-data-zone/`. Run the job to clean and standardise features.
3. Deploy a second Glue job using `project_files/andomForest-FeatureSelection-Pipeline.py`. Configure it to read from the processed zone, execute the weighted cascade logic, and write `prediction_results.json` to `s3://your-bucket-name/results-prediction-zone/`.

### 3. Amazon EC2 Host & Dashboard Deployment

Launch an EC2 instance with **Ubuntu Server 22.04 LTS** on a `t3.small` instance type. Configure the attached Security Group to permit:
- **Port 22** (SSH) from your administrative IP
- **Port 8501** (Custom TCP) from `0.0.0.0/0` to expose the dashboard

Attach an IAM role containing `AmazonS3ReadOnlyAccess` to the instance, then connect via SSH and run the following:

#### 3.1 Configure the 2GB Linux Swap File

```bash
# Allocate a 2GB block storage file on the system drive
sudo fallocate -l 2G /swapfile

# Restrict file permissions to root only
sudo chmod 600 /swapfile

# Format the allocated block as a Linux swap partition
sudo mkswap /swapfile

# Activate the swap space
sudo swapon /swapfile

# Persist the swap configuration across reboots
echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab

# Verify virtual memory expansion
free -h
```

#### 3.2 Environment Installation & Application Launch

```bash
# Update packages and install Python dependencies
sudo apt-get update && sudo apt-get install -y python3-pip git

# Clone the repository
git clone <your-ual-git-repository-url>
cd ual-git-repository-root

# Install required Python dependencies
pip3 install -r resources/requirements.txt

# Launch the Streamlit dashboard as a background process
nohup streamlit run project_files/app.py --server.port 8501 --server.address 0.0.0.0 &
```

Once executed, access the live dashboard at:

```
http://<your-ec2-public-ip>:8501
```

---

## Critical Notes & Operational Limitations

> **⚠ Encrypted Payload Blind Spot:** The pipeline evaluates purely structural network flow metrics (packet lengths, inter-arrival times) and does not perform Deep Packet Inspection (DPI). Malicious payloads hidden inside encrypted HTTPS/TLS streams can bypass behavioural classification.

> ** Batch S3 Processing Latency:** Reading log chunks from Amazon S3 introduces ingestion delays. This architecture functions optimally as a **post-incident SIEM analytics engine** and cannot be used as an inline, zero-millisecond firewall blocking tool.

> ** AWS Glue Cold Starts:** Because AWS Glue is serverless, initialising an ETL or ML script triggers a 2–3 minute provisioning delay while the underlying Data Processing Units (DPUs) spin up.

> ** Local Mock Mode:** To run the dashboard locally without live AWS infrastructure, set `MOCK_MODE = True` inside `project_files/dashboard.py`. This forces the application to render charts using the local sample data in `data/raw_sample.csv`.
