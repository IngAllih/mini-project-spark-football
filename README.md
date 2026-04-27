# Mauritanian Soccer League Analytics Pipeline

This project implements an end-to-end data engineering and machine learning pipeline focused on the Mauritanian Super D1 soccer league. It combines historical data processing, real-time stream simulation, and predictive modeling.

## Project Structure
- `data/`: Contains raw CSVs, the local HTML source for scraping, and generated datasets.
- `notebooks/`: 
    - `prepare_data.ipynb`: Data cleaning, transformation, and enrichment logic.
    - `train_model.ipynb`: Machine Learning workflow using Spark MLlib.
- `src/`:
    - `scraper.py`: Script to extract current season results from HTML.
    - `producer.py`: Kafka producer to simulate real-time match events.
    - `stream_job.py`: Spark Structured Streaming application for live analytics.
- `outputs/`: Prepared Parquet files, streaming results, and model checkpoints.

## Data Sources
- **Historical Data**: A dataset covering Mauritanian league results from 2007 to 2025.
- **Scraping Source**: Current season results (2025/2026) were extracted from [Flashscore Mauritania](https://www.flashscore.com/football/mauritania/ligue-1/results/). 

## Prerequisites
Ensure you have a running Kafka broker and Spark environment. Install the necessary Python dependencies:
```bash
pip install pandas beautifulsoup4 confluent-kafka kafka-python
```

## Running the project
Run the notebooks and scripts
```bash
python src/producer.py
python src/stream_job.py
```
