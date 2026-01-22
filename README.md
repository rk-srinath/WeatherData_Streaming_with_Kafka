# Weather Data Streaming with Kafka

A real-time weather data streaming application using Apache Kafka, Python, and PostgreSQL. This project demonstrates a complete data pipeline that fetches weather data from an external API, streams it through Kafka, and stores it in a PostgreSQL database.

## 📋 Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Features](#features)
- [Prerequisites](#prerequisites)
- [Installation](#installation)
- [Usage](#usage)
- [Project Structure](#project-structure)
- [Configuration](#configuration)
- [Troubleshooting](#troubleshooting)
- [Technologies Used](#technologies-used)

## 🌟 Overview

This application creates a real-time data pipeline that:
1. **Fetches** current weather data for Chennai from WeatherAPI
2. **Streams** the data through Apache Kafka
3. **Consumes** the data from Kafka
4. **Stores** the processed data in PostgreSQL database

The entire system runs in Docker containers for easy deployment and scalability.

## 🏗️ Architecture

```
┌─────────────────┐
│  WeatherAPI     │
│  (External)     │
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│   Producer      │ ──► Fetches weather data every 10 seconds
│  (Python)       │
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│  Apache Kafka   │ ──► Message broker (KRaft mode)
│  (Topic: weather)│
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│   Consumer      │ ──► Processes and stores data
│  (Python)       │
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│  PostgreSQL     │ ──► Persistent storage
│  (Database)     │
└─────────────────┘
```

## ✨ Features

- **Real-time Data Streaming**: Continuous weather data collection and processing
- **Fault Tolerance**: Automatic retry logic for Kafka and PostgreSQL connections
- **Containerized Deployment**: All services run in Docker containers
- **KRaft Mode Kafka**: Uses Apache Kafka 3.8.1 in KRaft mode (no Zookeeper required)
- **Data Persistence**: Weather data stored in PostgreSQL with timestamps
- **Error Handling**: Robust error handling for API calls and database operations

## 📦 Prerequisites

Before running this project, ensure you have:

- **Docker** (version 20.10 or higher)
- **Docker Compose** (version 1.29 or higher)
- **WeatherAPI Key** (get one free at [weatherapi.com](https://www.weatherapi.com/))

## 🚀 Installation

1. **Clone or navigate to the project directory**:
   ```bash
   cd c:\Users\Asus\OneDrive\Desktop\Kafka
   ```

2. **Update the API key** in `weather-producer.py`:
   ```python
   API_KEY = "your_api_key_here"
   ```

3. **Build and start the services**:
   ```bash
   docker-compose up --build
   ```

## 💻 Usage

### Starting the Application

```bash
docker-compose up --build
```

This command will:
- Start Apache Kafka broker
- Start PostgreSQL database
- Launch the weather data producer
- Launch the weather data consumer

### Stopping the Application

```bash
docker-compose down
```

### Viewing Logs

View all services:
```bash
docker-compose logs -f
```

View specific service:
```bash
docker-compose logs -f producer
docker-compose logs -f consumer
docker-compose logs -f kafka
docker-compose logs -f postgres
```

### Accessing the Database

Connect to PostgreSQL to view stored data:

```bash
docker exec -it <postgres_container_id> psql -U user -d weatherdb
```

Query the weather data:
```sql
SELECT * FROM weather_data ORDER BY timestamp DESC LIMIT 10;
```

## 📁 Project Structure

```
Kafka/
├── docker-compose.yml      # Docker Compose configuration
├── Dockerfile              # Python application container image
├── requirements.txt        # Python dependencies
├── weather-producer.py     # Kafka producer (fetches weather data)
├── weather-consumer.py     # Kafka consumer (stores data in DB)
└── README.md              # This file
```

### File Descriptions

- **`docker-compose.yml`**: Orchestrates all services (Kafka, PostgreSQL, Producer, Consumer)
- **`Dockerfile`**: Defines the Python environment for producer and consumer
- **`requirements.txt`**: Lists Python packages (requests, kafka-python, psycopg2-binary)
- **`weather-producer.py`**: Fetches weather data from API and publishes to Kafka topic
- **`weather-consumer.py`**: Consumes messages from Kafka and inserts into PostgreSQL

## ⚙️ Configuration

### Weather API Configuration

Edit `weather-producer.py`:
```python
API_KEY = "your_api_key_here"  # Your WeatherAPI key
CITY = "Chennai"                # City to fetch weather for
```

### Kafka Configuration

The Kafka broker is configured in `docker-compose.yml`:
- **Port**: 9092
- **Mode**: KRaft (no Zookeeper)
- **Topic**: `weather` (auto-created)

### PostgreSQL Configuration

Database credentials in `docker-compose.yml`:
```yaml
POSTGRES_USER: user
POSTGRES_PASSWORD: password
POSTGRES_DB: weatherdb
```

### Database Schema

The consumer automatically creates the following table:

```sql
CREATE TABLE weather_data (
    id SERIAL PRIMARY KEY,
    city TEXT,
    temp FLOAT,
    condition TEXT,
    timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

## 🔧 Troubleshooting

### Common Issues

**1. Kafka broker not available**
- Wait 30-60 seconds for Kafka to fully initialize
- The producer/consumer have retry logic built-in

**2. PostgreSQL connection failed**
- Ensure PostgreSQL container is running: `docker ps`
- Check logs: `docker-compose logs postgres`

**3. API rate limit exceeded**
- WeatherAPI free tier has limits
- Increase the sleep interval in `weather-producer.py` (currently 10 seconds)

**4. Port conflicts**
- Ensure ports 9092 (Kafka) and 5432 (PostgreSQL) are not in use
- Modify port mappings in `docker-compose.yml` if needed

### Resetting the Environment

To completely reset the environment:

```bash
docker-compose down -v
docker-compose up --build
```

The `-v` flag removes volumes, clearing all stored data.

## 🛠️ Technologies Used

| Technology | Version | Purpose |
|------------|---------|---------|
| **Apache Kafka** | 3.8.1 | Message streaming platform |
| **PostgreSQL** | 14 | Relational database |
| **Python** | 3.9 | Application runtime |
| **Docker** | Latest | Containerization |
| **kafka-python** | Latest | Kafka client library |
| **psycopg2** | Latest | PostgreSQL adapter |
| **requests** | Latest | HTTP library for API calls |
| **WeatherAPI** | v1 | Weather data source |

## 📊 Data Flow

1. **Producer** fetches weather data every 10 seconds from WeatherAPI
2. Data is serialized to JSON and sent to Kafka topic `weather`
3. **Consumer** reads messages from the `weather` topic
4. Consumer extracts city, temperature, and condition from the message
5. Data is inserted into PostgreSQL `weather_data` table with timestamp

## 🔐 Security Notes

> [!WARNING]
> This is a development setup. For production use:
> - Use environment variables for sensitive data (API keys, passwords)
> - Implement proper authentication for Kafka
> - Use SSL/TLS for database connections
> - Secure the PostgreSQL database with strong passwords
> - Don't commit API keys to version control

## 📝 License

This project is for educational purposes.

## 🤝 Contributing

Feel free to fork this project and submit pull requests for improvements!

---

**Author**: Srinath RK  
**Last Updated**: January 2026
