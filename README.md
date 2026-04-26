## Building Automated Data Pipelines. Homework 2
This project implements a weather data pipeline in Apache Airflow to collect and store meteorological data (temperature, humidity, cloudiness, wind speed) for multiple cities: Lviv, Kyiv, Kharkiv, Odesa, and Zhmerynka.

---

### Launch Airflow
1. To deploy Airflow on Docker Compose, you should fetch [docker-compose.yaml](https://airflow.apache.org/docs/apache-airflow/3.2.1/docker-compose.yaml).
2. Configure the needed directories: 
```commandline
mkdir -p ./dags ./logs ./plugins ./config
echo -e "AIRFLOW_UID=$(id -u)" > .env
```
3. Initialize Airflow:
```commandline
docker compose up airflow-init
docker compose up
```
You can enable `flower` by adding `--profile flower` option:
```commandline
docker compose --profile flower up
```
- flower - the app for monitoring the environment. It is available at `http://localhost:5555`.

---

### Configure DAG
#### 1. Create a connection to the PostgreSQL database
- Go to the connection page `http://localhost:8080/connections`
- Create a sqlite connection:
    - Connection ID: `airflow_db`
    - Connection Type: `Postgres`
    - Host: `postgres`
    - Schema: `airflow`
    - Login: `airflow`
    - Password: `airflow`
    - Port: `5432`
    
#### 2. Add API key for OpenWeather API
- Create an account and API key on `openweathermap.org`
- Go to the variables page `http://localhost:8080/variables`
- Create a variable `WEATHER_API_KEY` with the value of the created API key

#### 3. Create an HTTP connection to the OpenWeather API
- Go to the connection page `http://localhost:8080/connections`
- Create an http connection
    - Connection ID: `weather_conn_http`
    - Connection Type: `HTTP`
    - Host: `https://api.openweathermap.org/`
  
---

### Trigger DAG
1. Trigger DAG and monitor its state:
   ![img.png](images/img_1.png)
2. Check PostgreSQL database results:
```commandline
# Connect to PosgreSQL database
docker exec -it <container_name> psql -U airflow -d airflow
```
```commandline
# Select results
SELECT * FROM weather_measures
ORDER BY timestamp desc, city;
```
3. Check `flower` monitoring on `http://localhost:5555`:
![img.png](images/img.png)