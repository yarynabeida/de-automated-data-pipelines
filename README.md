## Building Automated Data Pipelines. Homework 1

This project implements an automated data pipeline using Apache Airflow to collect, process, and store historical weather data for multiple Ukrainian cities.

The pipeline integrates with the OpenWeather API (v3.0) and retrieves weather metrics including temperature, humidity, cloudiness, and wind speed.

---

### Launch Airflow
1. Create and activate your local virtual environment:
```commandline
python3 -m venv .venv
source .venv/bin/activate
```
2. Install needed dependencies:
```commandline
pip install -r requirements.txt
```
3. Run Airflow:
```commandline
# Set Airflow environment variables
export AIRFLOW_HOME=$(pwd)/airflow
export AIRFLOW__CORE__DAGS_FOLDER=$(pwd)/dags
export AIRFLOW__CORE__LOAD_EXAMPLES=False

# Initialize and run Airflow
airflow standalone
```
4. Visit `http://localhost:8080` in your browser and log in with the admin account details shown in the terminal or access them via:
```commandline
cat $AIRFLOW_HOME/simple_auth_manager_passwords.json
```

### Configure DAG
#### 1. Create a connection to the SQLite database
- Go to the connection page `http://localhost:8080/connections`
- Create a sqlite connection:
    - Connection ID: weather_conn
    - Connection Type: Sqlite
    - Host: `/path/to/weather.db`
    
#### 2. Add API key for OpenWeather API
- Create an account and API key on `openweathermap.org`
- Go to the variables page `http://localhost:8080/variables`
- Create a variable `WEATHER_API_KEY` with the value of the created API key

#### 3. Create an HTTP connection to the OpenWeather API
- Go to the connection page `http://localhost:8080/connections`
- Create an http connection
    - Connection ID: weather_conn_http
    - Connection Type: HTTP
    - Host: `https://api.openweathermap.org/`
  
---

### Trigger DAG
1. Trigger DAG and monitor its state:
   ![img.png](images/img.png)
   ![img_1.png](images/img_1.png)
2. Check SQLite results:
```commandline
sqlite3 weather.db
sqlite> SELECT 
    strftime('%d/%m/%Y %H:%M:%S', datetime(timestamp, 'unixepoch')), 
    city, 
    temp, 
    humidity, 
    clouds, 
    wind_speed 
FROM measures
```