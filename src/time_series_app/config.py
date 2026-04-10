from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    backend: str = "clickhouse"

    clickhouse_host: str = "localhost"
    clickhouse_port: int = 8123
    clickhouse_username: str = "default"
    clickhouse_password: str = ""
    clickhouse_database: str = "default"
    clickhouse_table: str = "time_series_points"

    influxdb_url: str = "http://localhost:8086"
    influxdb_token: str = "dev-token"
    influxdb_org: str = "dev-org"
    influxdb_bucket: str = "time_series"

    model_config = SettingsConfigDict(env_file=".env", env_prefix="TS_")


settings = Settings()
