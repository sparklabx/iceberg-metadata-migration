# Point both tools at RustFS (S3) and Moto server (Glue).
export AWS_ACCESS_KEY_ID=rustfsadmin AWS_SECRET_ACCESS_KEY=rustfsadmin AWS_DEFAULT_REGION=us-east-1
export AWS_ENDPOINT_URL_S3=http://localhost:9000 AWS_ENDPOINT_URL_GLUE=http://localhost:5000
